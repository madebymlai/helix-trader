//! The rotator tells a strategy when the set of an option series it reads changes.
//!
//! It is the roller's counterpart (`rolls::Roller`), on the plain Nautilus clock: an alert before
//! each change returns the change. It reads the contracts from the actor's cache (`Cache::
//! instruments`, by the series' venue and underlying) and applies the set rule (`set_at`). It
//! subscribes to nothing. The strategy hands each rotation to its subscriptions
//! (`strategy::subscriptions`) and to its features (`model::features`).
//!
//! Live, it asks for the definitions itself (`Rotator::live`): each series' of the client its
//! venue's row names (`venues::option_definitions`), at the start and `DEFINITIONS_LEAD` before
//! each refresh, and a contract counts from the refresh it was first listed at, its own
//! `ts_init` being when the client loaded it.

use std::{
    cell::RefCell,
    collections::{BTreeSet, HashMap},
    fmt::Debug,
};

use anyhow::Context;
use jiff::{SignedDuration, Timestamp};
use nautilus_common::{
    actor::{DataActor, DataActorNative},
    messages::data::DataResponseEnvelope,
    timer::TimeEvent,
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    data::NautilusDataType,
    identifiers::InstrumentId,
    instruments::{InstrumentAny, OptionContract},
};

use super::{OptionSeries, OptionSet, first_refresh, latest_refresh, next_change, set_at};
use crate::venues;

/// The prefix of a rotation alert's name. `@` and the change's time follow it.
const ROTATION_ALERT: &str = "OPTION_SET@";

/// The prefix of a live rotator's alert to ask for the definitions before a refresh. `@` and the
/// refresh follow it.
const DEFINITIONS_ALERT: &str = "OPTION_DEFINITIONS@";

/// How long before each refresh a live rotator asks for the definitions, so that the strikes the
/// client lists by then join at the refresh. The answer of IB's client to GC's options of the
/// next 45 days took 101 s on the paper gateway (28 November 2026). A contract the answer brings
/// after the refresh joins at the next one.
pub const DEFINITIONS_LEAD: SignedDuration = SignedDuration::from_mins(15);

/// The window of expiries a live rotator first asks a series' definitions over, an expiry, and
/// the next, `EXPIRY_SPACING` each: a monthly product lists one within it.
const EXPIRY_SPACING: SignedDuration = SignedDuration::from_hours(35 * 24);

/// The widest window of expiries a live rotator asks a series' definitions over (`answered`).
const WIDEST_WINDOW: SignedDuration = SignedDuration::from_hours(366 * 24);

/// Returns the window of expiries a live rotator first asks `series`' definitions over: one
/// `EXPIRY_SPACING` for each expiry the set reads and one for the next, which joins as the front
/// one ends.
#[must_use]
pub fn first_window(series: &OptionSeries) -> SignedDuration {
    EXPIRY_SPACING * i32::try_from(series.expiries().get() + 1).unwrap_or(i32::MAX)
}

/// Rotates the option series of a strategy through their sets (see `set_at`).
///
/// The strategy owns the rotator. It starts it in `on_start` and hands it time events in
/// `on_time_event`, which returns the rotation made, if any.
///
/// A replayed rotator, for a backtest or a dataset run, finds every contract registered up front:
/// the run loads each contract the set holds over its window into the cache before the strategy
/// starts (`backtest::Backtest`), each definition at the `ts_init` the set rule counts it from. It
/// requests nothing.
///
/// A live rotator asks for its series' definitions before it starts (`request`), and the strategy
/// starts it once they are answered (`answered`).
#[derive(Debug)]
pub struct Rotator {
    series: Vec<OptionSeries>,
    loading: Loading,
}

#[derive(Debug)]
enum Loading {
    /// Every contract is in the cache from the start, at the `ts_init` the set rule counts it from.
    Registered,
    /// The contracts are asked of the venue's live definitions client.
    Requested(Listing),
}

/// What a live rotator knows of its contracts' listing and of its definitions requests.
#[derive(Debug, Default)]
struct Listing {
    /// The refresh each contract counts from: the latest at the start for those the start's
    /// answers bring, else the first after the alert that finds it in the cache.
    listed: RefCell<HashMap<InstrumentId, UnixNanos>>,
    /// The start's requests not answered yet.
    starting: RefCell<Vec<Pending>>,
    /// The refreshes' requests not answered yet.
    refreshing: RefCell<Vec<Pending>>,
}

/// A definitions request not answered yet: the series it asks for, over the window of expiries.
#[derive(Debug)]
struct Pending {
    id: UUID4,
    series: OptionSeries,
    window: SignedDuration,
}

/// A change of the sets of a strategy's option series, at one time.
///
/// It holds each series whose set changed, and the contracts to subscribe to and to drop across
/// every series, the futures the members sit on among them: a contract leaving one series' set
/// while another's holds it stays read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rotation {
    /// The time the sets are those of.
    pub time: Timestamp,
    pub changes: Vec<SetChange>,
    joined: Vec<(NautilusDataType, InstrumentId)>,
    left: Vec<(NautilusDataType, InstrumentId)>,
}

/// The new set of one option series, and the contracts that joined and left it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetChange {
    pub series: OptionSeries,
    pub set: OptionSet,
    pub joined: BTreeSet<InstrumentId>,
    pub left: BTreeSet<InstrumentId>,
}

impl Rotation {
    /// The data kinds and contracts no series read before and one reads now.
    #[must_use]
    pub fn joined(&self) -> &[(NautilusDataType, InstrumentId)] {
        &self.joined
    }

    /// The data kinds and contracts a series read before and none reads now.
    #[must_use]
    pub fn left(&self) -> &[(NautilusDataType, InstrumentId)] {
        &self.left
    }
}

impl Rotator {
    /// Returns a rotator for a backtest or a dataset run, of `series`, each once.
    #[must_use]
    pub fn replayed(series: Vec<OptionSeries>) -> Self {
        Self {
            series: unique(series),
            loading: Loading::Registered,
        }
    }

    /// Returns a rotator for a live run, of `series`, each once, that asks for their definitions
    /// (see `request`).
    #[must_use]
    pub fn live(series: Vec<OptionSeries>) -> Self {
        Self {
            series: unique(series),
            loading: Loading::Requested(Listing::default()),
        }
    }

    /// Asks for each series' definitions, if the rotator is live and reads any, of the client its
    /// venue's row names (`venues::option_definitions`), and returns whether it asked.
    ///
    /// The strategy then starts once they are answered (`answered`), so the set at the start and
    /// the warmup of its members are those of the contracts the client lists. The data engine puts
    /// an answer's definitions in the cache before it hands the answer on.
    ///
    /// # Errors
    ///
    /// Returns an error if a series' venue's row names no live definitions source of options, or
    /// a request fails.
    pub fn request<A>(&self, actor: &mut A) -> anyhow::Result<bool>
    where
        A: DataActor + DataActorNative + Debug + 'static,
    {
        let Loading::Requested(listing) = &self.loading else {
            return Ok(false);
        };

        for series in &self.series {
            let pending = request_definitions(actor, series, first_window(series))?;
            listing.starting.borrow_mut().push(pending);
        }
        Ok(!self.series.is_empty())
    }

    /// Reads `response`, from the strategy's `on_data_response`, and returns whether it is the
    /// last answer to the start's requests (`request`).
    ///
    /// An answer must list, within its window, the expiries the series' set reads and the next,
    /// which joins as the front one ends, so the set is a backtest's at the start and at each
    /// rotation: a product listing less often than monthly lists fewer within the first window.
    /// The cache holding fewer, the series is asked again over twice the window, up to
    /// `WIDEST_WINDOW`, past which the answer is read as it is, which is logged. A refresh's
    /// failed answer is logged: its strikes join at a later refresh.
    ///
    /// # Errors
    ///
    /// Returns an error if `response` answers a request of the start with a failure, naming the
    /// series and the failure, or a request over a wider window fails.
    pub fn answered<A>(
        &self,
        actor: &mut A,
        response: &DataResponseEnvelope,
    ) -> anyhow::Result<bool>
    where
        A: DataActor + DataActorNative + Debug + 'static,
    {
        let Loading::Requested(listing) = &self.loading else {
            return Ok(false);
        };
        let id = *response.correlation_id();
        let refreshed = {
            let mut refreshing = listing.refreshing.borrow_mut();
            let at = refreshing.iter().position(|pending| pending.id == id);
            at.map(|at| refreshing.remove(at))
        };

        if let Some(pending) = refreshed {
            if let Some(reason) = response.failure_reason() {
                log::warn!(
                    "the definitions of {} were not refreshed, so strikes listed since join at a \
                     later refresh: {reason}",
                    pending.series
                );
            } else if let Some(window) = self.wider(actor, &pending) {
                let pending = request_definitions(actor, &pending.series, window)?;
                listing.refreshing.borrow_mut().push(pending);
            }
            return Ok(false);
        }
        let started = {
            let mut starting = listing.starting.borrow_mut();
            let at = starting.iter().position(|pending| pending.id == id);
            at.map(|at| starting.remove(at))
        };
        let Some(pending) = started else {
            return Ok(false);
        };

        if let Some(reason) = response.failure_reason() {
            anyhow::bail!(
                "the definitions of {} were not answered, so the strategy reads nothing: {reason}",
                pending.series
            );
        }

        if let Some(window) = self.wider(actor, &pending) {
            let pending = request_definitions(actor, &pending.series, window)?;
            listing.starting.borrow_mut().push(pending);
            return Ok(false);
        }
        Ok(listing.starting.borrow().is_empty())
    }

    /// Returns the window to ask `pending`'s series again over, twice its own up to
    /// `WIDEST_WINDOW`, if the cache holds fewer of the series' expiries within it than the set
    /// reads and the next; logs a series reading fewer within `WIDEST_WINDOW`.
    fn wider<A: DataActor + DataActorNative>(
        &self,
        actor: &A,
        pending: &Pending,
    ) -> Option<SignedDuration> {
        let series = &pending.series;
        let now = UnixNanos::from(actor.clock().utc_now());
        let end = UnixNanos::from(actor.clock().utc_now() + pending.window);
        let expiries: BTreeSet<UnixNanos> = self
            .cached_of(actor, series)
            .into_iter()
            .map(|contract| contract.expiration_ns)
            .filter(|&expiry| now < expiry && expiry <= end)
            .collect();
        let wanted = series.expiries().get() + 1;

        if expiries.len() >= wanted {
            return None;
        }

        if pending.window >= WIDEST_WINDOW {
            log::warn!(
                "{series}: the live definitions client lists {} expiries within {:#}, fewer than \
                 the {wanted} its set reads with the next, so it reads fewer than a backtest",
                expiries.len(),
                pending.window
            );
            return None;
        }
        Some((pending.window * 2).min(WIDEST_WINDOW))
    }

    /// Returns the sets at `now`, each a change from an empty set, and sets the alert of the next
    /// change.
    ///
    /// `now` is where the subscriptions start (`Subscriptions::start`). Live, each contract in the
    /// cache counts from the latest refresh, and the alert of the next refresh's request is set if
    /// the rotator reads any series.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - Live, a series names a product whose options in the cache are on another underlying, or
    ///   the cache holds no contract of any of its products (`OptionSeries::unlisted`).
    /// - The clock refuses an alert.
    pub fn start<A>(&self, actor: &mut A, now: Timestamp) -> anyhow::Result<Rotation>
    where
        A: DataActor + DataActorNative + Debug + 'static,
    {
        if let Loading::Requested(listing) = &self.loading
            && !self.series.is_empty()
        {
            self.refuse_undefined(actor)?;
            listing.list(&self.cached(actor), UnixNanos::from(latest_refresh(now)));
            arm_definitions(actor, now)?;
        }
        let contracts = self.contracts(actor);
        let rotation = self.rotation(&contracts, None, now);
        self.arm(actor, &contracts, now)?;
        Ok(rotation)
    }

    /// Refuses a series whose products' contracts in the cache are on another underlying, or that
    /// the cache holds no contract of at all, which would read nothing; logs each product the
    /// cache holds no contract of, as a weekly listed only some weeks, which joins once listed.
    fn refuse_undefined<A: DataActor + DataActorNative>(&self, actor: &A) -> anyhow::Result<()> {
        let cache = actor.cache();

        for series in &self.series {
            let unlisted = series
                .unlisted(&cache.instruments(&series.underlying().venue, None))
                .context("the definitions the live definitions client answered")?;
            anyhow::ensure!(
                unlisted.len() < series.products().len(),
                "{series}: the live definitions client lists no contract of its products, so it \
                 would read nothing"
            );

            for product in unlisted {
                log::warn!(
                    "{series}: the live definitions client lists no contract of {product} now; \
                     its contracts join the set from the refresh after they are listed"
                );
            }
        }
        Ok(())
    }

    /// Handles `event` if it is a rotation alert.
    ///
    /// It returns the rotation at the time in the alert's name, and sets the alert of the next
    /// change. It returns `None` for any other event, which is the strategy's own.
    ///
    /// The alert is 1 ns before the change, as a roll's is (`rolls::Roller::on_time_event`): the
    /// backtest engine delivers the data of a time before its alerts, so an alert at the change
    /// would miss a joining contract's trade stamped there.
    ///
    /// # Errors
    ///
    /// Returns an error if the clock refuses the next alert.
    pub fn on_time_event<A>(
        &self,
        actor: &mut A,
        event: &TimeEvent,
    ) -> anyhow::Result<Option<Rotation>>
    where
        A: DataActor + DataActorNative + Debug + 'static,
    {
        let name = event.name.as_str();
        if let Some(refresh) = alert_time(name, DEFINITIONS_ALERT) {
            if let Loading::Requested(listing) = &self.loading {
                for series in &self.series {
                    let pending = request_definitions(actor, series, first_window(series))?;
                    listing.refreshing.borrow_mut().push(pending);
                }
                arm_definitions(actor, refresh)?;
            }
            return Ok(None);
        }
        let Some(time) = alert_time(name, ROTATION_ALERT) else {
            return Ok(None);
        };

        if let Loading::Requested(listing) = &self.loading {
            listing.list(&self.cached(actor), UnixNanos::from(first_refresh(time)));
        }
        let contracts = self.contracts(actor);
        let rotation = self.rotation(&contracts, Some(time - SignedDuration::from_nanos(1)), time);
        self.arm(actor, &contracts, time)?;
        Ok(Some(rotation))
    }

    /// The contracts of each series in the actor's cache, as the set rule counts them: live, those
    /// listed, each at the refresh it counts from, as its `ts_init`.
    fn contracts<A: DataActor + DataActorNative>(&self, actor: &A) -> Vec<Vec<OptionContract>> {
        let cached = self.cached(actor);
        let Loading::Requested(listing) = &self.loading else {
            return cached;
        };
        let listed = listing.listed.borrow();
        cached
            .into_iter()
            .map(|contracts| {
                contracts
                    .into_iter()
                    .filter_map(|contract| {
                        let ts_init = *listed.get(&contract.id)?;
                        Some(OptionContract {
                            ts_init,
                            ..contract
                        })
                    })
                    .collect()
            })
            .collect()
    }

    /// The contracts of each series in the actor's cache, as their definitions stand.
    fn cached<A: DataActor + DataActorNative>(&self, actor: &A) -> Vec<Vec<OptionContract>> {
        self.series
            .iter()
            .map(|series| self.cached_of(actor, series))
            .collect()
    }

    /// The contracts of `series` in the actor's cache, as their definitions stand.
    fn cached_of<A: DataActor + DataActorNative>(
        &self,
        actor: &A,
        series: &OptionSeries,
    ) -> Vec<OptionContract> {
        actor
            .cache()
            .instruments(
                &series.underlying().venue,
                series.cache_underlying().as_ref(),
            )
            .into_iter()
            .filter_map(|instrument| match instrument {
                InstrumentAny::OptionContract(contract) if series.reads(&contract) => {
                    Some(contract)
                }
                _ => None,
            })
            .collect()
    }

    /// The rotation from the sets at `before`, or none, to those at `time`.
    fn rotation(
        &self,
        contracts: &[Vec<OptionContract>],
        before: Option<Timestamp>,
        time: Timestamp,
    ) -> Rotation {
        let mut changes = Vec::new();
        let (mut read_before, mut read_now) = (Vec::new(), Vec::new());

        for (series, contracts) in self.series.iter().zip(contracts) {
            let was = before.map_or_else(OptionSet::default, |before| {
                set_at(series, contracts, before)
            });
            let set = set_at(series, contracts, time);
            read_before.extend(read(series, &was));
            read_now.extend(read(series, &set));
            if set == was {
                continue;
            }
            changes.push(SetChange {
                series: series.clone(),
                joined: set.members().difference(was.members()).copied().collect(),
                left: was.members().difference(set.members()).copied().collect(),
                set,
            });
        }
        let missing = |from: &[(NautilusDataType, InstrumentId)],
                       of: &[(NautilusDataType, InstrumentId)]| {
            let mut missing: Vec<(NautilusDataType, InstrumentId)> = Vec::new();
            for read in from {
                if !of.contains(read) && !missing.contains(read) {
                    missing.push(read.clone());
                }
            }
            missing
        };
        Rotation {
            time,
            joined: missing(&read_now, &read_before),
            left: missing(&read_before, &read_now),
            changes,
        }
    }

    /// The data kinds and contracts the series read at `time`: their sets' members and the
    /// futures those sit on.
    ///
    /// A roll keeps a contract subscribed that these hold (`Subscriptions::roll`).
    pub fn reads<A>(&self, actor: &A, time: Timestamp) -> Vec<(NautilusDataType, InstrumentId)>
    where
        A: DataActor + DataActorNative,
    {
        let contracts = self.contracts(actor);
        let mut reads = Vec::new();

        for (series, contracts) in self.series.iter().zip(&contracts) {
            for read in read(series, &set_at(series, contracts, time)) {
                if !reads.contains(&read) {
                    reads.push(read);
                }
            }
        }
        reads
    }

    /// Sets the alert of the first change of any series after `after`, if any, and live of the
    /// first refresh after it, whose strikes the client lists then.
    fn arm<A>(
        &self,
        actor: &A,
        contracts: &[Vec<OptionContract>],
        after: Timestamp,
    ) -> anyhow::Result<()>
    where
        A: DataActor + DataActorNative + Debug + 'static,
    {
        let refresh = match self.loading {
            Loading::Registered => None,
            Loading::Requested(_) => Some(first_refresh(after + SignedDuration::from_nanos(1))),
        };
        let next = self
            .series
            .iter()
            .zip(contracts)
            .filter_map(|(series, contracts)| next_change(series, contracts, after))
            .chain(refresh.filter(|_| !self.series.is_empty()))
            .min();
        let Some(next) = next else {
            return Ok(());
        };
        actor.clock().set_time_alert(
            &format!("{ROTATION_ALERT}{next}"),
            next - SignedDuration::from_nanos(1),
            None,
            None,
        )
    }
}

impl Listing {
    /// Lists each contract of `contracts` not listed yet as counting from `refresh`.
    fn list(&self, contracts: &[Vec<OptionContract>], refresh: UnixNanos) {
        let mut listed = self.listed.borrow_mut();
        for contract in contracts.iter().flatten() {
            listed.entry(contract.id).or_insert(refresh);
        }
    }
}

fn unique(series: Vec<OptionSeries>) -> Vec<OptionSeries> {
    let mut unique: Vec<OptionSeries> = Vec::new();
    for series in series {
        if !unique.contains(&series) {
            unique.push(series);
        }
    }
    unique
}

/// Asks for the definitions of `series`' contracts expiring within `window`, of the client its
/// venue's row names.
fn request_definitions<A>(
    actor: &mut A,
    series: &OptionSeries,
    window: SignedDuration,
) -> anyhow::Result<Pending>
where
    A: DataActor + DataActorNative + Debug + 'static,
{
    let (client, params) = venues::option_definitions(series, window)?;
    let id = actor.request_instruments(
        Some(series.underlying().venue),
        None,
        None,
        Some(client),
        Some(params),
    )?;
    Ok(Pending {
        id,
        series: series.clone(),
        window,
    })
}

/// Sets the alert of the definitions' request `DEFINITIONS_LEAD` before the first refresh after
/// `after` whose request is still to come.
fn arm_definitions<A>(actor: &A, after: Timestamp) -> anyhow::Result<()>
where
    A: DataActor + DataActorNative + Debug + 'static,
{
    let mut refresh = first_refresh(after + SignedDuration::from_nanos(1));
    if refresh - DEFINITIONS_LEAD <= actor.clock().utc_now() {
        refresh += SignedDuration::from_hours(24);
    }
    actor.clock().set_time_alert(
        &format!("{DEFINITIONS_ALERT}{refresh}"),
        refresh - DEFINITIONS_LEAD,
        None,
        None,
    )
}

/// The time in the name of an alert of `prefix`, if `name` is one.
fn alert_time(name: &str, prefix: &str) -> Option<Timestamp> {
    name.strip_prefix(prefix)?.parse().ok()
}

/// What `series` reads of `set`, in its data kind: the members, then the futures they sit on.
fn read(series: &OptionSeries, set: &OptionSet) -> Vec<(NautilusDataType, InstrumentId)> {
    set.members()
        .iter()
        .chain(set.underlyings())
        .map(|&id| (series.data().clone(), id))
        .collect()
}
