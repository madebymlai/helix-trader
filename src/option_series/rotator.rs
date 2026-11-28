//! The rotator tells a strategy when the set of an option series it reads changes.
//!
//! It is the roller's counterpart (`rolls::Roller`), on the plain Nautilus clock: an alert before
//! each change returns the change. It reads the contracts from the actor's cache (`Cache::
//! instruments`, by the series' venue and underlying) and applies the set rule (`set_at`). It
//! subscribes to nothing. The strategy hands each rotation to its subscriptions
//! (`strategy::subscriptions`) and to its features (`model::features`).

use std::{collections::BTreeSet, fmt::Debug};

use jiff::{SignedDuration, Timestamp};
use nautilus_common::{
    actor::{DataActor, DataActorNative},
    timer::TimeEvent,
};
use nautilus_model::{
    data::NautilusDataType,
    identifiers::InstrumentId,
    instruments::{InstrumentAny, OptionContract},
};

use super::{OptionSeries, OptionSet, next_change, set_at};

/// The prefix of a rotation alert's name. `@` and the change's time follow it.
const ROTATION_ALERT: &str = "OPTION_SET@";

/// Rotates the option series of a strategy through their sets (see `set_at`).
///
/// The strategy owns the rotator. It starts it in `on_start` and hands it time events in
/// `on_time_event`, which returns the rotation made, if any.
///
/// A replayed rotator, for a backtest or a dataset run, finds every contract registered up front:
/// the run loads each contract the set holds over its window into the cache before the strategy
/// starts (`backtest::Backtest`), each definition at the `ts_init` the set rule counts it from. It
/// requests nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rotator {
    series: Vec<OptionSeries>,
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
        let mut unique: Vec<OptionSeries> = Vec::new();
        for series in series {
            if !unique.contains(&series) {
                unique.push(series);
            }
        }
        Self { series: unique }
    }

    /// Returns the sets at `now`, each a change from an empty set, and sets the alert of the next
    /// change.
    ///
    /// `now` is where the subscriptions start (`Subscriptions::start`).
    ///
    /// # Errors
    ///
    /// Returns an error if the clock refuses the alert.
    pub fn start<A>(&self, actor: &mut A, now: Timestamp) -> anyhow::Result<Rotation>
    where
        A: DataActor + DataActorNative + Debug + 'static,
    {
        let contracts = self.contracts(actor);
        let rotation = self.rotation(&contracts, None, now);
        self.arm(actor, &contracts, now)?;
        Ok(rotation)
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
        let Some(time) = event
            .name
            .as_str()
            .strip_prefix(ROTATION_ALERT)
            .and_then(|time| time.parse::<Timestamp>().ok())
        else {
            return Ok(None);
        };
        let contracts = self.contracts(actor);
        let rotation = self.rotation(&contracts, Some(time - SignedDuration::from_nanos(1)), time);
        self.arm(actor, &contracts, time)?;
        Ok(Some(rotation))
    }

    /// The contracts of each series in the actor's cache.
    fn contracts<A: DataActor + DataActorNative>(&self, actor: &A) -> Vec<Vec<OptionContract>> {
        let cache = actor.cache();
        self.series
            .iter()
            .map(|series| {
                cache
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

    /// Sets the alert of the first change of any series after `after`, if any.
    fn arm<A>(
        &self,
        actor: &A,
        contracts: &[Vec<OptionContract>],
        after: Timestamp,
    ) -> anyhow::Result<()>
    where
        A: DataActor + DataActorNative + Debug + 'static,
    {
        let next = self
            .series
            .iter()
            .zip(contracts)
            .filter_map(|(series, contracts)| next_change(series, contracts, after))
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

/// What `series` reads of `set`, in its data kind: the members, then the futures they sit on.
fn read(series: &OptionSeries, set: &OptionSet) -> Vec<(NautilusDataType, InstrumentId)> {
    set.members()
        .iter()
        .chain(set.underlyings())
        .map(|&id| (series.data().clone(), id))
        .collect()
}
