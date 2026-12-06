//! Declares a strategy's features as Nautilus indicators.
//!
//! Each feature is declared once, on the list of series it reads (`FeatureSetBuilder::feature`).
//! The series can be any number of bar types, tick series (quotes, trades, depth or deltas of an
//! instrument or futures root) and custom series (`Series`), in any combination.
//!
//! A feature is built from a declared indicator's table in `[indicators]` (`strategy::Declared`,
//! `IndicatorsConfig`), never by hand. Features are named as follows:
//! - If the table feeds the feature alone, the feature is named after its table (`fast`).
//! - Otherwise it is named after its series and its table. The whole list of series comes in the
//!   order declared, separated by `, ` (`QuoteTick of XAUUSD.ICMARKETS, TradeTick of
//!   XAUUSD.ICMARKETS:fast`).
//!
//! The set is one Nautilus indicator (`ActorIndicator`). The strategy and its warmup share it as an
//! `Rc`. Its features sit in a `RefCell`, because the handlers borrow the set immutably.
//!
//! The set is registered with none of Nautilus' indicators of the strategy. Instead the warmup
//! hands it every bar, quote and trade (`Warmup::feeding`, `Warmup::feeding_ticks`). Nautilus hands
//! a registered indicator each live tick as it comes, and each live bar once its request
//! completes. That happens while a live warmup's older windows are still being answered. The warmup
//! orders its responses across series and holds the live updates until it ends.
//!
//! Temporary: `strategy::warmup`'s `hold` and `merge` do this, until Nautilus holds them
//! (helix-trader#16) and orders a warmup's history across data types (helix-trader#46). Then the
//! set is registered for quotes, trades and bars again.
//!
//! Nautilus routes depth and deltas to the actor's handlers alone. It routes custom data to
//! `on_data` and `on_historical_data` alone. So the strategy hands them to the warmup
//! (`model_data_hooks!`), and the warmup hands them to the set (`BookIndicator`,
//! `CustomIndicator`). A feature that reads a custom series supplies its own handler
//! (`Feature::custom_handler`).
//!
//! Bars built from a warmup's quotes, trades or source bars reach only the cache. So the warmup
//! reads them there and hands them to `handle_bar` (`Warmup::on_data_response`).
//!
//! A feature of the latest point of a custom series is a `LastValue`, declared from its table as any
//! other feature: its value is a read (`ReadCustom`) of the latest point its custom handler got.
//!
//! A feature on a futures root (`GC.XCEC`, see `rolls`) reads the contract standing for the root.
//! `register` sets that contract from the clock (`rolls::front`). The contract's data is matched to
//! the feature, including custom data keyed by its id (`CustomSeries::on`). `roll` moves the root's
//! features to the post contract and calls `on_roll`, which defaults to a full `Indicator::reset`
//! so single-root windows never mix two contracts, while multi-root scale-free indicators can reset
//! only the rolling root's anchor and keep other roots and historical returns.
//!
//! A feature on an option series (`option_series`) reads the trades of every contract in the
//! series' set, each once, in delivery order with its other series. The set changes as the
//! rotator says (`option_series::Rotator`): `rotate` moves the series' members and hands the change
//! to the feature's reset hook (`OptionSetHandler`), with the cache, which holds each member's
//! definition. A feature or event filter on an option series without the hook is refused at
//! build. A trade carries the aggressor side its source gives. A feature signing
//! trades with none uses the tick rule (`TickRule`).
//!
//! A set may declare one event filter (`FeatureSetBuilder::event_filter`, an `EventFilter`), on a
//! list of series and from its table, as a feature is declared. It says whether a decision is an
//! event, the only decisions the strategy makes (`event`, read by `decide`). A filter of time alone
//! reads no series. The filter reads its series, warms, rolls and is fingerprinted as a feature
//! does. It is no feature: its name and value are in neither `names` nor `values`. The same
//! indicator can be declared as a feature too, which the model then reads.
//!
//! `ticks`, `bar_types` and `custom` gather the series of all features and the event filter, each
//! once, in the order declared. Three things use them:
//! - The model handle subscribes to them (`strategy::subscriptions`).
//! - A live warmup requests them.
//! - `[data] series` is checked against them (`model::reads`).
//!
//! An update reaches only the features, and the event filter, declared on a series of its kind and
//! source. It reaches each once, however many of its series it matches. An update none reads is a
//! no-op, so the panicking defaults of Nautilus' `Indicator` are never called.
//!
//! The set never returns an error. Nautilus stops handling a bar at an indicator's error, before
//! the strategy's handler, and the warmup stops its hand-over of ticks. So the set logs one
//! feature's error and the update goes on.
//!
//! The names and their order are fixed when the set is built. `values` snapshots them once every
//! feature is initialized, a value for each feature whatever level reads it, which is what a
//! dataset row holds.
//!
//! A feature is read by both model levels, unless its declaration names one alone
//! (`Declared::primary`, `Declared::meta`). A level reads the
//! features of both levels and its own, in the order of the names (`level`, a `LevelFeatures`).
//! Its rows are those features, then its label's rule's extras:
//! - A one-sided primary's side model reads them, then its side's payoff features
//!   (`LevelFeatures::side_names`, `LevelFeatures::side_row`).
//! - A two-sided primary's level and side-call models read them, then the mean of the sides'
//!   payoff features, then the long's less the short's (`LevelFeatures::pair_names`,
//!   `LevelFeatures::pair_row`).
//! - A filtering meta model reads them, then the picked side's payoff features, then the side
//!   picked, the side call's z-score signed by it and the level's z-score
//!   (`LevelFeatures::meta_names`, `LevelFeatures::meta_row`).
//!
//! The set does not know the model's levels. The blueprint refuses a feature of the meta alone in
//! a model with no meta (`only`, `blueprint::ModelBlueprint::new`). The event filter has no level:
//! one declared for a level is refused at build.
//!
//! The set records the `ts_init` of the latest update a feature or the event filter read, for each
//! instrument (`last_update`). A root's is recorded under the root. A decision is fresh only if
//! data of the traded instrument came since the previous decision (`decide`). Custom data is no
//! update of any instrument.
//!
//! The warmup (`FeatureSetBuilder::warmup`) is how much data the features read before a decision.
//! A dataset build replays it before its first day (`dataset`).
//!
//! A feature over the target's bracket (`Feature::over_bracket`, an `OverBracket`) is declared
//! like any other. It is handed the width (`targets::BracketWidth`) that the builder takes once
//! (`FeatureSetBuilder::bracket`). The event filter may be formed over it too
//! (`EventFilter::over_bracket`). The set refuses:
//! - Such a feature or filter with no width given.
//! - A width that no feature or filter reads.
//! - A second width.
//!
//! A feature that reads a width it was never handed panics, and never reads NaN. The model handle
//! has the target's setter run on the one width (`bracket_width`), so its ATR is the target's, with
//! no series of the strategy's. The dataset's fingerprint includes the width beside the set's
//! (`targets::fingerprint`).
//!
//! The fingerprint covers:
//! - The names, in order.
//! - The series each feature reads, which a name from its table alone does not tell.
//! - The one level that reads each feature of a level alone. A feature of both levels adds
//!   nothing, so a set without levels keeps its fingerprint.
//! - The whole data type of each custom series.
//! - The arguments of each table by value (`IndicatorsConfig::canonical_args`), however the TOML
//!   spells them.
//! - Each option series as declared: its data kind, underlying, products and expiries.
//! - The event filter's table and series, if any.
//! - The warmup.
//! - The version of the strategy's feature code (`FeatureSetBuilder::version`), which is bumped by
//!   hand when what the code computes changes.
//!
//! It does not cover an indicator that the strategy builds from `[indicators]` for its own logic.
//! The code shared by every set, which is this module and Nautilus' indicators, is versioned with
//! the dataset (`dataset::VERSION`).

use std::{
    any::Any,
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    fmt::{Debug, Display},
    rc::Rc,
};

use jiff::{SignedDuration, Timestamp};
use nautilus_common::{
    actor::{
        DataActor, DataActorNative,
        indicators::{ActorIndicator, SharedActorIndicator},
    },
    cache::Cache,
    clock::Clock,
};
use nautilus_core::UnixNanos;
use nautilus_indicators::indicator::{Indicator, MovingAverage};
use nautilus_model::{
    data::{
        Bar, BarType, CustomData, DataType, NautilusDataType, OrderBookDeltas, OrderBookDepth,
        QuoteTick, TradeTick,
    },
    identifiers::InstrumentId,
};
use sha2::{Digest, Sha256};

use super::{
    calibration::Expected,
    config::Level,
    deciding::Picked,
    targets::{BracketWidth, PerSide, Side},
};
use crate::{
    option_series::{OptionSeries, Rotation, SetChange},
    rolls::{Transition, front},
    strategy::{
        Declaration, Declared, IndicatorArgs, IndicatorsConfig, Series,
        requirements::{CustomSeries, TickSeries},
        warmup::{BookIndicator, CustomIndicator, RollIndicator, Warmup},
    },
};

mod event_times;
mod last_value;
mod tick_rule;

pub use event_times::EventTimes;
pub use last_value::{LastValue, LastValueArgs, ReadCustom};
pub use tick_rule::TickRule;

/// The names of the last values of a filtering meta model's rows (`picked_values`).
pub const PICKED_FEATURES: [&str; 3] = ["picked_side", "signed_side_call_z", "level_z"];

/// The values of `PICKED_FEATURES` for `picked`, of side `s`, 1 a buy and -1 a sell, and the
/// primary's standardized signals: `s`, the side call's z-score signed by `s` (`s * side_call_z`),
/// and the level's z-score (`level_z`).
///
/// The primary's signals are standardized on each primary's own calibration window rather than
/// multiplied by its shrunk calibration slope `beta`, so a meta trained on an out-of-fold primary
/// and evaluated beside a freshly refit primary sees the same feature scale across retrains.
/// `side_call_z` is positive where the long is favored, so `s * side_call_z` is positive where the
/// side picked is. A one-sided primary has `side_call_z = 0` and carries its conviction in
/// `level_z`.
fn picked_values(picked: Picked) -> [f64; 3] {
    let side = match picked.side {
        Side::Long => 1.0,
        Side::Short => -1.0,
    };
    let Expected {
        level_z,
        side_call_z,
        ..
    } = picked.expected;
    [side, side * side_call_z, level_z]
}

/// The features one model level reads (`FeatureSet::level`): those of both levels and its own, in
/// the order of the set's.
///
/// It turns a decision's features, a value for each of the set's, into its level's rows. Each row
/// holds the level's features, then its label's rule's extras.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LevelFeatures {
    /// The place of each of its features among the set's.
    positions: Vec<usize>,
    names: Vec<String>,
}

impl LevelFeatures {
    /// The names of its features, in the order of their values.
    #[must_use]
    pub fn names(&self) -> &[String] {
        &self.names
    }

    /// The values of its features, of `features`, a value for each of the set's.
    #[must_use]
    pub fn row(&self, features: &[f64]) -> Vec<f64> {
        self.positions.iter().map(|&i| features[i]).collect()
    }

    /// The names of a side model's features: its own, then the target's `payoff` names.
    #[must_use]
    pub fn side_names(&self, payoff: &[String]) -> Vec<String> {
        self.names.iter().chain(payoff).cloned().collect()
    }

    /// A side model's row: its features of the decision's `features`, then the side's `payoff`
    /// features.
    #[must_use]
    pub fn side_row(&self, features: &[f64], payoff: &[f64]) -> Vec<f64> {
        self.row(features)
            .into_iter()
            .chain(payoff.iter().copied())
            .collect()
    }

    /// The names of a pair model's features: its own, then `mean_<p>` for each of the target's
    /// `payoff` names `p`, then `diff_<p>` for each.
    #[must_use]
    pub fn pair_names(&self, payoff: &[String]) -> Vec<String> {
        let prefixed = |prefix: &'static str| payoff.iter().map(move |p| format!("{prefix}_{p}"));
        self.names
            .iter()
            .cloned()
            .chain(prefixed("mean"))
            .chain(prefixed("diff"))
            .collect()
    }

    /// A pair model's row: its features of the decision's `features`, then the mean of the sides'
    /// `payoffs`, `(long + short) / 2`, column by column, then the long's less the short's.
    ///
    /// # Panics
    ///
    /// Panics if the sides' payoffs differ in width.
    #[must_use]
    pub fn pair_row(&self, features: &[f64], payoffs: PerSide<&[f64]>) -> Vec<f64> {
        let PerSide { long, short } = payoffs;
        assert_eq!(
            long.len(),
            short.len(),
            "a payoff of each side's width, the long's {long:?} and the short's {short:?}"
        );
        let columns = || long.iter().zip(short);
        self.row(features)
            .into_iter()
            .chain(columns().map(|(long, short)| 0.5 * (long + short)))
            .chain(columns().map(|(long, short)| long - short))
            .collect()
    }

    /// The names of a filtering meta model's features: its own, then the target's `payoff` names,
    /// then `PICKED_FEATURES`.
    #[must_use]
    pub fn meta_names(&self, payoff: &[String]) -> Vec<String> {
        self.side_names(payoff)
            .into_iter()
            .chain(PICKED_FEATURES.map(String::from))
            .collect()
    }

    /// A filtering meta model's row: its features of the decision's `features`, then the `picked`
    /// side's features of each side's `payoffs`, then `PICKED_FEATURES` of `picked`.
    ///
    /// It is the one row of a meta, whether it decides, learns from the out-of-fold pair's picks
    /// or is scored.
    #[must_use]
    pub fn meta_row(&self, features: &[f64], payoffs: PerSide<&[f64]>, picked: Picked) -> Vec<f64> {
        self.side_row(features, payoffs.of(picked.side))
            .into_iter()
            .chain(picked_values(picked))
            .collect()
    }
}

/// A Nautilus indicator exposing its current value.
pub trait Feature: Indicator {
    /// The current value, read once initialized.
    fn value(&self) -> f64;

    /// Returns the handler for custom data, or `None` if the feature has none. A feature on a
    /// custom series with no handler is refused at build.
    fn custom_handler(&mut self) -> Option<&mut dyn CustomHandler> {
        None
    }

    /// Returns how it reads the target's bracket, or `None` unless it is formed over it.
    fn over_bracket(&mut self) -> Option<&mut dyn OverBracket> {
        None
    }

    /// Returns its reset hook for the set of an option series, or `None` if it has none. A
    /// feature on an option series with no hook is refused at build.
    fn option_set_handler(&mut self) -> Option<&mut dyn OptionSetHandler> {
        None
    }

    /// Handles the roll of `root` from `roll.pre` to `roll.post`, after the feature's active
    /// contract moves to `roll.post`.
    ///
    /// Fires only for futures-root tick and root custom series (not continuous bars, dated
    /// contracts, or option series), once per feature per transition. Defaults to a full
    /// `Indicator::reset`.
    fn on_roll(&mut self, _root: InstrumentId, _roll: &Transition) {
        self.reset();
    }
}

/// A Nautilus indicator that says whether a decision is an event, the only decisions the strategy
/// makes (`FeatureSetBuilder::event_filter`).
///
/// Its answer is a function of the data it read and the grid alone:
/// - An edge event (a cross, a sweep, a burst) records the `ts_init` of each of its events in an
///   `EventTimes`, and answers whether one lies after `previous` and not after `now`. Live, the
///   filter may have read data past `now`, by at most the callback's delay, before the decision's
///   callback ran: the events there are the next decision's, and they replace none before them.
///   Live and a backtest mark the same edge events, except one whose data, stamped by `now`, was
///   still queued behind the decision's timer: the filter reads it after the callback, and the
///   next window excludes it.
/// - A session answers from `now`.
/// - A regime answers from its own state.
pub trait EventFilter: Indicator {
    /// Returns whether the decision at `now` is an event, `previous` being the grid point before
    /// it. It is asked once initialized, over windows in grid order, so `previous` never moves
    /// back, and may drop what no window still to come can hold.
    fn is_event(&mut self, previous: UnixNanos, now: UnixNanos) -> bool;

    /// Returns the handler for custom data, or `None` if the filter has none. A filter on a custom
    /// series with no handler is refused at build.
    fn custom_handler(&mut self) -> Option<&mut dyn CustomHandler> {
        None
    }

    /// Returns how it reads the target's bracket, or `None` unless it is formed over it.
    fn over_bracket(&mut self) -> Option<&mut dyn OverBracket> {
        None
    }

    /// Returns its reset hook for the set of an option series, or `None` if it has none. A filter
    /// on an option series with no hook is refused at build.
    fn option_set_handler(&mut self) -> Option<&mut dyn OptionSetHandler> {
        None
    }

    /// Handles the roll of `root` from `roll.pre` to `roll.post`, after the filter's active
    /// contract moves to `roll.post`.
    ///
    /// Fires only for futures-root tick and root custom series (not continuous bars, dated
    /// contracts, or option series), once per filter per transition. Defaults to a full
    /// `Indicator::reset`.
    fn on_roll(&mut self, _root: InstrumentId, _roll: &Transition) {
        self.reset();
    }
}

/// Why a decision is no event (`FeatureSet::event`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoEvent {
    /// The event filter is not initialized.
    Cold,
    /// The event filter marks no event.
    Unmarked,
}

impl Display for NoEvent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Cold => write!(f, "the event filter is not initialized"),
            Self::Unmarked => write!(f, "the event filter marks no event"),
        }
    }
}

/// How a feature or an event filter reads custom data (`Feature::custom_handler`,
/// `EventFilter::custom_handler`).
pub trait CustomHandler {
    /// Reads `data`, a point of one of the feature's custom series, in the order it comes.
    ///
    /// # Errors
    ///
    /// Returns an error if the feature cannot read the point, such as a point of a type it does not
    /// know. The set logs the error.
    fn handle_custom(&mut self, data: &CustomData) -> anyhow::Result<()>;
}

/// The reset hook of a feature or an event filter on an option series
/// (`Feature::option_set_handler`, `EventFilter::option_set_handler`).
pub trait OptionSetHandler {
    /// Takes `change`, the set of one of its option series as it is from now on, and the contracts
    /// that joined and left it. The first comes as the strategy starts, every contract joining.
    ///
    /// `cache` holds the definition of each member, an `OptionContract`. From then on, the feature
    /// gets the trades of the members alone. `cache` and `clock` are the strategy's, the two
    /// Nautilus' `GreeksCalculator` is built on (`GreeksCalculator::new`).
    fn on_set_change(
        &mut self,
        change: &SetChange,
        cache: &Rc<RefCell<Cache>>,
        clock: &Rc<RefCell<dyn Clock>>,
    );
}

impl<T: MovingAverage> Feature for T {
    fn value(&self) -> f64 {
        MovingAverage::value(self)
    }
}

/// How a feature formed over the target's bracket reads it (`Feature::over_bracket`).
///
/// Its value at a decision is over the bracket's width there. Reading a width it was never handed
/// panics, which only a feature outside a set can do.
pub trait OverBracket {
    /// Reads its values over `width` from now on.
    fn over(&mut self, width: Rc<BracketWidth>);
}

enum Slot {
    Feature(Vec<Source>, Box<dyn Feature>),
    EventFilter(Vec<Source>, Box<dyn EventFilter>),
}

/// How an update matches a source.
///
/// - Bars match by their standard bar type (`BarType::standard`).
/// - Ticks of one kind match by the contract read.
/// - A custom series matches by its data type as read (`read_type`).
/// - An option series matches its data kind of a member of its set, empty until `rotate`.
enum Source {
    Bars(BarType),
    Ticks(NautilusDataType, Reading),
    Custom(CustomSeries, Option<Reading>),
    Options(OptionSeries, BTreeSet<InstrumentId>),
}

/// The instrument or root read, and the contract standing for it, or the instrument itself if none.
#[derive(Debug, Clone, Copy)]
struct Reading {
    instrument_id: InstrumentId,
    contract: InstrumentId,
}

/// A strategy's features, built once with `FeatureSet::builder`.
pub struct FeatureSet {
    names: Vec<String>,
    /// The one level that reads each feature, in the order of the names, or `None` if both do.
    levels: Vec<Option<Level>>,
    slots: RefCell<Vec<Slot>>,
    /// What each slot is in a log: `feature <name>`, or the event filter and its table.
    labels: Vec<String>,
    width: Option<Rc<BracketWidth>>,
    updates: RefCell<BTreeMap<InstrumentId, UnixNanos>>,
    /// The strategy's cache and clock, set by `register`.
    cache: RefCell<Option<Rc<RefCell<Cache>>>>,
    clock: RefCell<Option<Rc<RefCell<dyn Clock>>>>,
    warmup: SignedDuration,
    fingerprint: Fingerprint,
}

/// Declares the features of a `FeatureSet`, in the order of their values.
///
/// An indicator is never handed in built:
///
/// ```
/// # use helix_trader::{model::features::FeatureSet, strategy::{Declared, EmaArgs, IndicatorsConfig, Series}};
/// # use nautilus_model::identifiers::InstrumentId;
/// const MID: Declared<EmaArgs> = Declared::new("mid");
/// let indicators: IndicatorsConfig =
///     toml::from_str(r#"mid = { period = 1, price_type = "MID" }"#).unwrap();
///
/// let features = FeatureSet::builder()
///     .feature(&[Series::quotes(InstrumentId::from("AUD/USD.SIM"))], MID, &indicators)
///     .build()
///     .unwrap();
///
/// assert_eq!(features.names(), ["mid"]);
/// ```
///
/// ```compile_fail
/// # use helix_trader::{model::features::FeatureSet, strategy::Series};
/// # use nautilus_indicators::average::ema::ExponentialMovingAverage;
/// # use nautilus_model::identifiers::InstrumentId;
/// let features = FeatureSet::builder()
///     .feature(
///         &[Series::quotes(InstrumentId::from("AUD/USD.SIM"))],
///         "mid",
///         ExponentialMovingAverage::new(1, None),
///     )
///     .build();
/// ```
pub struct FeatureSetBuilder {
    names: Vec<Name>,
    slots: Vec<Slot>,
    width: Option<Rc<BracketWidth>>,
    arguments: BTreeMap<&'static str, String>,
    refused: Vec<String>,
    version: u32,
    warmup: SignedDuration,
}

enum Name {
    /// A feature from its table, with the one level that reads it, or `None` if both do.
    Table(&'static str, Option<Level>),
    /// The event filter, by its table. It names no feature.
    EventFilter(&'static str),
}

/// A SHA-256 hash of what makes rows, models and decisions comparable.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct Fingerprint([u8; 32]);

impl FeatureSet {
    /// Returns a builder with no feature declared.
    #[must_use]
    pub fn builder() -> FeatureSetBuilder {
        FeatureSetBuilder {
            names: vec![],
            slots: vec![],
            width: None,
            arguments: BTreeMap::new(),
            refused: vec![],
            version: 0,
            warmup: SignedDuration::ZERO,
        }
    }

    /// The names of the features, in the order of their values.
    #[must_use]
    pub fn names(&self) -> &[String] {
        &self.names
    }

    /// The features `level` reads: those of both levels and its own, in the order of the names.
    #[must_use]
    pub fn level(&self, level: Level) -> LevelFeatures {
        let (positions, names) = self
            .names
            .iter()
            .zip(&self.levels)
            .enumerate()
            .filter(|(_, (_, only))| only.is_none_or(|only| only == level))
            .map(|(i, (name, _))| (i, name.clone()))
            .unzip();
        LevelFeatures { positions, names }
    }

    /// The names of the features `level` alone reads, in their order.
    #[must_use]
    pub fn only(&self, level: Level) -> Vec<&str> {
        self.names
            .iter()
            .zip(&self.levels)
            .filter(|(_, only)| **only == Some(level))
            .map(|(name, _)| name.as_str())
            .collect()
    }

    /// The value of each feature, in the order of the names, if every feature is initialized.
    #[must_use]
    pub fn values(&self) -> Option<Vec<f64>> {
        self.slots
            .borrow()
            .iter()
            .filter(|slot| !matches!(slot, Slot::EventFilter(..)))
            .map(Slot::value)
            .collect()
    }

    /// Returns whether the decision at `now` is an event, `previous` being the grid point before
    /// it.
    ///
    /// Without an event filter every decision is one.
    ///
    /// # Errors
    ///
    /// Returns an error if the decision is no event, saying why: the event filter is cold, or marks
    /// no event.
    pub fn event(&self, previous: UnixNanos, now: UnixNanos) -> Result<(), NoEvent> {
        let mut slots = self.slots.borrow_mut();
        let Some(filter) = slots.iter_mut().find_map(|slot| match slot {
            Slot::EventFilter(_, filter) => Some(filter),
            Slot::Feature(..) => None,
        }) else {
            return Ok(());
        };

        if !filter.initialized() {
            Err(NoEvent::Cold)
        } else if filter.is_event(previous, now) {
            Ok(())
        } else {
            Err(NoEvent::Unmarked)
        }
    }

    #[must_use]
    pub fn initialized(&self) -> bool {
        self.values().is_some()
    }

    /// The fingerprint of the set (see the module).
    #[must_use]
    pub fn fingerprint(&self) -> Fingerprint {
        self.fingerprint
    }

    /// How much data the features read before a decision.
    #[must_use]
    pub const fn warmup(&self) -> SignedDuration {
        self.warmup
    }

    /// The tick series the features and the event filter read, each once, in the order declared.
    /// Bars and custom series are not among them.
    #[must_use]
    pub fn ticks(&self) -> Vec<TickSeries> {
        let mut ticks: Vec<TickSeries> = Vec::new();

        for slot in self.slots.borrow().iter() {
            for tick in slot.sources().iter().filter_map(Source::tick_series) {
                if !ticks.contains(&tick) {
                    ticks.push(tick);
                }
            }
        }
        ticks
    }

    /// The bar types the features and the event filter read, each once, in the order declared.
    #[must_use]
    pub fn bar_types(&self) -> Vec<BarType> {
        let mut bar_types: Vec<BarType> = Vec::new();

        for slot in self.slots.borrow().iter() {
            for source in slot.sources() {
                if let Source::Bars(bar_type) = source
                    && !bar_types.contains(bar_type)
                {
                    bar_types.push(*bar_type);
                }
            }
        }
        bar_types
    }

    /// The custom series the features and the event filter read, each once, in the order declared.
    /// The set hands their points to the custom handlers of their readers.
    #[must_use]
    pub fn custom(&self) -> Vec<CustomSeries> {
        let mut custom: Vec<CustomSeries> = Vec::new();

        for slot in self.slots.borrow().iter() {
            for source in slot.sources() {
                if let Source::Custom(series, _) = source
                    && !custom.contains(series)
                {
                    custom.push(series.clone());
                }
            }
        }
        custom
    }

    /// The option series the features and the event filter read, each once, in the order declared.
    #[must_use]
    pub fn options(&self) -> Vec<OptionSeries> {
        let mut options: Vec<OptionSeries> = Vec::new();

        for slot in self.slots.borrow().iter() {
            for source in slot.sources() {
                if let Source::Options(series, _) = source
                    && !options.contains(series)
                {
                    options.push(series.clone());
                }
            }
        }
        options
    }

    /// The `ts_init` of the latest update of `instrument_id` that a feature read, if any.
    #[must_use]
    pub fn last_update(&self, instrument_id: InstrumentId) -> Option<UnixNanos> {
        self.updates.borrow().get(&instrument_id).copied()
    }

    fn updated(&self, instrument_id: InstrumentId, ts_init: UnixNanos) {
        let mut updates = self.updates.borrow_mut();
        let latest = updates.entry(instrument_id).or_insert(ts_init);
        *latest = (*latest).max(ts_init);
    }

    /// Returns whether any of `sources` reads the tick.
    ///
    /// It records the update under the instrument of each source that does, under the root for a
    /// root, or under the contract for a member of an option series' set.
    fn reads_ticks(
        &self,
        sources: &[Source],
        data: &NautilusDataType,
        contract: InstrumentId,
        ts_init: UnixNanos,
    ) -> bool {
        let mut read = false;

        for source in sources {
            match source {
                Source::Ticks(of, reading) if of == data && reading.contract == contract => {
                    self.updated(reading.instrument_id, ts_init);
                    read = true;
                }
                Source::Options(series, members)
                    if series.data() == data && members.contains(&contract) =>
                {
                    self.updated(contract, ts_init);
                    read = true;
                }
                Source::Bars(_) | Source::Ticks(..) | Source::Custom(..) | Source::Options(..) => {}
            }
        }
        read
    }

    fn reads_bar(&self, sources: &[Source], bar: &Bar) -> bool {
        let read = sources.iter().any(|source| match source {
            Source::Bars(bar_type) => bar_type.standard() == bar.bar_type.standard(),
            Source::Ticks(..) | Source::Custom(..) | Source::Options(..) => false,
        });

        if read {
            self.updated(bar.bar_type.instrument_id(), bar.ts_init);
        }
        read
    }

    pub(super) fn warmed(self: &Rc<Self>, warmup: Warmup) -> Warmup {
        let ticks = self.ticks();
        warmup
            .feeding(&self.bar_types(), Rc::clone(self) as SharedActorIndicator)
            .feeding_ticks(&ticks, Rc::clone(self) as SharedActorIndicator)
            .feeding_books(&ticks, Rc::clone(self) as Rc<dyn BookIndicator>)
            .feeding_custom(&self.custom(), Rc::clone(self) as Rc<dyn CustomIndicator>)
            .feeding_rolls(Rc::clone(self) as Rc<dyn RollIndicator>)
    }

    /// Registers the set on `actor`, from its `on_start`.
    ///
    /// A set registered again on a restart gets each update once, because the actor's indicators
    /// are not registered with. Temporary until Nautilus holds and orders them: helix-trader#16 and
    /// helix-trader#46.
    pub fn register<A: DataActor + DataActorNative>(self: &Rc<Self>, actor: &mut A) {
        let now = actor.clock().utc_now();
        self.register_at(actor, now);
    }

    /// Registers the set on `actor`, setting each futures root's active contract as of `at`.
    ///
    /// Live warmups pass `now - warmup` so historical contract slices are read in order as the
    /// warmup delivers transitions up to `now`.
    pub fn register_at<A: DataActor + DataActorNative>(
        self: &Rc<Self>,
        actor: &mut A,
        at: Timestamp,
    ) {
        *self.cache.borrow_mut() = Some(actor.cache_rc());
        *self.clock.borrow_mut() = Some(actor.clock_rc());

        for slot in self.slots.borrow_mut().iter_mut() {
            for reading in slot.readings_mut() {
                reading.contract = front(reading.instrument_id, at);
            }
        }
    }

    pub(super) fn bracket_width(&self) -> Option<&BracketWidth> {
        self.width.as_deref()
    }

    /// Moves the features that read the root `roll` rolls to the post contract.
    ///
    /// Only features on its pre contract that are not the contract itself move. The roller calls it
    /// on a transition (`rolls::Roller::on_time_event`).
    pub fn roll(&self, roll: &Transition) {
        for slot in self.slots.borrow_mut().iter_mut() {
            slot.roll(roll);
        }
    }

    /// Moves the features and the event filter on each option series `rotation` changes to its
    /// new set, and hands them the change (`OptionSetHandler::on_set_change`).
    ///
    /// The rotator returns `rotation` (`option_series::Rotator`), at the strategy's start and at
    /// the last nanosecond before each change.
    ///
    /// # Panics
    ///
    /// Panics if the set is not registered (`register`).
    pub fn rotate(&self, rotation: &Rotation) {
        let (cache, clock) = (self.cache.borrow(), self.clock.borrow());
        let (Some(cache), Some(clock)) = (cache.as_ref(), clock.as_ref()) else {
            panic!("the set is registered before its option series rotate");
        };

        for change in &rotation.changes {
            for slot in self.slots.borrow_mut().iter_mut() {
                if slot.rotate(change) {
                    slot.option_set_handler()
                        .expect("a reader of an option series has its hook, checked at build")
                        .on_set_change(change, cache, clock);
                }
            }
        }
    }
}

/// The warmup's side of the set for books (`Warmup::feeding_books`).
impl BookIndicator for FeatureSet {
    fn handle_depth(&self, depth: &OrderBookDepth) {
        for slot in self.slots.borrow_mut().iter_mut() {
            let (sources, indicator) = slot.indicator_mut();

            if self.reads_ticks(
                sources,
                &NautilusDataType::OrderBookDepth,
                depth.instrument_id,
                depth.ts_init,
            ) {
                indicator.handle_depth(depth);
            }
        }
    }

    fn handle_deltas(&self, deltas: &OrderBookDeltas) {
        for slot in self.slots.borrow_mut().iter_mut() {
            let (sources, indicator) = slot.indicator_mut();

            if self.reads_ticks(
                sources,
                &NautilusDataType::OrderBookDelta,
                deltas.instrument_id,
                deltas.ts_init,
            ) {
                indicator.handle_deltas(deltas);
            }
        }
    }
}

/// The warmup's side of the set for custom data (`Warmup::feeding_custom`).
impl CustomIndicator for FeatureSet {
    fn handle_custom(&self, data: &CustomData) {
        let mut slots = self.slots.borrow_mut();
        for (slot, label) in slots.iter_mut().zip(&self.labels) {
            if slot
                .sources()
                .iter()
                .any(|source| source.reads_custom(data))
                && let Err(e) = slot
                    .custom_handler()
                    .expect("a reader of a custom series has a custom handler, checked at build")
                    .handle_custom(data)
            {
                log::error!("{label} on the custom data {}: {e}", data.data_type);
            }
        }
    }
}

/// The warmup's side of the set for futures rolls (`Warmup::feeding_rolls`).
impl RollIndicator for FeatureSet {
    fn handle_roll(&self, roll: &Transition) {
        self.roll(roll);
    }
}

impl Slot {
    /// # Panics
    ///
    /// Panics if the slot is the event filter, which has no value.
    fn value(&self) -> Option<f64> {
        match self {
            Self::Feature(_, feature) => feature.initialized().then(|| feature.value()),
            Self::EventFilter(..) => unreachable!("the event filter has no value"),
        }
    }

    fn sources(&self) -> &[Source] {
        match self {
            Self::Feature(sources, _) | Self::EventFilter(sources, _) => sources,
        }
    }

    fn sources_mut(&mut self) -> &mut [Source] {
        match self {
            Self::Feature(sources, _) | Self::EventFilter(sources, _) => sources,
        }
    }

    /// The series and indicator of a feature or the event filter.
    fn indicator_mut(&mut self) -> (&[Source], &mut dyn Indicator) {
        match self {
            Self::Feature(sources, feature) => (sources, feature.as_mut()),
            Self::EventFilter(sources, filter) => (sources, filter.as_mut()),
        }
    }

    fn custom_handler(&mut self) -> Option<&mut dyn CustomHandler> {
        match self {
            Self::Feature(_, feature) => feature.custom_handler(),
            Self::EventFilter(_, filter) => filter.custom_handler(),
        }
    }

    fn over_bracket(&mut self) -> Option<&mut dyn OverBracket> {
        match self {
            Self::Feature(_, feature) => feature.over_bracket(),
            Self::EventFilter(_, filter) => filter.over_bracket(),
        }
    }

    fn option_set_handler(&mut self) -> Option<&mut dyn OptionSetHandler> {
        match self {
            Self::Feature(_, feature) => feature.option_set_handler(),
            Self::EventFilter(_, filter) => filter.option_set_handler(),
        }
    }

    /// Moves the slot's reading of `change`'s series to its new set, returning whether it reads
    /// the series.
    fn rotate(&mut self, change: &SetChange) -> bool {
        let mut read = false;

        for source in self.sources_mut() {
            if let Source::Options(series, members) = source
                && *series == change.series
            {
                members.clone_from(change.set.members());
                read = true;
            }
        }
        read
    }

    fn readings_mut(&mut self) -> Vec<&mut Reading> {
        self.sources_mut()
            .iter_mut()
            .filter_map(|source| match source {
                Source::Ticks(_, reading) => Some(reading),
                Source::Custom(_, reading) => reading.as_mut(),
                Source::Bars(_) | Source::Options(..) => None,
            })
            .collect()
    }

    fn roll(&mut self, roll: &Transition) {
        let mut rolled_root = None;

        for reading in self.readings_mut() {
            if reading.contract == roll.pre && reading.instrument_id != roll.pre {
                reading.contract = roll.post;
                rolled_root = Some(reading.instrument_id);
            }
        }

        if let Some(root) = rolled_root {
            match self {
                Self::Feature(_, feature) => feature.on_roll(root, roll),
                Self::EventFilter(_, filter) => filter.on_roll(root, roll),
            }
        }
    }

    /// The series as they appear in a feature's name and the fingerprint.
    fn series(&self) -> String {
        self.sources()
            .iter()
            .map(Source::series)
            .collect::<Vec<_>>()
            .join(", ")
    }
}

impl Source {
    fn of(series: &Series) -> Self {
        match series {
            Series::Bars(bar_type) => Self::Bars(*bar_type),
            Series::Ticks(ticks) => {
                Self::Ticks(ticks.data.clone(), Reading::of(ticks.instrument_id))
            }
            Series::Custom(custom) => Self::Custom(custom.clone(), custom.root().map(Reading::of)),
            Series::Options(options) => Self::Options(options.clone(), BTreeSet::new()),
        }
    }

    fn tick_series(&self) -> Option<TickSeries> {
        match self {
            Self::Ticks(data, reading) => Some(TickSeries {
                data: data.clone(),
                instrument_id: reading.instrument_id,
            }),
            Self::Bars(_) | Self::Custom(..) | Self::Options(..) => None,
        }
    }

    fn reads_custom(&self, data: &CustomData) -> bool {
        match self {
            Self::Custom(series, reading) => read_type(series, reading.as_ref()) == data.data_type,
            Self::Bars(_) | Self::Ticks(..) | Self::Options(..) => false,
        }
    }

    fn series(&self) -> String {
        match self {
            Self::Bars(bar_type) => bar_type.to_string(),
            Self::Ticks(..) => self
                .tick_series()
                .expect("a tick source has a tick series")
                .to_string(),
            Self::Custom(series, _) => series.to_string(),
            Self::Options(series, _) => series.to_string(),
        }
    }
}

fn read_type(series: &CustomSeries, reading: Option<&Reading>) -> DataType {
    reading.map_or_else(
        || series.data_type().clone(),
        |reading| series.on(reading.contract).data_type().clone(),
    )
}

impl Reading {
    const fn of(instrument_id: InstrumentId) -> Self {
        Self {
            instrument_id,
            contract: instrument_id,
        }
    }
}

impl Debug for FeatureSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(FeatureSet))
            .field("names", &self.names)
            .field("fingerprint", &self.fingerprint)
            .finish_non_exhaustive()
    }
}

/// The warmup's side of the set, for bars (`Warmup::feeding`), quotes and trades
/// (`Warmup::feeding_ticks`).
impl ActorIndicator for FeatureSet {
    fn key(&self) -> usize {
        std::ptr::from_ref(self).addr()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn initialized(&self) -> anyhow::Result<bool> {
        Ok(Self::initialized(self))
    }

    fn handle_quote(&self, quote: &QuoteTick) -> anyhow::Result<()> {
        let mut slots = self.slots.borrow_mut();
        for (slot, label) in slots.iter_mut().zip(&self.labels) {
            let (sources, indicator) = slot.indicator_mut();

            if self.reads_ticks(
                sources,
                &NautilusDataType::QuoteTick,
                quote.instrument_id,
                quote.ts_init,
            ) && let Err(e) = indicator.handle_quote(quote)
            {
                log::error!("{label} on the quote {quote}: {e}");
            }
        }
        Ok(())
    }

    fn handle_trade(&self, trade: &TradeTick) -> anyhow::Result<()> {
        for slot in self.slots.borrow_mut().iter_mut() {
            let (sources, indicator) = slot.indicator_mut();

            if self.reads_ticks(
                sources,
                &NautilusDataType::TradeTick,
                trade.instrument_id,
                trade.ts_init,
            ) {
                indicator.handle_trade(trade);
            }
        }
        Ok(())
    }

    fn handle_bar(&self, bar: &Bar) -> anyhow::Result<()> {
        for slot in self.slots.borrow_mut().iter_mut() {
            let (sources, indicator) = slot.indicator_mut();

            if self.reads_bar(sources, bar) {
                indicator.handle_bar(bar);
            }
        }
        Ok(())
    }
}

impl FeatureSetBuilder {
    /// Declares the feature of `declared`, built from its table in `indicators`, on `series`, for
    /// the level `declared` names, or both.
    ///
    /// `build` refuses an empty list of series, a custom series if the feature has no custom
    /// handler, and an option series if it has no reset hook. The load refuses a missing, unparsable or refused table for an indicator the
    /// strategy declares (`Part::INDICATORS`).
    ///
    /// # Panics
    ///
    /// Panics if:
    /// - Its table is missing.
    /// - Its table does not parse or is refused.
    #[must_use]
    pub fn feature<A>(
        mut self,
        series: &[Series],
        declared: Declared<A>,
        indicators: &IndicatorsConfig,
    ) -> Self
    where
        A: IndicatorArgs,
        A::Indicator: Feature + 'static,
    {
        let feature = Box::new(self.built(declared, indicators));
        self.indicator(declared.name(), declared.level(), series, feature)
    }

    /// Declares the event filter of `declared`, built from its table in `indicators`, on `series`.
    ///
    /// A filter of time alone reads no series. `build` refuses a second event filter, one declared
    /// for a level alone (`Declared::primary`, `Declared::meta`), a custom series if the filter has
    /// no custom handler, and an option series if it has no reset hook.
    /// The load refuses its table as a feature's
    /// (`feature`).
    ///
    /// # Panics
    ///
    /// Panics if:
    /// - Its table is missing.
    /// - Its table does not parse or is refused.
    #[must_use]
    pub fn event_filter<A>(
        mut self,
        series: &[Series],
        declared: Declared<A>,
        indicators: &IndicatorsConfig,
    ) -> Self
    where
        A: IndicatorArgs,
        A::Indicator: EventFilter + 'static,
    {
        let table = declared.name();
        let declared_first = self.names.iter().find_map(|name| match name {
            Name::EventFilter(first) => Some(*first),
            Name::Table(..) => None,
        });

        if let Some(first) = declared_first {
            self.refused.push(format!(
                "the set declares the event filter of [indicators.{table}] beside that of \
                 [indicators.{first}]: a strategy decides on one event filter"
            ));
        }

        if let Some(level) = declared.level() {
            self.refused.push(format!(
                "the event filter of [indicators.{table}] is declared for the {} level alone: the \
                 event filter decides when the strategy decides, and has no level",
                level.name()
            ));
        }
        let mut filter: Box<dyn EventFilter> = Box::new(self.built(declared, indicators));
        if filter.custom_handler().is_none() {
            self.refuse_unread_custom(
                &format!("the event filter of [indicators.{table}]"),
                series,
                "EventFilter::custom_handler",
            );
        }

        if filter.option_set_handler().is_none() {
            self.refuse_unhooked_options(
                &format!("the event filter of [indicators.{table}]"),
                series,
                "EventFilter::option_set_handler",
            );
        }
        let sources = series.iter().map(Source::of).collect();
        self.declare(Name::EventFilter(table), Slot::EventFilter(sources, filter))
    }

    /// Takes the bracket `width` (`FeatureSet::bracket_width`).
    ///
    /// The features over the bracket read it, and the target's setter runs on it. `build` refuses:
    /// - A second width.
    /// - A width no feature reads.
    /// - A feature over the bracket with no width.
    #[must_use]
    pub fn bracket(mut self, width: &Rc<BracketWidth>) -> Self {
        if self.width.is_some() {
            self.refused.push(
                "the set is given the width of the target's bracket twice: the target's setter \
                 runs on one"
                    .to_string(),
            );
        }
        self.width = Some(Rc::clone(width));
        self
    }

    /// Sets the version of the strategy's feature code, in the fingerprint.
    ///
    /// It is bumped by hand when what the features compute changes, which rebuilds the strategy's
    /// dataset and models. It is 0 unless given.
    #[must_use]
    pub const fn version(mut self, version: u32) -> Self {
        self.version = version;
        self
    }

    /// Declares how much data the features read before a decision.
    ///
    /// A dataset build replays this much before its first day. It is zero unless given.
    #[must_use]
    pub const fn warmup(mut self, warmup: SignedDuration) -> Self {
        self.warmup = warmup;
        self
    }

    /// Returns the feature set, shared.
    ///
    /// Features are named as the module says. The fingerprint hashes these parts, each told apart
    /// (`Fingerprint::with`):
    /// - The names in order.
    /// - `series <series>` of each feature.
    /// - `level <name> <level>` of each feature of a level alone.
    /// - `event filter indicators.<table> series <series>`, with an event filter.
    /// - `indicators.<table> <arguments>` of each table by name
    ///   (`IndicatorsConfig::canonical_args`), the event filter's among them.
    /// - `version <n>`.
    /// - `warmup <ns> ns`.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - No feature is declared.
    /// - A feature is declared on no series, on a custom series it has no custom handler for, or on
    ///   an option series it has no reset hook for (see `feature`).
    /// - A second event filter is declared, one for a level alone, or one on a custom series it has
    ///   no custom handler for or an option series it has no reset hook for (see `event_filter`).
    /// - Two features share a name.
    /// - A feature or the event filter over the target's bracket is given no width.
    /// - A width is given twice or read by no feature or event filter (see `bracket`).
    /// - The warmup is negative.
    pub fn build(self) -> anyhow::Result<Rc<FeatureSet>> {
        anyhow::ensure!(
            self.names
                .iter()
                .any(|name| !matches!(name, Name::EventFilter(_))),
            "a feature set needs a feature"
        );

        if let Some(refused) = self.refused.first() {
            anyhow::bail!("{refused}");
        }
        let (mut names, mut levels, mut labels, mut filtering) = (vec![], vec![], vec![], None);
        for (name, slot) in self.names.iter().zip(&self.slots) {
            let (feature, level) = match name {
                Name::Table(table, level) if self.feeds_several(table) => {
                    (format!("{}:{table}", slot.series()), *level)
                }
                Name::Table(table, level) => ((*table).to_string(), *level),
                Name::EventFilter(table) => {
                    labels.push(format!("event filter of [indicators.{table}]"));
                    filtering = Some(format!(
                        "event filter indicators.{table} series {}",
                        slot.series()
                    ));
                    continue;
                }
            };
            labels.push(format!("feature {feature}"));
            names.push(feature);
            levels.push(level);
        }
        let mut seen = BTreeSet::new();
        if let Some(name) = names.iter().find(|name| !seen.insert(*name)) {
            anyhow::bail!("two features are named {name}");
        }
        let mut slots = self.slots;
        let mut over = slots
            .iter_mut()
            .zip(&labels)
            .filter_map(|(slot, label)| slot.over_bracket().map(|over| (over, label)))
            .peekable();

        match &self.width {
            Some(width) => {
                anyhow::ensure!(
                    over.peek().is_some(),
                    "the set is given a width of the target's bracket, and no feature or event \
                     filter is formed over the bracket (`Feature::over_bracket`, \
                     `EventFilter::over_bracket`)"
                );

                for (reader, _) in over {
                    reader.over(Rc::clone(width));
                }
            }
            None => {
                if let Some((_, label)) = over.next() {
                    anyhow::bail!(
                        "the {label} is formed over the target's bracket, and the set is given no \
                         width of it (`FeatureSetBuilder::bracket`)"
                    );
                }
            }
        }
        anyhow::ensure!(
            !self.warmup.is_negative(),
            "the features' warmup {:#} is negative",
            self.warmup
        );
        let series = slots
            .iter()
            .filter(|slot| !matches!(slot, Slot::EventFilter(..)))
            .map(|slot| format!("series {}", slot.series()));
        let read_by = names.iter().zip(&levels).filter_map(|(name, level)| {
            level.map(|level| format!("level {name} {}", level.name()))
        });
        let arguments = self
            .arguments
            .iter()
            .map(|(table, args)| format!("indicators.{table} {args}"));
        let version = format!("version {}", self.version);
        let warmup = format!("warmup {} ns", self.warmup.as_nanos());
        let fingerprint = names
            .iter()
            .cloned()
            .chain(series)
            .chain(read_by)
            .chain(filtering)
            .chain(arguments)
            .chain([version, warmup])
            .fold(Fingerprint::default(), |hash, part| {
                hash.with(part.as_bytes())
            });
        Ok(Rc::new(FeatureSet {
            names,
            levels,
            slots: RefCell::new(slots),
            labels,
            width: self.width,
            updates: RefCell::default(),
            cache: RefCell::default(),
            clock: RefCell::default(),
            warmup: self.warmup,
            fingerprint,
        }))
    }

    /// Builds the indicator, recording its table's arguments for the fingerprint.
    fn built<A>(&mut self, declared: Declared<A>, indicators: &IndicatorsConfig) -> A::Indicator
    where
        A: IndicatorArgs,
    {
        self.arguments
            .insert(declared.name(), indicators.canonical_args(declared));
        indicators.build(declared)
    }

    /// Refuses an empty list of series or a custom series without a custom handler (see `feature`).
    fn indicator(
        mut self,
        table: &'static str,
        level: Option<Level>,
        series: &[Series],
        mut feature: Box<dyn Feature>,
    ) -> Self {
        if series.is_empty() {
            self.refused.push(format!(
                "the feature of [indicators.{table}] reads no series"
            ));
        }

        if feature.custom_handler().is_none() {
            self.refuse_unread_custom(
                &format!("the feature of [indicators.{table}]"),
                series,
                "Feature::custom_handler",
            );
        }

        if feature.option_set_handler().is_none() {
            self.refuse_unhooked_options(
                &format!("the feature of [indicators.{table}]"),
                series,
                "Feature::option_set_handler",
            );
        }
        let sources = series.iter().map(Source::of).collect();
        self.declare(Name::Table(table, level), Slot::Feature(sources, feature))
    }

    /// Refuses each custom series among `series` of `reader`, which has no custom `handler`.
    fn refuse_unread_custom(&mut self, reader: &str, series: &[Series], handler: &str) {
        for series in series {
            if let Series::Custom(custom) = series {
                self.refused.push(format!(
                    "{reader} is declared on the custom series {custom}, which it does not read: \
                     it has no custom handler (`{handler}`)"
                ));
            }
        }
    }

    /// Refuses each option series among `series` of `reader`, which has no reset `hook`.
    fn refuse_unhooked_options(&mut self, reader: &str, series: &[Series], hook: &str) {
        for series in series {
            if let Series::Options(options) = series {
                self.refused.push(format!(
                    "{reader} is declared on the option series {options}, whose set it is not \
                     told of: it has no reset hook (`{hook}`)"
                ));
            }
        }
    }

    fn feeds_several(&self, table: &str) -> bool {
        self.names
            .iter()
            .filter(|name| matches!(name, Name::Table(of, _) if *of == table))
            .nth(1)
            .is_some()
    }

    fn declare(mut self, name: Name, slot: Slot) -> Self {
        self.names.push(name);
        self.slots.push(slot);
        self
    }
}

impl Fingerprint {
    /// Extends the fingerprint with `part`, its length first, so that parts are told apart, not
    /// concatenated.
    #[must_use]
    pub fn with(self, part: &[u8]) -> Self {
        let hash = Sha256::new()
            .chain_update(self.0)
            .chain_update((part.len() as u64).to_le_bytes())
            .chain_update(part)
            .finalize();
        Self(hash.into())
    }
}

impl Display for Fingerprint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

#[cfg(test)]
pub(crate) mod testing;

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use nautilus_common::{
        actor::DataActor,
        cache::Cache,
        clock::{Clock, VirtualClock},
    };
    use nautilus_core::Params;
    use nautilus_model::{
        data::{
            BookOrder, CustomDataTrait, DataType, HasTsInit, OrderBookDelta, stubs::stub_depth10,
        },
        enums::{AggressorSide, BookAction, OrderSide},
        identifiers::{StrategyId, TradeId, TraderId},
        types::{Price, Quantity},
    };
    use nautilus_portfolio::portfolio::Portfolio;
    use nautilus_trading::{
        nautilus_strategy,
        strategy::{StrategyConfig, StrategyCore},
    };
    use rstest::rstest;
    use rust_decimal::Decimal;

    use super::{testing::BOOK, *};
    use crate::{
        model::{
            calibration::Expected,
            config,
            decide::DecisionRule,
            targets::{BracketSpec, Distance, Target, TargetConfig},
        },
        option_series::OptionSeries,
        strategy::{AtrArgs, EmaArgs, Series, requirements::DataRequirements, risk::R},
    };

    const AUD: &str = "AUD/USD.SIM";
    const GBP: &str = "GBP/USD.SIM";
    const AUD_BARS: &str = "AUD/USD.SIM-1-MINUTE-MID-INTERNAL";
    const AUD_BID_BARS: &str = "AUD/USD.SIM-1-MINUTE-BID-INTERNAL";

    fn id(s: &str) -> InstrumentId {
        InstrumentId::from(s)
    }

    const LAST: Declared<EmaArgs> = Declared::new("last");
    /// An exponential average of two values, so once both have come it is their mean.
    const TWO: Declared<EmaArgs> = Declared::new("two");
    const FAILING: Declared<FailingQuotesArgs> = Declared::new("failing");

    fn tables() -> IndicatorsConfig {
        toml::from_str(
            r#"
        last = { period = 1, price_type = "MID" }
        two = { period = 2, price_type = "MID" }
        book = {}
        failing = {}
        sequence = {}
        level = {}
        "#,
        )
        .unwrap()
    }

    fn quote(instrument: &str, mid: f64) -> QuoteTick {
        QuoteTick::new(
            id(instrument),
            Price::new(mid - 0.0001, 5),
            Price::new(mid + 0.0001, 5),
            Quantity::from(1),
            Quantity::from(1),
            UnixNanos::default(),
            UnixNanos::default(),
        )
    }

    fn trade(instrument: &str, price: f64) -> TradeTick {
        TradeTick::new(
            id(instrument),
            Price::new(price, 5),
            Quantity::from(1),
            AggressorSide::Buy,
            TradeId::from("T-1"),
            UnixNanos::default(),
            UnixNanos::default(),
        )
    }

    fn bar(bar_type: &str, close: f64) -> Bar {
        let price = Price::new(close, 5);
        Bar::new(
            BarType::from(bar_type),
            price,
            price,
            price,
            price,
            Quantity::from(1),
            UnixNanos::default(),
            UnixNanos::default(),
        )
    }

    fn deltas(instrument: &str) -> OrderBookDeltas {
        let order = BookOrder::new(OrderSide::Buy, Price::from("1.00000"), Quantity::from(1), 1);
        let delta = OrderBookDelta::new(
            id(instrument),
            BookAction::Add,
            order,
            0,
            1,
            UnixNanos::default(),
            UnixNanos::default(),
        );
        OrderBookDeltas::new(id(instrument), vec![delta])
    }

    #[derive(Debug, Clone, PartialEq, serde::Serialize)]
    struct Level {
        level: f64,
        ts: UnixNanos,
    }

    impl HasTsInit for Level {
        fn ts_init(&self) -> UnixNanos {
            self.ts
        }
    }

    impl CustomDataTrait for Level {
        fn type_name(&self) -> &'static str {
            "Level"
        }

        fn as_any(&self) -> &dyn Any {
            self
        }

        fn ts_event(&self) -> UnixNanos {
            self.ts
        }

        fn to_json(&self) -> anyhow::Result<String> {
            Ok(serde_json::to_string(self)?)
        }

        fn clone_arc(&self) -> Arc<dyn CustomDataTrait> {
            Arc::new(self.clone())
        }

        fn eq_arc(&self, other: &dyn CustomDataTrait) -> bool {
            other.as_any().downcast_ref::<Self>() == Some(self)
        }
    }

    /// A custom series with no metadata, under the instrument's id. Nautilus' Databento client keys
    /// it this way.
    fn level_series(instrument: &str) -> CustomSeries {
        CustomSeries::new("Level", instrument.to_string(), None).unwrap()
    }

    fn level(instrument: &str, level: f64) -> CustomData {
        point(level_series(instrument).data_type(), level)
    }

    fn levels(source: &str, identifier: &str) -> CustomSeries {
        custom_series("Level", source, identifier)
    }

    fn custom_series(type_name: &str, source: &str, identifier: &str) -> CustomSeries {
        let metadata = Params::new([("source".to_string(), serde_json::json!(source))].into());
        CustomSeries::new(type_name, identifier.to_string(), Some(metadata)).unwrap()
    }

    fn point(data_type: &DataType, level: f64) -> CustomData {
        CustomData::new(
            Arc::new(Level {
                level,
                ts: UnixNanos::default(),
            }),
            data_type.clone(),
        )
    }

    /// Reads the level of a `Level` point.
    struct ReadLevel;

    impl ReadCustom for ReadLevel {
        fn read(data: &CustomData) -> anyhow::Result<f64> {
            data.data
                .as_any()
                .downcast_ref::<Level>()
                .map(|level| level.level)
                .ok_or_else(|| anyhow::anyhow!("no level: {}", data.data_type))
        }
    }

    /// The last level of its custom series.
    const LEVEL: Declared<LastValueArgs<ReadLevel>> = Declared::new("level");

    #[rstest]
    fn a_table_feeding_one_feature_names_it_after_the_table() {
        let tables = tables();

        let features = FeatureSet::builder()
            .feature(&[Series::quotes(id(AUD))], LAST, &tables)
            .build()
            .unwrap();

        assert_eq!(features.names(), ["last"]);
    }

    #[rstest]
    fn a_table_feeding_several_features_names_each_after_its_series_and_the_table() {
        let tables = tables();

        let features = FeatureSet::builder()
            .feature(&[Series::Bars(BarType::from(AUD_BARS))], LAST, &tables)
            .feature(&[Series::quotes(id(AUD))], LAST, &tables)
            .feature(&[Series::trades(id(GBP))], LAST, &tables)
            .feature(&[Series::depth(id(AUD))], BOOK, &tables)
            .feature(&[Series::deltas(id(GBP))], BOOK, &tables)
            .build()
            .unwrap();

        assert_eq!(
            features.names(),
            [
                "AUD/USD.SIM-1-MINUTE-MID-INTERNAL:last",
                "QuoteTick of AUD/USD.SIM:last",
                "TradeTick of GBP/USD.SIM:last",
                "OrderBookDepth of AUD/USD.SIM:book",
                "OrderBookDelta of GBP/USD.SIM:book",
            ]
        );
    }

    #[rstest]
    fn each_table_is_named_by_the_features_it_feeds_itself() {
        let tables = tables();

        let features = FeatureSet::builder()
            .feature(&[Series::quotes(id(AUD))], LAST, &tables)
            .feature(&[Series::quotes(id(AUD))], TWO, &tables)
            .feature(&[Series::quotes(id(GBP))], LAST, &tables)
            .build()
            .unwrap();

        assert_eq!(
            features.names(),
            [
                "QuoteTick of AUD/USD.SIM:last",
                "two",
                "QuoteTick of GBP/USD.SIM:last"
            ]
        );
    }

    #[rstest]
    fn the_names_keep_the_order_of_their_declaration() {
        let tables = tables();

        let features = FeatureSet::builder()
            .feature(&[Series::Bars(BarType::from(AUD_BARS))], TWO, &tables)
            .feature(&[custom(&level_series(AUD))], LEVEL, &tables)
            .feature(&[Series::quotes(id(AUD))], LAST, &tables)
            .build()
            .unwrap();

        assert_eq!(features.names(), ["two", "level", "last"]);
    }

    #[rstest]
    fn two_features_of_one_name_are_an_error() {
        let tables = tables();

        let err = FeatureSet::builder()
            .feature(&[Series::quotes(id(AUD))], LAST, &tables)
            .feature(&[Series::quotes(id(AUD))], LAST, &tables)
            .build()
            .unwrap_err()
            .to_string();

        assert!(err.contains("QuoteTick of AUD/USD.SIM:last"), "{err}");
    }

    #[rstest]
    fn a_set_without_features_is_an_error() {
        let err = FeatureSet::builder().build().unwrap_err().to_string();

        assert!(err.contains("needs a feature"), "{err}");
    }

    #[rstest]
    fn a_quote_reaches_only_the_features_on_the_quotes_of_its_instrument() {
        let tables = tables();
        let features = FeatureSet::builder()
            .feature(&[Series::quotes(id(AUD))], LAST, &tables)
            .feature(&[Series::quotes(id(GBP))], LAST, &tables)
            .feature(&[Series::trades(id(AUD))], LAST, &tables)
            .build()
            .unwrap();

        features.handle_quote(&quote(AUD, 0.7)).unwrap();
        features.handle_quote(&quote(GBP, 1.3)).unwrap();

        assert_eq!(features.values(), None);
        features.handle_trade(&trade(AUD, 0.65)).unwrap();
        let values = features.values().unwrap();
        assert!((values[0] - 0.7).abs() < 1e-9, "{values:?}");
        assert!((values[1] - 1.3).abs() < 1e-9, "{values:?}");
        assert!((values[2] - 0.65).abs() < 1e-9, "{values:?}");
    }

    #[rstest]
    fn a_bar_reaches_only_the_features_on_its_bar_type() {
        let tables = tables();
        let features = FeatureSet::builder()
            .feature(&[Series::Bars(BarType::from(AUD_BARS))], LAST, &tables)
            .feature(&[Series::Bars(BarType::from(AUD_BID_BARS))], LAST, &tables)
            .build()
            .unwrap();

        features.handle_bar(&bar(AUD_BARS, 0.7)).unwrap();

        assert_eq!(features.values(), None);
        features.handle_bar(&bar(AUD_BID_BARS, 0.6)).unwrap();
        let values = features.values().unwrap();
        assert!((values[0] - 0.7).abs() < 1e-9, "{values:?}");
        assert!((values[1] - 0.6).abs() < 1e-9, "{values:?}");
    }

    #[rstest]
    fn depth_and_deltas_reach_only_the_features_on_their_kind_and_instrument() {
        let tables = tables();
        let depth = stub_depth10();
        let features = FeatureSet::builder()
            .feature(&[Series::depth(depth.instrument_id)], BOOK, &tables)
            .feature(&[Series::deltas(depth.instrument_id)], BOOK, &tables)
            .build()
            .unwrap();

        features.handle_depth(&depth);
        features.handle_deltas(&deltas(GBP));

        assert_eq!(features.values(), None);
        features.handle_deltas(&deltas(&depth.instrument_id.to_string()));
        assert_eq!(features.values(), Some(vec![1.0, 1.0]));
    }

    /// A moving average has no depth, deltas or trade handler, and Nautilus' defaults panic.
    #[rstest]
    fn an_update_of_a_kind_no_feature_reads_is_a_no_op() {
        let features = FeatureSet::builder()
            .feature(&[Series::Bars(BarType::from(AUD_BARS))], LAST, &tables())
            .build()
            .unwrap();

        features.handle_quote(&quote(AUD, 0.7)).unwrap();
        features.handle_trade(&trade(AUD, 0.7)).unwrap();
        features.handle_depth(&stub_depth10());
        features.handle_deltas(&deltas(AUD));

        assert_eq!(features.values(), None);
    }

    #[derive(Default)]
    struct FailingQuotes {
        count: usize,
    }

    impl Indicator for FailingQuotes {
        fn name(&self) -> String {
            "FailingQuotes".to_string()
        }

        fn has_inputs(&self) -> bool {
            self.count > 0
        }

        fn initialized(&self) -> bool {
            self.count > 0
        }

        fn handle_quote(&mut self, _quote: &QuoteTick) -> anyhow::Result<()> {
            self.count += 1;
            anyhow::bail!("no price")
        }

        fn reset(&mut self) {
            self.count = 0;
        }
    }

    impl Feature for FailingQuotes {
        fn value(&self) -> f64 {
            self.count as f64
        }
    }

    #[derive(serde::Serialize, serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct FailingQuotesArgs {}

    impl IndicatorArgs for FailingQuotesArgs {
        type Indicator = FailingQuotes;

        fn build(self) -> anyhow::Result<FailingQuotes> {
            Ok(FailingQuotes::default())
        }
    }

    #[rstest]
    fn a_features_error_is_no_error_of_the_set_and_the_others_still_update() {
        let tables = tables();
        let features = FeatureSet::builder()
            .feature(&[Series::quotes(id(AUD))], FAILING, &tables)
            .feature(&[Series::quotes(id(AUD))], LAST, &tables)
            .build()
            .unwrap();

        features.handle_quote(&quote(AUD, 0.7)).unwrap();

        let values = features.values().unwrap();
        assert_eq!(values[0], 1.0, "{values:?}");
        assert!((values[1] - 0.7).abs() < 1e-9, "{values:?}");
    }

    #[rstest]
    fn the_values_wait_for_every_feature() {
        let tables = tables();
        let features = FeatureSet::builder()
            .feature(&[Series::quotes(id(AUD))], TWO, &tables)
            .feature(&[Series::quotes(id(AUD))], LAST, &tables)
            .build()
            .unwrap();

        features.handle_quote(&quote(AUD, 0.7)).unwrap();
        assert_eq!(features.values(), None);
        assert!(!ActorIndicator::initialized(&*features).unwrap());

        features.handle_quote(&quote(AUD, 0.8)).unwrap();
        let values = features.values().unwrap();
        assert!((values[0] - 0.75).abs() < 1e-9, "{values:?}");
        assert!((values[1] - 0.8).abs() < 1e-9, "{values:?}");
        assert!(ActorIndicator::initialized(&*features).unwrap());
    }

    fn last_level(series: &CustomSeries) -> Rc<FeatureSet> {
        FeatureSet::builder()
            .feature(&[custom(series)], LEVEL, &tables())
            .build()
            .unwrap()
    }

    #[rstest]
    fn a_last_value_is_cold_until_a_point_of_its_series_then_reads_the_latest() {
        let features = last_level(&levels("yields", "US10Y"));

        let cold = features.values();
        features.handle_custom(&point(&yields_type("US2Y"), 9.0));
        let after_another = features.values();
        features.handle_custom(&point(&yields_type("US10Y"), 1.5));
        features.handle_custom(&point(&yields_type("US10Y"), 2.5));

        assert_eq!(cold, None);
        assert_eq!(after_another, None);
        assert_eq!(features.values(), Some(vec![2.5]));
    }

    fn yields_type(identifier: &str) -> DataType {
        levels("yields", identifier).data_type().clone()
    }

    /// The feature registers at 23:00 on 2026-11-25, when GCZ26 stands for the root GC. It is then
    /// handed GC's roll into GCG27 at 00:00 UTC on 2026-11-26 (`rolls/README.md`).
    fn levels_across_the_roll(identifier: &str) -> [Option<Vec<f64>>; 4] {
        let start: jiff::Timestamp = "2026-11-25T23:00:00Z".parse().unwrap();
        let mut probe = registered_at(start.into());
        let features = last_level(&levels("yields", identifier));
        features.register(&mut probe);
        features.handle_custom(&point(&yields_type("GCZ26.XCEC"), 0.25));
        features.handle_custom(&point(&yields_type("GCG27.XCEC"), 0.75));
        let before_the_roll = features.values();

        features.roll(&Transition::after(id("GC.XCEC"), start).unwrap());
        let rolled = features.values();
        features.handle_custom(&point(&yields_type("GCZ26.XCEC"), -0.25));
        let after_the_pre_contract = features.values();
        features.handle_custom(&point(&yields_type("GCG27.XCEC"), 1.0));

        [
            before_the_roll,
            rolled,
            after_the_pre_contract,
            features.values(),
        ]
    }

    #[rstest]
    #[case::of_the_root("GC.XCEC", [Some(0.25), None, None, Some(1.0)])]
    #[case::of_a_contract("GCZ26.XCEC", [Some(0.25), Some(0.25), Some(-0.25), Some(-0.25)])]
    fn a_last_value_of_a_roots_custom_series_reads_the_contract_in_front_and_is_cold_after_its_roll(
        #[case] series: &str,
        #[case] levels: [Option<f64>; 4],
    ) {
        assert_eq!(
            levels_across_the_roll(series),
            levels.map(|level| level.map(|level| vec![level]))
        );
    }

    macro_rules! at {
        ($update:expr, $ns:expr) => {{
            let mut update = $update;
            update.ts_init = UnixNanos::from($ns);
            update
        }};
    }

    #[rstest]
    fn an_instruments_last_update_is_the_latest_a_feature_read_of_any_kind() {
        let depth = stub_depth10();
        let tables = tables();
        let features = FeatureSet::builder()
            .feature(&[Series::quotes(id(AUD))], LAST, &tables)
            .feature(&[Series::trades(id(AUD))], LAST, &tables)
            .feature(&[Series::Bars(BarType::from(AUD_BARS))], LAST, &tables)
            .feature(&[Series::depth(depth.instrument_id)], BOOK, &tables)
            .build()
            .unwrap();

        assert_eq!(features.last_update(id(AUD)), None);
        features.handle_quote(&at!(quote(AUD, 0.7), 10)).unwrap();
        features.handle_bar(&at!(bar(AUD_BARS, 0.7), 30)).unwrap();

        features.handle_trade(&at!(trade(AUD, 0.7), 20)).unwrap();
        features.handle_depth(&at!(depth.clone(), 40));

        assert_eq!(features.last_update(id(AUD)), Some(UnixNanos::from(30)));
        assert_eq!(
            features.last_update(depth.instrument_id),
            Some(UnixNanos::from(40))
        );
    }

    #[rstest]
    fn an_update_no_feature_reads_and_custom_data_are_no_update_of_an_instrument() {
        let features = FeatureSet::builder()
            .feature(&[Series::quotes(id(AUD))], LAST, &tables())
            .feature(&[custom(&level_series(AUD))], LEVEL, &tables())
            .build()
            .unwrap();

        let mut probe = registered();
        features.register(&mut probe);
        features.handle_quote(&at!(quote(GBP, 1.3), 10)).unwrap();
        features.handle_trade(&at!(trade(AUD, 0.7), 20)).unwrap();
        features.handle_custom(&level(AUD, 1.0));

        assert_eq!(features.last_update(id(GBP)), None);
        assert_eq!(features.last_update(id(AUD)), None);
    }

    #[rstest]
    fn a_sets_ticks_are_those_of_its_tick_features_each_once() {
        let tables = tables();
        let features = FeatureSet::builder()
            .feature(&[Series::Bars(BarType::from(AUD_BARS))], LAST, &tables)
            .feature(&[Series::trades(id(GBP))], LAST, &tables)
            .feature(&[Series::quotes(id(AUD))], LAST, &tables)
            .feature(&[custom(&level_series(AUD))], LEVEL, &tables)
            .feature(&[Series::quotes(id(AUD))], TWO, &tables)
            .feature(&[Series::depth(id(AUD))], BOOK, &tables)
            .feature(&[Series::deltas(id(GBP))], BOOK, &tables)
            .build()
            .unwrap();
        let tick = |data, instrument: &str| TickSeries {
            data,
            instrument_id: id(instrument),
        };

        assert_eq!(
            features.ticks(),
            [
                tick(NautilusDataType::TradeTick, GBP),
                tick(NautilusDataType::QuoteTick, AUD),
                tick(NautilusDataType::OrderBookDepth, AUD),
                tick(NautilusDataType::OrderBookDelta, GBP),
            ]
        );
    }

    #[rstest]
    fn a_sets_bar_types_are_those_of_its_bar_features_each_once() {
        let tables = tables();
        let features = FeatureSet::builder()
            .feature(&[Series::Bars(BarType::from(AUD_BARS))], LAST, &tables)
            .feature(&[Series::quotes(id(AUD))], LAST, &tables)
            .feature(&[Series::Bars(BarType::from(AUD_BID_BARS))], LAST, &tables)
            .feature(&[Series::Bars(BarType::from(AUD_BARS))], TWO, &tables)
            .build()
            .unwrap();

        assert_eq!(
            features.bar_types(),
            [BarType::from(AUD_BARS), BarType::from(AUD_BID_BARS)]
        );
    }

    fn warming(warmup: Option<SignedDuration>) -> Rc<FeatureSet> {
        let builder = FeatureSet::builder().feature(&[Series::quotes(id(AUD))], LAST, &tables());
        match warmup {
            Some(warmup) => builder.warmup(warmup),
            None => builder,
        }
        .build()
        .unwrap()
    }

    #[rstest]
    fn a_set_declares_no_warmup_unless_given_one() {
        assert_eq!(warming(None).warmup(), SignedDuration::ZERO);
        assert_eq!(
            warming(Some(SignedDuration::from_hours(2))).warmup(),
            SignedDuration::from_hours(2)
        );
    }

    #[rstest]
    fn the_fingerprint_changes_with_the_warmup() {
        assert_ne!(
            warming(Some(SignedDuration::from_hours(2))).fingerprint(),
            warming(None).fingerprint()
        );
        assert_ne!(
            warming(Some(SignedDuration::from_hours(2))).fingerprint(),
            warming(Some(SignedDuration::from_hours(3))).fingerprint()
        );
    }

    #[rstest]
    fn a_negative_warmup_is_an_error() {
        let err = FeatureSet::builder()
            .feature(&[Series::quotes(id(AUD))], LAST, &tables())
            .warmup(SignedDuration::from_hours(-1))
            .build()
            .unwrap_err()
            .to_string();

        assert!(err.contains("1h ago"), "{err}");
    }

    /// A set of the last levels of AUD and GBP, from the tables `names`.
    fn named(names: [&'static str; 2]) -> FeatureSetBuilder {
        let tables: IndicatorsConfig =
            toml::from_str(&format!("{} = {{}}\n{} = {{}}", names[0], names[1])).unwrap();
        let last = Declared::<LastValueArgs<ReadLevel>>::new;
        FeatureSet::builder()
            .feature(&[custom(&level_series(AUD))], last(names[0]), &tables)
            .feature(&[custom(&level_series(GBP))], last(names[1]), &tables)
    }

    fn fingerprint(names: [&'static str; 2], version: u32) -> Fingerprint {
        named(names).version(version).build().unwrap().fingerprint()
    }

    #[rstest]
    fn the_fingerprint_changes_with_a_name_their_order_or_the_version() {
        let base = fingerprint(["a", "b"], 1);

        assert_ne!(base, fingerprint(["a", "c"], 1));
        assert_ne!(base, fingerprint(["b", "a"], 1));
        assert_ne!(base, fingerprint(["a", "b"], 2));

        assert_ne!(fingerprint(["ab", "c"], 1), fingerprint(["a", "bc"], 1));
    }

    #[rstest]
    fn a_set_without_a_version_is_of_version_nought() {
        let unversioned = named(["a", "b"]).build().unwrap().fingerprint();

        assert_eq!(unversioned, fingerprint(["a", "b"], 0));
    }

    #[rstest]
    fn a_fingerprint_extended_with_a_part_changes_with_the_part() {
        let base = fingerprint(["a", "b"], 1);

        assert_ne!(base.with(b"rule"), base);
        assert_ne!(base.with(b"rule"), base.with(b"rule 2"));
        assert_eq!(base.with(b"rule"), base.with(b"rule"));
    }

    #[derive(Debug)]
    struct Probe {
        core: StrategyCore,
    }

    nautilus_strategy!(Probe);

    impl DataActor for Probe {}

    fn registered() -> Probe {
        registered_at(UnixNanos::default())
    }

    fn registered_at(now: UnixNanos) -> Probe {
        let mut probe = Probe {
            core: StrategyCore::new(StrategyConfig {
                strategy_id: Some(StrategyId::from("PROBE-001")),
                order_id_tag: Some("001".to_string()),
                ..Default::default()
            }),
        };
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        clock.borrow_mut().advance_time(now, true);
        let cache = Rc::new(RefCell::new(Cache::default()));
        let portfolio = Rc::new(RefCell::new(Portfolio::new(
            clock.clone(),
            cache.clone(),
            None,
        )));
        probe
            .core
            .register(TraderId::from("HELIX-001"), clock, cache, portfolio)
            .unwrap();
        probe
    }

    /// The set is registered for no indicator, so the features read nothing through Nautilus. Its
    /// bars, quotes and trades come through the strategy's warmup (`Warmup::feeding`,
    /// `Warmup::feeding_ticks`).
    #[rstest]
    fn registered_features_get_nothing_through_nautilus() {
        let mut probe = registered();
        let tables = tables();
        let features = FeatureSet::builder()
            .feature(&[Series::quotes(id(GBP))], LAST, &tables)
            .feature(&[Series::trades(id(GBP))], LAST, &tables)
            .feature(&[Series::Bars(BarType::from(AUD_BARS))], LAST, &tables)
            .build()
            .unwrap();
        features.register(&mut probe);

        probe.handle_quote(&quote(GBP, 1.3));
        probe.handle_trade(&trade(GBP, 1.3));
        probe.handle_bar(&bar(AUD_BARS, 0.75));

        assert_eq!(features.last_update(id(GBP)), None);
        assert_eq!(features.last_update(id(AUD)), None);
    }

    /// Returns the width of AUD/USD's bracket, with `distance` on each side.
    fn width_of(distance: Distance) -> Rc<BracketWidth> {
        let target = TargetConfig::builder()
            .instrument_id(id(AUD))
            .risk("0.5%".parse().unwrap())
            .spec(Target {
                bracket: Some(BracketSpec {
                    take_profit: distance,
                    stop: distance,
                    atr: matches!(distance, Distance::Atr(_)).then_some(
                        AtrArgs {
                            period: 1,
                            ma_type: None,
                            use_previous: None,
                            value_floor: None,
                        }
                        .into(),
                    ),
                }),
                limit: SignedDuration::from_mins(5),
                atr: None,
            })
            .build();
        let requirements = DataRequirements {
            bar_types: vec![],
            ticks: vec![crate::strategy::requirements::TickSeries {
                data: NautilusDataType::QuoteTick,
                instrument_id: id(AUD),
            }],
            custom: vec![],
            options: vec![],
            warmup: SignedDuration::from_hours(24),
        };
        let rule = DecisionRule::Every(SignedDuration::from_mins(15));
        Rc::new(target.width(rule, &requirements).unwrap())
    }

    fn over(width: &Rc<BracketWidth>) -> Rc<FeatureSet> {
        testing::mid_over(id(AUD), width).build().unwrap()
    }

    #[rstest]
    fn a_feature_over_the_bracket_reads_its_quotes_over_its_width() {
        let features = over(&width_of(Distance::BasisPoints(Decimal::from(10))));

        features.handle_quote(&quote(AUD, 0.7)).unwrap();

        let values = features.values().unwrap();
        assert!((values[0] - 1000.0).abs() < 1e-9, "{values:?}");
    }

    const ALSO: Declared<testing::MidOverWidthArgs> = Declared::new("also");

    fn over_tables() -> IndicatorsConfig {
        toml::from_str("over = {}\nalso = {}").unwrap()
    }

    #[rstest]
    fn features_over_one_width_hand_it_to_the_target() {
        let width = width_of(Distance::BasisPoints(Decimal::from(10)));

        let features = testing::mid_over(id(AUD), &width)
            .feature(&[Series::quotes(id(AUD))], ALSO, &over_tables())
            .build()
            .unwrap();

        let handed = features.bracket_width().unwrap();
        assert!(std::ptr::eq(handed, Rc::as_ptr(&width)));
    }

    #[rstest]
    fn a_second_width_of_the_bracket_is_refused_when_the_set_is_built() {
        let in_bps = || width_of(Distance::BasisPoints(Decimal::from(10)));

        let err = testing::mid_over(id(AUD), &in_bps())
            .bracket(&in_bps())
            .feature(&[Series::quotes(id(AUD))], ALSO, &over_tables())
            .build()
            .unwrap_err()
            .to_string();

        for part in ["bracket", "twice"] {
            assert!(err.contains(part), "{err}");
        }
    }

    #[rstest]
    fn a_feature_over_the_bracket_with_no_width_is_refused_when_the_set_is_built() {
        let err = FeatureSet::builder()
            .feature(&[Series::quotes(id(AUD))], ALSO, &over_tables())
            .build()
            .unwrap_err()
            .to_string();

        for part in ["also", "bracket"] {
            assert!(err.contains(part), "{err}");
        }
    }

    #[rstest]
    fn a_width_of_the_bracket_no_feature_reads_is_refused_when_the_set_is_built() {
        let err = testing::last_mid(id(AUD))
            .bracket(&width_of(Distance::BasisPoints(Decimal::from(10))))
            .build()
            .unwrap_err()
            .to_string();

        assert!(err.contains("bracket"), "{err}");
    }

    fn ticks(data: NautilusDataType, instrument: &str) -> Series {
        Series::Ticks(TickSeries {
            data,
            instrument_id: id(instrument),
        })
    }

    fn quotes(instrument: &str) -> Series {
        ticks(NautilusDataType::QuoteTick, instrument)
    }

    fn trades(instrument: &str) -> Series {
        ticks(NautilusDataType::TradeTick, instrument)
    }

    fn bars(bar_type: &str) -> Series {
        Series::Bars(BarType::from(bar_type))
    }

    /// Records each update and each reset as a digit: a quote is 1, a trade 2, a bar 3, depth 4,
    /// deltas 5, custom data 6 and a reset 9.
    #[derive(Default)]
    struct Sequence {
        digits: u64,
        warm: bool,
    }

    impl Sequence {
        fn record(&mut self, digit: u64) {
            self.digits = self.digits * 10 + digit;
            self.warm = digit != 9;
        }
    }

    impl Indicator for Sequence {
        fn name(&self) -> String {
            "Sequence".to_string()
        }

        fn has_inputs(&self) -> bool {
            self.warm
        }

        fn initialized(&self) -> bool {
            self.warm
        }

        fn handle_quote(&mut self, _quote: &QuoteTick) -> anyhow::Result<()> {
            self.record(1);
            Ok(())
        }

        fn handle_trade(&mut self, _trade: &TradeTick) {
            self.record(2);
        }

        fn handle_bar(&mut self, _bar: &Bar) {
            self.record(3);
        }

        fn handle_depth(&mut self, _depth: &OrderBookDepth) {
            self.record(4);
        }

        fn handle_deltas(&mut self, _deltas: &OrderBookDeltas) {
            self.record(5);
        }

        fn reset(&mut self) {
            self.record(9);
        }
    }

    impl Feature for Sequence {
        fn value(&self) -> f64 {
            self.digits as f64
        }

        fn custom_handler(&mut self) -> Option<&mut dyn CustomHandler> {
            Some(self)
        }
    }

    impl CustomHandler for Sequence {
        fn handle_custom(&mut self, _data: &CustomData) -> anyhow::Result<()> {
            self.record(6);
            Ok(())
        }
    }

    #[derive(serde::Serialize, serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct SequenceArgs {}

    impl IndicatorArgs for SequenceArgs {
        type Indicator = Sequence;

        fn build(self) -> anyhow::Result<Sequence> {
            Ok(Sequence::default())
        }
    }

    const SEQUENCE: Declared<SequenceArgs> = Declared::new("sequence");

    #[rstest]
    fn a_feature_on_several_series_gets_each_of_their_updates_in_the_order_it_comes() {
        let depth = stub_depth10();
        let book = depth.instrument_id.to_string();
        let features = FeatureSet::builder()
            .feature(
                &[
                    quotes(AUD),
                    trades(GBP),
                    bars(AUD_BARS),
                    ticks(NautilusDataType::OrderBookDepth, &book),
                    ticks(NautilusDataType::OrderBookDelta, &book),
                ],
                SEQUENCE,
                &tables(),
            )
            .build()
            .unwrap();

        features.handle_quote(&quote(AUD, 0.7)).unwrap();
        features.handle_quote(&quote(GBP, 1.3)).unwrap();
        features.handle_trade(&trade(AUD, 0.7)).unwrap();
        features.handle_trade(&trade(GBP, 1.3)).unwrap();
        features.handle_bar(&bar(AUD_BID_BARS, 0.7)).unwrap();
        features.handle_bar(&bar(AUD_BARS, 0.7)).unwrap();
        features.handle_deltas(&deltas(GBP));
        features.handle_depth(&depth);
        features.handle_deltas(&deltas(&book));
        features.handle_quote(&quote(AUD, 0.7)).unwrap();

        assert_eq!(features.values(), Some(vec![123_451.0]));
    }

    /// GCZ26 stands for the root GC from 2026-11-25 until the root rolls into GCG27 at 00:00 UTC on
    /// 2026-11-26 (`rolls/README.md`).
    const GC: &str = "GC.XCEC";
    const GCZ26: &str = "GCZ26.XCEC";
    const GCG27: &str = "GCG27.XCEC";

    fn before_gcs_roll() -> jiff::Timestamp {
        "2026-11-25T23:00:00Z".parse().unwrap()
    }

    #[rstest]
    fn an_update_matching_several_of_a_features_series_reaches_it_once() {
        let mut probe = registered_at(before_gcs_roll().into());
        let features = FeatureSet::builder()
            .feature(&[quotes(GC), quotes(GCZ26)], SEQUENCE, &tables())
            .build()
            .unwrap();
        features.register(&mut probe);

        features.handle_quote(&quote(GCZ26, 4000.0)).unwrap();

        assert_eq!(features.values(), Some(vec![1.0]));
    }

    #[rstest]
    fn a_roll_moves_every_series_of_a_feature_on_the_root_and_resets_it_once() {
        let start = before_gcs_roll();
        let mut probe = registered_at(start.into());
        let features = FeatureSet::builder()
            .feature(&[quotes(GC), trades(GC), quotes(AUD)], SEQUENCE, &tables())
            .build()
            .unwrap();
        features.register(&mut probe);

        features.handle_quote(&quote(GCZ26, 4000.0)).unwrap();
        features.handle_trade(&trade(GCG27, 4040.0)).unwrap();
        features.handle_trade(&trade(GCZ26, 4000.0)).unwrap();
        features.handle_quote(&quote(AUD, 0.7)).unwrap();
        let before_the_roll = features.values();
        features.roll(&Transition::after(id(GC), start).unwrap());
        let rolled = features.values();
        features.handle_quote(&quote(GCZ26, 4000.0)).unwrap();
        features.handle_trade(&trade(GCG27, 4040.0)).unwrap();
        features.handle_quote(&quote(GCG27, 4040.0)).unwrap();
        features.handle_quote(&quote(AUD, 0.7)).unwrap();

        assert_eq!(before_the_roll, Some(vec![121.0]));
        assert_eq!(rolled, None);
        assert_eq!(features.values(), Some(vec![1_219_211.0]));
    }

    #[rstest]
    fn a_sets_ticks_and_bar_types_gather_over_every_series_of_its_features_each_once() {
        let tables = tables();
        let features = FeatureSet::builder()
            .feature(
                &[bars(AUD_BARS), trades(GBP), quotes(AUD)],
                SEQUENCE,
                &tables,
            )
            .feature(&[custom(&level_series(AUD))], LEVEL, &tables)
            .feature(
                &[
                    quotes(AUD),
                    ticks(NautilusDataType::OrderBookDepth, AUD),
                    bars(AUD_BID_BARS),
                    bars(AUD_BARS),
                ],
                SEQUENCE,
                &tables,
            )
            .feature(
                &[ticks(NautilusDataType::OrderBookDelta, GBP)],
                SEQUENCE,
                &tables,
            )
            .build()
            .unwrap();
        let tick = |data, instrument: &str| TickSeries {
            data,
            instrument_id: id(instrument),
        };

        assert_eq!(
            features.ticks(),
            [
                tick(NautilusDataType::TradeTick, GBP),
                tick(NautilusDataType::QuoteTick, AUD),
                tick(NautilusDataType::OrderBookDepth, AUD),
                tick(NautilusDataType::OrderBookDelta, GBP),
            ]
        );
        assert_eq!(
            features.bar_types(),
            [BarType::from(AUD_BARS), BarType::from(AUD_BID_BARS)]
        );
    }

    #[rstest]
    fn the_last_updates_gather_over_every_series_of_a_feature() {
        let mut probe = registered_at(before_gcs_roll().into());
        let features = FeatureSet::builder()
            .feature(
                &[quotes(GC), quotes(GCZ26), trades(GBP)],
                SEQUENCE,
                &tables(),
            )
            .build()
            .unwrap();
        features.register(&mut probe);

        features
            .handle_quote(&at!(quote(GCZ26, 4000.0), 10))
            .unwrap();
        features.handle_trade(&at!(trade(GBP, 1.3), 20)).unwrap();
        features.handle_quote(&at!(quote(GBP, 1.3), 30)).unwrap();

        assert_eq!(features.last_update(id(GC)), Some(UnixNanos::from(10)));
        assert_eq!(features.last_update(id(GCZ26)), Some(UnixNanos::from(10)));
        assert_eq!(features.last_update(id(GBP)), Some(UnixNanos::from(20)));
    }

    #[rstest]
    fn a_table_feeding_several_features_names_each_after_its_whole_list_of_series() {
        let tables = tables();

        let features = FeatureSet::builder()
            .feature(&[quotes(AUD), trades(GBP), bars(AUD_BARS)], LAST, &tables)
            .feature(&[quotes(AUD)], LAST, &tables)
            .build()
            .unwrap();

        assert_eq!(
            features.names(),
            [
                "QuoteTick of AUD/USD.SIM, TradeTick of GBP/USD.SIM, \
             AUD/USD.SIM-1-MINUTE-MID-INTERNAL:last",
                "QuoteTick of AUD/USD.SIM:last",
            ]
        );
    }

    #[rstest]
    fn a_single_series_features_names_and_fingerprint_are_unchanged() {
        let tables = tables();
        let width = width_of(Distance::BasisPoints(Decimal::from(10)));
        let features = testing::mid_over(id(GBP), &width)
            .feature(&[bars(AUD_BARS)], LAST, &tables)
            .feature(&[quotes(AUD)], LAST, &tables)
            .feature(&[trades(GBP)], TWO, &tables)
            .feature(&[Series::depth(id(AUD))], BOOK, &tables)
            .feature(&[Series::deltas(id(GBP))], BOOK, &tables)
            .feature(&[custom(&levels("yields", "US10Y"))], LEVEL, &tables)
            .version(3)
            .build()
            .unwrap();

        assert_eq!(
            features.names(),
            [
                "over",
                "AUD/USD.SIM-1-MINUTE-MID-INTERNAL:last",
                "QuoteTick of AUD/USD.SIM:last",
                "two",
                "OrderBookDepth of AUD/USD.SIM:book",
                "OrderBookDelta of GBP/USD.SIM:book",
                "level",
            ]
        );
        assert_eq!(
            features.fingerprint().to_string(),
            "4cea603897d6eefa0b792e973e9c3dc31afc5f760452ea2787fb30605da8bf63"
        );
    }

    fn listing(last: &[Series], two: &[Series]) -> Fingerprint {
        let tables = tables();
        FeatureSet::builder()
            .feature(last, LAST, &tables)
            .feature(two, TWO, &tables)
            .build()
            .unwrap()
            .fingerprint()
    }

    #[rstest]
    fn the_fingerprint_changes_with_a_features_list_of_series() {
        let base = listing(&[quotes(AUD), trades(AUD)], &[quotes(GBP)]);

        assert_eq!(base, listing(&[quotes(AUD), trades(AUD)], &[quotes(GBP)]));
        assert_ne!(base, listing(&[quotes(AUD)], &[quotes(GBP)]));
        assert_ne!(
            base,
            listing(&[quotes(AUD), trades(AUD), bars(AUD_BARS)], &[quotes(GBP)])
        );
        assert_ne!(base, listing(&[quotes(AUD)], &[trades(AUD), quotes(GBP)]));
    }

    /// Nautilus' exponential average reads no custom data (it has no `Feature::custom_handler`).
    #[rstest]
    fn a_feature_on_a_custom_series_is_refused_when_the_set_is_built() {
        let yields = levels("yields", "US10Y");

        let err = FeatureSet::builder()
            .feature(
                &[quotes(AUD), Series::Custom(yields.clone())],
                LAST,
                &tables(),
            )
            .build()
            .unwrap_err()
            .to_string();

        assert!(err.contains(&yields.to_string()), "{err}");
        assert!(err.contains("last"), "{err}");
    }

    #[rstest]
    fn a_feature_on_no_series_is_refused_when_the_set_is_built() {
        let err = FeatureSet::builder()
            .feature(&[], LAST, &tables())
            .build()
            .unwrap_err()
            .to_string();

        assert!(err.contains("last"), "{err}");
    }

    #[rstest]
    fn a_feature_over_the_bracket_reads_its_list_of_series_over_its_width() {
        let width = width_of(Distance::BasisPoints(Decimal::from(10)));

        let features = FeatureSet::builder()
            .bracket(&width)
            .feature(&[quotes(GBP), quotes(AUD)], testing::OVER, &over_tables())
            .build()
            .unwrap();
        features.handle_quote(&quote(GBP, 1.3)).unwrap();

        let values = features.values().unwrap();
        assert!((values[0] - 1000.0).abs() < 1e-9, "{values:?}");
        assert!(std::ptr::eq(
            features.bracket_width().unwrap(),
            Rc::as_ptr(&width)
        ));
    }

    fn custom(series: &CustomSeries) -> Series {
        Series::Custom(series.clone())
    }

    #[rstest]
    fn a_feature_on_a_custom_series_and_a_tick_series_gets_both_in_the_order_they_come() {
        let yields = levels("yields", "US10Y");
        let features = FeatureSet::builder()
            .feature(&[quotes(AUD), custom(&yields)], SEQUENCE, &tables())
            .build()
            .unwrap();

        features.handle_quote(&quote(AUD, 0.7)).unwrap();
        features.handle_custom(&point(yields.data_type(), 4.25));
        features.handle_custom(&point(levels("yields", "US02Y").data_type(), 3.9));
        features.handle_custom(&point(levels("bonds", "US10Y").data_type(), 4.3));
        features.handle_quote(&quote(AUD, 0.7)).unwrap();
        features.handle_custom(&point(yields.data_type(), 4.5));

        assert_eq!(features.values(), Some(vec![1616.0]));
    }

    #[rstest]
    fn a_feature_on_a_roots_custom_series_reads_the_contract_in_front_and_moves_at_its_roll() {
        let start = before_gcs_roll();
        let mut probe = registered_at(start.into());
        let features = FeatureSet::builder()
            .feature(&[custom(&levels("yields", GC))], SEQUENCE, &tables())
            .build()
            .unwrap();
        features.register(&mut probe);

        features.handle_custom(&point(&yields_type(GCZ26), 4.25));
        features.handle_custom(&point(&yields_type(GCG27), 4.3));
        features.handle_custom(&point(&yields_type(GC), 4.2));
        let before_the_roll = features.values();
        features.roll(&Transition::after(id(GC), start).unwrap());
        let rolled = features.values();
        features.handle_custom(&point(&yields_type(GCZ26), 4.5));
        features.handle_custom(&point(&yields_type(GCG27), 4.6));

        assert_eq!(before_the_roll, Some(vec![6.0]));
        assert_eq!(rolled, None);
        assert_eq!(features.values(), Some(vec![696.0]));
    }

    #[rstest]
    fn a_sets_custom_series_gather_over_the_series_of_its_features_each_once() {
        let tables = tables();
        let yields = levels("yields", "US10Y");
        let features = FeatureSet::builder()
            .feature(&[custom(&level_series(AUD))], LEVEL, &tables)
            .feature(
                &[quotes(AUD), custom(&yields), custom(&level_series(AUD))],
                SEQUENCE,
                &tables,
            )
            .feature(&[custom(&yields)], SEQUENCE, &tables)
            .build()
            .unwrap();

        assert_eq!(features.custom(), [level_series(AUD), yields]);
        assert_eq!(
            features.ticks(),
            [TickSeries {
                data: NautilusDataType::QuoteTick,
                instrument_id: id(AUD),
            }]
        );
    }

    fn reading_custom(series: &CustomSeries) -> Fingerprint {
        FeatureSet::builder()
            .feature(&[custom(series)], SEQUENCE, &tables())
            .build()
            .unwrap()
            .fingerprint()
    }

    #[rstest]
    fn the_fingerprint_changes_with_the_custom_series_a_feature_reads() {
        let base = reading_custom(&levels("yields", "US10Y"));

        assert_eq!(base, reading_custom(&levels("yields", "US10Y")));
        assert_ne!(base, reading_custom(&levels("yields", "US02Y")));
        assert_ne!(base, reading_custom(&levels("bonds", "US10Y")));
        assert_ne!(
            base,
            reading_custom(&custom_series("Yield", "yields", "US10Y"))
        );
    }

    fn filter_tables(step: &str) -> IndicatorsConfig {
        tables_with(&format!("rise = {{ step = {step} }}"))
    }

    fn tables_with(more: &str) -> IndicatorsConfig {
        let mut tables = tables();
        tables
            .0
            .extend(toml::from_str::<IndicatorsConfig>(more).unwrap().0);
        tables
    }

    fn rise_quote(instrument: &str, mid: f64, ns: u64) -> QuoteTick {
        QuoteTick {
            ts_event: UnixNanos::from(ns),
            ts_init: UnixNanos::from(ns),
            ..quote(instrument, mid)
        }
    }

    #[rstest]
    fn an_event_filter_enters_neither_the_names_nor_the_values() {
        let tables = filter_tables("0.0");

        let features = FeatureSet::builder()
            .event_filter(&[quotes(AUD)], testing::RISE, &tables)
            .feature(&[quotes(AUD)], LAST, &tables)
            .build()
            .unwrap();
        features.handle_quote(&quote(AUD, 0.7)).unwrap();

        assert_eq!(features.names(), ["last"]);
        assert_eq!(features.values(), Some(vec![0.7]));
    }

    /// The indicator of the event filter is declared as a feature too, from the same table.
    #[rstest]
    fn a_table_feeding_a_feature_and_the_event_filter_names_the_feature_after_the_table() {
        let tables = filter_tables("0.0");

        let features = FeatureSet::builder()
            .feature(&[quotes(AUD)], testing::RISE, &tables)
            .event_filter(&[quotes(GBP)], testing::RISE, &tables)
            .build()
            .unwrap();
        features.handle_quote(&quote(AUD, 0.7)).unwrap();

        assert_eq!(features.names(), ["rise"]);
        assert_eq!(features.values(), Some(vec![0.7]));
    }

    #[rstest]
    fn the_event_filters_series_join_the_sets_series_each_once() {
        let series = level_series(AUD);
        let tables = filter_tables("0.0");
        let ticks_features = FeatureSet::builder()
            .feature(&[quotes(AUD)], LAST, &tables)
            .event_filter(
                &[quotes(AUD), trades(GBP), bars(AUD_BARS)],
                testing::RISE,
                &tables,
            )
            .build()
            .unwrap();
        let custom_features = testing::custom_count(&series)
            .event_filter(
                &[custom(&series)],
                testing::CUSTOM,
                &toml::from_str("custom = {}").unwrap(),
            )
            .build()
            .unwrap();
        let tick = |data, instrument: &str| TickSeries {
            data,
            instrument_id: id(instrument),
        };

        assert_eq!(
            ticks_features.ticks(),
            [
                tick(NautilusDataType::QuoteTick, AUD),
                tick(NautilusDataType::TradeTick, GBP),
            ]
        );
        assert_eq!(ticks_features.bar_types(), [BarType::from(AUD_BARS)]);
        assert_eq!(custom_features.custom(), [series]);
    }

    #[rstest]
    fn an_event_filter_reads_the_updates_of_its_series() {
        let tables = filter_tables("0.0");
        let features = FeatureSet::builder()
            .feature(&[quotes(AUD)], LAST, &tables)
            .event_filter(&[quotes(GBP), trades(GBP)], testing::RISE, &tables)
            .build()
            .unwrap();
        let previous = UnixNanos::from(10);
        let now = UnixNanos::from(100);

        let cold = features.event(previous, now);
        features.handle_quote(&rise_quote(GBP, 1.3, 5)).unwrap();
        let unmarked = features.event(previous, now);
        features
            .handle_trade(&TradeTick {
                ts_event: UnixNanos::from(20),
                ts_init: UnixNanos::from(20),
                ..trade(GBP, 1.4)
            })
            .unwrap();

        assert_eq!(cold, Err(NoEvent::Cold));
        assert_eq!(unmarked, Err(NoEvent::Unmarked));
        assert_eq!(features.event(previous, now), Ok(()));
        assert_eq!(features.last_update(id(GBP)), Some(UnixNanos::from(20)));
    }

    /// GBP's mid rises at 100 and at 250, both read before any window is asked, as live data can be
    /// read before a late decision. Each window `(previous, now]` holds the rises after `previous` and
    /// not after `now`, however often it or the windows before it were asked: asked twice, or left
    /// unasked as a stale decision leaves it.
    #[rstest]
    #[case::each_window_in_turn(
    &[(0, 100), (100, 200), (200, 300), (300, 400)],
    &[Ok(()), Err(NoEvent::Unmarked), Ok(()), Err(NoEvent::Unmarked)]
)]
    #[case::each_window_twice(
    &[(0, 100), (0, 100), (100, 200), (100, 200), (200, 300), (200, 300)],
    &[Ok(()), Ok(()), Err(NoEvent::Unmarked), Err(NoEvent::Unmarked), Ok(()), Ok(())]
)]
    #[case::the_first_window_unasked(&[(100, 200), (200, 300)], &[Err(NoEvent::Unmarked), Ok(())])]
    fn an_event_filters_answer_for_a_window_does_not_depend_on_how_often_it_was_asked(
        #[case] windows: &[(u64, u64)],
        #[case] answers: &[Result<(), NoEvent>],
    ) {
        let tables = filter_tables("0.0");
        let features = FeatureSet::builder()
            .feature(&[quotes(AUD)], LAST, &tables)
            .event_filter(&[quotes(GBP)], testing::RISE, &tables)
            .build()
            .unwrap();
        for (mid, ns) in [(1.3, 50), (1.4, 100), (1.2, 150), (1.3, 250)] {
            features.handle_quote(&rise_quote(GBP, mid, ns)).unwrap();
        }

        let asked: Vec<_> = windows
            .iter()
            .map(|&(previous, now)| features.event(UnixNanos::from(previous), UnixNanos::from(now)))
            .collect();

        assert_eq!(asked, answers);
    }

    /// 2026-10-26T10:07:30Z and 10:37:30Z.
    #[rstest]
    fn an_event_filter_of_time_alone_reads_no_series() {
        let tables = tables_with("first_half_hour = {}");
        let at = |ns: u64| UnixNanos::from(ns);

        let features = FeatureSet::builder()
            .feature(&[quotes(AUD)], LAST, &tables)
            .event_filter(&[], testing::FIRST_HALF_HOUR, &tables)
            .build()
            .unwrap();

        assert_eq!(features.ticks(), [quotes_series(AUD)]);
        assert_eq!(features.event(at(0), at(1_792_922_850_000_000_000)), Ok(()));
        assert_eq!(
            features.event(at(0), at(1_792_924_650_000_000_000)),
            Err(NoEvent::Unmarked)
        );
    }

    fn quotes_series(instrument: &str) -> TickSeries {
        TickSeries {
            data: NautilusDataType::QuoteTick,
            instrument_id: id(instrument),
        }
    }

    #[rstest]
    fn a_set_without_an_event_filter_marks_every_decision_an_event() {
        let features = FeatureSet::builder()
            .feature(&[quotes(AUD)], LAST, &tables())
            .build()
            .unwrap();

        assert_eq!(
            features.event(UnixNanos::from(10), UnixNanos::from(100)),
            Ok(())
        );
    }

    #[rstest]
    fn a_second_event_filter_is_refused_when_the_set_is_built() {
        let tables = tables_with("rise = { step = 0.0 }\nfirst_half_hour = {}");

        let err = FeatureSet::builder()
            .feature(&[quotes(AUD)], LAST, &tables)
            .event_filter(&[quotes(AUD)], testing::RISE, &tables)
            .event_filter(&[], testing::FIRST_HALF_HOUR, &tables)
            .build()
            .unwrap_err()
            .to_string();

        for table in ["rise", "first_half_hour"] {
            assert!(err.contains(table), "{err}");
        }
    }

    /// The test's rise reads no custom data (it has no `EventFilter::custom_handler`).
    #[rstest]
    fn an_event_filter_on_a_custom_series_without_a_handler_is_refused_when_the_set_is_built() {
        let yields = levels("yields", "US10Y");

        let err = FeatureSet::builder()
            .feature(&[quotes(AUD)], LAST, &tables())
            .event_filter(
                &[quotes(AUD), custom(&yields)],
                testing::RISE,
                &filter_tables("0.0"),
            )
            .build()
            .unwrap_err()
            .to_string();

        assert!(err.contains(&yields.to_string()), "{err}");
        assert!(err.contains("rise"), "{err}");
    }

    fn filtered(series: &[Series], tables: &IndicatorsConfig) -> Fingerprint {
        FeatureSet::builder()
            .feature(&[quotes(AUD)], LAST, tables)
            .event_filter(series, testing::RISE, tables)
            .build()
            .unwrap()
            .fingerprint()
    }

    #[rstest]
    fn the_fingerprint_changes_with_the_event_filter_its_series_and_its_table() {
        let base = filtered(&[quotes(GBP)], &filter_tables("0.0"));
        let unfiltered = FeatureSet::builder()
            .feature(&[quotes(AUD)], LAST, &filter_tables("0.0"))
            .build()
            .unwrap()
            .fingerprint();

        assert_eq!(base, filtered(&[quotes(GBP)], &filter_tables("0.0")));
        assert_ne!(base, unfiltered);
        assert_ne!(base, filtered(&[trades(GBP)], &filter_tables("0.0")));
        assert_ne!(
            base,
            filtered(&[quotes(GBP), quotes(AUD)], &filter_tables("0.0"))
        );
        assert_ne!(base, filtered(&[quotes(GBP)], &filter_tables("0.5")));
    }

    /// A filter's table spelled otherwise keeps the fingerprint, as a table only the strategy's own
    /// logic reads does.
    #[rstest]
    fn the_fingerprint_keeps_to_the_tables_the_set_reads_by_value() {
        let base = filtered(&[quotes(GBP)], &filter_tables("0.0"));
        let with_strategys_own = tables_with("rise = { step = 0.00 }\nown = { period = 3 }");

        assert_eq!(base, filtered(&[quotes(GBP)], &with_strategys_own));
    }

    /// The test's filter over the bracket is an event once it has a mid and an initialized width.
    #[rstest]
    fn an_event_filter_over_the_bracket_reads_the_sets_width() {
        let width = width_of(Distance::BasisPoints(Decimal::from(10)));
        let over = over_tables();

        let features = FeatureSet::builder()
            .bracket(&width)
            .feature(&[quotes(AUD)], LAST, &tables())
            .event_filter(&[quotes(AUD)], testing::OVER, &over)
            .build()
            .unwrap();
        features.handle_quote(&quote(AUD, 0.7)).unwrap();
        let unwidthed = FeatureSet::builder()
            .feature(&[quotes(AUD)], LAST, &tables())
            .event_filter(&[quotes(AUD)], testing::OVER, &over)
            .build()
            .unwrap_err()
            .to_string();

        assert_eq!(
            features.event(UnixNanos::from(10), UnixNanos::from(100)),
            Ok(())
        );

        for part in ["over", "bracket"] {
            assert!(unwidthed.contains(part), "{unwidthed}");
        }
    }

    /// Counts the trades it reads of an option series.
    #[derive(Debug, Default)]
    struct OptionTrades(usize);

    impl Indicator for OptionTrades {
        fn name(&self) -> String {
            "OptionTrades".to_string()
        }

        fn has_inputs(&self) -> bool {
            self.0 > 0
        }

        fn initialized(&self) -> bool {
            self.0 > 0
        }

        fn handle_trade(&mut self, _trade: &TradeTick) {
            self.0 += 1;
        }

        fn reset(&mut self) {
            self.0 = 0;
        }
    }

    impl Feature for OptionTrades {
        #[expect(clippy::cast_precision_loss)]
        fn value(&self) -> f64 {
            self.0 as f64
        }

        fn option_set_handler(&mut self) -> Option<&mut dyn OptionSetHandler> {
            Some(self)
        }
    }

    impl OptionSetHandler for OptionTrades {
        fn on_set_change(
            &mut self,
            _change: &SetChange,
            _cache: &Rc<RefCell<Cache>>,
            _clock: &Rc<RefCell<dyn Clock>>,
        ) {
        }
    }

    #[derive(Debug, serde::Serialize, serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct OptionTradesArgs {}

    impl IndicatorArgs for OptionTradesArgs {
        type Indicator = OptionTrades;

        fn build(self) -> anyhow::Result<OptionTrades> {
            Ok(OptionTrades::default())
        }
    }

    const OPTION_TRADES: Declared<OptionTradesArgs> = Declared::new("option_trades");

    fn option_series(
        data: NautilusDataType,
        underlying: &str,
        products: &[&str],
        expiries: usize,
    ) -> Series {
        Series::Options(
            OptionSeries::new(
                data,
                id(underlying),
                products
                    .iter()
                    .map(|code| crate::option_series::OptionProduct::new(code).unwrap())
                    .collect(),
                std::num::NonZeroUsize::new(expiries).unwrap(),
            )
            .unwrap(),
        )
    }

    fn gold_options(products: &[&str], expiries: usize) -> Series {
        option_series(NautilusDataType::TradeTick, "GC.XCEC", products, expiries)
    }

    fn reading_options(series: &[Series]) -> Rc<FeatureSet> {
        let tables: IndicatorsConfig = toml::from_str("option_trades = {}").unwrap();
        FeatureSet::builder()
            .feature(series, OPTION_TRADES, &tables)
            .build()
            .unwrap()
    }

    /// Nautilus' exponential average is told of no set (it has no `Feature::option_set_handler`).
    #[rstest]
    fn a_feature_on_an_option_series_without_a_reset_hook_is_refused_when_the_set_is_built() {
        let gold = gold_options(&["OG"], 1);

        let err = FeatureSet::builder()
            .feature(&[quotes(AUD), gold.clone()], LAST, &tables())
            .build()
            .unwrap_err()
            .to_string();

        assert!(err.contains(&gold.to_string()), "{err}");
        assert!(err.contains("last"), "{err}");
        assert!(err.contains("option_set_handler"), "{err}");
    }

    #[rstest]
    fn a_sets_option_series_are_those_of_its_features_each_once() {
        let (og, og1) = (gold_options(&["OG"], 1), gold_options(&["OG", "OG1"], 2));
        let tables: IndicatorsConfig =
            toml::from_str("option_trades = {}\nlast = { period = 1 }").unwrap();

        let features = FeatureSet::builder()
            .feature(&[og1.clone(), og.clone()], OPTION_TRADES, &tables)
            .feature(&[quotes(AUD)], LAST, &tables)
            .build()
            .unwrap();

        let read: Vec<Series> = features
            .options()
            .into_iter()
            .map(Series::Options)
            .collect();
        assert_eq!(read, [og1, og]);
        assert_eq!(
            features.ticks(),
            [TickSeries {
                data: NautilusDataType::QuoteTick,
                instrument_id: id(AUD)
            }]
        );
    }

    /// The series as declared: its data kind, underlying, products in order and expiries.
    #[rstest]
    fn the_fingerprint_changes_with_the_option_series_a_feature_reads() {
        let fingerprint = |series: Series| reading_options(&[series]).fingerprint();
        let base = fingerprint(gold_options(&["OG", "OG1"], 2));

        assert_eq!(base, fingerprint(gold_options(&["OG", "OG1"], 2)));
        for other in [
            gold_options(&["OG"], 2),
            gold_options(&["OG1", "OG"], 2),
            gold_options(&["OG", "OG1"], 1),
            option_series(NautilusDataType::QuoteTick, "GC.XCEC", &["OG", "OG1"], 2),
            option_series(NautilusDataType::TradeTick, "SI.XCEC", &["OG", "OG1"], 2),
        ] {
            assert_ne!(base, fingerprint(other.clone()), "{other}");
        }
    }

    /// Last mids of AUD (the meta's alone), of GBP (both levels') and of EUR (the primary's alone).
    fn by_level() -> Rc<FeatureSet> {
        let tables = tables();
        FeatureSet::builder()
            .feature(&[quotes(AUD)], LAST.meta(), &tables)
            .feature(&[quotes(GBP)], LAST, &tables)
            .feature(&[quotes("EUR/USD.SIM")], LAST.primary(), &tables)
            .build()
            .unwrap()
    }

    #[rstest]
    fn the_set_names_every_feature_whatever_its_level() {
        assert_eq!(
            by_level().names(),
            [
                "QuoteTick of AUD/USD.SIM:last",
                "QuoteTick of GBP/USD.SIM:last",
                "QuoteTick of EUR/USD.SIM:last",
            ]
        );
    }

    #[rstest]
    #[case::the_primary(
    config::Level::Primary,
    &["QuoteTick of GBP/USD.SIM:last", "QuoteTick of EUR/USD.SIM:last"]
)]
    #[case::the_meta(
    config::Level::Meta,
    &["QuoteTick of AUD/USD.SIM:last", "QuoteTick of GBP/USD.SIM:last"]
)]
    fn a_level_reads_the_features_of_both_levels_and_its_own_in_their_order(
        #[case] level: config::Level,
        #[case] names: &[&str],
    ) {
        assert_eq!(by_level().level(level).names(), names);
    }

    #[rstest]
    fn a_set_without_a_level_reads_every_feature_at_each_level() {
        let tables = tables();
        let features = FeatureSet::builder()
            .feature(&[quotes(AUD)], LAST, &tables)
            .feature(&[quotes(GBP)], TWO, &tables)
            .build()
            .unwrap();

        for level in [config::Level::Primary, config::Level::Meta] {
            assert_eq!(features.level(level).names(), features.names(), "{level:?}");
            assert_eq!(
                features.level(level).row(&[0.7, 0.9]),
                [0.7, 0.9],
                "{level:?}"
            );
        }
    }

    #[rstest]
    fn a_side_models_row_is_its_levels_features_then_its_sides_payoff() {
        let primary = by_level().level(config::Level::Primary);

        assert_eq!(
            primary.side_names(&["stop_loss_r".to_string()]),
            [
                "QuoteTick of GBP/USD.SIM:last",
                "QuoteTick of EUR/USD.SIM:last",
                "stop_loss_r"
            ]
        );
        assert_eq!(primary.side_row(&[0.7, 0.9, 1.1], &[2.0]), [0.9, 1.1, 2.0]);
    }

    #[rstest]
    #[case::a_bracket(
    &["take_profit_r", "stop_loss_r", "spread_r", "commission_r"],
    &[
        "mean_take_profit_r",
        "mean_stop_loss_r",
        "mean_spread_r",
        "mean_commission_r",
        "diff_take_profit_r",
        "diff_stop_loss_r",
        "diff_spread_r",
        "diff_commission_r",
    ]
)]
    #[case::a_time_only_target(
    &["spread_r", "commission_r"],
    &["mean_spread_r", "mean_commission_r", "diff_spread_r", "diff_commission_r"]
)]
    fn a_pair_models_names_are_its_levels_features_then_each_payoffs_mean_then_its_difference(
        #[case] payoff_names: &[&str],
        #[case] pair_payoff_names: &[&str],
    ) {
        let primary = by_level().level(config::Level::Primary);
        let payoff_names: Vec<String> = payoff_names.iter().map(ToString::to_string).collect();

        let names = primary.pair_names(&payoff_names);

        assert_eq!(
            names,
            [
                &[
                    "QuoteTick of GBP/USD.SIM:last",
                    "QuoteTick of EUR/USD.SIM:last"
                ][..],
                pair_payoff_names,
            ]
            .concat()
        );
    }

    /// The long's bracket is 1.5R and 2R, the short's 1.25R and 2.5R, both spread 0.125R, and the
    /// commission 0.25R and 0.5R: their means 1.375, 2.25, 0.125 and 0.375, and the long's less the
    /// short's 0.25, -0.5, 0 and -0.25.
    #[rstest]
    fn a_pair_models_row_is_its_levels_features_then_the_sides_mean_payoffs_then_their_differences()
    {
        let primary = by_level().level(config::Level::Primary);
        let payoffs = PerSide {
            long: &[1.5, 2.0, 0.125, 0.25][..],
            short: &[1.25, 2.5, 0.125, 0.5][..],
        };

        let row = primary.pair_row(&[0.7, 0.9, 1.1], payoffs);

        assert_eq!(
            row,
            [0.9, 1.1, 1.375, 2.25, 0.125, 0.375, 0.25, -0.5, 0.0, -0.25]
        );
    }

    #[rstest]
    #[should_panic(expected = "a payoff of each side's width")]
    fn a_pair_models_row_of_sides_of_other_payoff_widths_is_refused() {
        let primary = by_level().level(config::Level::Primary);
        let payoffs = PerSide {
            long: &[1.5, 2.0][..],
            short: &[1.25][..],
        };

        let _ = primary.pair_row(&[0.7, 0.9, 1.1], payoffs);
    }

    /// A bracket's payoff is its take-profit and stop in R, its spread and its commission, a time-only
    /// target's its spread and its commission.
    #[rstest]
    #[case::a_bracket(&["take_profit_r", "stop_loss_r", "spread_r", "commission_r"])]
    #[case::a_time_only_target(&["spread_r", "commission_r"])]
    fn a_filtering_metas_names_are_its_levels_features_then_the_payoffs_then_the_picked_features(
        #[case] payoff_names: &[&str],
    ) {
        let meta = by_level().level(config::Level::Meta);
        let payoff_names: Vec<String> = payoff_names.iter().map(ToString::to_string).collect();

        let names = meta.meta_names(&payoff_names);

        assert_eq!(
            names,
            [
                &[
                    "QuoteTick of AUD/USD.SIM:last",
                    "QuoteTick of GBP/USD.SIM:last"
                ][..],
                &payoff_names.iter().map(String::as_str).collect::<Vec<_>>(),
                &["picked_side", "signed_side_call_z", "level_z"],
            ]
            .concat()
        );
    }

    /// A pick of standardized level `level_z = 0.25`. Two-sided, `side_call_z` is `1.5` towards the
    /// long or `-1.5` towards the short, so `signed_side_call_z` is `1.5` for either side; one-sided,
    /// `side_call_z = 0`.
    #[rstest]
    #[case::a_long(Side::Long, 1.5, 0.5, &[1.5, 2.0, 0.125, 0.25], &[1.0, 1.5, 0.25])]
    #[case::a_short(Side::Short, -1.5, 0.5, &[1.25, 2.5, 0.125, 0.5], &[-1.0, 1.5, 0.25])]
    #[case::a_one_sided_long(Side::Long, 0.0, 0.25, &[1.5, 2.0, 0.125, 0.25], &[1.0, 0.0, 0.25])]
    #[case::a_one_sided_short(Side::Short, 0.0, 0.25, &[1.25, 2.5, 0.125, 0.5], &[-1.0, 0.0, 0.25])]
    fn a_filtering_metas_row_is_its_features_the_picked_sides_payoff_and_its_signed_expectations(
        #[case] side: Side,
        #[case] side_call_z: f64,
        #[case] expected_r: f64,
        #[case] payoff: &[f64],
        #[case] picked_values: &[f64],
    ) {
        let meta = by_level().level(config::Level::Meta);
        let picked = Picked {
            side,
            expected_r: R::new(expected_r),
            expected: Expected {
                level: 0.25,
                side_call: 0.5,
                level_z: 0.25,
                side_call_z,
            },
        };
        let payoffs = PerSide {
            long: &[1.5, 2.0, 0.125, 0.25][..],
            short: &[1.25, 2.5, 0.125, 0.5][..],
        };

        let row = meta.meta_row(&[0.7, 0.9, 1.1], payoffs, picked);

        assert_eq!(row, [&[0.7, 0.9][..], payoff, picked_values].concat());
    }

    #[rstest]
    fn the_features_a_level_alone_reads_are_named_by_it() {
        let features = by_level();

        assert_eq!(
            features.only(config::Level::Meta),
            ["QuoteTick of AUD/USD.SIM:last"]
        );
        assert_eq!(
            features.only(config::Level::Primary),
            ["QuoteTick of EUR/USD.SIM:last"]
        );
    }

    fn read_by(declared: Declared<EmaArgs>) -> Rc<FeatureSet> {
        let tables = tables();
        FeatureSet::builder()
            .feature(&[quotes(AUD)], declared, &tables)
            .feature(&[quotes(GBP)], TWO, &tables)
            .build()
            .unwrap()
    }

    #[rstest]
    fn the_fingerprint_changes_with_a_features_level_and_the_names_do_not() {
        let both = read_by(LAST);
        let (primary, meta) = (read_by(LAST.primary()), read_by(LAST.meta()));

        assert_eq!(both.fingerprint(), read_by(LAST).fingerprint());
        assert_ne!(both.fingerprint(), primary.fingerprint());
        assert_ne!(both.fingerprint(), meta.fingerprint());
        assert_ne!(primary.fingerprint(), meta.fingerprint());
        for features in [&primary, &meta] {
            assert_eq!(features.names(), both.names());
        }
    }

    #[rstest]
    #[case::for_the_primary(testing::RISE.primary())]
    #[case::for_the_meta(testing::RISE.meta())]
    fn an_event_filter_declared_for_a_level_is_refused_when_the_set_is_built(
        #[case] filter: Declared<testing::RiseArgs>,
    ) {
        let tables = filter_tables("0.0");

        let err = FeatureSet::builder()
            .event_filter(&[quotes(AUD)], filter, &tables)
            .feature(&[quotes(AUD)], LAST, &tables)
            .build()
            .unwrap_err()
            .to_string();

        assert!(err.contains("[indicators.rise]"), "{err}");
        assert!(err.contains("level"), "{err}");
    }

    /// Accumulates within-contract mid-price changes for `GC.XCEC` plus the latest mid of `AUD/USD.SIM`.
    /// On a roll of `GC.XCEC`, `on_roll` clears only `GC`'s price anchor so cross-contract price jumps
    /// are skipped while historical returns and `AUD`'s state stay intact.
    #[derive(Debug, Default)]
    struct PerRootReturns {
        gc_anchor: Option<f64>,
        gc_return_sum: f64,
        aud_mid: Option<f64>,
        rolls: Vec<(InstrumentId, Transition)>,
        initialized: bool,
    }

    #[derive(Debug, Default, serde::Deserialize, serde::Serialize)]
    #[serde(deny_unknown_fields)]
    struct PerRootReturnsArgs {}

    impl IndicatorArgs for PerRootReturnsArgs {
        type Indicator = PerRootReturns;

        fn build(self) -> anyhow::Result<PerRootReturns> {
            Ok(PerRootReturns::default())
        }
    }

    impl Display for PerRootReturns {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("PerRootReturns")
        }
    }

    impl Indicator for PerRootReturns {
        fn name(&self) -> String {
            "PerRootReturns".to_string()
        }

        fn has_inputs(&self) -> bool {
            self.gc_anchor.is_some() || self.aud_mid.is_some()
        }

        fn initialized(&self) -> bool {
            self.initialized
        }

        fn handle_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
            let mid = 0.5 * (quote.bid_price.as_f64() + quote.ask_price.as_f64());
            if quote.instrument_id == id(AUD) {
                self.aud_mid = Some(mid);
            } else {
                if let Some(prev) = self.gc_anchor {
                    self.gc_return_sum += mid - prev;
                    self.initialized = true;
                }
                self.gc_anchor = Some(mid);
            }
            Ok(())
        }

        fn handle_trade(&mut self, _trade: &TradeTick) {}

        fn reset(&mut self) {
            *self = Self::default();
        }
    }

    impl Feature for PerRootReturns {
        fn value(&self) -> f64 {
            // Encodes roll count in thousands so tests observe call count through `values()` alone.
            #[allow(clippy::cast_precision_loss, reason = "small test count")]
            let count = self.rolls.len() as f64 * 1000.0;
            count + self.gc_return_sum + self.aud_mid.unwrap_or(0.0)
        }

        fn on_roll(&mut self, root: InstrumentId, roll: &Transition) {
            assert_eq!(root, id(GC));
            self.rolls.push((root, *roll));
            self.gc_anchor = None;
        }
    }

    impl EventFilter for PerRootReturns {
        fn is_event(&mut self, _previous: UnixNanos, _now: UnixNanos) -> bool {
            self.rolls.len() == 1 && self.gc_anchor.is_none()
        }

        fn on_roll(&mut self, root: InstrumentId, roll: &Transition) {
            assert_eq!(root, id(GC));
            self.rolls.push((root, *roll));
            self.gc_anchor = None;
        }
    }

    const PER_ROOT: Declared<PerRootReturnsArgs> = Declared::new("per_root");

    fn per_root_tables() -> IndicatorsConfig {
        toml::from_str(
            r#"
        last = { period = 1, price_type = "MID" }
        per_root = {}
        rise = { step = 0.0 }
        "#,
        )
        .unwrap()
    }

    #[rstest]
    fn a_feature_with_on_roll_clears_only_the_rolling_root_and_preserves_other_state() {
        let start = before_gcs_roll();
        let mut probe = registered_at(start.into());
        let tables = per_root_tables();
        let features = FeatureSet::builder()
            .feature(&[quotes(GC), trades(GC), quotes(AUD)], PER_ROOT, &tables)
            .build()
            .unwrap();
        features.register(&mut probe);

        features.handle_quote(&quote(GCZ26, 2000.0)).unwrap();
        features.handle_quote(&quote(AUD, 0.7)).unwrap();
        features.handle_quote(&quote(GCZ26, 2010.0)).unwrap();
        let before = features.values();

        let roll = Transition::after(id(GC), start).unwrap();
        features.roll(&roll);
        let immediately_after = features.values();

        // Cross-contract +40 jump seeds the post contract anchor without adding to cumulative returns.
        features.handle_quote(&quote(GCG27, 2050.0)).unwrap();
        let after_anchor = features.values();
        // Stale pre-contract quote is ignored.
        features.handle_quote(&quote(GCZ26, 1990.0)).unwrap();
        // Within-contract +5 return on the post contract accumulates on top of preserved history.
        features.handle_quote(&quote(GCG27, 2055.0)).unwrap();

        assert_eq!(before, Some(vec![10.7]));
        assert_eq!(immediately_after, Some(vec![1010.7]));
        assert_eq!(after_anchor, Some(vec![1010.7]));
        assert_eq!(features.values(), Some(vec![1015.7]));
    }

    #[rstest]
    fn a_feature_on_a_dated_contract_never_calls_on_roll_when_its_root_rolls() {
        let start = before_gcs_roll();
        let mut probe = registered_at(start.into());
        let tables = per_root_tables();
        let features = FeatureSet::builder()
            .feature(&[quotes(GCZ26)], PER_ROOT, &tables)
            .build()
            .unwrap();
        features.register(&mut probe);

        features.handle_quote(&quote(GCZ26, 2000.0)).unwrap();
        features.handle_quote(&quote(GCZ26, 2010.0)).unwrap();
        features.roll(&Transition::after(id(GC), start).unwrap());
        features.handle_quote(&quote(GCZ26, 2012.0)).unwrap();

        assert_eq!(features.values(), Some(vec![12.0]));
    }

    #[rstest]
    fn an_event_filter_with_on_roll_stays_warm_while_the_default_resets_cold() {
        let start = before_gcs_roll();
        let mut probe = registered_at(start.into());
        let tables = per_root_tables();

        let custom = FeatureSet::builder()
            .feature(&[quotes(AUD)], LAST, &tables)
            .event_filter(&[quotes(GC), trades(GC)], PER_ROOT, &tables)
            .build()
            .unwrap();
        let default_reset = FeatureSet::builder()
            .feature(&[quotes(AUD)], LAST, &tables)
            .event_filter(&[quotes(GC)], testing::RISE, &tables)
            .build()
            .unwrap();
        custom.register(&mut probe);
        default_reset.register(&mut probe);

        for set in [&custom, &default_reset] {
            set.handle_quote(&quote(GCZ26, 2000.0)).unwrap();
            set.handle_quote(&quote(GCZ26, 2010.0)).unwrap();
        }
        let roll = Transition::after(id(GC), start).unwrap();
        custom.roll(&roll);
        default_reset.roll(&roll);

        assert_eq!(custom.event(UnixNanos::from(0), UnixNanos::from(1)), Ok(()));
        assert_eq!(
            default_reset.event(UnixNanos::from(0), UnixNanos::from(1)),
            Err(NoEvent::Cold)
        );
    }

    /// A finite-window within-contract return sum keeping the last `window` returns across rolls.
    #[derive(Debug)]
    struct WindowedReturns {
        window: usize,
        anchor: Option<f64>,
        returns: std::collections::VecDeque<f64>,
    }

    #[derive(Debug, serde::Deserialize, serde::Serialize)]
    #[serde(deny_unknown_fields)]
    struct WindowedReturnsArgs {
        window: usize,
    }

    impl IndicatorArgs for WindowedReturnsArgs {
        type Indicator = WindowedReturns;

        fn build(self) -> anyhow::Result<WindowedReturns> {
            Ok(WindowedReturns {
                window: self.window,
                anchor: None,
                returns: std::collections::VecDeque::new(),
            })
        }
    }

    impl Display for WindowedReturns {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "WindowedReturns({})", self.window)
        }
    }

    impl Indicator for WindowedReturns {
        fn name(&self) -> String {
            self.to_string()
        }

        fn has_inputs(&self) -> bool {
            self.anchor.is_some()
        }

        fn initialized(&self) -> bool {
            self.returns.len() == self.window
        }

        fn handle_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
            let mid = 0.5 * (quote.bid_price.as_f64() + quote.ask_price.as_f64());

            if let Some(prev) = self.anchor {
                if self.returns.len() == self.window {
                    self.returns.pop_front();
                }
                self.returns.push_back(mid - prev);
            }
            self.anchor = Some(mid);
            Ok(())
        }

        fn reset(&mut self) {
            self.anchor = None;
            self.returns.clear();
        }
    }

    impl Feature for WindowedReturns {
        fn value(&self) -> f64 {
            self.returns.iter().sum()
        }

        fn on_roll(&mut self, _root: InstrumentId, _roll: &Transition) {
            self.anchor = None;
        }
    }

    #[rstest]
    fn a_bounded_warmup_scale_free_feature_is_start_time_invariant_across_a_roll() {
        const WINDOWED: Declared<WindowedReturnsArgs> = Declared::new("windowed");
        let tables: IndicatorsConfig = toml::from_str("windowed = { window = 2 }").unwrap();
        let roll_at = before_gcs_roll();
        let roll = Transition::after(id(GC), roll_at).unwrap();
        let replay_from = |start: jiff::Timestamp, quotes: &[(&str, f64, bool)]| {
            let mut probe = registered_at(start.into());
            let set = FeatureSet::builder()
                .feature(&[self::quotes(GC)], WINDOWED, &tables)
                .build()
                .unwrap();
            set.register(&mut probe);

            for &(contract, mid, roll_before) in quotes {
                if roll_before {
                    set.roll(&roll);
                }
                set.handle_quote(&quote(contract, mid)).unwrap();
            }
            set.values()
        };

        // Longer start has two extra early pre-roll quotes; shorter start begins right at warmup depth
        // (one pre-roll return + roll + one post-roll return = window 2).
        let full_stream = [
            (GCZ26, 1980.0, false),
            (GCZ26, 1995.0, false),
            (GCZ26, 2000.0, false),
            (GCZ26, 2010.0, false),
            (GCG27, 2050.0, true),
            (GCG27, 2055.0, false),
        ];
        let from_warmup = replay_from(roll_at, &full_stream[2..]);
        let from_earlier = replay_from(roll_at, &full_stream);

        assert_eq!(from_warmup, Some(vec![15.0]));
        assert_eq!(from_earlier, from_warmup);
    }
}
