//! Reads the target of a strategy's decisions from real orders on Nautilus' simulated venue.
//!
//! In a dataset run, `Targets::open` sends a long and a short order at each decision. It sends them
//! through `orders::Trade::send_at`, as a strategy trading on a model of the target would. The
//! margin account is hedging, so each order is a position of its own. A `Target` has one limit and
//! either a bracket or none:
//!
//! - With a bracket, the orders are a market entry, a take-profit limit and a stop.
//! - Without one, the order is a market entry beside the ATR that the unit is measured in
//!   (`Target::atr`).
//!
//! What is open at the limit is closed after the send.
//!
//! Every target is sized at the reference stake. The stake is the config's `[trade] risk`, multiple
//! 1, of the dataset balance as a constant equity. It is converted into the P&L currency at the
//! rates cached at the decision (`Rates::convert`) and sized by Nautilus' fixed-risk sizer
//! (`orders::Trade::size`). One R is the stop's distance, or a time-only target's ATR. The unit,
//! the payoff features and the sent size are all at that size, so a row and its payoff features
//! are priced alike in training and live. No equity is read.
//!
//! Exits are `take_profit` and `stop`, away from the decision's price (`EntryQuote`). Each is a
//! `Distance` in basis points or in multiples of Nautilus' `AverageTrueRange`. Each lands on the
//! instrument's nearest tick, a tie away from the price. No target opens if:
//!
//! - An exit is on the price.
//! - A size rounds down to zero.
//! - The ATR is not yet initialized or is nought.
//! - Under a `realized_vol` label, its trailing realized volatility holds fewer steps than its
//!   window or is nought (`TargetVol`).
//!
//! `AverageTrueRange::new` builds the ATR as the config is validated, so an argument Nautilus
//! refuses panics at load. The ATR reads Nautilus' bars of the instrument at `bar_interval` (the
//! decision cadence if omitted, refused under a minute). They are built from the first of these
//! (`TargetConfig::atr_bars`):
//!
//! - Quote mids.
//! - Trade last prices.
//! - A composite bar type over the strategy's source bars.
//!
//! A decision reads only bars closed through its grid time, including a coincident close. A
//! backtest replays a source bar stamped at its close before the timer that closes the cadence bar
//! at that instant. Temporary: no bar is registered with Nautilus, until Nautilus holds and orders
//! updates (helix-trader#16 and helix-trader#46).
//!
//! A feature formed over the bracket (`model::features::OverBracket`) reads its width
//! (`BracketWidth`) on the ATR that the setter runs on (`TargetSetter::sharing`). The handle reads
//! a decision's features and sets its target in one event, so the width is the one the target is
//! set at.
//!
//! A client order id is `D{n}-{L|S}-{E|TP|SL}`: the decision's number in the run, long or short,
//! entry, take profit or stop. The outcome is read from Nautilus' events alone, so the only state
//! of our own is the rows being assembled. The setter gets the run's commission
//! (`backtest::Commission`) in every mode.
//!
//! The names of the payoff features (`PayoffFeature`) are written here alone
//! (`TargetConfig::payoff_names`), in the order of the values.
//!
//! Under a `realized_vol` label (`config::RealizedVolLabel`), the setter holds the label's trailing
//! estimator beside the ATR, read from the series `TargetConfig::vol_series` picks by the ATR's
//! rule, and reads `σ_base` at each decision. In a dataset run the targets also open a forward
//! estimator at each decision, over `[t, t + limit]`, and set an alert at its end. The row's
//! columns (`RealizedVolColumns`) are each σ over the decision's `r`, its one R before it goes on a
//! tick over the reference price (`BaseVol`).
//!
//! Once both sides have an outcome, and under a `realized_vol` label once the horizon's alert has
//! fired too, the decision's `TargetRow` is published on the message bus, settled at the later of
//! its last close and its horizon's end. A decision is unsettled if:
//!
//! - The venue rejects its order.
//! - Its entry has not filled by its time limit.
//! - Its positions are open at the stop.
//!
//! An unsettled decision is logged and gets no row. An order that the risk engine denies
//! (`on_order_denied`), or a side whose reference size rounds to none (`NoTarget::NoSize`, in
//! `open`), fails the run. A stake the balance cannot carry is the config's fault, and a missing
//! row would bias the training.
//!
//! `TargetSetter::at` sets a target for a dataset run and a trading strategy alike. A unit and a
//! payoff have a worth only on a linear instrument, with a commission charged in the P&L currency
//! (which is not converted). `Targets::start` refuses:
//!
//! - An inverse instrument.
//! - Another commission currency.
//! - A balance that the pairs do not convert into the P&L currency.
//!
//! Live, the setter errors at each decision. A decision with no rate sets no target
//! (`NoTarget::NoRate`).
//!
//! A quote at the same nanosecond as a time alert reaches the venue first, so an exit hit at the
//! time limit counts as inside the window. On bars alone the venue replays each bar's open, high,
//! low and close:
//!
//! - An entry fills at the last close.
//! - A take profit fills at its limit.
//! - A stop fills at its trigger when the bar moves through it after its open. It fills at the open
//!   when the bar opens beyond it (a sell stop at 100 fills at 90 on a bar opening at 90).
//!
//! Bars-only targets are as optimistic as bars-only backtests.

use std::{
    any::Any,
    cell::RefCell,
    collections::BTreeMap,
    fmt::{Debug, Display, Write as _},
    rc::Rc,
    sync::Arc,
};

use anyhow::Context;
use jiff::SignedDuration;
use nautilus_common::{
    actor::{
        DataActor, DataActorNative,
        indicators::{ActorIndicator, SharedActorIndicator},
    },
    cache::CacheApi,
    config::{ConfigError, ConfigErrorCollector, ConfigResult},
    timer::TimeEvent,
};
use nautilus_core::{DurationNanos, UnixNanos};
use nautilus_indicators::{indicator::Indicator, volatility::atr::AverageTrueRange};
use nautilus_model::{
    data::{
        Bar, BarSpecification, BarType, CustomData, CustomDataTrait, DataType, HasTsInit,
        NautilusDataType, QuoteTick, TradeTick,
    },
    enums::{AggregationSource, BarAggregation, OrderSide, PriceType},
    events::{OrderCanceled, OrderDenied, OrderRejected, PositionClosed},
    identifiers::{ClientOrderId, InstrumentId, StrategyId},
    instruments::{Instrument, InstrumentAny},
    orders::Order,
    types::{Currency, Money, Price, Quantity},
};
use nautilus_trading::strategy::{Strategy, StrategyNative};
use rust_decimal::{Decimal, prelude::ToPrimitive};
use serde::{Deserialize, Serialize};
use ustr::Ustr;

use super::{
    config::RealizedVolLabel,
    dataset::DatasetVenue,
    decide::{self, DecisionRule, FeatureRow},
    features::Fingerprint,
    handle::SettledRows,
    realized_vol::{ForwardVol, NoVol, RealizedVol, TickSource, TrailingVol},
};
use crate::{
    backtest::{self, Commission},
    strategy::{
        AtrArgs, IndicatorArgs, TradedInstrument,
        conversions::{Conversions, Rates},
        orders::{self, Bracket, Exits, OrderIds, Trade, worth},
        requirements::{DataRequirements, TickSeries},
        risk::{R, Risk, Stake},
        warmup::{self, Warmup},
    },
};

/// The target of each decision on one instrument, at the reference stake.
///
/// A strategy's TOML has the `Target` alone (`Target::trading`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, bon::Builder)]
#[serde(deny_unknown_fields)]
pub struct TargetConfig {
    /// The instrument the target trades.
    pub instrument_id: InstrumentId,
    /// The config's `[trade] risk`: the reference stake, multiple 1, of the dataset balance.
    pub risk: Risk,
    /// The config's `[trade] conversions`, which convert the dataset balance into the P&L currency.
    /// None if it lists none, and then a manifest leaves it out.
    #[serde(default, skip_serializing_if = "Conversions::is_empty")]
    #[builder(default)]
    pub conversions: Conversions,
    /// How its trades end.
    pub spec: Target,
}

/// How a decision's trades end, as a strategy's TOML has it.
///
/// A bracket target is
/// `{ bracket = { take_profit = { atr = 2.0 }, stop = { bps = 20 } }, limit = "2h" }`. A time-only
/// target is `{ limit = "2h", atr = { period = 14 } }`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, bon::Builder)]
#[serde(deny_unknown_fields)]
pub struct Target {
    /// Its exits, if it has them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bracket: Option<BracketSpec>,
    /// How long after the decision the target closes whatever is still open.
    pub limit: SignedDuration,
    /// The ATR of a time-only target. Its value, taken as a stop's distance, is the unit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[builder(into)]
    pub atr: Option<TargetAtrConfig>,
}

/// Target-specific bar selection alongside the Nautilus indicator arguments.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetAtrConfig {
    /// Nautilus' ATR arguments. The period counts completed bars of this interval.
    #[serde(flatten)]
    pub args: AtrArgs,
    /// The fixed length of each ATR bar, or the decision cadence when omitted, which must then be
    /// a minute or more. A distinct interval may not close another bar within the decision timer's
    /// margin.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bar_interval: Option<SignedDuration>,
}

impl From<AtrArgs> for TargetAtrConfig {
    fn from(args: AtrArgs) -> Self {
        Self {
            args,
            bar_interval: None,
        }
    }
}

/// A target's exits, each a distance from the decision's price.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BracketSpec {
    /// How far the take profit is, in the side's favor.
    pub take_profit: Distance,
    /// How far the stop is, against the side.
    pub stop: Distance,
    /// The ATR that the `atr` distances are multiples of, if not `DEFAULT_ATR`. Set only with a
    /// distance in ATRs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub atr: Option<TargetAtrConfig>,
}

/// How far an exit is from the decision's price.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Distance {
    /// Basis points of the decision's price, `{ bps = 20 }`.
    #[serde(rename = "bps")]
    BasisPoints(Decimal),
    /// Multiples of the target's average true range at the decision, `{ atr = 1.5 }`.
    #[serde(rename = "atr")]
    Atr(Decimal),
}

/// The ATR of a bracket without an `atr` table.
///
/// It is Nautilus' `AverageTrueRange` of Wilder's 14 bars, with Nautilus' defaults for the other
/// arguments.
pub const DEFAULT_ATR: AtrArgs = AtrArgs {
    period: 14,
    ma_type: None,
    use_previous: None,
    value_floor: None,
};

/// The shortest decision cadence an ATR without a `bar_interval` takes its bars at. Shorter bars
/// give an ATR inside the spread, and so a stop the venue rejects.
const SHORTEST_DECISION_BARS: SignedDuration = SignedDuration::from_mins(1);

const ATR_UNITS: [BarAggregation; 5] = [
    BarAggregation::Day,
    BarAggregation::Hour,
    BarAggregation::Minute,
    BarAggregation::Second,
    BarAggregation::Millisecond,
];

/// The series of the traded instrument a `realized_vol` label reads (`TargetConfig::vol_series`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VolSeries {
    /// Its quotes' mids or its trades' prices.
    Ticks(TickSource),
    /// The strategy's own bars of it, by their highs and lows.
    Bars(BarType),
}

/// The ATR a target runs, with `args` on bars of `bar_type` (`TargetConfig::atr_bars`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AtrBars {
    pub bar_type: BarType,
    pub args: AtrArgs,
}

/// How a target's position was closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum Exit {
    TakeProfit,
    Stop,
    /// At its time limit.
    Time,
}

/// The outcome of a target on one side.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct Outcome {
    /// The position's realized P&L, net of its commissions.
    pub pnl: Money,
    /// The position's commissions, in the P&L currency (Nautilus' `Position::commissions`).
    pub commission: Money,
    pub exit: Exit,
    /// The unit of the side's payoff, as the decision set it (`SideTarget::unit`).
    pub unit: Money,
}

/// The outcome of a decision's target on each side.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct Outcomes {
    pub long: Outcome,
    pub short: Outcome,
}

/// A settled decision, published on the message bus.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct TargetRow {
    /// The decision, as `decide` published it.
    pub decision: FeatureRow,
    /// The payoff features of each side's target (`SideTarget::payoff`).
    pub payoff: PerSide<Vec<f64>>,
    /// The target's outcomes.
    pub outcomes: Outcomes,
    /// The columns of a `realized_vol` label, if the targets measure one.
    pub volatility: Option<RealizedVolColumns>,
    /// When the last of its positions closed or, under a `realized_vol` label, its horizon ended,
    /// the later of the two.
    pub settled_at: UnixNanos,
}

/// The columns of a `realized_vol` label at a decision, each a realized volatility in units of its
/// one R (`BaseVol`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct RealizedVolColumns {
    /// `σ_fwd` over the decision's horizon, `[t, t + limit]`.
    pub realized_vol: R,
    /// `σ_base` over the trailing window at the decision.
    pub base_vol: R,
}

/// The targets of a strategy's decisions, shared as an `Rc`.
///
/// The strategy calls `open` at each decision. It hands its order, position and time events to the
/// methods of the same names.
pub struct Targets {
    config: TargetConfig,
    setter: TargetSetter,
    state: RefCell<State>,
}

#[derive(Default)]
struct State {
    next: u64,
    open: BTreeMap<u64, Decision>,
}

struct Decision {
    row: FeatureRow,
    payoff: PerSide<Vec<f64>>,
    units: PerSide<Money>,
    outcomes: BTreeMap<Side, Outcome>,
    /// When the latest of its positions closed.
    closed_at: UnixNanos,
    /// Under a `realized_vol` label, its `σ_base` and horizon (`Horizon`).
    horizon: Option<Horizon>,
}

/// A decision's horizon under a `realized_vol` label, measured by its targets' forward estimator.
#[derive(Debug, Clone, Copy)]
struct Horizon {
    base: BaseVol,
    /// `t + limit`, when the forward estimator's horizon ends.
    end: UnixNanos,
    /// Whether the horizon's alert has fired.
    passed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct DecisionSide {
    decision: u64,
    side: Side,
}

/// A side of a target, and of a model: the long or the short, `"long"` or `"short"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Side {
    Long,
    Short,
}

/// A value for each side.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct PerSide<T> {
    pub long: T,
    pub short: T,
}

impl<T> PerSide<T> {
    /// The value of `side`.
    #[must_use]
    pub const fn of(&self, side: Side) -> &T {
        match side {
            Side::Long => &self.long,
            Side::Short => &self.short,
        }
    }

    /// Applies `f` to each side's value.
    pub fn map<U>(self, mut f: impl FnMut(T) -> U) -> PerSide<U> {
        PerSide {
            long: f(self.long),
            short: f(self.short),
        }
    }

    /// A reference to each side's value.
    #[must_use]
    pub const fn as_ref(&self) -> PerSide<&T> {
        PerSide {
            long: &self.long,
            short: &self.short,
        }
    }
}

/// A target as a decision sets it on one side (`TargetSetter::at`).
///
/// - `one_r` is the price distance of one R.
/// - `equity` is the dataset balance in the P&L currency at the decision's rate.
/// - `unit` is what one R is worth on the trade's size.
#[derive(Debug, Clone, PartialEq)]
pub struct SideTarget {
    pub reference: Price,
    pub bracket: Option<Bracket>,
    pub time_limit: SignedDuration,
    pub one_r: Decimal,
    pub equity: Money,
    pub unit: Money,
    pub payoff: Vec<f64>,
}

/// The target of each side at a decision (`TargetSetter::at`), and its `σ_base` under a
/// `realized_vol` label.
#[derive(Debug, Clone, PartialEq)]
pub struct DecisionTargets {
    pub sides: PerSide<SideTarget>,
    pub base_vol: Option<BaseVol>,
}

/// A decision's trailing realized volatility `σ_base`, with `r`, its one R over its reference
/// price, by which a realized volatility of the decision is in units of one R.
///
/// One R is the target's distance before it goes on a tick, the stop's in ATRs or basis points, or
/// the ATR for a time-only target, the same for both sides. So a volatility over one R reads how
/// wide a move is against the trade's exits.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BaseVol {
    sigma: RealizedVol,
    /// `r`, positive.
    unit: f64,
}

impl BaseVol {
    /// `σ_base / r`.
    #[must_use]
    pub fn in_r(&self) -> R {
        self.over_one_r(self.sigma)
    }

    /// `sigma / r`, a realized volatility of the decision in units of its one R.
    #[must_use]
    pub fn over_one_r(&self, sigma: RealizedVol) -> R {
        R::new(sigma.as_f64() / self.unit)
    }
}

/// A payoff feature of a side's target (`SideTarget::payoff`), in money over the side's unit.
///
/// The side enters at the ask (long) or bid (short), and leaves at once at the bid (long) or ask
/// (short); without a quote, both are the target's price. `c(p)` is the commission on a fill of
/// the side's size at `p` (`Commission::cost`). For a long with take profit `up` and stop `down`:
///
/// - `TakeProfit` is the take profit's R: (up − ask − c(ask) − c(up)) / unit.
/// - `StopLoss` is the stop's nominal loss, before any overshoot:
///   (ask − down + c(ask) + c(down)) / unit.
/// - `SpreadCost` is the round trip's spread: (ask − bid) / unit, nought without a quote.
/// - `CommissionCost` is the round trip's commission, entering and leaving at once:
///   (c(ask) + c(bid)) / unit.
///
/// A short mirrors them: its take profit is below, its stop is above, it enters at the bid and
/// leaves at the ask. A spread and a commission move apart, with liquidity and with the price over
/// the unit, so they are two features: one sum of both would hold different drags at one value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayoffFeature {
    TakeProfit,
    StopLoss,
    SpreadCost,
    CommissionCost,
}

/// Why a decision sets no target (`TargetSetter::at`). It displays its cause whole, for each caller
/// to frame by its own policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoTarget {
    /// The target's ATR on bars of this type is not yet initialized.
    ColdAtr(BarType),
    /// The target's ATR on bars of this type is nought.
    FlatAtr(BarType),
    /// The trailing realized volatility of a `realized_vol` label on this series holds fewer
    /// steps than its window (`realized_vol::NoVol::Cold`).
    ColdVol(VolSeries),
    /// The trailing realized volatility on this series is nought, as on a frozen feed
    /// (`realized_vol::NoVol::Flat`).
    FlatVol(VolSeries),
    /// The instrument has no price yet to set it from.
    NoPrice(InstrumentId),
    /// An exit is on the decision's price, `reference`.
    ExitOnPrice {
        instrument_id: InstrumentId,
        reference: Price,
    },
    /// The dataset balance has no rate into `pnl`, the instrument's P&L currency, at `rates`.
    /// Either no pair reaches it or none is cached yet (`Rates::convert`).
    NoRate {
        instrument_id: InstrumentId,
        balance: Money,
        pnl: Currency,
        rates: Rates,
    },
    /// The reference stake of the dataset balance buys none of the instrument on this side. Its
    /// one R is worth more than the stake on its size increment.
    NoSize {
        instrument_id: InstrumentId,
        side: Side,
        one_r: Decimal,
        stake: Stake,
        balance: Money,
    },
}

impl Display for NoTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ColdAtr(bar_type) => write!(f, "the ATR of {bar_type} is not initialized"),
            Self::FlatAtr(bar_type) => write!(f, "the ATR of {bar_type} is nought"),
            Self::ColdVol(series) => write!(
                f,
                "the trailing realized volatility on {series} holds fewer steps than its window"
            ),
            Self::FlatVol(series) => {
                write!(f, "the trailing realized volatility on {series} is nought")
            }
            Self::NoPrice(instrument_id) => {
                write!(f, "no price of {instrument_id} to set its targets from")
            }
            Self::ExitOnPrice {
                instrument_id,
                reference,
            } => write!(
                f,
                "an exit of the target is on the price {reference} of {instrument_id}"
            ),
            Self::NoRate {
                instrument_id,
                balance,
                pnl,
                rates,
            } => write!(
                f,
                "the dataset balance {balance} has no rate into {pnl}, the currency of the P&L \
                 of {instrument_id}, at {rates}"
            ),
            Self::NoSize {
                instrument_id,
                side,
                one_r,
                stake,
                balance,
            } => write!(
                f,
                "at the reference stake of {stake} of the dataset balance {balance}, the {} of \
                 {instrument_id} rounds down to zero, its one R of {one_r} worth more than the \
                 stake on its size increment",
                side.name()
            ),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Leg {
    Entry,
    TakeProfit,
    Stop,
}

impl TargetConfig {
    // panics-doc-ok (transitive via AverageTrueRange::new)
    /// Reports every violation of the target under its `[model]` field.
    ///
    /// Several violations come as one `ConfigError::Multiple`.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - A distance or the limit is not positive.
    /// - An `atr` table is used by no distance, is missing from a time-only target, or is beside a
    ///   bracket.
    /// - An ATR has no bars at the cadence of `rule` (see `atr_bars`).
    ///
    /// # Panics
    ///
    /// Panics if Nautilus refuses an argument of the target's ATR.
    pub fn validate(
        &self,
        rule: DecisionRule,
        requirements: &DataRequirements,
    ) -> ConfigResult<()> {
        let mut errors = ConfigErrorCollector::new();
        let spec = self.spec;
        errors.check(
            spec.bracket.is_none_or(|bracket| {
                bracket.take_profit.value() > Decimal::ZERO && bracket.stop.value() > Decimal::ZERO
            }),
            ConfigError::invalid_value(
                "model.target.bracket",
                "the target's take profit and stop must be positive",
            ),
        );
        errors.check(
            spec.limit.is_positive(),
            ConfigError::invalid_value(
                "model.target.limit",
                format!("the target's limit {:#} is not positive", spec.limit),
            ),
        );
        errors.check(
            spec.bracket
                .is_none_or(|bracket| bracket.uses_atr() || bracket.atr.is_none()),
            ConfigError::invalid_value(
                "model.target.bracket.atr",
                "the target has an ATR no distance uses",
            ),
        );
        errors.check(
            spec.bracket.is_some() || spec.atr.is_some(),
            ConfigError::invalid_value(
                "model.target.atr",
                "the time-only target declares no ATR, `atr = { period = 14 }`: its unit, \
                 which its trades' P&L is read over, is its ATR's worth as a stop's distance",
            ),
        );
        errors.check(
            spec.bracket.is_none() || spec.atr.is_none(),
            ConfigError::invalid_value(
                "model.target.atr",
                "the target has a bracket, whose ATR is its own, `model.target.bracket.atr`",
            ),
        );
        let atr = |result: anyhow::Result<()>| {
            result.map_err(|e| ConfigError::invalid_value(spec.atr_field(), format!("{e:#}")))
        };

        if let Some(args) = spec.atr_args() {
            // Nautilus checks the arguments as it builds the ATR
            errors.collect(atr(args.args.build().map(drop)));
        }
        errors.collect(atr(self.atr_bars(rule, requirements).map(drop)));
        errors.into_result()
    }

    /// Returns the target's ATR for decisions on `rule` with `requirements`, if it has one.
    ///
    /// The ATR's bars are Nautilus' internal bars of the instrument at its ATR interval. They come
    /// from the first of these:
    ///
    /// - The instrument's quotes, as their mids: `XAUUSD.ICMARKETS-15-MINUTE-MID-INTERNAL`.
    /// - Its trades, as their last prices.
    /// - Its source bars (`DataRequirements::source_bars`), as a composite bar type. This is the
    ///   longest one whose length the interval is a whole multiple of, the first at a tie.
    ///
    /// The step is the interval in its largest whole unit, from days to milliseconds.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The ATR has no `bar_interval` and the decision cadence is under a minute
    ///   (`SHORTEST_DECISION_BARS`).
    /// - Nautilus builds no bars of the interval (a step must divide the next unit,
    ///   `BarSpecification::new_checked`).
    /// - The strategy reads neither quotes, trades nor bars of the instrument.
    /// - On bars alone, the interval is a whole multiple of none of them.
    pub fn atr_bars(
        &self,
        rule: DecisionRule,
        requirements: &DataRequirements,
    ) -> anyhow::Result<Option<AtrBars>> {
        let Some(config) = self.spec.atr_args() else {
            return Ok(None);
        };
        let DecisionRule::Every(default_interval) = rule;
        let cadence = config.bar_interval.unwrap_or(default_interval);
        let setting = if config.bar_interval.is_some() {
            "bar interval"
        } else {
            "decision cadence"
        };
        anyhow::ensure!(
            cadence.is_positive(),
            "the target's ATR {setting} {cadence:#} is not positive"
        );
        anyhow::ensure!(
            config.bar_interval.is_some() || cadence >= SHORTEST_DECISION_BARS,
            "the target's ATR would take its bars at the decision cadence {cadence:#}, under \
             {SHORTEST_DECISION_BARS:#}: bars this short give an ATR inside the spread, so set \
             its `bar_interval`"
        );
        let nanos = cadence.as_nanos();
        if cadence != default_interval && default_interval.is_positive() {
            // Both timers have the same build delay, so the smallest positive gap from a decision
            // to a bar close is the greatest common divisor of their periods.
            let (mut gap, mut remainder) = (nanos, default_interval.as_nanos());
            while remainder != 0 {
                (gap, remainder) = (remainder, gap % remainder);
            }
            anyhow::ensure!(
                gap > decide::DECISION_MARGIN.as_nanos(),
                "the target's ATR bar interval {cadence:#} can close after a decision on \
                 cadence {default_interval:#} but within its timer margin {:#}",
                decide::DECISION_MARGIN
            );
        }
        let Some((aggregation, step)) = ATR_UNITS
            .into_iter()
            .map(|aggregation| {
                let unit = BarSpecification::new(1, aggregation, PriceType::Last).timedelta();
                (aggregation, unit.as_nanos())
            })
            .find(|(_, unit)| nanos % unit == 0)
            .map(|(aggregation, unit)| (aggregation, nanos / unit))
        else {
            anyhow::bail!(
                "the target's ATR has no bars of the {setting} {cadence:#}, not whole \
                 milliseconds"
            );
        };
        let spec = |price_type| {
            usize::try_from(step)
                .map_err(anyhow::Error::from)
                .and_then(|step| BarSpecification::new_checked(step, aggregation, price_type))
                .with_context(|| {
                    format!("the target's ATR has no bars of the {setting} {cadence:#}")
                })
        };
        let traded = self.instrument_id;
        let bar_type = if let Some(source) = self.ticks_read(requirements) {
            let price_type = match source {
                TickSource::Quotes => PriceType::Mid,
                TickSource::Trades => PriceType::Last,
            };
            BarType::new(traded, spec(price_type)?, AggregationSource::Internal)
        } else {
            let sources: Vec<BarType> = requirements
                .source_bars()
                .into_iter()
                .filter(|source| source.instrument_id() == traded)
                .collect();
            anyhow::ensure!(
                !sources.is_empty(),
                "the target's ATR has no bars of {traded} to be built from: the strategy reads \
                 neither its quotes, its trades nor its bars"
            );
            let Some(source) = longest_dividing(&sources, cadence) else {
                let sources: Vec<String> = sources.iter().map(ToString::to_string).collect();
                anyhow::bail!(
                    "the target's ATR has no bars of the {setting} {cadence:#}: it is \
                     not a whole multiple of the bars of {traded} the strategy reads, {}",
                    sources.join(", ")
                );
            };
            let of = source.spec();
            BarType::new_composite_checked(
                traded,
                spec(of.price_type)?,
                AggregationSource::Internal,
                of.step.get(),
                of.aggregation,
                source.aggregation_source(),
            )?
        };
        Ok(Some(AtrBars {
            bar_type,
            args: config.args,
        }))
    }

    /// The ticks of the traded instrument its ATR's bars and its realized volatility are read
    /// from: its quotes if the strategy reads them, else its trades, else none, which is bars
    /// alone. A strategy reads the ticks it reads as they are and those its internal bars are
    /// built from (`DataRequirements::catalog_keys`).
    fn ticks_read(&self, requirements: &DataRequirements) -> Option<TickSource> {
        let series = requirements.catalog_keys();
        let reads = |data| series.contains(&(data, self.instrument_id.to_string()));
        if reads(NautilusDataType::QuoteTick) {
            Some(TickSource::Quotes)
        } else if reads(NautilusDataType::TradeTick) {
            Some(TickSource::Trades)
        } else {
            None
        }
    }

    /// Returns the series a `realized_vol` label reads of the traded instrument, by the rule
    /// `atr_bars` picks its series by: its quotes, else its trades, else the strategy's own bars of
    /// it.
    ///
    /// On bars alone, those are the shortest bars of the strategy's bar types
    /// (`DataRequirements::bar_types`) whose fixed length divides the limit at least twice. The
    /// warmup feeds them as the strategy's own (`Warmup::feeding`), and no composite is built,
    /// which would add its build delay to every decision.
    ///
    /// # Errors
    ///
    /// Returns an error if the strategy reads neither quotes nor trades of the instrument and none
    /// of its bars of it divide the limit at least twice.
    pub fn vol_series(&self, requirements: &DataRequirements) -> anyhow::Result<VolSeries> {
        if let Some(source) = self.ticks_read(requirements) {
            return Ok(VolSeries::Ticks(source));
        }
        let (traded, limit) = (self.instrument_id, self.spec.limit.as_nanos());
        let dividing = |bar_type: &&BarType| {
            let spec = bar_type.spec();
            let length = spec.timedelta().as_nanos();
            bar_type.instrument_id() == traded
                && ATR_UNITS.contains(&spec.aggregation)
                && length > 0
                && limit % length == 0
                && limit / length >= 2
        };
        let shortest = requirements
            .bar_types
            .iter()
            .filter(dividing)
            .min_by_key(|bar_type| bar_type.spec().timedelta());
        let Some(bar_type) = shortest else {
            let read: Vec<String> = requirements
                .bar_types
                .iter()
                .filter(|bar_type| bar_type.instrument_id() == traded)
                .map(ToString::to_string)
                .collect();
            anyhow::bail!(
                "the strategy reads neither quotes nor trades of {traded}, and none of its bars \
                 of it divides the target's limit {:#} at least twice, which on bars alone the \
                 realized volatility is read from: it reads {}",
                self.spec.limit,
                if read.is_empty() {
                    "no bars of it".to_string()
                } else {
                    read.join(", ")
                }
            );
        };
        Ok(VolSeries::Bars(*bar_type))
    }

    /// Returns the trailing estimator of `label` (`realized_vol::TrailingVol`) on its series
    /// (`vol_series`), over the target's limit.
    ///
    /// # Errors
    ///
    /// Returns an error if `vol_series` does, or the estimator refuses the steps or the window
    /// (`TrailingVol::ticks`, `TrailingVol::bars`).
    pub fn trailing_vol(
        &self,
        label: &RealizedVolLabel,
        requirements: &DataRequirements,
    ) -> anyhow::Result<(VolSeries, TrailingVol)> {
        let series = self.vol_series(requirements)?;
        let limit = self.spec.limit;
        let estimator = match series {
            VolSeries::Ticks(source) => TrailingVol::ticks(
                source,
                limit,
                label.sub_intervals_on_ticks(),
                label.trailing,
            ),
            VolSeries::Bars(bar_type) => {
                TrailingVol::bars(bar_type.spec().timedelta(), limit, label.trailing)
            }
        }?;
        Ok((series, estimator))
    }

    /// The config as the fingerprint reads it.
    ///
    /// The pairs are included only if the config has any. So a config with none keeps the keys of
    /// stores made before configs could list pairs.
    fn fingerprint_part(&self, atr: Option<AtrBars>) -> anyhow::Result<String> {
        let atr = atr
            .map(|atr| anyhow::Ok(format!("{} on bars of {}", atr.args.build()?, atr.bar_type)))
            .transpose()?;
        let exits = self
            .spec
            .bracket
            .map(|bracket| format!("take profit {} stop {}", bracket.take_profit, bracket.stop));
        let mut part = format!(
            "{} risk {} exits {exits:?} limit {} ns atr {atr:?}",
            self.instrument_id,
            self.risk,
            self.spec.limit.as_nanos()
        );

        if !self.conversions.is_empty() {
            let pairs: Vec<String> = self
                .conversions
                .pairs()
                .iter()
                .map(ToString::to_string)
                .collect();
            write!(part, " conversions [{}]", pairs.join(", "))?;
        }
        Ok(part)
    }

    /// The names of its payoff features, in the order of a side's values.
    #[must_use]
    pub fn payoff_names(&self) -> Vec<String> {
        self.spec
            .payoff_features()
            .iter()
            .map(|feature| feature.name().to_string())
            .collect()
    }

    /// The longest time a decision's target stays open, which is its limit.
    ///
    /// A time close fills at once on a venue without latency, else the delay later
    /// (`dataset::DatasetVenue`).
    #[must_use]
    pub const fn settles_within(&self) -> SignedDuration {
        self.spec.limit
    }

    /// Returns the width of its bracket (see `BracketWidth`).
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The target has no bracket.
    /// - Its take profit and stop are not one distance.
    /// - Its ATR has no bars (see `atr_bars`).
    pub fn width(
        &self,
        rule: DecisionRule,
        requirements: &DataRequirements,
    ) -> anyhow::Result<BracketWidth> {
        let Some(bracket) = self.spec.bracket else {
            anyhow::bail!("the target has no bracket to have a width");
        };
        anyhow::ensure!(
            bracket.take_profit == bracket.stop,
            "the target's take profit, {}, and stop, {}, are not one distance: its bracket has \
             no one width",
            bracket.take_profit,
            bracket.stop
        );
        let atr = self.atr_bars(rule, requirements)?;
        Ok(BracketWidth {
            distance: bracket.stop,
            atr: atr.map(TargetAtr::new).transpose()?.map(Rc::new),
            limit: self.spec.limit,
            rule,
            delay: warmup::bar_build_delay(&requirements.bar_types),
        })
    }
}

impl Target {
    /// The target trading `traded` at `risk` through `conversions`.
    #[must_use]
    pub fn trading(
        self,
        traded: &TradedInstrument,
        risk: Risk,
        conversions: Conversions,
    ) -> TargetConfig {
        TargetConfig {
            instrument_id: traded.instrument_id,
            risk,
            conversions,
            spec: self,
        }
    }

    /// The target's ATR.
    ///
    /// With a bracket, it is the bracket's `atr` table, else `DEFAULT_ATR`. Time only, it is the
    /// target's own.
    fn atr_args(&self) -> Option<TargetAtrConfig> {
        match self.bracket {
            Some(bracket) => bracket
                .uses_atr()
                .then(|| bracket.atr.unwrap_or_else(|| DEFAULT_ATR.into())),
            None => self.atr,
        }
    }

    /// The `[model]` field that declares the target's ATR.
    #[must_use]
    pub const fn atr_field(&self) -> &'static str {
        match self.bracket {
            Some(_) => "model.target.bracket.atr",
            None => "model.target.atr",
        }
    }

    const fn payoff_features(&self) -> &'static [PayoffFeature] {
        match self.bracket {
            Some(_) => &[
                PayoffFeature::TakeProfit,
                PayoffFeature::StopLoss,
                PayoffFeature::SpreadCost,
                PayoffFeature::CommissionCost,
            ],
            None => &[PayoffFeature::SpreadCost, PayoffFeature::CommissionCost],
        }
    }
}

impl PayoffFeature {
    /// Its name, in a dataset's and a model's feature names.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::TakeProfit => "take_profit_r",
            Self::StopLoss => "stop_loss_r",
            Self::SpreadCost => "spread_r",
            Self::CommissionCost => "commission_r",
        }
    }
}

impl BracketSpec {
    fn uses_atr(&self) -> bool {
        [self.take_profit, self.stop]
            .iter()
            .any(|distance| matches!(distance, Distance::Atr(_)))
    }
}

impl Distance {
    fn value(self) -> Decimal {
        match self {
            Self::BasisPoints(value) | Self::Atr(value) => value,
        }
    }

    fn length(self, reference: Decimal, atr: Option<Decimal>) -> Decimal {
        match self {
            Self::BasisPoints(bps) => reference * bps / Decimal::from(10_000),
            Self::Atr(multiple) => atr.expect("a validated target has its ATR") * multiple,
        }
    }
}

impl Display for Distance {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BasisPoints(bps) => write!(f, "{bps} bps"),
            Self::Atr(multiple) => write!(f, "{multiple} atr"),
        }
    }
}

// panics-doc-ok (transitive via Distance::length)
/// Returns the take profit and stop of each side of `bracket`, each on the nearest tick of
/// `instrument`. Returns none if an exit rounds onto `reference`.
///
/// # Errors
///
/// Returns an error if:
/// - `atr` is not finite.
/// - An exit is outside the instrument's prices.
///
/// # Panics
///
/// Panics if a distance is in ATRs and `atr` is none.
fn exits(
    bracket: BracketSpec,
    instrument: &InstrumentAny,
    reference: Decimal,
    atr: Option<f64>,
) -> anyhow::Result<Option<PerSide<Bracket>>> {
    let atr = atr.map(atr_decimal).transpose()?;
    let take_profit = bracket.take_profit.length(reference, atr);
    let stop = bracket.stop.length(reference, atr);
    let of = |side: Side| -> anyhow::Result<Bracket> {
        let favor = side.sign();
        Ok(Bracket {
            take_profit: orders::nearest_tick(instrument, reference + favor * take_profit, favor)?,
            stop_loss: orders::nearest_tick(instrument, reference - favor * stop, -favor)?,
        })
    };
    let exits = PerSide {
        long: of(Side::Long)?,
        short: of(Side::Short)?,
    };
    let off_reference = [exits.long, exits.short].iter().all(|bracket| {
        bracket.take_profit.as_decimal() != reference && bracket.stop_loss.as_decimal() != reference
    });
    Ok(off_reference.then_some(exits))
}

/// Converts the ATR value `atr` to the decimal that the distances take.
///
/// # Errors
///
/// Returns an error if `atr` has no decimal form (it is not finite).
fn atr_decimal(atr: f64) -> anyhow::Result<Decimal> {
    Decimal::try_from(atr).with_context(|| format!("the ATR {atr}"))
}

/// Of `sources`, the longest bars whose length `cadence` is a whole multiple of, the first at a
/// tie. Bars of no fixed length (ticks, volumes, months) divide no cadence.
fn longest_dividing(sources: &[BarType], cadence: SignedDuration) -> Option<BarType> {
    let length = |source: &BarType| {
        let spec = source.spec();
        ATR_UNITS
            .contains(&spec.aggregation)
            .then(|| spec.timedelta())
    };
    sources
        .iter()
        .filter_map(|source| length(source).map(|length| (*source, length)))
        .filter(|(_, length)| cadence.as_nanos() % length.as_nanos() == 0)
        .fold(None, |longest, (source, length)| match longest {
            Some((_, kept)) if kept >= length => longest,
            _ => Some((source, length)),
        })
        .map(|(source, _)| source)
}

struct TargetAtr {
    bars: AtrBars,
    indicator: RefCell<AverageTrueRange>,
}

impl TargetAtr {
    fn new(bars: AtrBars) -> anyhow::Result<Self> {
        Ok(Self {
            bars,
            indicator: RefCell::new(bars.args.build()?),
        })
    }

    fn value(&self) -> Option<f64> {
        let indicator = self.indicator.borrow();
        indicator.initialized.then_some(indicator.value)
    }

    fn warmed(self: &Rc<Self>, warmup: Warmup) -> Warmup {
        warmup.building(self.bars.bar_type, Rc::clone(self) as SharedActorIndicator)
    }
}

/// The realized volatility of a `realized_vol` label on the traded instrument's series
/// (`VolSeries`): the trailing estimator a decision reads `σ_base` from, and in a dataset run the
/// forward estimator over each open decision's horizon (`Targets::open`), which no live decision
/// opens.
///
/// The warmup feeds it as it feeds the target's ATR, the history then the live or replayed data
/// (`TargetSetter::warmed`). It reads the series of the traded instrument alone: its quotes or
/// trades, or the bars of its bar type.
struct TargetVol {
    instrument_id: InstrumentId,
    series: VolSeries,
    trailing: RefCell<TrailingVol>,
    /// The forward estimators of the open decisions, by their number.
    forwards: RefCell<BTreeMap<u64, ForwardVol>>,
}

impl TargetVol {
    fn new(
        config: &TargetConfig,
        label: &RealizedVolLabel,
        requirements: &DataRequirements,
    ) -> anyhow::Result<Self> {
        let (series, trailing) = config.trailing_vol(label, requirements)?;
        Ok(Self {
            instrument_id: config.instrument_id,
            series,
            trailing: RefCell::new(trailing),
            forwards: RefCell::new(BTreeMap::new()),
        })
    }

    /// The tick series it reads, if it reads ticks.
    fn ticks(&self) -> Option<TickSeries> {
        match self.series {
            VolSeries::Ticks(source) => Some(self.tick_series(source)),
            VolSeries::Bars(_) => None,
        }
    }

    const fn tick_series(&self, source: TickSource) -> TickSeries {
        TickSeries {
            data: match source {
                TickSource::Quotes => NautilusDataType::QuoteTick,
                TickSource::Trades => NautilusDataType::TradeTick,
            },
            instrument_id: self.instrument_id,
        }
    }

    /// Returns `σ_base` at `at`.
    fn base(&self, at: UnixNanos) -> Result<RealizedVol, NoTarget> {
        self.trailing
            .borrow()
            .value(at)
            .map_err(|no_vol| match no_vol {
                NoVol::Cold => NoTarget::ColdVol(self.series),
                NoVol::Flat => NoTarget::FlatVol(self.series),
            })
    }

    /// Opens the forward estimator of decision `decision`, made at `at`.
    ///
    /// # Panics
    ///
    /// Panics if no tick has been read, which a `σ_base` read at `at` rules out.
    fn open(&self, decision: u64, at: UnixNanos) {
        let forward = self
            .trailing
            .borrow()
            .forward(at)
            .expect("a warm trailing estimator has read a tick");
        self.forwards.borrow_mut().insert(decision, forward);
    }

    /// Closes the forward estimator of `decision`, returning `σ_fwd` over what it read.
    fn close(&self, decision: u64) -> Option<RealizedVol> {
        self.forwards
            .borrow_mut()
            .remove(&decision)
            .map(|forward| forward.value())
    }

    fn warmed(self: &Rc<Self>, warmup: Warmup) -> Warmup {
        let indicator = Rc::clone(self) as SharedActorIndicator;

        match self.series {
            VolSeries::Ticks(source) => {
                warmup.requesting_ticks(&[self.tick_series(source)], indicator)
            }
            VolSeries::Bars(bar_type) => warmup.feeding(&[bar_type], indicator),
        }
    }
}

impl Display for VolSeries {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Ticks(TickSource::Quotes) => f.write_str("its quotes"),
            Self::Ticks(TickSource::Trades) => f.write_str("its trades"),
            Self::Bars(bar_type) => write!(f, "the bars {bar_type}"),
        }
    }
}

/// The width of a target's bracket, before the exits go on ticks (`Distance::length`).
///
/// The bracket's take profit and stop are one distance (`TargetConfig::width`).
pub struct BracketWidth {
    distance: Distance,
    atr: Option<Rc<TargetAtr>>,
    limit: SignedDuration,
    rule: DecisionRule,
    /// How long after their grid times decisions fire, before their margin.
    delay: SignedDuration,
}

impl BracketWidth {
    /// Returns whether the width has a length, which is when its ATR, if any, is initialized.
    #[must_use]
    pub fn initialized(&self) -> bool {
        self.atr.as_ref().is_none_or(|atr| atr.value().is_some())
    }

    /// Returns the width at `reference`, the decision's price, in prices.
    ///
    /// Returns none until the ATR is ready.
    ///
    /// # Panics
    ///
    /// Panics if `reference` is not finite.
    #[must_use]
    pub fn length(&self, reference: f64) -> Option<f64> {
        let atr = match &self.atr {
            None => None,
            Some(atr) => Some(atr_decimal(atr.value()?).expect("the ATR is finite")),
        };
        let reference = Decimal::try_from(reference).expect("a finite reference price");
        let length = self.distance.length(reference, atr);
        Some(length.to_f64().expect("a length in f64"))
    }

    /// The target's time limit.
    #[must_use]
    pub const fn limit(&self) -> SignedDuration {
        self.limit
    }

    /// Returns the grid time of the decision that first reads what is made at `ts`
    /// (`decide::decision_of`).
    #[must_use]
    pub fn decision(&self, ts: UnixNanos) -> UnixNanos {
        decide::decision_of(self.rule, self.delay, ts)
    }
}

impl Debug for BracketWidth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(BracketWidth))
            .field("distance", &self.distance)
            .field("atr", &self.atr.as_ref().map(|atr| atr.bars))
            .field("limit", &self.limit)
            .finish_non_exhaustive()
    }
}

/// Sets the target of a decision on each side, for a dataset run and a trading strategy alike.
///
/// Under a `realized_vol` label it holds the label's trailing estimator beside the ATR, fed and
/// warmed as the ATR is, and reads `σ_base` at each decision (`at`).
pub struct TargetSetter {
    instrument_id: InstrumentId,
    stake: Stake,
    balance: Money,
    rates: Rates,
    spec: Target,
    atr: Option<Rc<TargetAtr>>,
    vol: Option<Rc<TargetVol>>,
    commission: Commission,
}

impl TargetSetter {
    /// Returns the setter for the target of `config`, on an ATR of its own.
    ///
    /// It serves decisions on `rule` for a strategy with `requirements`, in dataset runs on
    /// `venue`.
    ///
    /// # Errors
    ///
    /// Returns an error if the target's ATR has no bars (see `TargetConfig::atr_bars`).
    pub fn new(
        config: &TargetConfig,
        rule: DecisionRule,
        requirements: &DataRequirements,
        venue: &DatasetVenue,
    ) -> anyhow::Result<Self> {
        Self::sharing(config, rule, requirements, venue, None, None)
    }

    /// Like `new`, but on the ATR of `width`, if given, and reading the realized volatility of
    /// `label`, if given. `start` and `warmed` feed that ATR.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The target's ATR has no bars (see `TargetConfig::atr_bars`).
    /// - `width`'s ATR is not the one the target runs. The two differ in arguments or bars, or
    ///   only one of them has an ATR.
    /// - `label`'s trailing estimator has no series or refuses its steps
    ///   (`TargetConfig::trailing_vol`).
    pub fn sharing(
        config: &TargetConfig,
        rule: DecisionRule,
        requirements: &DataRequirements,
        venue: &DatasetVenue,
        width: Option<&BracketWidth>,
        label: Option<&RealizedVolLabel>,
    ) -> anyhow::Result<Self> {
        let bars = config.atr_bars(rule, requirements)?;
        let atr = match width {
            None => bars.map(TargetAtr::new).transpose()?.map(Rc::new),
            Some(width) => {
                let shared = width.atr.as_ref().map(|atr| atr.bars);
                anyhow::ensure!(
                    shared == bars,
                    "the width the features read has the ATR {shared:?}, the target {bars:?}"
                );
                width.atr.clone()
            }
        };
        Ok(Self {
            instrument_id: config.instrument_id,
            stake: Stake::new(config.risk),
            balance: venue.balance,
            rates: config.conversions.rates(),
            spec: config.spec,
            atr,
            vol: label
                .map(|label| TargetVol::new(config, label, requirements))
                .transpose()?
                .map(Rc::new),
            commission: venue.commission,
        })
    }

    /// Returns whether a target can be set as far as its ATR goes, which is when there is no ATR
    /// or it is initialized.
    #[must_use]
    pub fn initialized(&self) -> bool {
        self.atr.as_ref().is_none_or(|atr| atr.value().is_some())
    }

    /// Returns the bar type of the target's ATR, if any. The strategy subscribes to it.
    #[must_use]
    pub fn atr_bar_type(&self) -> Option<BarType> {
        self.atr.as_ref().map(|atr| atr.bars.bar_type)
    }

    /// Returns the tick series of the traded instrument its realized volatility reads, if it reads
    /// ticks. The strategy subscribes to it.
    #[must_use]
    pub fn vol_ticks(&self) -> Option<TickSeries> {
        self.vol.as_ref().and_then(|vol| vol.ticks())
    }

    /// Returns `warmup` extended to build the bars of the target's ATR, if any, and to feed its
    /// realized volatility, if any: requesting its ticks (`Warmup::requesting_ticks`), or feeding
    /// it the strategy's bars (`Warmup::feeding`).
    ///
    /// The warmup's bars reach only the cache. So live, the first decision after a start sets the
    /// stop that a dataset run sets there.
    #[must_use]
    pub fn warmed(&self, warmup: Warmup) -> Warmup {
        let warmup = match &self.atr {
            Some(atr) => atr.warmed(warmup),
            None => warmup,
        };

        match &self.vol {
            Some(vol) => vol.warmed(warmup),
            None => warmup,
        }
    }

    /// Returns the target of each side at a decision of `strategy` at `at`, now, or why none is set
    /// (`NoTarget`).
    ///
    /// Each side is sized at the reference stake of the dataset balance. The balance is converted
    /// at the rates cached now (`Rates::convert`), whatever any account holds. Under a
    /// `realized_vol` label it reads `σ_base` at `at` (`BaseVol`), the decision's scheduled time,
    /// so a live decision reads the steps a dataset run reads.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The instrument is not in the cache.
    /// - Its payoff has no worth (`ensure_payable`).
    /// - Converting the balance overflows.
    /// - An exit or a stop is outside its prices.
    ///
    /// # Panics
    ///
    /// Panics if a time-only target has no ATR, which `TargetConfig::validate` refuses.
    pub fn at<S>(
        &self,
        strategy: &S,
        at: UnixNanos,
    ) -> anyhow::Result<Result<DecisionTargets, NoTarget>>
    where
        S: DataActor + DataActorNative,
    {
        let atr = match &self.atr {
            None => None,
            Some(atr) => match atr.value() {
                None => return Ok(Err(NoTarget::ColdAtr(atr.bars.bar_type))),
                Some(0.0) => return Ok(Err(NoTarget::FlatAtr(atr.bars.bar_type))),
                Some(value) => Some(value),
            },
        };
        let base = match self.vol.as_ref().map(|vol| vol.base(at)).transpose() {
            Ok(base) => base,
            Err(none) => return Ok(Err(none)),
        };
        let instrument_id = self.instrument_id;
        let cache = strategy.cache();
        let instrument = cache
            .instrument(&instrument_id)
            .with_context(|| format!("instrument {instrument_id} not in cache"))?;
        self.ensure_payable(&instrument)?;
        let Some(quote) = EntryQuote::last(&cache, &instrument_id) else {
            return Ok(Err(NoTarget::NoPrice(instrument_id)));
        };
        let reference = quote.reference;
        let exits = match self.spec.bracket {
            None => None,
            Some(bracket) => match exits(bracket, &instrument, reference.as_decimal(), atr)? {
                Some(exits) => Some(exits),
                None => {
                    return Ok(Err(NoTarget::ExitOnPrice {
                        instrument_id,
                        reference,
                    }));
                }
            },
        };
        let pnl = instrument.cost_currency();
        let converted = self
            .rates
            .convert(&strategy.cache_ref(), [self.balance], pnl)?;
        let Some(equity) = converted else {
            return Ok(Err(NoTarget::NoRate {
                instrument_id,
                balance: self.balance,
                pnl,
                rates: self.rates,
            }));
        };
        let target = |side: Side| -> anyhow::Result<Result<SideTarget, NoTarget>> {
            let bracket = exits.map(|exits| *exits.of(side));
            let one_r = match bracket {
                Some(bracket) => (bracket.stop_loss.as_decimal() - reference.as_decimal()).abs(),
                None => atr_decimal(atr.expect("a validated time-only target has its ATR"))?,
            };

            // Its unit and payoff are set once the trade is sized
            let mut target = SideTarget {
                reference,
                bracket,
                time_limit: self.spec.limit,
                one_r,
                equity,
                unit: Money::zero(pnl),
                payoff: vec![],
            };
            let trade = target.trade(instrument_id, side);
            let quantity = trade.size(&instrument, self.stake, equity)?;
            if quantity.is_zero() {
                return Ok(Err(NoTarget::NoSize {
                    instrument_id,
                    side,
                    one_r,
                    stake: self.stake,
                    balance: self.balance,
                }));
            }
            target.unit = trade.risk(&instrument, quantity)?;
            target.payoff =
                self.payoff(&instrument, side, quote, bracket, quantity, target.unit)?;
            Ok(Ok(target))
        };
        let sides = match (target(Side::Long)?, target(Side::Short)?) {
            (Ok(long), Ok(short)) => PerSide { long, short },
            (Err(none), _) | (_, Err(none)) => return Ok(Err(none)),
        };
        let base_vol = base
            .map(|sigma| -> anyhow::Result<BaseVol> {
                let reference = reference.as_decimal();
                let one_r = match self.spec.bracket {
                    Some(bracket) => bracket
                        .stop
                        .length(reference, atr.map(atr_decimal).transpose()?),
                    None => atr_decimal(atr.expect("a validated time-only target has its ATR"))?,
                };
                let unit = (one_r / reference)
                    .to_f64()
                    .with_context(|| format!("one R {one_r} over the price {reference} in f64"))?;
                Ok(BaseVol { sigma, unit })
            })
            .transpose()?;
        Ok(Ok(DecisionTargets { sides, base_vol }))
    }

    /// Returns the payoff features of `side`'s target over `unit`, in the order of the target's.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - A fill's cost cannot be computed (`Commission::cost`).
    /// - A worth overflows.
    fn payoff(
        &self,
        instrument: &InstrumentAny,
        side: Side,
        quote: EntryQuote,
        bracket: Option<Bracket>,
        quantity: Quantity,
        unit: Money,
    ) -> anyhow::Result<Vec<f64>> {
        let entry = quote.entry(side);
        let cost = |price: Price| -> anyhow::Result<Decimal> {
            Ok(self
                .commission
                .cost(quantity, price, instrument)?
                .as_decimal())
        };
        let net = |exit: Price| -> anyhow::Result<Decimal> {
            let gross = side.sign() * (exit.as_decimal() - entry.as_decimal());
            Ok(worth(instrument, quantity, gross)? - cost(entry)? - cost(exit)?)
        };
        let exit_prices = || bracket.expect("a target with the features of exits has a bracket");
        self.spec
            .payoff_features()
            .iter()
            .map(|feature| {
                let money = match feature {
                    PayoffFeature::TakeProfit => net(exit_prices().take_profit)?,
                    PayoffFeature::StopLoss => -net(exit_prices().stop_loss)?,
                    PayoffFeature::SpreadCost => {
                        let spread = quote.ask.as_decimal() - quote.bid.as_decimal();
                        worth(instrument, quantity, spread)?
                    }
                    PayoffFeature::CommissionCost => cost(entry)? + cost(quote.exit(side))?,
                };
                let money = money
                    .to_f64()
                    .with_context(|| format!("the payoff {money} in f64"))?;
                Ok(money / unit.as_f64())
            })
            .collect()
    }

    /// Checks that the payoff has a worth.
    ///
    /// The instrument must be linear, and the commission must be charged in its P&L currency.
    /// Nautilus nets a position's realized P&L in that currency alone.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - `instrument` is inverse.
    /// - The commission is charged in another currency.
    fn ensure_payable(&self, instrument: &InstrumentAny) -> anyhow::Result<()> {
        orders::ensure_linear(instrument)?;
        let (charged, pnl) = (
            self.commission.currency(instrument),
            instrument.cost_currency(),
        );
        anyhow::ensure!(
            charged == pnl,
            "the commission {} is charged in {charged}, not in {pnl}, the currency of the P&L \
             of {}: a target's costs are not converted",
            self.commission.normalized(),
            instrument.id()
        );
        Ok(())
    }
}

impl Debug for TargetSetter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(TargetSetter))
            .field("spec", &self.spec)
            .finish_non_exhaustive()
    }
}

impl ActorIndicator for TargetVol {
    fn key(&self) -> usize {
        std::ptr::from_ref(self).addr()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn initialized(&self) -> anyhow::Result<bool> {
        Ok(self.trailing.borrow().initialized())
    }

    fn handle_quote(&self, quote: &QuoteTick) -> anyhow::Result<()> {
        if quote.instrument_id == self.instrument_id {
            self.trailing.borrow_mut().handle_quote(quote)?;
            for forward in self.forwards.borrow_mut().values_mut() {
                forward.handle_quote(quote)?;
            }
        }
        Ok(())
    }

    fn handle_trade(&self, trade: &TradeTick) -> anyhow::Result<()> {
        if trade.instrument_id == self.instrument_id {
            self.trailing.borrow_mut().handle_trade(trade);
            for forward in self.forwards.borrow_mut().values_mut() {
                forward.handle_trade(trade);
            }
        }
        Ok(())
    }

    /// Reads only bars of its bar type, from the same aggregation source, as the ATR does.
    fn handle_bar(&self, bar: &Bar) -> anyhow::Result<()> {
        if let VolSeries::Bars(bar_type) = self.series
            && bar.bar_type.standard() == bar_type.standard()
        {
            self.trailing.borrow_mut().handle_bar(bar);
            for forward in self.forwards.borrow_mut().values_mut() {
                forward.handle_bar(bar);
            }
        }
        Ok(())
    }
}

impl ActorIndicator for TargetAtr {
    fn key(&self) -> usize {
        std::ptr::from_ref(self).addr()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn initialized(&self) -> anyhow::Result<bool> {
        Ok(self.value().is_some())
    }

    fn handle_quote(&self, _quote: &QuoteTick) -> anyhow::Result<()> {
        Ok(())
    }

    fn handle_trade(&self, _trade: &TradeTick) -> anyhow::Result<()> {
        Ok(())
    }

    /// Nautilus routes a bar by instrument and specification. The ATR reads only bars of its bar
    /// type, from the same aggregation source.
    fn handle_bar(&self, bar: &Bar) -> anyhow::Result<()> {
        if bar.bar_type.standard() == self.bars.bar_type.standard() {
            self.indicator.borrow_mut().handle_bar(bar);
        }
        Ok(())
    }
}

/// Returns `fingerprint` extended with the target of `config`, for decisions on `rule` of a
/// strategy with `requirements`, and with the columns of `label`, if given: its sub-intervals, or
/// the bars it reads, and its trailing window. A `realized_vol` label's band is not in the
/// columns, so not in the fingerprint.
///
/// # Errors
///
/// Returns an error if the target's ATR has no bars (see `TargetConfig::atr_bars`), or `label`'s
/// estimator has no series (`TargetConfig::vol_series`).
pub fn fingerprint(
    fingerprint: Fingerprint,
    config: &TargetConfig,
    label: Option<&RealizedVolLabel>,
    rule: DecisionRule,
    requirements: &DataRequirements,
) -> anyhow::Result<Fingerprint> {
    let atr = config.atr_bars(rule, requirements)?;
    let fingerprint = fingerprint.with(config.fingerprint_part(atr)?.as_bytes());
    let Some(label) = label else {
        return Ok(fingerprint);
    };
    let series = match config.vol_series(requirements)? {
        VolSeries::Ticks(source) => format!(
            "{source:?} in {} sub-intervals",
            label.sub_intervals_on_ticks()
        ),
        VolSeries::Bars(bar_type) => format!("bars of {bar_type}"),
    };
    let part = format!(
        "realized_vol on {series} trailing {} ns",
        label.trailing.as_nanos()
    );
    Ok(fingerprint.with(part.as_bytes()))
}

impl Exit {
    /// The exit as a value: 1 for the take profit, -1 for the stop, 0 for the time.
    #[must_use]
    pub fn value(self) -> f64 {
        match self {
            Self::TakeProfit => 1.0,
            Self::Stop => -1.0,
            Self::Time => 0.0,
        }
    }
}

impl SideTarget {
    /// Returns the trade of the target on `side` of `instrument_id`. The setter sizes it by this
    /// trade.
    #[must_use]
    pub const fn trade(&self, instrument_id: InstrumentId, side: Side) -> Trade {
        Trade::new(
            instrument_id,
            side.order_side(),
            self.reference,
            self.one_r,
            Exits {
                bracket: self.bracket,
                time_limit: Some(self.time_limit),
            },
        )
    }
}

impl Outcome {
    /// The sign of the P&L: 1 for a gain, -1 for a loss, 0 for neither.
    #[must_use]
    pub fn sign(&self) -> i8 {
        match self.pnl.as_decimal().cmp(&Decimal::ZERO) {
            std::cmp::Ordering::Greater => 1,
            std::cmp::Ordering::Less => -1,
            std::cmp::Ordering::Equal => 0,
        }
    }
}

impl Targets {
    /// Returns the targets of `config`, for decisions on `rule` of a strategy with `requirements`,
    /// in a dataset run on `venue`.
    ///
    /// # Errors
    ///
    /// Returns an error if `TargetSetter::new` would.
    pub fn new(
        config: TargetConfig,
        rule: DecisionRule,
        requirements: &DataRequirements,
        venue: &DatasetVenue,
    ) -> anyhow::Result<Rc<Self>> {
        Self::sharing(config, rule, requirements, venue, None, None)
    }

    /// Like `new`, but with the setter on the ATR of `width`, if given, and measuring the columns
    /// of `label`, if given (`TargetSetter::sharing`).
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - `new` would.
    /// - The setter refuses `width` or `label` (`TargetSetter::sharing`).
    pub fn sharing(
        config: TargetConfig,
        rule: DecisionRule,
        requirements: &DataRequirements,
        venue: &DatasetVenue,
        width: Option<&BracketWidth>,
        label: Option<&RealizedVolLabel>,
    ) -> anyhow::Result<Rc<Self>> {
        Ok(Rc::new(Self {
            setter: TargetSetter::sharing(&config, rule, requirements, venue, width, label)?,
            config,
            state: RefCell::new(State::default()),
        }))
    }

    /// Starts the targets on `actor`, from its `on_start`.
    ///
    /// A failed `on_start` ends the node's run with its error. An error at a decision is only
    /// logged by Nautilus and would leave an empty dataset.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The target's instrument in the cache is inverse.
    /// - The commission is charged in a currency other than the P&L's.
    /// - The pairs do not reach the P&L currency from the balance's.
    pub fn start<A>(&self, actor: &A) -> anyhow::Result<()>
    where
        A: DataActor + DataActorNative,
    {
        let cache = actor.cache();
        if let Some(instrument) = cache.instrument(&self.config.instrument_id) {
            self.setter.ensure_payable(&instrument)?;
            let pairs: Vec<InstrumentAny> = self
                .config
                .conversions
                .pairs()
                .iter()
                .filter_map(|pair| cache.instrument(pair))
                .collect();
            backtest::refuse_balance(self.setter.balance, &[instrument], &pairs)
                .context("the dataset balance, which the targets are sized at")?;
        }
        Ok(())
    }

    /// Returns `warmup` extended to build the targets' ATR bars and feed their realized volatility
    /// (`TargetSetter::warmed`).
    #[must_use]
    pub fn warmed(&self, warmup: Warmup) -> Warmup {
        self.setter.warmed(warmup)
    }

    /// Returns whether the targets can be set as far as their ATR goes
    /// (`TargetSetter::initialized`).
    #[must_use]
    pub fn initialized(&self) -> bool {
        self.setter.initialized()
    }

    /// Returns the bar type of the targets' average true range, if any
    /// (`TargetSetter::atr_bar_type`).
    #[must_use]
    pub fn atr_bar_type(&self) -> Option<BarType> {
        self.setter.atr_bar_type()
    }

    /// Returns the tick series the targets' realized volatility reads, if any
    /// (`TargetSetter::vol_ticks`).
    #[must_use]
    pub fn vol_ticks(&self) -> Option<TickSeries> {
        self.setter.vol_ticks()
    }

    /// Opens the target for the decision in `row`, with its orders and time alert.
    ///
    /// With no price yet, the decision is unsettled and takes a number. A side whose reference size
    /// rounds to none fails the run in `rows`, as a denial does (`on_order_denied`): the stake is
    /// the config's fault. With any other `NoTarget`, a state of the market or the data, the
    /// decision takes no number and the run goes on.
    ///
    /// Under a `realized_vol` label it also opens the decision's forward estimator over
    /// `[t, t + limit]` and sets the horizon's alert at its end (`on_time_event`).
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The setter fails (`TargetSetter::at`), before any order.
    /// - The instrument is not in the cache, or Nautilus refuses an order or an alert while the
    ///   orders are sent. This unsettles the decision.
    pub fn open<S>(
        &self,
        strategy: &mut S,
        row: FeatureRow,
        rows: &SettledRows,
    ) -> anyhow::Result<()>
    where
        S: Strategy + StrategyNative + DataActor + DataActorNative,
    {
        let time = row.ts_event.to_rfc3339();
        let next_decision = || {
            let mut state = self.state.borrow_mut();
            state.next += 1;
            state.next - 1
        };
        let targets = match self.setter.at(&*strategy, row.ts_event)? {
            Ok(targets) => targets,
            Err(none @ NoTarget::NoPrice(_)) => {
                let decision = next_decision();
                log::error!("decision {decision} at {time}: {none}; unsettled");
                return Ok(());
            }
            Err(none @ NoTarget::NoSize { .. }) => {
                fail_run(
                    strategy,
                    rows,
                    format!(
                        "decision at {time}: {none}; a size of none fails the run, its \
                         decision's row missing otherwise: raise [model] dataset.balance or \
                         [trade] risk"
                    ),
                );
                return Ok(());
            }
            Err(none @ NoTarget::NoRate { .. }) => {
                log::warn!("decision at {time}: {none}; no targets");
                return Ok(());
            }
            Err(
                none @ (NoTarget::ColdAtr(_)
                | NoTarget::FlatAtr(_)
                | NoTarget::ColdVol(_)
                | NoTarget::FlatVol(_)
                | NoTarget::ExitOnPrice { .. }),
            ) => {
                log::debug!("decision at {time}: {none}; no targets");
                return Ok(());
            }
        };
        let decision = next_decision();
        let at = row.ts_event;
        let horizon = targets.base_vol.map(|base| Horizon {
            base,
            end: at
                + DurationNanos::try_from(self.config.spec.limit)
                    .expect("a validated limit is positive"),
            passed: false,
        });
        self.state
            .borrow_mut()
            .open
            .insert(decision, Decision::new(row, &targets.sides, horizon));
        if let (Some(vol), Some(horizon)) = (&self.setter.vol, horizon) {
            vol.open(decision, at);
            let alert = strategy.clock().set_time_alert_ns(
                &horizon_alert(decision),
                horizon.end,
                None,
                None,
            );

            if let Err(e) = alert {
                self.unsettle(decision, format_args!("setting its horizon's alert: {e}"));
                return Err(e);
            }
        }
        let sent = self.send(strategy, decision, &targets.sides);
        if let Err(e) = &sent {
            self.unsettle(decision, format_args!("sending its orders: {e}"));
        }
        sent
    }

    /// Ends the horizon of a decision whose alert `event` is (`open`), publishing its row if both
    /// its sides have closed. Returns whether `event` is such an alert.
    pub fn on_time_event<S>(&self, strategy: &S, event: &TimeEvent) -> bool
    where
        S: DataActor + DataActorNative,
    {
        let Some(decision) = event
            .name
            .strip_prefix(HORIZON_ALERT)
            .and_then(|decision| decision.parse::<u64>().ok())
        else {
            return false;
        };
        let row = {
            let mut state = self.state.borrow_mut();
            let Some(open) = state.open.get_mut(&decision) else {
                return true;
            };

            if let Some(horizon) = &mut open.horizon {
                horizon.passed = true;
            }
            self.settled(&mut state, decision)
        };

        if let Some(row) = row {
            publish(strategy, row);
        }
        true
    }

    fn send<S>(
        &self,
        strategy: &mut S,
        decision: u64,
        targets: &PerSide<SideTarget>,
    ) -> anyhow::Result<()>
    where
        S: Strategy + StrategyNative + DataActor + DataActorNative,
    {
        let stake = self.setter.stake;

        for side in Side::BOTH {
            let target = targets.of(side);
            let trade = target.trade(self.config.instrument_id, side);
            let ids = DecisionSide { decision, side }.order_ids();
            trade.send_at(strategy, stake, target.equity, ids)?;
        }
        Ok(())
    }

    /// Unsettles the decision when a target's entry is cancelled unfilled at its time limit
    /// (`orders::on_time_event`).
    pub fn on_order_canceled<S>(&self, strategy: &S, event: &OrderCanceled)
    where
        S: DataActor + DataActorNative,
    {
        let entry = event.client_order_id;
        let Some((target, Leg::Entry)) = DecisionSide::parse(entry) else {
            return;
        };
        let unfilled = strategy
            .cache()
            .order(&entry)
            .is_some_and(|order| order.filled_qty().is_zero());

        if unfilled {
            self.unsettle(
                target.decision,
                format_args!("the entry {entry} has not filled by its time"),
            );
        }
    }

    /// Fails the dataset run when the risk engine denies an order. Records the denial in `rows` and
    /// shuts `strategy`'s system down, which stops Nautilus' backtest.
    pub fn on_order_denied<S>(&self, strategy: &S, event: &OrderDenied, rows: &SettledRows)
    where
        S: DataActor + DataActorNative,
    {
        let denial = format!(
            "the dataset run's order {} was denied at {}: {}; a denial fails the run, its \
             decision's row missing otherwise: its orders are sized at the reference stake of \
             {} of the dataset balance {}, which its venue must take",
            event.client_order_id,
            event.ts_event.to_rfc3339(),
            event.reason,
            self.setter.stake,
            self.setter.balance
        );
        fail_run(strategy, rows, denial);
    }

    /// Unsettles the decision when the venue rejects a target's order.
    pub fn on_order_rejected(&self, event: &OrderRejected) {
        self.refused(event.client_order_id, "rejected", event.reason);
    }

    /// Records the outcome of the target whose position closed.
    ///
    /// Publishes the decision's row once both sides have an outcome. A position that none of its
    /// target's exits closed leaves the decision unsettled.
    pub fn on_position_closed<S>(&self, strategy: &S, event: &PositionClosed)
    where
        S: Strategy + StrategyNative + DataActor + DataActorNative,
    {
        let Some((target, Leg::Entry)) = DecisionSide::parse(event.opening_order_id) else {
            return;
        };
        let exit = event
            .closing_order_id
            .and_then(|closing| exit(strategy, target, closing));
        let commission = |pnl: Money| {
            let position = strategy.cache().position(&event.position_id)?;
            Some(
                position
                    .commissions()
                    .into_iter()
                    .find(|commission| commission.currency == pnl.currency)
                    .unwrap_or_else(|| Money::zero(pnl.currency)),
            )
        };
        let pnl = event
            .realized_pnl
            .and_then(|pnl| Some((pnl, commission(pnl)?)));
        let (Some(exit), Some((pnl, commission))) = (exit, pnl) else {
            self.unsettle(
                target.decision,
                format_args!(
                    "the position {} of {} closed by {:?}: no exit of its target, or no \
                     realized P&L, or no such position in the cache",
                    event.position_id,
                    target.order_id(Leg::Entry),
                    event.closing_order_id
                ),
            );
            return;
        };
        let row = {
            let mut state = self.state.borrow_mut();
            let Some(decision) = state.open.get_mut(&target.decision) else {
                return;
            };
            decision.outcomes.insert(
                target.side,
                decision.outcome(target.side, pnl, commission, exit),
            );
            decision.closed_at = decision.closed_at.max(event.ts_event);
            self.settled(&mut state, target.decision)
        };

        if let Some(row) = row {
            publish(strategy, row);
        }
    }

    /// Takes the row of `decision` out of `state` if it has settled: both its sides have closed
    /// and, under a `realized_vol` label, its horizon has ended.
    fn settled(&self, state: &mut State, decision: u64) -> Option<TargetRow> {
        let open = state.open.get(&decision)?;
        let outcomes = open.outcomes()?;
        let (volatility, settled_at) = match open.horizon {
            None => (None, open.closed_at),
            Some(horizon) if horizon.passed => {
                let forward = self
                    .setter
                    .vol
                    .as_ref()
                    .and_then(|vol| vol.close(decision))
                    .expect("a decision with a horizon has its forward estimator");
                let columns = RealizedVolColumns {
                    realized_vol: horizon.base.over_one_r(forward),
                    base_vol: horizon.base.in_r(),
                };
                (Some(columns), open.closed_at.max(horizon.end))
            }
            Some(_) => return None,
        };
        let open = state.open.remove(&decision)?;
        Some(TargetRow {
            decision: open.row,
            payoff: open.payoff,
            outcomes,
            volatility,
            settled_at,
        })
    }

    /// Reports the decisions still open at the end of the run as unsettled.
    pub fn on_stop(&self) {
        let state = self.state.borrow();
        if let (Some(first), Some(last)) = (state.open.values().next(), state.open.values().last())
        {
            log::info!(
                "{} decisions from {} to {} unsettled at the stop, their targets still open",
                state.open.len(),
                first.row.ts_event.to_rfc3339(),
                last.row.ts_event.to_rfc3339()
            );
        }
    }

    fn refused(&self, id: ClientOrderId, how: &str, reason: Ustr) {
        if let Some((target, _)) = DecisionSide::parse(id) {
            self.unsettle(target.decision, format_args!("{id} {how}: {reason}"));
        }
    }

    fn unsettle(&self, decision: u64, why: impl Display) {
        let dropped = self.state.borrow_mut().open.remove(&decision);
        if let Some(vol) = &self.setter.vol {
            vol.close(decision);
        }

        if let Some(dropped) = dropped {
            log::error!(
                "decision {decision} at {}: {why}; its targets are unsettled",
                dropped.row.ts_event.to_rfc3339()
            );
        }
    }
}

/// Fails the dataset run of `strategy` with `failure`: records it in `rows` and shuts the system
/// down, which stops Nautilus' backtest.
fn fail_run<S>(strategy: &S, rows: &SettledRows, failure: String)
where
    S: DataActor + DataActorNative,
{
    log::error!("{failure}");
    strategy.shutdown_system(Some(failure.clone()));
    rows.fail(failure);
}

impl Debug for Targets {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.state.borrow();
        f.debug_struct(stringify!(Targets))
            .field("config", &self.config)
            .field("next", &state.next)
            .field("open", &state.open.len())
            .finish_non_exhaustive()
    }
}

impl Decision {
    fn new(row: FeatureRow, targets: &PerSide<SideTarget>, horizon: Option<Horizon>) -> Self {
        Self {
            closed_at: row.ts_event,
            row,
            payoff: targets.as_ref().map(|target| target.payoff.clone()),
            units: targets.as_ref().map(|target| target.unit),
            outcomes: BTreeMap::new(),
            horizon,
        }
    }

    fn outcome(&self, side: Side, pnl: Money, commission: Money, exit: Exit) -> Outcome {
        Outcome {
            pnl,
            commission,
            exit,
            unit: *self.units.of(side),
        }
    }

    fn outcomes(&self) -> Option<Outcomes> {
        Some(Outcomes {
            long: *self.outcomes.get(&Side::Long)?,
            short: *self.outcomes.get(&Side::Short)?,
        })
    }
}

impl DecisionSide {
    fn order_ids(self) -> OrderIds {
        OrderIds {
            entry: self.order_id(Leg::Entry),
            take_profit: self.order_id(Leg::TakeProfit),
            stop_loss: self.order_id(Leg::Stop),
        }
    }

    fn order_id(self, leg: Leg) -> ClientOrderId {
        let side = match self.side {
            Side::Long => 'L',
            Side::Short => 'S',
        };
        let leg = match leg {
            Leg::Entry => "E",
            Leg::TakeProfit => "TP",
            Leg::Stop => "SL",
        };
        let id = format!("D{}-{side}-{leg}", self.decision);
        ClientOrderId::from(id.as_str())
    }

    fn parse(id: ClientOrderId) -> Option<(Self, Leg)> {
        let (decision, rest) = id.as_str().strip_prefix('D')?.split_once('-')?;
        let (side, leg) = rest.split_once('-')?;
        let side = match side {
            "L" => Side::Long,
            "S" => Side::Short,
            _ => return None,
        };
        let leg = match leg {
            "E" => Leg::Entry,
            "TP" => Leg::TakeProfit,
            "SL" => Leg::Stop,
            _ => return None,
        };
        Some((
            Self {
                decision: decision.parse().ok()?,
                side,
            },
            leg,
        ))
    }
}

impl Side {
    /// The long, then the short.
    pub const BOTH: [Self; 2] = [Self::Long, Self::Short];

    /// The name of the side.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Long => "long",
            Self::Short => "short",
        }
    }

    /// The side of the order that opens it: a buy is the long, a sell is the short.
    #[must_use]
    pub const fn order_side(self) -> OrderSide {
        match self {
            Self::Long => OrderSide::Buy,
            Self::Short => OrderSide::Sell,
        }
    }

    fn sign(self) -> Decimal {
        match self {
            Self::Long => Decimal::ONE,
            Self::Short => -Decimal::ONE,
        }
    }
}

/// The prefix of a decision's horizon alert, before its number (`Targets::open`).
const HORIZON_ALERT: &str = "TARGET-HORIZON:";

fn horizon_alert(decision: u64) -> String {
    format!("{HORIZON_ALERT}{decision}")
}

/// Publishes `row` on the message bus, under its strategy's data type (`TargetRow::data_type`).
fn publish<S: DataActor + DataActorNative>(strategy: &S, row: TargetRow) {
    let data_type = TargetRow::data_type(row.decision.strategy_id);
    let data = CustomData::new(Arc::new(row), data_type.clone());
    strategy.publish_data(&data_type, &data);
}

/// Returns the exit of `target` that `closing` is.
///
/// It comes from the order's id or, for a close at the time, from its tag.
fn exit<S: DataActor + DataActorNative>(
    strategy: &S,
    target: DecisionSide,
    closing: ClientOrderId,
) -> Option<Exit> {
    match DecisionSide::parse(closing) {
        Some((of, Leg::TakeProfit)) if of == target => Some(Exit::TakeProfit),
        Some((of, Leg::Stop)) if of == target => Some(Exit::Stop),
        Some(_) => None,
        None => {
            let cache = strategy.cache();
            let order = cache.order(&closing)?;
            orders::is_time_close(&order).then_some(Exit::Time)
        }
    }
}

/// The prices a decision's sides enter at, and the price its exits are set from (`reference`).
///
/// The reference is the last quote's mid. Without a quote, it is the last trade, else the close of
/// the last bar of any bar type, with no spread.
#[derive(Debug, Clone, Copy)]
struct EntryQuote {
    reference: Price,
    bid: Price,
    ask: Price,
}

impl EntryQuote {
    fn last(cache: &CacheApi, instrument_id: &InstrumentId) -> Option<Self> {
        if let Some(mid) = cache.price(instrument_id, PriceType::Mid) {
            return Some(Self {
                reference: mid,
                bid: cache.price(instrument_id, PriceType::Bid)?,
                ask: cache.price(instrument_id, PriceType::Ask)?,
            });
        }
        let reference = cache.price(instrument_id, PriceType::Last).or_else(|| {
            [AggregationSource::External, AggregationSource::Internal]
                .into_iter()
                .flat_map(|source| cache.bar_types(Some(instrument_id), None, source))
                .filter_map(|bar_type| cache.bar(&bar_type))
                .max_by_key(|bar| bar.ts_init)
                .map(|bar| bar.close)
        })?;
        Some(Self {
            reference,
            bid: reference,
            ask: reference,
        })
    }

    const fn entry(&self, side: Side) -> Price {
        match side {
            Side::Long => self.ask,
            Side::Short => self.bid,
        }
    }

    /// The price `side` leaves at at once: the bid for a long, the ask for a short.
    const fn exit(&self, side: Side) -> Price {
        match side {
            Side::Long => self.bid,
            Side::Short => self.ask,
        }
    }
}

impl TargetRow {
    /// The data type of the rows of `strategy_id`.
    #[must_use]
    pub fn data_type(strategy_id: StrategyId) -> DataType {
        DataType::new(
            Self::type_name_static(),
            None,
            Some(strategy_id.to_string()),
        )
    }
}

impl HasTsInit for TargetRow {
    fn ts_init(&self) -> UnixNanos {
        self.settled_at
    }
}

impl CustomDataTrait for TargetRow {
    fn type_name(&self) -> &'static str {
        Self::type_name_static()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn ts_event(&self) -> UnixNanos {
        self.decision.ts_event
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

    fn type_name_static() -> &'static str {
        "TargetRow"
    }
}

#[cfg(test)]
mod tests;
