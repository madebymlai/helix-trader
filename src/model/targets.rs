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
//! Once both sides have an outcome, the decision's `TargetRow` is published on the message bus. A
//! decision is unsettled if:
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
};
use nautilus_core::UnixNanos;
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
    dataset::DatasetVenue,
    decide::{self, DecisionRule, FeatureRow},
    features::Fingerprint,
    handle::SettledRows,
};
use crate::{
    backtest::{self, Commission},
    strategy::{
        AtrArgs, IndicatorArgs, TradedInstrument,
        conversions::{Conversions, Rates},
        orders::{self, Bracket, Exits, OrderIds, Trade, worth},
        requirements::DataRequirements,
        risk::{Risk, Stake},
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
    /// When the last of its positions closed.
    pub settled_at: UnixNanos,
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
        let series = requirements.catalog_keys();
        let reads = |data| series.contains(&(data, traded.to_string()));
        let bar_type = if reads(NautilusDataType::QuoteTick) {
            BarType::new(traded, spec(PriceType::Mid)?, AggregationSource::Internal)
        } else if reads(NautilusDataType::TradeTick) {
            BarType::new(traded, spec(PriceType::Last)?, AggregationSource::Internal)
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
pub struct TargetSetter {
    instrument_id: InstrumentId,
    stake: Stake,
    balance: Money,
    rates: Rates,
    spec: Target,
    atr: Option<Rc<TargetAtr>>,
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
        Self::sharing(config, rule, requirements, venue, None)
    }

    /// Like `new`, but on the ATR of `width`, if given. `start` and `warmed` feed that ATR.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The target's ATR has no bars (see `TargetConfig::atr_bars`).
    /// - `width`'s ATR is not the one the target runs. The two differ in arguments or bars, or
    ///   only one of them has an ATR.
    pub fn sharing(
        config: &TargetConfig,
        rule: DecisionRule,
        requirements: &DataRequirements,
        venue: &DatasetVenue,
        width: Option<&BracketWidth>,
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

    /// Returns `warmup` extended to build the bars of the target's ATR, if any.
    ///
    /// The warmup's bars reach only the cache. So live, the first decision after a start sets the
    /// stop that a dataset run sets there.
    #[must_use]
    pub fn warmed(&self, warmup: Warmup) -> Warmup {
        match &self.atr {
            Some(atr) => atr.warmed(warmup),
            None => warmup,
        }
    }

    /// Returns the target of each side at a decision of `strategy` now, or why none is set
    /// (`NoTarget`).
    ///
    /// Each side is sized at the reference stake of the dataset balance. The balance is converted
    /// at the rates cached now (`Rates::convert`), whatever any account holds.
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
    pub fn at<S>(&self, strategy: &S) -> anyhow::Result<Result<PerSide<SideTarget>, NoTarget>>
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
        Ok(match (target(Side::Long)?, target(Side::Short)?) {
            (Ok(long), Ok(short)) => Ok(PerSide { long, short }),
            (Err(none), _) | (_, Err(none)) => Err(none),
        })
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
/// strategy with `requirements`.
///
/// # Errors
///
/// Returns an error if the target's ATR has no bars (see `TargetConfig::atr_bars`).
pub fn fingerprint(
    fingerprint: Fingerprint,
    config: &TargetConfig,
    rule: DecisionRule,
    requirements: &DataRequirements,
) -> anyhow::Result<Fingerprint> {
    let atr = config.atr_bars(rule, requirements)?;
    Ok(fingerprint.with(config.fingerprint_part(atr)?.as_bytes()))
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
        Self::sharing(config, rule, requirements, venue, None)
    }

    /// Like `new`, but with the setter on the ATR of `width`, if given (`TargetSetter::sharing`).
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - `new` would.
    /// - The setter refuses `width` (`TargetSetter::sharing`).
    pub fn sharing(
        config: TargetConfig,
        rule: DecisionRule,
        requirements: &DataRequirements,
        venue: &DatasetVenue,
        width: Option<&BracketWidth>,
    ) -> anyhow::Result<Rc<Self>> {
        Ok(Rc::new(Self {
            setter: TargetSetter::sharing(&config, rule, requirements, venue, width)?,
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

    /// Returns `warmup` extended to build the targets' ATR bars (`TargetSetter::warmed`).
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

    /// Opens the target for the decision in `row`, with its orders and time alert.
    ///
    /// With no price yet, the decision is unsettled and takes a number. A side whose reference size
    /// rounds to none fails the run in `rows`, as a denial does (`on_order_denied`): the stake is
    /// the config's fault. With any other `NoTarget`, a state of the market or the data, the
    /// decision takes no number and the run goes on.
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
        let targets = match self.setter.at(&*strategy)? {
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
                none @ (NoTarget::ColdAtr(_) | NoTarget::FlatAtr(_) | NoTarget::ExitOnPrice { .. }),
            ) => {
                log::debug!("decision at {time}: {none}; no targets");
                return Ok(());
            }
        };
        let decision = next_decision();
        self.state
            .borrow_mut()
            .open
            .insert(decision, Decision::new(row, &targets));
        let sent = self.send(strategy, decision, &targets);
        if let Err(e) = &sent {
            self.unsettle(decision, format_args!("sending its orders: {e}"));
        }
        sent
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
            let Some(outcomes) = decision.outcomes() else {
                return;
            };
            let row = TargetRow {
                decision: decision.row.clone(),
                payoff: decision.payoff.clone(),
                outcomes,
                settled_at: event.ts_event,
            };
            state.open.remove(&target.decision);
            row
        };
        let data_type = TargetRow::data_type(row.decision.strategy_id);
        let data = CustomData::new(Arc::new(row), data_type.clone());
        strategy.publish_data(&data_type, &data);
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
    fn new(row: FeatureRow, targets: &PerSide<SideTarget>) -> Self {
        Self {
            row,
            payoff: targets.as_ref().map(|target| target.payoff.clone()),
            units: targets.as_ref().map(|target| target.unit),
            outcomes: BTreeMap::new(),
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
mod tests {
    use std::str::FromStr;

    use jiff::Timestamp;
    use nautilus_common::{
        cache::Cache,
        clock::{Clock, VirtualClock},
        timer::{TimeEvent, TimeEventCallback},
    };
    use nautilus_core::UUID4;
    use nautilus_indicators::average::MovingAverageType;
    use nautilus_model::{
        data::NautilusDataType,
        enums::AggressorSide,
        identifiers::{Symbol, TradeId, TraderId, Venue},
        instruments::{
            CryptoPerpetual, InstrumentAny,
            stubs::{audusd_sim, btcusd_bybit, default_fx_ccy},
        },
        types::Currency,
    };
    use nautilus_portfolio::portfolio::Portfolio;
    use nautilus_trading::{
        nautilus_strategy,
        strategy::{StrategyConfig, StrategyCore},
    };
    use rstest::rstest;

    use super::*;
    use crate::{
        model::{
            blueprint::ModelBlueprint,
            config::ModelConfig,
            dataset::DatasetRow,
            deciding::testing::{self, GOLD, gold},
            features::testing::last_mid,
        },
        strategy::requirements::TickSeries,
    };

    fn every(minutes: i64) -> DecisionRule {
        DecisionRule::Every(SignedDuration::from_mins(minutes))
    }

    fn rule() -> DecisionRule {
        every(15)
    }

    fn exits_of_config() -> BracketSpec {
        BracketSpec {
            take_profit: Distance::BasisPoints(Decimal::from(20)),
            stop: Distance::Atr(Decimal::new(15, 1)),
            atr: Some(atr_of(14)),
        }
    }

    fn risk() -> Risk {
        "0.3%".parse().unwrap()
    }

    fn venue_of(commission: Commission) -> DatasetVenue {
        DatasetVenue {
            commission,
            balance: Money::from("100000 USD"),
            latency: None,
        }
    }

    fn config() -> TargetConfig {
        TargetConfig::builder()
            .instrument_id(InstrumentId::from(GOLD))
            .risk(risk())
            .spec(Target {
                bracket: Some(exits_of_config()),
                limit: SignedDuration::from_hours(2),
                atr: None,
            })
            .build()
    }

    fn of(spec: Target) -> TargetConfig {
        TargetConfig { spec, ..config() }
    }

    fn bracket() -> Target {
        config().spec
    }

    fn exiting(exits: BracketSpec) -> Target {
        Target {
            bracket: Some(exits),
            ..bracket()
        }
    }

    fn time_only(limit: SignedDuration) -> TargetConfig {
        of(Target::builder().limit(limit).atr(DEFAULT_ATR).build())
    }

    fn atr_of(period: usize) -> TargetAtrConfig {
        AtrArgs {
            period,
            ..DEFAULT_ATR
        }
        .into()
    }

    fn in_bps(take_profit: i64, stop: i64) -> Target {
        exiting(BracketSpec {
            take_profit: Distance::BasisPoints(Decimal::from(take_profit)),
            stop: Distance::BasisPoints(Decimal::from(stop)),
            atr: None,
        })
    }

    #[rstest]
    fn a_target_atr_naming_its_bar_type_is_refused_at_load() {
        let toml = r#"
        limit = "2h"
        [bracket]
        take_profit = { atr = 2 }
        stop = { atr = 1.5 }
        atr = { bar_type = "XAUUSD.ICMARKETS-1-MINUTE-MID-INTERNAL", period = 14 }
    "#;

        let err = toml::from_str::<Target>(toml).unwrap_err();

        assert!(err.to_string().contains("bar_type"), "{err}");
    }

    fn reading(ticks: &[&str], bar_types: &[&str]) -> DataRequirements {
        DataRequirements {
            bar_types: bar_types
                .iter()
                .map(|&bar_type| BarType::from(bar_type))
                .collect(),
            ticks: ticks
                .iter()
                .map(|data| TickSeries {
                    data: NautilusDataType::from_str(data).unwrap(),
                    instrument_id: InstrumentId::from(GOLD),
                })
                .collect(),
            custom: vec![],
            options: vec![],
            warmup: SignedDuration::ZERO,
        }
    }

    fn quotes() -> DataRequirements {
        reading(&["quotes"], &[])
    }

    fn atr_bars(config: &TargetConfig, rule: DecisionRule) -> Option<(String, usize)> {
        atr_bars_reading(config, rule, &quotes())
    }

    fn atr_bars_reading(
        config: &TargetConfig,
        rule: DecisionRule,
        requirements: &DataRequirements,
    ) -> Option<(String, usize)> {
        config
            .atr_bars(rule, requirements)
            .unwrap()
            .map(|atr| (atr.bar_type.to_string(), atr.args.period))
    }

    fn atr_bar_type(rule: DecisionRule, requirements: &DataRequirements) -> String {
        atr_bars_reading(&config(), rule, requirements).unwrap().0
    }

    fn atr_refused(rule: DecisionRule, requirements: &DataRequirements) -> String {
        assert!(Targets::new(config(), rule, requirements, &venue_of(commission())).is_err());
        format!("{:#}", config().validate(rule, requirements).unwrap_err())
    }

    /// On bars alone, the ATR's bars are composite bars of the cadence, built from the longest
    /// source bars whose length divides it, so each bar takes the fewest source bars.
    #[rstest]
    #[case::quarters(quotes(), every(15), "XAUUSD.ICMARKETS-15-MINUTE-MID-INTERNAL")]
    #[case::hours(quotes(), every(60), "XAUUSD.ICMARKETS-1-HOUR-MID-INTERNAL")]
    #[case::two_hours(quotes(), every(120), "XAUUSD.ICMARKETS-2-HOUR-MID-INTERNAL")]
    #[case::days(quotes(), every(24 * 60), "XAUUSD.ICMARKETS-1-DAY-MID-INTERNAL")]
    #[case::bars_of_quotes(
    reading(&[], &["XAUUSD.ICMARKETS-1-HOUR-BID-INTERNAL"]),
    rule(),
    "XAUUSD.ICMARKETS-15-MINUTE-MID-INTERNAL"
)]
    #[case::quotes_and_trades(
    reading(&["trades", "quotes"], &[]),
    rule(),
    "XAUUSD.ICMARKETS-15-MINUTE-MID-INTERNAL"
)]
    #[case::trades(
    reading(&["trades"], &[]),
    rule(),
    "XAUUSD.ICMARKETS-15-MINUTE-LAST-INTERNAL"
)]
    #[case::bars_of_trades(
    reading(&[], &["XAUUSD.ICMARKETS-1-HOUR-LAST-INTERNAL"]),
    rule(),
    "XAUUSD.ICMARKETS-15-MINUTE-LAST-INTERNAL"
)]
    #[case::source_bars(
    reading(&[], &["XAUUSD.ICMARKETS-1-HOUR-LAST-INTERNAL@1-MINUTE-EXTERNAL"]),
    rule(),
    "XAUUSD.ICMARKETS-15-MINUTE-LAST-INTERNAL@1-MINUTE-EXTERNAL"
)]
    #[case::source_bars_hourly(
    reading(&[], &["XAUUSD.ICMARKETS-1-HOUR-LAST-INTERNAL@1-MINUTE-EXTERNAL"]),
    every(60),
    "XAUUSD.ICMARKETS-1-HOUR-LAST-INTERNAL@1-MINUTE-EXTERNAL"
)]
    #[case::longest_of_five_minutes(
        several_source_bars(),
        rule(),
        "XAUUSD.ICMARKETS-15-MINUTE-ASK-INTERNAL@5-MINUTE-EXTERNAL"
    )]
    #[case::longest_of_an_hour(
        several_source_bars(),
        every(120),
        "XAUUSD.ICMARKETS-2-HOUR-LAST-INTERNAL@1-HOUR-EXTERNAL"
    )]
    #[case::longest_of_a_minute(
        several_source_bars(),
        every(3),
        "XAUUSD.ICMARKETS-3-MINUTE-BID-INTERNAL@1-MINUTE-EXTERNAL"
    )]
    fn the_atr_is_on_the_instruments_prices_built_at_the_decision_cadence(
        #[case] requirements: DataRequirements,
        #[case] rule: DecisionRule,
        #[case] expected: &str,
    ) {
        assert_eq!(atr_bar_type(rule, &requirements), expected);
    }

    /// An interval under a minute is the ATR's own, as the decision cadence is refused, and its step is
    /// in its largest whole unit.
    #[rstest]
    #[case::seconds(
        SignedDuration::from_secs(30),
        "XAUUSD.ICMARKETS-30-SECOND-MID-INTERNAL"
    )]
    #[case::milliseconds(
        SignedDuration::from_millis(250),
        "XAUUSD.ICMARKETS-250-MILLISECOND-MID-INTERNAL"
    )]
    fn an_atr_interval_under_a_minute_is_in_its_largest_whole_unit(
        #[case] interval: SignedDuration,
        #[case] expected: &str,
    ) {
        let target = of(toml::from_str(&format!(
            "limit = '2h'\natr = {{ period = 14, bar_interval = '{interval:#}' }}"
        ))
        .unwrap());

        let bars = atr_bars(&target, DecisionRule::Every(interval)).unwrap();

        assert_eq!(bars.0, expected);
    }

    #[rstest]
    fn target_atr_interval_selects_its_own_longest_compatible_source() {
        let target = of(toml::from_str(
            "limit = '2h'\natr = { period = 14, bar_interval = '15m' }",
        )
        .unwrap());
        let bars = atr_bars_reading(&target, every(1), &several_source_bars()).unwrap();

        assert_eq!(
            bars.0,
            "XAUUSD.ICMARKETS-15-MINUTE-ASK-INTERNAL@5-MINUTE-EXTERNAL"
        );
    }

    #[rstest]
    #[case(45, false)]
    #[case(40, false)]
    #[case(75, true)]
    fn explicit_atr_closes_after_the_decision_margin(#[case] millis: i64, #[case] safe: bool) {
        let target = of(toml::from_str(
            "limit = '2h'\natr = { period = 1, bar_interval = '50ms' }",
        )
        .unwrap());
        let rule = DecisionRule::Every(SignedDuration::from_millis(millis));
        assert_eq!(target.validate(rule, &quotes()).is_ok(), safe);
    }

    fn several_source_bars() -> DataRequirements {
        reading(
            &[],
            &[
                "XAUUSD.ICMARKETS-1-HOUR-BID-INTERNAL@1-MINUTE-EXTERNAL",
                "XAUUSD.ICMARKETS-4-HOUR-ASK-INTERNAL@5-MINUTE-EXTERNAL",
                "XAUUSD.ICMARKETS-1-DAY-LAST-INTERNAL@1-HOUR-EXTERNAL",
            ],
        )
    }

    #[rstest]
    #[case::hours(
        "XAUUSD.ICMARKETS-1-DAY-LAST-INTERNAL@1-HOUR-EXTERNAL",
        "XAUUSD.ICMARKETS-1-HOUR-LAST-EXTERNAL"
    )]
    #[case::ticks(
        "XAUUSD.ICMARKETS-1-HOUR-LAST-INTERNAL@100-TICK-EXTERNAL",
        "XAUUSD.ICMARKETS-100-TICK-LAST-EXTERNAL"
    )]
    fn an_atr_on_bars_alone_not_dividing_the_cadence_is_refused_naming_both(
        #[case] bar_type: &str,
        #[case] source: &str,
    ) {
        let err = atr_refused(rule(), &reading(&[], &[bar_type]));

        assert!(err.contains("15m"), "{err}");
        assert!(err.contains(source), "{err}");
    }

    #[rstest]
    fn an_atr_on_an_instrument_the_strategy_reads_no_prices_of_is_refused() {
        let elsewhere = DataRequirements {
            bar_types: vec![BarType::from(
                "EURUSD.ICMARKETS-1-HOUR-LAST-INTERNAL@1-MINUTE-EXTERNAL",
            )],
            ticks: vec![
                TickSeries {
                    data: NautilusDataType::QuoteTick,
                    instrument_id: InstrumentId::from("EURUSD.ICMARKETS"),
                },
                TickSeries {
                    data: NautilusDataType::OrderBookDepth,
                    instrument_id: InstrumentId::from(GOLD),
                },
            ],
            custom: vec![],
            options: vec![],
            warmup: SignedDuration::ZERO,
        };

        let err = atr_refused(rule(), &elsewhere);

        assert!(err.contains(GOLD), "{err}");
        assert!(err.contains("model.target.bracket.atr"), "{err}");
        assert!(of(in_bps(20, 10)).validate(rule(), &elsewhere).is_ok());
        let time = time_only(SignedDuration::from_hours(1));
        let err = format!("{:#}", time.validate(rule(), &elsewhere).unwrap_err());
        assert!(err.contains(GOLD), "{err}");
        assert!(err.contains("model.target.atr"), "{err}");
    }

    /// An `atr` distance without an `atr` table has an ATR of 14 bars, Wilder's period.
    #[rstest]
    fn an_atr_distance_without_an_atr_table_has_an_atr_of_14_bars() {
        let default = of(exiting(BracketSpec {
            atr: None,
            ..exits_of_config()
        }));
        let overridden = of(exiting(BracketSpec {
            atr: Some(atr_of(20)),
            ..exits_of_config()
        }));

        assert!(default.validate(rule(), &quotes()).is_ok());
        assert_eq!(atr_bars(&default, rule()).unwrap().1, 14);
        assert_eq!(atr_bars(&overridden, rule()).unwrap().1, 20);
        assert_eq!(atr_bars(&of(in_bps(20, 10)), rule()), None);
    }

    fn refused_alone(config: &TargetConfig) -> (String, String) {
        match config.validate(rule(), &quotes()).unwrap_err() {
            ConfigError::InvalidValue { field, reason } => (field, reason),
            err => panic!("not one invalid value: {err:?}"),
        }
    }

    fn blueprint(target: TargetConfig) -> anyhow::Result<ModelBlueprint> {
        ModelBlueprint::new(
            StrategyId::from("TARGETS-001"),
            last_mid(InstrumentId::from(GOLD)).build().unwrap(),
            ModelConfig {
                decision: rule(),
                target,
                ..testing::config()
            },
            quotes(),
        )
    }

    #[rstest]
    fn an_atr_table_beside_a_bracket_is_refused_under_the_targets() {
        let config = of(Target {
            atr: Some(DEFAULT_ATR.into()),
            ..bracket()
        });

        let (field, reason) = refused_alone(&config);

        assert_eq!(field, "model.target.atr");
        assert!(reason.contains("bracket"), "{reason}");
    }

    /// Nautilus builds only bars whose step divides the next unit (`BarSpecification::new_checked`).
    #[rstest]
    #[case::ninety_minutes(90, "1h 30m")]
    #[case::seven_minutes(7, "7m")]
    fn an_atr_on_a_cadence_nautilus_builds_no_bars_of_is_refused(
        #[case] minutes: i64,
        #[case] cadence: &str,
    ) {
        let err = format!(
            "{:#}",
            config().validate(every(minutes), &quotes()).unwrap_err()
        );

        assert!(err.contains(&format!("cadence {cadence}")), "{err}");
    }

    #[rstest]
    fn a_bracket_and_a_time_only_target_are_valid() {
        assert!(config().validate(rule(), &quotes()).is_ok());
        assert!(
            time_only(SignedDuration::from_hours(1))
                .validate(rule(), &quotes())
                .is_ok()
        );
    }

    #[rstest]
    #[case::stop_of_no_atr(
    of(exiting(BracketSpec {
        stop: Distance::Atr(Decimal::ZERO),
        ..exits_of_config()
    })),
    "model.target.bracket"
)]
    #[case::bracket_of_no_limit(
    of(Target {
        limit: SignedDuration::ZERO,
        ..bracket()
    }),
    "model.target.limit"
)]
    #[case::time_only_of_a_negative_limit(
    time_only(SignedDuration::from_mins(-5)),
    "model.target.limit"
)]
    fn a_distance_or_a_limit_not_positive_is_refused_under_its_field(
        #[case] config: TargetConfig,
        #[case] field: &str,
    ) {
        let (refused, _) = refused_alone(&config);
        let err = format!("{:#}", blueprint(config).unwrap_err());

        assert_eq!(refused, field);
        assert!(err.contains(field), "{err}");
    }

    /// Nautilus' `AverageTrueRange::new` panics on arguments it refuses. Validating builds the ATR, so
    /// the load stops there.
    #[rstest]
    #[should_panic(expected = "period")]
    fn an_atr_of_no_bars_panics_as_validated() {
        let config = of(exiting(BracketSpec {
            atr: Some(atr_of(0)),
            ..exits_of_config()
        }));
        let _ = config.validate(rule(), &quotes());
    }

    fn half_point() -> InstrumentAny {
        InstrumentAny::CryptoPerpetual(
            CryptoPerpetual::builder()
                .instrument_id(InstrumentId::from("HALF-PERP.TEST"))
                .raw_symbol(Symbol::from("HALF-PERP"))
                .base_currency(Currency::BTC())
                .quote_currency(Currency::USDT())
                .settlement_currency(Currency::USDT())
                .is_inverse(false)
                .price_precision(1)
                .size_precision(0)
                .price_increment(Price::from("0.5"))
                .size_increment(Quantity::from(1))
                .multiplier(Quantity::from(1))
                .lot_size(Quantity::from(1))
                .ts_event(UnixNanos::default())
                .ts_init(UnixNanos::default())
                .build()
                .unwrap(),
        )
    }

    fn exits(target: Target, reference: &str, atr: Option<f64>) -> [(String, String); 2] {
        let reference = Decimal::from_str_exact(reference).unwrap();
        let exits = super::exits(target.bracket.unwrap(), &half_point(), reference, atr)
            .unwrap()
            .expect("exits off the reference");
        [exits.long, exits.short].map(|bracket| {
            (
                bracket.take_profit.to_string(),
                bracket.stop_loss.to_string(),
            )
        })
    }

    /// Each exit lands on the nearest half-point tick, and a tie goes away from the reference.
    #[rstest]
    #[case::basis_points_on_and_below_a_half_tick(
    in_bps(10, 12),
    None,
    [("1001.0", "999.0"), ("999.0", "1001.0")]
)]
    #[case::basis_points_above_a_half_tick(
    in_bps(13, 10),
    None,
    [("1001.5", "999.0"), ("998.5", "1001.0")]
)]
    #[case::a_tie_between_two_ticks(
    exiting(BracketSpec {
        take_profit: Distance::BasisPoints(Decimal::new(125, 1)),
        stop: Distance::BasisPoints(Decimal::from(10)),
        atr: None,
    }),
    None,
    [("1001.5", "999.0"), ("998.5", "1001.0")]
)]
    #[case::multiples_of_the_atr(
    exiting(BracketSpec {
        take_profit: Distance::Atr(Decimal::new(15, 1)),
        stop: Distance::Atr(Decimal::from(2)),
        ..exits_of_config()
    }),
    Some(2.1),
    [("1003.0", "996.0"), ("997.0", "1004.0")]
)]
    fn exits_are_their_distances_from_the_reference_on_the_nearest_tick(
        #[case] target: Target,
        #[case] atr: Option<f64>,
        #[case] expected: [(&str, &str); 2],
    ) {
        assert_eq!(
            exits(target, "1000.0", atr),
            expected.map(|(take_profit, stop)| (take_profit.to_string(), stop.to_string()))
        );
    }

    /// A tiny ATR of 0.1 on half-point ticks from 1000.0. An exit on the decision's price is no
    /// distance, so P&L in R has no stop to measure by.
    #[rstest]
    fn an_exit_rounding_onto_the_reference_gives_no_exits() {
        let exits_of = |take_profit: Decimal, stop: Decimal| {
            let bracket = BracketSpec {
                take_profit: Distance::Atr(take_profit),
                stop: Distance::Atr(stop),
                atr: None,
            };
            super::exits(bracket, &half_point(), Decimal::from(1000), Some(0.1)).unwrap()
        };

        assert_eq!(exits_of(Decimal::from(10), Decimal::ONE), None);
        assert_eq!(exits_of(Decimal::new(15, 1), Decimal::from(10)), None);
        assert!(exits_of(Decimal::from(10), Decimal::from(10)).is_some());
    }

    fn config_atr(change: impl FnOnce(&mut AtrArgs)) -> TargetConfig {
        let mut atr = atr_of(14);
        change(&mut atr.args);
        of(exiting(BracketSpec {
            atr: Some(atr),
            ..exits_of_config()
        }))
    }

    #[rstest]
    #[case::risk(TargetConfig {
    risk: "0.4%".parse().unwrap(),
    ..config()
})]
    #[case::take_profit_in_bps(of(exiting(BracketSpec {
    take_profit: Distance::BasisPoints(Decimal::from(21)),
    ..exits_of_config()
})))]
    #[case::take_profit_in_atrs(of(exiting(BracketSpec {
    take_profit: Distance::Atr(Decimal::from(20)),
    ..exits_of_config()
})))]
    #[case::stop(of(exiting(BracketSpec {
    stop: Distance::Atr(Decimal::from(2)),
    ..exits_of_config()
})))]
    #[case::atr_period(config_atr(|atr| atr.period = 15))]
    #[case::atr_moving_average(config_atr(|atr| atr.ma_type = Some(MovingAverageType::Simple)))]
    #[case::atr_use_previous(config_atr(|atr| atr.use_previous = Some(false)))]
    #[case::atr_value_floor(config_atr(|atr| atr.value_floor = Some(0.5)))]
    #[case::limit(of(Target {
    limit: SignedDuration::from_hours(3),
    ..bracket()
}))]
    fn the_fingerprint_changes_with_every_target_spec(#[case] changed: TargetConfig) {
        let base = last_mid(InstrumentId::from(GOLD))
            .build()
            .unwrap()
            .fingerprint();

        assert_eq!(
            fingerprint(base, &config(), rule(), &quotes()).unwrap(),
            fingerprint(base, &config(), rule(), &quotes()).unwrap()
        );
        assert_ne!(
            fingerprint(base, &config(), rule(), &quotes()).unwrap(),
            base
        );
        assert_ne!(
            fingerprint(base, &changed, rule(), &quotes()).unwrap(),
            fingerprint(base, &config(), rule(), &quotes()).unwrap()
        );
    }

    #[rstest]
    fn a_time_only_and_a_bracket_target_of_one_limit_and_two_limits_are_keyed_apart() {
        let base = Fingerprint::default();
        let keyed = |config: &TargetConfig| fingerprint(base, config, rule(), &quotes()).unwrap();
        let limit = SignedDuration::from_hours(1);
        let time = time_only(limit);
        let with_exits = of(Target {
            limit,
            ..in_bps(20, 10)
        });

        assert_ne!(keyed(&time), keyed(&with_exits));
        assert_ne!(keyed(&time), keyed(&time_only(limit * 2)));
        assert_ne!(
            keyed(&with_exits),
            keyed(&of(Target {
                limit: limit * 2,
                ..in_bps(20, 10)
            }))
        );
        assert_eq!(keyed(&time), keyed(&time_only(limit)));
    }

    #[rstest]
    #[case::bracket("[bracket]\ntake_profit = { bps = 20 }\nstop = { atr = 1.5 }\n[bracket.atr]")]
    #[case::time_only("[atr]")]
    fn dataset_fingerprint_keys_the_effective_target_atr_interval(#[case] table: &str) {
        let features = last_mid(InstrumentId::from(GOLD)).build().unwrap();
        let keyed = |interval: &str| {
            let spec =
                toml::from_str(&format!("limit = '2h'\n{table}\nperiod = 14\n{interval}")).unwrap();
            crate::model::dataset::fingerprint(
                &features,
                every(1),
                &of(spec),
                &quotes(),
                &venue_of(commission()),
            )
            .unwrap()
        };

        let omitted = keyed("");
        assert_eq!(omitted, keyed("bar_interval = '60s'"));
        assert_ne!(omitted, keyed("bar_interval = '15m'"));
    }

    #[rstest]
    fn the_fingerprint_reads_the_atrs_default_period_as_written_out() {
        let base = last_mid(InstrumentId::from(GOLD))
            .build()
            .unwrap()
            .fingerprint();
        let default = of(exiting(BracketSpec {
            atr: None,
            ..exits_of_config()
        }));
        let written_out = of(exiting(BracketSpec {
            atr: Some(
                AtrArgs {
                    period: 14,
                    ma_type: Some(MovingAverageType::Wilder),
                    use_previous: Some(true),
                    value_floor: Some(0.0),
                }
                .into(),
            ),
            ..exits_of_config()
        }));

        assert_eq!(
            fingerprint(base, &default, rule(), &quotes()).unwrap(),
            fingerprint(base, &config(), rule(), &quotes()).unwrap()
        );
        assert_eq!(
            fingerprint(base, &written_out, rule(), &quotes()).unwrap(),
            fingerprint(base, &config(), rule(), &quotes()).unwrap()
        );
    }

    #[rstest]
    fn a_time_only_targets_atr_changes_the_fingerprint() {
        let keyed = |period| {
            let time = of(Target::builder()
                .limit(SignedDuration::from_hours(1))
                .atr(atr_of(period))
                .build());
            fingerprint(Fingerprint::default(), &time, rule(), &quotes()).unwrap()
        };

        assert_ne!(keyed(14), keyed(15));
    }

    #[rstest]
    fn the_source_of_the_atrs_bars_changes_the_fingerprint() {
        let base = Fingerprint::default();
        let keyed = |config: &TargetConfig, requirements: &DataRequirements| {
            fingerprint(base, config, rule(), requirements).unwrap()
        };
        let trades = reading(&["trades"], &[]);
        let bars = reading(
            &[],
            &["XAUUSD.ICMARKETS-1-HOUR-LAST-INTERNAL@1-MINUTE-EXTERNAL"],
        );

        assert_ne!(keyed(&config(), &quotes()), keyed(&config(), &trades));
        assert_ne!(keyed(&config(), &quotes()), keyed(&config(), &bars));
        assert_ne!(keyed(&config(), &trades), keyed(&config(), &bars));
        let bps = of(in_bps(20, 10));
        assert_eq!(keyed(&bps, &quotes()), keyed(&bps, &trades));
        let time = time_only(SignedDuration::from_hours(1));
        assert_ne!(keyed(&time, &quotes()), keyed(&time, &trades));
    }

    #[rstest]
    fn a_decision_settles_within_its_limit() {
        let time = time_only(SignedDuration::from_hours(1));

        assert_eq!(config().settles_within(), SignedDuration::from_hours(2));
        assert_eq!(time.settles_within(), SignedDuration::from_hours(1));
    }

    #[rstest]
    #[case::a_gain("0.0005 USDT", 1)]
    #[case::a_loss("-0.44 USD", -1)]
    #[case::nought("0 USD", 0)]
    fn an_outcome_has_the_sign_of_its_pnl(#[case] pnl: &str, #[case] sign: i8) {
        let outcome = Outcome {
            pnl: Money::from(pnl),
            commission: Money::from("0.1 USD"),
            exit: Exit::Time,
            unit: Money::from("1 USD"),
        };

        assert_eq!(outcome.sign(), sign);
    }

    /// A stop of 3.00 on gold, which trades in whole ounces. On a dataset balance of 100 USD the
    /// reference stake buys 0.1 oz, which rounds down to none on either side.
    #[rstest]
    fn a_target_whose_size_at_the_reference_stake_rounds_to_none_is_none() {
        let probe = Probe::holding(Some(gold()));
        probe.quoted_at(InstrumentId::from(GOLD), "4001.50", "4001.70");
        let venue = DatasetVenue {
            balance: Money::from("100 USD"),
            ..venue_of(commission())
        };

        let set = setter_on(&of(wide_take_profit()), &venue)
            .at(&probe)
            .unwrap();

        assert_eq!(
            set,
            Err(NoTarget::NoSize {
                instrument_id: InstrumentId::from(GOLD),
                side: Side::Long,
                one_r: Decimal::from(3),
                stake: Stake::new(risk()),
                balance: Money::from("100 USD"),
            })
        );
    }

    /// Fails a run with a denial of the order `D7-L-E` at 00:00:02, and with a size of none at the
    /// decision of 00:00:00.000000001 on a dataset balance of 100 USD, in the order given; returns the
    /// run's failure (`SettledRows::take`).
    fn failed_by(denied_first: bool) -> String {
        let mut probe = Probe::holding(Some(gold()));
        probe.quoted_at(InstrumentId::from(GOLD), "4001.50", "4001.70");
        let config = of(wide_take_profit());
        let targets = Targets::new(
            config.clone(),
            rule(),
            &reading_its_quotes(&config),
            &holding("100 USD"),
        )
        .unwrap();
        let rows = SettledRows::default();
        let denied = OrderDenied::new(
            TraderId::from("HELIX-001"),
            StrategyId::from("S-001"),
            InstrumentId::from(GOLD),
            ClientOrderId::from("D7-L-E"),
            Ustr::from("QUANTITY_BELOW_MINIMUM"),
            UUID4::new(),
            UnixNanos::from(2_000_000_000),
            UnixNanos::from(2_000_000_000),
        );

        if denied_first {
            targets.on_order_denied(&probe, &denied, &rows);
        }
        targets.open(&mut probe, decision(), &rows).unwrap();
        if !denied_first {
            targets.on_order_denied(&probe, &denied, &rows);
        }
        format!("{:#}", rows.take().unwrap_err())
    }

    #[rstest]
    #[case::a_denial_then_a_size_of_none(true, "D7-L-E", "00:00:00.000000001")]
    #[case::a_size_of_none_then_a_denial(false, "00:00:00.000000001", "D7-L-E")]
    fn a_dataset_run_failed_twice_reports_its_first_failure(
        #[case] denied_first: bool,
        #[case] first: &str,
        #[case] second: &str,
    ) {
        let failure = failed_by(denied_first);

        assert!(failure.contains(first), "{first}: {failure}");
        assert!(!failure.contains(second), "{second}: {failure}");
    }

    /// A dataset run sends each side at the reference stake of the dataset balance, whatever the
    /// account holds.
    #[rstest]
    fn a_dataset_run_sends_each_side_at_the_size_its_row_is_priced_at() {
        let mut probe = Probe::holding(Some(aud()));
        probe.quoted(InstrumentId::from(AUD), "0.70000");
        let targets = targets(on_aud(in_bps(20, 10)));

        targets
            .open(&mut probe, decision(), &SettledRows::default())
            .unwrap();

        for entry in ["D0-L-E", "D0-S-E"] {
            let order = probe.cache().order(&ClientOrderId::from(entry)).unwrap();
            assert_eq!(order.quantity(), Quantity::from(428_571), "{entry}");
            assert_eq!(
                orders::entry_risk(&order),
                Some(orders::EntryRisk {
                    r: Money::from_str_exact("299.9997 USD").unwrap(),
                    multiple: Decimal::ONE,
                }),
                "{entry}"
            );
        }
    }

    #[rstest]
    #[case::a_balance_in_euros(
    DatasetVenue {
        balance: Money::from("100000 EUR"),
        ..venue_of(commission())
    },
    &["EUR", "balance"]
)]
    #[case::a_commission_in_euros(venue_of(in_euros()), &["EUR"])]
    fn a_dataset_venue_in_another_currency_than_the_targets_pnl_is_refused_as_the_targets_start(
        #[case] venue: DatasetVenue,
        #[case] named: &[&str],
    ) {
        let probe = Probe::holding(Some(gold()));
        let targets = Targets::new(lot(no_exits()), rule(), &quotes(), &venue).unwrap();

        let err = format!("{:#}", targets.start(&probe).unwrap_err());

        for named in named {
            assert!(err.contains(named), "{named}: {err}");
        }
    }

    /// The pair through which a target on AUD/USD converts a dataset balance in EUR.
    const EURUSD: &str = "EUR/USD.SIM";

    fn converting_through_eurusd() -> TargetConfig {
        TargetConfig {
            conversions: Conversions::new(vec![InstrumentId::from(EURUSD)]),
            ..on_aud(in_bps(20, 10))
        }
    }

    fn holding(balance: &str) -> DatasetVenue {
        DatasetVenue {
            balance: Money::from(balance),
            ..venue_of(commission())
        }
    }

    fn holding_eurusd() -> Probe {
        let probe = Probe::holding(Some(aud()));
        probe
            .cache_rc()
            .borrow_mut()
            .add_instrument(InstrumentAny::CurrencyPair(default_fx_ccy(
                Symbol::from("EUR/USD"),
                Some(Venue::from("SIM")),
            )))
            .unwrap();
        probe
    }

    /// Unconverted, 100,000 would buy 428,571. At the rate swapped, 80,000 USD would buy 342,857.
    #[rstest]
    fn the_reference_stake_is_of_the_dataset_balance_converted_at_the_decisions_rate() {
        let probe = holding_eurusd();
        probe.quoted(InstrumentId::from(AUD), "0.70000");
        probe.quoted_at(InstrumentId::from(EURUSD), "1.24990", "1.25010");

        let set = setter_on(&converting_through_eurusd(), &holding("100000 EUR"))
            .at(&probe)
            .unwrap()
            .unwrap();

        for side in [&set.long, &set.short] {
            assert_eq!(side.equity, Money::from("125000 USD"));
            assert_eq!(side.unit, Money::from_str_exact("374.9998 USD").unwrap());
        }
    }

    #[rstest]
    fn a_decision_with_no_rate_of_the_dataset_balance_sets_no_target() {
        let probe = holding_eurusd();
        probe.quoted(InstrumentId::from(AUD), "0.70000");
        let config = converting_through_eurusd();

        let set = setter_on(&config, &holding("100000 EUR"))
            .at(&probe)
            .unwrap();

        assert_eq!(
            set,
            Err(NoTarget::NoRate {
                instrument_id: InstrumentId::from(AUD),
                balance: Money::from("100000 EUR"),
                pnl: Currency::USD(),
                rates: config.conversions.rates(),
            })
        );
    }

    #[rstest]
    fn a_dataset_balance_the_pairs_reach_the_pnl_from_starts_the_targets_and_another_is_refused() {
        let targets_on = |balance| {
            let config = converting_through_eurusd();
            let requirements = reading_its_quotes(&config);
            Targets::new(config, rule(), &requirements, &holding(balance)).unwrap()
        };
        let probe = holding_eurusd();

        targets_on("100000 EUR").start(&probe).unwrap();
        let err = format!(
            "{:#}",
            targets_on("15000000 JPY").start(&probe).unwrap_err()
        );

        assert!(err.contains("JPY") && err.contains(EURUSD), "{err}");
    }

    /// A strategy registered without a node, as the handle's tests do.
    #[derive(Debug)]
    struct Probe {
        core: StrategyCore,
    }

    nautilus_strategy!(Probe);

    impl DataActor for Probe {}

    impl Probe {
        fn holding(instrument: Option<InstrumentAny>) -> Self {
            let mut probe = Self {
                core: StrategyCore::new(StrategyConfig {
                    strategy_id: Some(StrategyId::from("S-001")),
                    order_id_tag: Some("001".to_string()),
                    ..Default::default()
                }),
            };
            let clock = Rc::new(RefCell::new(VirtualClock::new()));
            clock
                .borrow_mut()
                .register_default_handler(TimeEventCallback::from(|_: TimeEvent| {}));
            let cache = Rc::new(RefCell::new(Cache::default()));
            if let Some(instrument) = instrument {
                cache.borrow_mut().add_instrument(instrument).unwrap();
            }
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

        fn quoted(&self, instrument_id: InstrumentId, mid: &str) {
            let mid = Decimal::from_str_exact(mid).unwrap();
            let tick = Decimal::new(1, 5);
            self.quoted_at(
                instrument_id,
                &(mid - tick).to_string(),
                &(mid + tick).to_string(),
            );
        }

        fn quoted_at(&self, instrument_id: InstrumentId, bid: &str, ask: &str) {
            self.cache_rc()
                .borrow_mut()
                .add_quote(QuoteTick::new(
                    instrument_id,
                    Price::from(bid),
                    Price::from(ask),
                    Quantity::from(1),
                    Quantity::from(1),
                    UnixNanos::default(),
                    UnixNanos::default(),
                ))
                .unwrap();
        }

        fn orders(&self) -> Vec<String> {
            let cache = self.cache();
            let mut orders: Vec<String> = cache
                .orders(None, None, None, None, None)
                .iter()
                .map(|order| order.client_order_id().to_string())
                .collect();
            orders.sort();
            orders
        }
    }

    const AUD: &str = "AUD/USD.SIM";

    fn aud() -> InstrumentAny {
        InstrumentAny::CurrencyPair(audusd_sim())
    }

    fn inverse() -> InstrumentAny {
        InstrumentAny::CryptoPerpetual(btcusd_bybit())
    }

    fn trading(spec: Target, instrument_id: InstrumentId) -> TargetConfig {
        TargetConfig::builder()
            .instrument_id(instrument_id)
            .risk(risk())
            .spec(spec)
            .build()
    }

    fn on_aud(spec: Target) -> TargetConfig {
        trading(spec, InstrumentId::from(AUD))
    }

    fn no_exits() -> Target {
        Target::builder()
            .limit(SignedDuration::from_hours(1))
            .atr(atr_of(1))
            .build()
    }

    /// AUD/USD ticks are 0.00001, so the stop is a tick from 0.70000 and none from 0.07000.
    fn tight_stop() -> Target {
        exiting(BracketSpec {
            take_profit: Distance::BasisPoints(Decimal::from(20)),
            stop: Distance::BasisPoints(Decimal::new(1, 1)),
            atr: None,
        })
    }

    fn commission() -> Commission {
        Commission::Rate(Decimal::new(3, 5))
    }

    fn reading_its_quotes(config: &TargetConfig) -> DataRequirements {
        DataRequirements {
            bar_types: vec![],
            ticks: vec![TickSeries {
                data: NautilusDataType::QuoteTick,
                instrument_id: config.instrument_id,
            }],
            custom: vec![],
            options: vec![],
            warmup: SignedDuration::ZERO,
        }
    }

    fn setter(config: &TargetConfig) -> TargetSetter {
        setter_on(config, &venue_of(commission()))
    }

    fn setter_on(config: &TargetConfig, venue: &DatasetVenue) -> TargetSetter {
        TargetSetter::new(config, rule(), &reading_its_quotes(config), venue).unwrap()
    }

    fn targets(config: TargetConfig) -> Rc<Targets> {
        let requirements = reading_its_quotes(&config);
        Targets::new(config, rule(), &requirements, &venue_of(commission())).unwrap()
    }

    fn feeding(setter: &TargetSetter) -> Warmup {
        setter.warmed(Warmup::replayed(&quotes()))
    }

    fn warmed(setter: TargetSetter, bar: &Bar) -> TargetSetter {
        feeding(&setter).on_bar(bar).unwrap();
        setter
    }

    fn quarter(instrument_id: &str, [open, high, low, close]: [&str; 4]) -> Bar {
        Bar::new(
            BarType::from(format!("{instrument_id}-15-MINUTE-MID-INTERNAL").as_str()),
            Price::from(open),
            Price::from(high),
            Price::from(low),
            Price::from(close),
            Quantity::from(1),
            UnixNanos::default(),
            UnixNanos::default(),
        )
    }

    fn decision() -> FeatureRow {
        FeatureRow {
            strategy_id: StrategyId::from("S-001"),
            features: vec![1.0],
            ts_event: UnixNanos::from(1),
            ts_init: UnixNanos::from(1),
        }
    }

    #[rstest]
    fn a_bracket_is_set_on_each_side_with_the_worth_of_its_stop_at_the_reference_stake() {
        let probe = Probe::holding(Some(aud()));
        probe.quoted(InstrumentId::from(AUD), "0.70000");

        let set = setter(&on_aud(in_bps(20, 10))).at(&probe).unwrap().unwrap();

        assert_eq!(
            set.long.bracket,
            Some(Bracket {
                take_profit: Price::from("0.70140"),
                stop_loss: Price::from("0.69930"),
            })
        );
        assert_eq!(
            set.short.bracket,
            Some(Bracket {
                take_profit: Price::from("0.69860"),
                stop_loss: Price::from("0.70070"),
            })
        );

        for side in [&set.long, &set.short] {
            assert_eq!(side.reference, Price::from("0.70000"));
            assert_eq!(side.time_limit, SignedDuration::from_hours(2));
            assert_eq!(side.one_r, Decimal::new(70, 5));
            assert_eq!(side.equity, Money::from("100000 USD"));
            assert_eq!(side.unit, Money::from_str_exact("299.9997 USD").unwrap());
        }
    }

    #[rstest]
    fn a_trade_on_a_stop_worth_under_half_a_cent_realizes_over_its_exact_worth() {
        let probe = Probe::holding(Some(aud()));
        let aud = InstrumentId::from(AUD);
        probe.quoted_at(aud, "0.70000", "0.70001");
        let venue = DatasetVenue {
            balance: Money::from("1 USD"),
            ..venue_of(commission())
        };

        let set = setter_on(&trading(in_bps(20, 3), aud), &venue)
            .at(&probe)
            .unwrap()
            .unwrap();

        assert_eq!(
            set.long.unit,
            Money::from_str_exact("0.002795 USD").unwrap()
        );
        let outcome = |unit| Outcome {
            pnl: Money::from_str_exact("-0.00559 USD").unwrap(),
            commission: Money::from("0 USD"),
            exit: Exit::Stop,
            unit,
        };
        let row = DatasetRow::of(&TargetRow {
            decision: decision(),
            payoff: PerSide {
                long: set.long.payoff.clone(),
                short: set.short.payoff.clone(),
            },
            outcomes: Outcomes {
                long: outcome(set.long.unit),
                short: outcome(set.short.unit),
            },
            settled_at: UnixNanos::from(2),
        });

        for side in [Side::Long, Side::Short] {
            let realized = row.trade(side).realized();
            assert!((realized + 2.0).abs() < 1e-12, "{side:?}: {realized}");
        }
    }

    const SWAP: &str = "BTC-USDT-SWAP.OKX";

    /// BTC-USDT-SWAP as OKX defines it.
    fn swap() -> InstrumentAny {
        InstrumentAny::CryptoPerpetual(
            CryptoPerpetual::builder()
                .instrument_id(InstrumentId::from(SWAP))
                .raw_symbol(Symbol::from("BTC-USDT-SWAP"))
                .base_currency(Currency::BTC())
                .quote_currency(Currency::USDT())
                .settlement_currency(Currency::USDT())
                .is_inverse(false)
                .price_precision(1)
                .size_precision(2)
                .price_increment(Price::from("0.1"))
                .size_increment(Quantity::from("0.01"))
                .multiplier(Quantity::from("0.01"))
                .lot_size(Quantity::from("0.01"))
                .ts_event(UnixNanos::default())
                .ts_init(UnixNanos::default())
                .build()
                .unwrap(),
        )
    }

    #[rstest]
    fn a_time_only_target_is_set_with_the_worth_of_its_atr_through_the_multiplier() {
        let probe = Probe::holding(Some(swap()));
        probe.quoted_at(InstrumentId::from(SWAP), "99999.9", "100000.1");
        let config = trading(no_exits(), InstrumentId::from(SWAP));
        let bar = quarter(SWAP, ["100000.0", "100075.0", "99925.0", "100000.0"]);
        let venue = DatasetVenue {
            balance: Money::from("100000 USDT"),
            ..venue_of(Commission::Rate(Decimal::ZERO))
        };
        let setter = warmed(setter_on(&config, &venue), &bar);

        let set = setter.at(&probe).unwrap().unwrap();

        for side in [&set.long, &set.short] {
            assert_eq!(side.one_r, Decimal::from(150));
            assert_eq!(side.unit, Money::from("300 USDT"));
            assert_eq!(side.bracket, None);
            assert_eq!(side.reference, Price::from("100000.00"));
            assert_eq!(side.time_limit, SignedDuration::from_hours(1));
        }
    }

    #[rstest]
    #[case::time_only(no_exits())]
    #[case::a_bracket_in_atrs(exiting(BracketSpec {
    take_profit: Distance::Atr(Decimal::from(2)),
    stop: Distance::Atr(Decimal::ONE),
    atr: Some(atr_of(1)),
}))]
    fn a_target_on_an_atr_of_nought_says_so_and_names_its_bars(#[case] spec: Target) {
        let probe = Probe::holding(Some(gold()));
        probe.quoted_at(InstrumentId::from(GOLD), "3999.90", "4000.10");
        let flat = quarter(GOLD, ["4000.00"; 4]);

        let set = warmed(setter(&of(spec)), &flat).at(&probe).unwrap();

        assert_eq!(
            set,
            Err(NoTarget::FlatAtr(BarType::from(
                "XAUUSD.ICMARKETS-15-MINUTE-MID-INTERNAL"
            )))
        );
    }

    #[rstest]
    #[case::a_bracket(in_bps(20, 10))]
    #[case::time_only(no_exits())]
    fn a_target_with_no_price_to_set_it_from_says_so(#[case] spec: Target) {
        let probe = Probe::holding(Some(gold()));

        let set = warmed(setter(&of(spec)), &gold_bar()).at(&probe).unwrap();

        assert_eq!(set, Err(NoTarget::NoPrice(InstrumentId::from(GOLD))));
    }

    fn symmetric() -> TargetConfig {
        let distance = Distance::Atr(Decimal::new(3, 1));
        of(Target {
            bracket: Some(BracketSpec {
                take_profit: distance,
                stop: distance,
                atr: Some(atr_of(4)),
            }),
            limit: SignedDuration::from_mins(5),
            atr: None,
        })
    }

    fn gold_bar() -> Bar {
        let price = |p: &str| Price::from(p);
        Bar::new(
            BarType::from("XAUUSD.ICMARKETS-15-MINUTE-MID-INTERNAL"),
            price("4000.00"),
            price("4001.00"),
            price("3999.00"),
            price("4000.00"),
            Quantity::from(1),
            UnixNanos::default(),
            UnixNanos::default(),
        )
    }

    fn wide_gold_bar() -> Bar {
        let price = |p: &str| Price::from(p);
        Bar::new(
            BarType::from("XAUUSD.ICMARKETS-15-MINUTE-MID-INTERNAL"),
            price("4000.00"),
            price("4003.00"),
            price("3997.00"),
            price("4000.00"),
            Quantity::from(1),
            UnixNanos::default(),
            UnixNanos::default(),
        )
    }

    #[rstest]
    fn a_setter_sharing_a_width_sets_its_exits_at_the_width_read_then() {
        let config = symmetric();
        let width = config.width(rule(), &quotes()).unwrap();
        let setter = TargetSetter::sharing(
            &config,
            rule(),
            &quotes(),
            &venue_of(commission()),
            Some(&width),
        )
        .unwrap();
        let probe = Probe::holding(Some(gold()));
        probe.quoted_at(InstrumentId::from(GOLD), "3999.99", "4000.01");
        let warmup = feeding(&setter);
        let read = |probe: &Probe| {
            let set = setter.at(probe).unwrap().ok();
            let stop = set.map(|set| set.long.bracket.unwrap().stop_loss);
            (width.length(4000.0), stop)
        };

        for _ in 0..3 {
            warmup.on_bar(&gold_bar()).unwrap();
        }
        let cold = read(&probe);
        warmup.on_bar(&gold_bar()).unwrap();
        let warm = read(&probe);
        warmup.on_bar(&wide_gold_bar()).unwrap();
        let wider = read(&probe);

        assert_eq!(cold, (None, None));
        assert_eq!(warm, (Some(0.6), Some(Price::from("3999.40"))));
        assert_eq!(wider, (Some(0.9), Some(Price::from("3999.10"))));
    }

    #[rstest]
    #[case::of_another_period(
    Target {
        bracket: symmetric().spec.bracket.map(|bracket| BracketSpec {
            atr: Some(DEFAULT_ATR.into()),
            ..bracket
        }),
        ..symmetric().spec
    },
    "period: 14"
)]
    #[case::in_basis_points(in_bps(10, 10), "ATR None")]
    fn a_setter_refuses_to_share_the_atr_of_another_width(
        #[case] other: Target,
        #[case] shared: &str,
    ) {
        let width = of(other).width(rule(), &quotes()).unwrap();

        let err = TargetSetter::sharing(
            &symmetric(),
            rule(),
            &quotes(),
            &venue_of(commission()),
            Some(&width),
        )
        .unwrap_err()
        .to_string();

        assert!(err.contains(shared), "{err}");
        assert!(err.contains("period: 4,"), "{err}");
    }

    #[rstest]
    fn a_width_in_basis_points_is_of_the_price_it_is_read_at() {
        let width = of(in_bps(10, 10)).width(rule(), &quotes()).unwrap();

        assert!(width.initialized());
        assert_eq!(width.length(4000.0), Some(4.0));
        assert_eq!(width.length(2000.0), Some(2.0));
    }

    #[rstest]
    #[case::time_only(time_only(SignedDuration::from_hours(1)), &["bracket"])]
    #[case::two_distances(of(in_bps(20, 10)), &["20 bps", "10 bps"])]
    fn a_width_needs_a_bracket_of_one_distance(
        #[case] config: TargetConfig,
        #[case] named: &[&str],
    ) {
        let err = config.width(rule(), &quotes()).unwrap_err().to_string();

        for named in named {
            assert!(err.contains(named), "{named}: {err}");
        }
    }

    /// The width is read at the target's cadence, every 15 minutes, each firing 10 ms after its grid
    /// time.
    #[rstest]
    fn a_width_is_read_at_the_decisions_of_its_cadence() {
        let width = symmetric().width(rule(), &quotes()).unwrap();
        let quarter = "2026-10-21T10:15:00Z".parse::<Timestamp>().unwrap();
        let at = |offset: SignedDuration| UnixNanos::from(quarter + offset);

        assert_eq!(
            width.decision(at(SignedDuration::from_millis(10))),
            at(SignedDuration::ZERO)
        );
        assert_eq!(
            width.decision(at(SignedDuration::from_nanos(10_000_001))),
            at(SignedDuration::from_mins(15))
        );
        assert_eq!(width.limit(), SignedDuration::from_mins(5));
    }

    #[rstest]
    fn a_target_on_a_cold_atr_says_so_and_names_its_bars() {
        let probe = Probe::holding(None);

        let set = setter(&config()).at(&probe).unwrap();

        assert_eq!(
            set,
            Err(NoTarget::ColdAtr(BarType::from(
                "XAUUSD.ICMARKETS-15-MINUTE-MID-INTERNAL"
            )))
        );
    }

    #[rstest]
    fn a_target_with_an_exit_on_the_price_says_so_and_names_the_price() {
        let probe = Probe::holding(Some(aud()));
        probe.quoted(InstrumentId::from(AUD), "0.07000");

        let set = setter(&on_aud(tight_stop())).at(&probe).unwrap();

        assert_eq!(
            set,
            Err(NoTarget::ExitOnPrice {
                instrument_id: InstrumentId::from(AUD),
                reference: Price::from("0.07000"),
            })
        );
    }

    /// Only an instrument seen to be inverse is refused. One missing from the cache is an error at each
    /// decision, as `TargetSetter::at` has it.
    #[rstest]
    fn a_bracket_on_an_instrument_not_in_the_cache_starts() {
        let probe = Probe::holding(None);

        targets(on_aud(in_bps(20, 10))).start(&probe).unwrap();
    }

    #[rstest]
    fn a_stop_with_no_worth_at_a_decision_is_an_error_before_any_order() {
        let instrument = inverse();
        let mut probe = Probe::holding(Some(instrument.clone()));
        probe.quoted(instrument.id(), "100000.00000");
        let targets = targets(trading(in_bps(20, 10), instrument.id()));

        let err = targets
            .open(&mut probe, decision(), &SettledRows::default())
            .unwrap_err();

        assert!(format!("{err:#}").contains("inverse"), "{err:#}");
        assert_eq!(probe.orders(), Vec::<String>::new());
    }

    #[rstest]
    fn a_time_only_target_missing_its_instrument_errs_before_any_order() {
        let mut probe = Probe::holding(None);
        probe.quoted(InstrumentId::from(AUD), "0.70000");
        let targets = targets(on_aud(no_exits()));
        targets.start(&probe).unwrap();
        targets
            .warmed(Warmup::replayed(&quotes()))
            .on_bar(&quarter(AUD, ["0.70000", "0.70050", "0.69950", "0.70000"]))
            .unwrap();

        let err = targets
            .open(&mut probe, decision(), &SettledRows::default())
            .unwrap_err();

        assert!(format!("{err:#}").contains(AUD), "{err:#}");
        assert_eq!(probe.orders(), Vec::<String>::new());
        probe.cache_rc().borrow_mut().add_instrument(aud()).unwrap();
        targets
            .open(&mut probe, decision(), &SettledRows::default())
            .unwrap();
        assert_eq!(probe.orders(), ["D0-L-E", "D0-S-E"]);
    }

    fn lot(spec: Target) -> TargetConfig {
        of(spec)
    }

    fn wide_take_profit() -> Target {
        exiting(BracketSpec {
            take_profit: Distance::BasisPoints(Decimal::from(15)),
            stop: Distance::BasisPoints(Decimal::new(75, 1)),
            atr: None,
        })
    }

    fn per_order() -> Commission {
        Commission::PerOrder(Money::from("3 USD"))
    }

    fn per_ounce() -> Commission {
        Commission::PerQuantity(Money::from_str_exact("0.035 USD").unwrap())
    }

    fn payoff_on(probe: &Probe, spec: Target, commission: Commission) -> PerSide<Vec<f64>> {
        let setter =
            TargetSetter::new(&lot(spec), rule(), &quotes(), &venue_of(commission)).unwrap();
        warmed(setter, &gold_bar())
            .at(probe)
            .unwrap()
            .unwrap()
            .map(|target| target.payoff)
    }

    fn payoff_quoted(spec: Target, commission: Commission) -> PerSide<Vec<f64>> {
        let probe = Probe::holding(Some(gold()));
        probe.quoted_at(InstrumentId::from(GOLD), "4001.50", "4001.70");
        payoff_on(&probe, spec, commission)
    }

    fn assert_near(got: &PerSide<Vec<f64>>, want: &PerSide<Vec<f64>>) {
        for side in Side::BOTH {
            let (got, want) = (got.of(side), want.of(side));
            assert_eq!(got.len(), want.len(), "{side:?}: {got:?}, not {want:?}");
            for (g, w) in got.iter().zip(want) {
                assert!((g - w).abs() < 1e-12, "{side:?}: {got:?}, not {want:?}");
            }
        }
    }

    #[rstest]
    fn a_target_names_the_payoff_features_of_the_barriers_it_has() {
        assert_eq!(
            lot(wide_take_profit()).payoff_names(),
            ["take_profit_r", "stop_loss_r", "spread_r", "commission_r"]
        );
        assert_eq!(lot(no_exits()).payoff_names(), ["spread_r", "commission_r"]);
    }

    /// Gold quoted at 4001.50/4001.70, a stop worth 300 USD on 100 ounces. The spread is 0.20 on 100
    /// ounces, 20 USD. At a rate of 0.00003, a fill at the ask costs 12.01 USD (12.0051) and one at the
    /// bid 12.00 (12.0045), 24.01 the round trip on either side; 3 USD an order is 6; 0.035 USD an
    /// ounce is 3.50 a fill, 7.
    #[rstest]
    #[case::at_a_rate(
    commission(),
    [565.97, 334.01, 20.0, 24.01],
    [566.01, 334.01, 20.0, 24.01]
)]
    #[case::per_order(per_order(), [584.0, 316.0, 20.0, 6.0], [584.0, 316.0, 20.0, 6.0])]
    #[case::per_ounce(per_ounce(), [583.0, 317.0, 20.0, 7.0], [583.0, 317.0, 20.0, 7.0])]
    fn a_brackets_payoff_is_worked_out_by_hand_on_each_side(
        #[case] commission: Commission,
        #[case] long: [f64; 4],
        #[case] short: [f64; 4],
    ) {
        let payoff = payoff_quoted(wide_take_profit(), commission);

        assert_near(
            &payoff,
            &PerSide {
                long: long.map(|usd| usd / 300.0).to_vec(),
                short: short.map(|usd| usd / 300.0).to_vec(),
            },
        );
    }

    /// Gold quoted at 4001.50/4001.70, an ATR of 2 worth 300 USD on 150 ounces. The spread is 0.20 on
    /// 150 ounces, 30 USD. At a rate of 0.00003, a fill at the ask costs 18.01 USD (18.00765) and one
    /// at the bid 18.01 (18.00675), 36.02 the round trip on either side; 3 USD an order is 6; 0.035 USD
    /// an ounce is 5.25 a fill, 10.50.
    #[rstest]
    #[case::at_a_rate(commission(), 36.02)]
    #[case::per_order(per_order(), 6.0)]
    #[case::per_ounce(per_ounce(), 10.5)]
    fn a_time_only_targets_spread_and_commission_are_over_the_worth_of_its_atr_on_each_side(
        #[case] commission: Commission,
        #[case] round_trip: f64,
    ) {
        let payoff = payoff_quoted(no_exits(), commission);

        let side = vec![30.0 / 300.0, round_trip / 300.0];
        assert_near(
            &payoff,
            &PerSide {
                long: side.clone(),
                short: side,
            },
        );
    }

    /// Gold's last bar closed at 4000.00, with no quote or trade: both sides enter and leave at the
    /// close, with no spread. 150 ounces at a rate of 0.00003 cost 18.00 USD a fill.
    #[rstest]
    #[case::at_a_rate(commission(), 36.0)]
    #[case::per_order(per_order(), 6.0)]
    #[case::per_ounce(per_ounce(), 10.5)]
    fn a_time_only_target_on_bars_alone_pays_the_round_trip_commission_at_the_close_and_no_spread(
        #[case] commission: Commission,
        #[case] round_trip: f64,
    ) {
        let probe = Probe::holding(Some(gold()));
        probe.cache_rc().borrow_mut().add_bar(gold_bar()).unwrap();

        let payoff = payoff_on(&probe, no_exits(), commission);

        let side = vec![0.0, round_trip / 300.0];
        assert_near(
            &payoff,
            &PerSide {
                long: side.clone(),
                short: side,
            },
        );
    }

    /// A trade of gold at 4001.60 with no quote. Both sides enter and leave at the trade, with no
    /// spread: 100 ounces at a rate of 0.00003 cost 12.00 USD (12.0048) a fill.
    #[rstest]
    fn a_bracket_on_trades_alone_reads_its_payoff_from_the_last_trade_with_no_spread() {
        let probe = Probe::holding(Some(gold()));
        probe
            .cache_rc()
            .borrow_mut()
            .add_trade(TradeTick::new(
                InstrumentId::from(GOLD),
                Price::from("4001.60"),
                Quantity::from(1),
                AggressorSide::NoAggressor,
                TradeId::from("1"),
                UnixNanos::default(),
                UnixNanos::default(),
            ))
            .unwrap();

        let payoff = payoff_on(&probe, wide_take_profit(), commission());

        assert_near(
            &payoff,
            &PerSide {
                long: vec![575.98 / 300.0, 324.0 / 300.0, 0.0, 24.0 / 300.0],
                short: vec![576.01 / 300.0, 324.01 / 300.0, 0.0, 24.0 / 300.0],
            },
        );
    }

    /// A commission of 3 EUR an order on gold, whose P&L is in USD. The commission is not converted.
    fn in_euros() -> Commission {
        Commission::PerOrder(Money::from("3 EUR"))
    }

    /// Live, the instrument may come after the start. The setter refuses the commission at each
    /// decision instead.
    #[rstest]
    #[case::a_bracket(wide_take_profit())]
    #[case::time_only(no_exits())]
    fn a_commission_in_another_currency_than_the_targets_pnl_is_an_error_at_a_decision(
        #[case] spec: Target,
    ) {
        let probe = Probe::holding(Some(gold()));
        probe.quoted_at(InstrumentId::from(GOLD), "4001.50", "4001.70");
        let setter =
            TargetSetter::new(&lot(spec), rule(), &quotes(), &venue_of(in_euros())).unwrap();

        let err = warmed(setter, &gold_bar()).at(&probe).unwrap_err();

        assert!(format!("{err:#}").contains("EUR"), "{err:#}");
    }

    #[rstest]
    fn a_decision_with_no_price_takes_a_number_and_one_with_an_exit_on_the_price_none() {
        let mut probe = Probe::holding(Some(aud()));
        let aud = InstrumentId::from(AUD);
        let targets = targets(on_aud(tight_stop()));

        targets
            .open(&mut probe, decision(), &SettledRows::default())
            .unwrap();
        assert_eq!(probe.orders(), Vec::<String>::new());
        probe.quoted(aud, "0.07000");
        targets
            .open(&mut probe, decision(), &SettledRows::default())
            .unwrap();
        assert_eq!(probe.orders(), Vec::<String>::new());
        probe.quoted(aud, "0.70000");
        targets
            .open(&mut probe, decision(), &SettledRows::default())
            .unwrap();

        assert_eq!(
            probe.orders(),
            [
                "D1-L-E", "D1-L-SL", "D1-L-TP", "D1-S-E", "D1-S-SL", "D1-S-TP"
            ]
        );
    }
}
