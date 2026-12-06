//! EMA crossover, an example strategy that trades one instrument.
//!
//! Each time the fast EMA crosses the slow EMA on the instrument's bars, the strategy opens a
//! Nautilus bracket in the cross direction through `strategy::orders`. Crosses count only inside
//! the instrument's session, if it has one. The bracket has:
//! - a take profit and a stop loss at `TAKE_PROFIT_BPS` and `STOP_LOSS_BPS` from the close of the
//!   deciding bar
//! - a hold of `HOLD` from the send
//!
//! The stake sizes the trade to risk `[trade] risk` of equity over the stop's distance, which is
//! one R. Trades may overlap. On a hedging venue each is its own position. On a netting venue
//! they add into one.
//!
//! The config has:
//! - `[data]` lists the one bars series of the traded instrument.
//! - `[trade]` names the instrument and the FX pairs its equity converts through.
//! - `[indicators]` holds the fast and slow EMAs.
//!
//! The signal is a Nautilus indicator fed by the warmup (`Warmup::on_bar`). The strategy decides
//! only once the signal is initialized and the warmup has ended.

mod signal;

use std::rc::Rc;

use jiff::{SignedDuration, Timestamp};
use nautilus_common::{
    actor::{
        DataActor,
        indicators::{ActorIndicator, SharedActorIndicator},
    },
    config::{ConfigError, ConfigErrorCollector, ConfigResult},
    messages::data::DataResponseEnvelope,
    timer::TimeEvent,
};
use nautilus_indicators::average::ema::ExponentialMovingAverage;
use nautilus_model::{
    data::{Bar, BarType},
    enums::OrderSide,
    identifiers::{InstrumentId, StrategyId},
};
use nautilus_trading::{
    nautilus_strategy,
    strategy::{StrategyConfig, StrategyCore},
};
use rust_decimal::{Decimal, prelude::Signed};
use serde::Deserialize;

use self::signal::Signal;
use crate::strategy::{
    Declaration, Declared, EmaArgs, Mode, Part, Runnable, Series, StandardConfig, Visitor,
    orders::{self, Bracket, Exits, Trade},
    requirements::DataRequirements,
    subscriptions::Subscriptions,
    warmup::Warmup,
};

const TAKE_PROFIT_BPS: Decimal = Decimal::from_parts(100, 0, 0, false, 0);

const STOP_LOSS_BPS: Decimal = Decimal::from_parts(50, 0, 0, false, 0);

const HOLD: SignedDuration = SignedDuration::from_hours(4);

/// The config of the EMA crossover strategy.
///
/// Its part, `EmaParams`, has no fields of its own.
pub type EmaCrossConfig = StandardConfig<EmaParams>;

/// The part of the EMA crossover config.
///
/// It has two `ExponentialMovingAverage`s, `[indicators.fast]` and `[indicators.slow]`. The fast
/// one has the shorter period. Exits are fixed in code.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EmaParams {}

const FAST: Declared<EmaArgs> = Declared::new("fast");
const SLOW: Declared<EmaArgs> = Declared::new("slow");

impl Part for EmaParams {
    const INSTRUMENTS: usize = 1;
    const INDICATORS: &'static [&'static dyn Declaration] = &[&FAST, &SLOW];

    /// Sets only the strategy id, which Nautilus tags orders with.
    ///
    /// Leaves `oms_type` unset. Nautilus keeps positions as the venue's execution client does, in
    /// a backtest as in live.
    fn default_base() -> StrategyConfig {
        StrategyConfig {
            strategy_id: Some(StrategyId::from("EMA_CROSS-001")),
            ..Default::default()
        }
    }

    /// Returns the bars series of the traded instrument.
    ///
    /// # Errors
    ///
    /// Returns an error if `[data]` lists no bars series of the traded instrument. The error is
    /// reported under the instrument's field.
    fn reads(config: &EmaCrossConfig) -> ConfigResult<Vec<Series>> {
        let id = config.trade_instrument_id();
        config
            .data
            .bar_types()
            .find(|bar_type| bar_type.instrument_id() == id)
            .map(|bar_type| vec![Series::Bars(bar_type)])
            .ok_or_else(|| {
                ConfigError::invalid_reference(
                    "trade.instruments[0].instrument_id",
                    id.to_string(),
                    "has no bars series in data.series, the crossover reads one",
                )
            })
    }

    fn validate(config: &EmaCrossConfig, errors: &mut ConfigErrorCollector) {
        let args = |declared| config.indicators.args(declared);
        if let (Some(fast), Some(slow)) = (args(FAST), args(SLOW)) {
            errors.check(
                fast.period < slow.period,
                ConfigError::range(
                    "indicators.fast.period",
                    format!("must be below the slow period {}", slow.period),
                ),
            );
        }
    }
}

impl EmaCrossConfig {
    /// The one instrument traded.
    #[must_use]
    pub fn trade_instrument_id(&self) -> InstrumentId {
        self.trade.instruments[0].instrument_id
    }

    /// The fast EMA.
    ///
    /// # Panics
    ///
    /// Panics if the EMA is missing or its arguments are refused. `validate` rules this out.
    #[must_use]
    pub fn fast_ema(&self) -> ExponentialMovingAverage {
        self.indicators.build(FAST)
    }

    /// The slow EMA.
    ///
    /// # Panics
    ///
    /// Panics if the EMA is missing or its arguments are refused. `validate` rules this out.
    #[must_use]
    pub fn slow_ema(&self) -> ExponentialMovingAverage {
        self.indicators.build(SLOW)
    }

    /// Returns the bars the crossover reads (`EmaParams::reads`).
    ///
    /// # Panics
    ///
    /// Panics if the traded instrument has no bars series. `validate` refuses such a config.
    #[must_use]
    pub fn trade_bar_type(&self) -> BarType {
        match EmaParams::reads(self).as_deref() {
            Ok([Series::Bars(bar_type)]) => *bar_type,
            read => panic!("a validated config reads the traded instrument's bars: {read:?}"),
        }
    }
}

#[derive(Debug)]
pub struct EmaCross {
    core: StrategyCore,
    config: EmaCrossConfig,
    /// The warmup feeds it bars. It is not registered with Nautilus (Temporary, helix-trader#16
    /// and helix-trader#46).
    signal: Rc<Signal>,
    warmup: Rc<Warmup>,
    subscriptions: Subscriptions,
}

impl EmaCross {
    /// Creates the strategy for an un-gated replay (`Warmup::replayed`).
    ///
    /// # Errors
    ///
    /// Returns an error if the config is invalid.
    pub fn new(config: EmaCrossConfig) -> anyhow::Result<Self> {
        Self::built(config, Warmup::replayed)
    }

    /// Creates the strategy as a backtest runs it, warming up on replayed data until
    /// `deciding_from` (`Warmup::backtest`).
    ///
    /// # Errors
    ///
    /// Returns an error if the config is invalid.
    pub fn backtest(config: EmaCrossConfig, deciding_from: Timestamp) -> anyhow::Result<Self> {
        Self::built(config, |requirements| {
            Warmup::backtest(requirements, deciding_from)
        })
    }

    /// Creates the strategy as a live node runs it. It requests its warmup at start.
    ///
    /// # Errors
    ///
    /// Returns an error if the config is invalid.
    pub fn live(config: EmaCrossConfig) -> anyhow::Result<Self> {
        let ema = Self::built(config, Warmup::live)?;
        Ok(Self {
            subscriptions: ema.subscriptions.live(),
            ..ema
        })
    }

    fn built(
        config: EmaCrossConfig,
        warmup: impl FnOnce(&DataRequirements) -> Warmup,
    ) -> anyhow::Result<Self> {
        config.validate()?;
        let signal = Rc::new(Signal::new(&config));
        let requirements = config.data_requirements();
        let read: Vec<BarType> = requirements
            .bar_types
            .iter()
            .filter(|bar_type| bar_type.instrument_id() == config.trade_instrument_id())
            .copied()
            .collect();
        let warmup =
            warmup(&requirements).feeding(&read, Rc::clone(&signal) as SharedActorIndicator);
        Ok(Self {
            core: StrategyCore::new_checked(config.base.clone())?,
            signal,
            config,
            subscriptions: Subscriptions::new(
                requirements.bar_types,
                requirements.ticks,
                requirements.custom,
            ),
            warmup: Rc::new(warmup),
        })
    }

    /// Returns the warmup. A live node sizes its cache from it.
    #[must_use]
    pub fn warmup(&self) -> Rc<Warmup> {
        Rc::clone(&self.warmup)
    }

    /// Builds the trade on `side` for `bar`.
    ///
    /// Exits land on the nearest tick, and a tie goes away from the close. One R is the distance
    /// from the close to the stop loss.
    fn trade(&self, bar: &Bar, side: OrderSide) -> anyhow::Result<Trade> {
        let instrument_id = self.config.trade_instrument_id();
        let instrument = self
            .cache()
            .instrument(&instrument_id)
            .ok_or_else(|| anyhow::anyhow!("instrument {instrument_id} not in cache"))?;
        let close = bar.close.as_decimal();
        let (take_profit, stop_loss) = exit_prices(close, side);
        let on_tick =
            |exit: Decimal| orders::nearest_tick(&instrument, exit, (exit - close).signum());
        let stop_loss = on_tick(stop_loss)?;
        Ok(Trade::new(
            instrument_id,
            side,
            bar.close,
            (close - stop_loss.as_decimal()).abs(),
            Exits {
                bracket: Some(Bracket {
                    take_profit: on_tick(take_profit)?,
                    stop_loss,
                }),
                time_limit: Some(HOLD),
            },
        ))
    }
}

fn exit_prices(close: Decimal, side: OrderSide) -> (Decimal, Decimal) {
    let favor = match side {
        OrderSide::Sell => -Decimal::ONE,
        _ => Decimal::ONE,
    };
    let bps = |bps: Decimal| close * bps / Decimal::from(10_000);
    (
        close + favor * bps(TAKE_PROFIT_BPS),
        close - favor * bps(STOP_LOSS_BPS),
    )
}

/// Hands the strategy to `visitor` (`strategy::Visitor`).
pub fn visit<V: Visitor>(visitor: V) -> V::Output {
    visitor.visit::<EmaCross>()
}

impl Runnable for EmaCross {
    type Params = EmaParams;

    fn new(config: EmaCrossConfig, mode: Mode) -> anyhow::Result<Self> {
        match mode {
            Mode::Backtest { deciding_from, .. } => Self::backtest(config, deciding_from),
            Mode::Live { .. } => Self::live(config),
            Mode::Dataset { .. } => {
                anyhow::bail!("EmaCross trades on no model and cannot run in dataset mode")
            }
        }
    }

    fn warmup(&self) -> Rc<Warmup> {
        Self::warmup(self)
    }
}

nautilus_strategy!(EmaCross, {
    /// The instruments the config claims, which the live node registers.
    fn external_order_instrument_ids(&self) -> Option<Vec<InstrumentId>> {
        self.config().external_order_instrument_ids.clone()
    }
});

impl DataActor for EmaCross {
    /// Refuses an instrument that a stake cannot size and re-arms open trades. Live, it then
    /// requests the warmup and subscribes.
    fn on_start(&mut self) -> anyhow::Result<()> {
        orders::refuse_inverse(self, self.config.trade_instrument_id())?;
        orders::arm_open_trades(self)?;
        let now = Rc::clone(&self.warmup).start(self)?;
        self.subscriptions.clone().start(self, now);
        Ok(())
    }

    fn on_data_response(&mut self, response: &DataResponseEnvelope) -> anyhow::Result<()> {
        self.warmup.on_data_response(self, response)
    }

    fn on_bar(&mut self, bar: &Bar) -> anyhow::Result<()> {
        // Temporary: live bars through the warmup, helix-trader#16 and helix-trader#46
        self.warmup.on_bar(bar)?;
        if self.warmup.is_warming() || !self.signal.initialized()? {
            return Ok(());
        }

        match self.signal.cross(bar) {
            Some(side) => {
                self.trade(bar, side)?
                    .send(self, self.config.stake(), self.config.rates())
            }
            None => Ok(()),
        }
    }

    fn on_time_event(&mut self, event: &TimeEvent) -> anyhow::Result<()> {
        orders::on_time_event(self, event)?;
        Ok(())
    }
}

#[cfg(all(test, feature = "strategy-tests"))]
mod tests {
    use std::{cell::RefCell, rc::Rc};

    use nautilus_common::{
        cache::Cache,
        clock::{Clock, VirtualClock},
        messages::data::{DataCommand, RequestCommand, SubscribeCommand},
        msgbus::{self, MessagingSwitchboard, stubs::get_typed_into_message_saving_handler},
        timer::TimeEventCallback,
    };
    use nautilus_core::{UUID4, UnixNanos};
    use nautilus_model::{
        accounts::{AccountAny, MarginAccount},
        enums::{AccountType, OmsType},
        events::{AccountState, OrderEventAny},
        identifiers::{AccountId, PositionId, Symbol, TradeId, TraderId, VenueOrderId},
        instruments::{
            CurrencyPair, InstrumentAny,
            stubs::{audusd_sim, btcusd_bybit},
        },
        orders::{Order, stubs::TestOrderEventStubs},
        position::Position,
        types::{AccountBalance, Currency, Money, Price, Quantity},
    };
    use nautilus_portfolio::portfolio::Portfolio;
    use rstest::rstest;

    use super::*;
    use crate::strategy::risk::Stake;

    const TOML: &str = r#"
    [data]
    series = [
        { data = "bars", instrument_id = "ESM24.CME", bar_spec = { step = 1, aggregation = "HOUR", price_type = "MID" } },
    ]
    warmup = "720h"
    session = { time_zone = "America/Chicago", open = "08:30", close = "15:00" }

    [indicators.fast]
    period = 10

    [indicators.slow]
    period = 30

    [trade]
    instruments = [{ instrument_id = "ESM24.CME" }]
    risk = "0.5%"
"#;

    fn error_fields(toml: &str) -> Vec<String> {
        let err = EmaCrossConfig::load(toml).unwrap_err();
        let errors = match err.downcast_ref::<ConfigError>() {
            Some(ConfigError::Multiple { errors }) => errors.clone(),
            Some(err) => vec![err.clone()],
            None => panic!("not a config error: {err}"),
        };
        errors
            .into_iter()
            .map(|e| match e {
                ConfigError::Range { field, .. }
                | ConfigError::MissingField { field }
                | ConfigError::UnsupportedField { field, .. }
                | ConfigError::InvalidReference { field, .. }
                | ConfigError::InvalidValue { field, .. } => field,
                e => panic!("unexpected config error {e:?}"),
            })
            .collect()
    }

    #[rstest]
    fn loads_from_toml() {
        let config = EmaCrossConfig::load(TOML).unwrap();
        assert_eq!(config.stake(), Stake::new("0.5%".parse().unwrap()));
        assert_eq!(
            config.trade_instrument_id(),
            InstrumentId::from("ESM24.CME")
        );
        assert_eq!(
            config.trade_bar_type(),
            BarType::from("ESM24.CME-1-HOUR-MID-INTERNAL")
        );
    }

    #[rstest]
    fn the_example_config_loads() {
        EmaCrossConfig::load(include_str!("../../../../config/ema.toml")).unwrap();
    }

    #[rstest]
    fn reads_its_emas_from_the_indicators() {
        let toml = TOML
            .replace("period = 10", "period = 5")
            .replace("period = 30", "period = 15");
        let config = EmaCrossConfig::load(&toml).unwrap();
        assert_eq!(
            (config.fast_ema().period, config.slow_ema().period),
            (5, 15)
        );
    }

    #[rstest]
    fn defaults_its_base_and_leaves_the_oms_to_the_venue() {
        let config = EmaCrossConfig::load(TOML).unwrap();
        assert_eq!(
            config.base.strategy_id,
            Some(StrategyId::from("EMA_CROSS-001"))
        );
        // Nautilus tags orders with the id's tag
        assert_eq!(config.base.order_id_tag, None);
        assert_eq!(config.base.oms_type, None);
    }

    #[rstest]
    #[case::a_period("fast_period = 5", "fast_period")]
    #[case::exits("hold = \"1h\"", "hold")]
    fn rejects_a_top_level_key_naming_it(#[case] line: &str, #[case] key: &str) {
        let toml = format!("{line}\n{TOML}");
        let err = EmaCrossConfig::load(&toml).unwrap_err();
        assert!(err.to_string().contains(key), "{err}");
    }

    #[rstest]
    fn rejects_fast_period_not_below_slow() {
        let toml = TOML.replace("period = 10", "period = 30");
        assert_eq!(error_fields(&toml), ["indicators.fast.period"]);
    }

    #[rstest]
    #[case::two(
        "instruments = [{ instrument_id = \"ESM24.CME\" }, { instrument_id = \"ESH24.CME\" }]"
    )]
    #[case::none("instruments = []")]
    fn rejects_a_count_of_traded_instruments_other_than_one_alone(#[case] instruments: &str) {
        let toml = TOML.replace(
            "instruments = [{ instrument_id = \"ESM24.CME\" }]",
            instruments,
        );
        assert_eq!(error_fields(&toml), ["trade.instruments"]);
    }

    #[rstest]
    fn rejects_a_trade_instrument_without_bars() {
        let toml = TOML.replace(
            "{ instrument_id = \"ESM24.CME\" }",
            "{ instrument_id = \"ESU24.CME\" }",
        );
        assert_eq!(error_fields(&toml), ["trade.instruments[0].instrument_id"]);
    }

    fn listing(series: &str) -> String {
        TOML.replace(
            "price_type = \"MID\" } },\n",
            &format!("price_type = \"MID\" }} }},\n        {series},\n"),
        )
    }

    /// Only the first bars series of the traded instrument is read, and any other series is refused
    /// under its listing.
    #[rstest]
    #[case::a_second_bars_series_of_the_trade_instrument(
    r#"{ data = "bars", instrument_id = "ESM24.CME", bar_spec = { step = 2, aggregation = "HOUR", price_type = "MID" } }"#,
    &["ESM24.CME-2-HOUR-MID-INTERNAL"]
)]
    #[case::bars_of_another_instrument(
    r#"{ data = "bars", instrument_id = "ESH24.CME", bar_spec = { step = 1, aggregation = "HOUR", price_type = "MID" } }"#,
    &["ESH24.CME-1-HOUR-MID-INTERNAL"]
)]
    #[case::ticks_of_the_trade_instrument(
    r#"{ data = "quotes", instrument_id = "ESM24.CME" }"#,
    &["QuoteTick of ESM24.CME"]
)]
    #[case::a_custom_series(
    r#"{ data = "Custom:LseRow", identifier = "US10Y", metadata = { source = "bond_yields", symbol = "US10Y" } }"#,
    &["LseRow", "US10Y"]
)]
    fn rejects_a_series_it_does_not_read_as_unread(#[case] series: &str, #[case] named: &[&str]) {
        crate::venues::register_custom_data();
        let toml = listing(series);
        assert_eq!(error_fields(&toml), ["data.series[1]"]);
        let err = EmaCrossConfig::load(&toml).unwrap_err().to_string();
        for part in named {
            assert!(err.contains(part), "{part}: {err}");
        }
    }

    #[rstest]
    fn rejects_its_bars_series_listed_twice() {
        let toml = listing(
            r#"{ data = "bars", instrument_id = "ESM24.CME", bar_spec = { step = 1, aggregation = "HOUR", price_type = "MID" } }"#,
        );
        let err = EmaCrossConfig::load(&toml).unwrap_err();
        let Some(ConfigError::Duplicate {
            field,
            value: Some(value),
        }) = err.downcast_ref::<ConfigError>()
        else {
            panic!("not one duplicate naming the series: {err}");
        };
        assert_eq!(field, "data.series[1]");
        assert!(value.contains("ESM24.CME-1-HOUR-MID-INTERNAL"), "{value}");
    }

    #[rstest]
    fn reports_a_trade_instrument_without_bars_with_the_standard_violations() {
        let toml = TOML
            .replace(
                "{ instrument_id = \"ESM24.CME\" }",
                "{ instrument_id = \"ESU24.CME\" }",
            )
            .replace("\"720h\"", "\"0s\"");
        let mut fields = error_fields(&toml);
        fields.sort();
        assert_eq!(
            fields,
            ["data.warmup", "trade.instruments[0].instrument_id"]
        );
    }

    #[rstest]
    fn reports_every_unread_series_with_the_other_violations() {
        let toml = listing(
        r#"{ data = "bars", instrument_id = "ESH24.CME", bar_spec = { step = 1, aggregation = "HOUR", price_type = "MID" } },
        { data = "trades", instrument_id = "ESM24.CME" }"#,
    )
    .replace("period = 10", "period = 30")
    .replace("\"720h\"", "\"0s\"");
        let mut fields = error_fields(&toml);
        fields.sort();
        assert_eq!(
            fields,
            [
                "data.series[1]",
                "data.series[2]",
                "data.warmup",
                "indicators.fast.period"
            ]
        );
    }

    fn price(s: &str) -> Decimal {
        s.parse().unwrap()
    }

    #[rstest]
    #[case::long("620.60", OrderSide::Buy, "626.806", "617.497")]
    #[case::short("600.60", OrderSide::Sell, "594.594", "603.603")]
    fn a_trade_takes_profit_a_percent_and_stops_half_a_percent_from_the_close(
        #[case] close: &str,
        #[case] side: OrderSide,
        #[case] take_profit: &str,
        #[case] stop_loss: &str,
    ) {
        assert_eq!(
            exit_prices(price(close), side),
            (price(take_profit), price(stop_loss))
        );
    }

    const CONFIG: &str = r#"
    [data]
    series = [
        { data = "bars", instrument_id = "AUD/USD.SIM", bar_spec = { step = 1, aggregation = "HOUR", price_type = "MID" } },
    ]
    warmup = "1h"

    [indicators]
    fast = { period = 10 }
    slow = { period = 30 }

    [trade]
    instruments = [{ instrument_id = "AUD/USD.SIM" }]
    risk = "0.5%"
"#;

    /// The restart, 2026-10-26T10:00:00Z.
    const NOW: u64 = 1_792_922_400_000_000_000;
    const MINUTE: u64 = 60_000_000_000;

    fn started(cache: &Rc<RefCell<Cache>>, now: u64) -> (EmaCross, Rc<RefCell<VirtualClock>>) {
        let (mut strategy, clock) = registered(cache, now, CONFIG);
        DataActor::on_start(&mut strategy).unwrap();
        (strategy, clock)
    }

    fn registered(
        cache: &Rc<RefCell<Cache>>,
        now: u64,
        config: &str,
    ) -> (EmaCross, Rc<RefCell<VirtualClock>>) {
        let strategy = EmaCross::new(EmaCrossConfig::load(config).unwrap()).unwrap();
        register(strategy, cache, now)
    }

    fn register(
        mut strategy: EmaCross,
        cache: &Rc<RefCell<Cache>>,
        now: u64,
    ) -> (EmaCross, Rc<RefCell<VirtualClock>>) {
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        clock.borrow_mut().advance_time(UnixNanos::from(now), true);
        clock
            .borrow_mut()
            .register_default_handler(TimeEventCallback::from(|_: TimeEvent| {}));
        let portfolio = Rc::new(RefCell::new(Portfolio::new(
            clock.clone(),
            cache.clone(),
            None,
        )));
        strategy
            .core
            .register(
                TraderId::from("HELIX-001"),
                clock.clone(),
                cache.clone(),
                portfolio,
            )
            .unwrap();
        (strategy, clock)
    }

    fn holding(instrument: InstrumentAny) -> Rc<RefCell<Cache>> {
        let cache = Rc::new(RefCell::new(Cache::default()));
        let balance = Money::from("100000 USD");
        let state = AccountState::new(
            AccountId::from("SIM-001"),
            AccountType::Margin,
            vec![AccountBalance::new(balance, Money::from("0 USD"), balance)],
            vec![],
            true,
            UUID4::new(),
            UnixNanos::default(),
            UnixNanos::default(),
            None,
        );
        cache.borrow_mut().add_instrument(instrument).unwrap();
        cache
            .borrow_mut()
            .add_account(AccountAny::Margin(MarginAccount::new(state, true)))
            .unwrap();
        cache
    }

    /// A long is decided at 0.70000 20 minutes before a restart, and its entry fills into a position.
    /// The restart sets its time again, 4 hours after its send.
    #[rstest]
    fn a_restart_sets_the_time_of_its_open_trade_again() {
        let aud = InstrumentAny::CurrencyPair(audusd_sim());
        let cache = holding(aud.clone());
        let sent = NOW - 20 * MINUTE;
        let (mut before, _) = started(&cache, sent);
        let bar = Bar::new(
            BarType::from("AUD/USD.SIM-1-HOUR-MID-INTERNAL"),
            Price::from("0.70000"),
            Price::from("0.70000"),
            Price::from("0.70000"),
            Price::from("0.70000"),
            Quantity::from(1),
            UnixNanos::from(sent),
            UnixNanos::from(sent),
        );
        let (stake, rates) = (before.config.stake(), before.config.rates());
        before
            .trade(&bar, OrderSide::Buy)
            .unwrap()
            .send(&mut before, stake, rates)
            .unwrap();
        let entry = cache
            .borrow()
            .orders(None, None, None, None, None)
            .into_iter()
            .find(|order| order.parent_order_id().is_none())
            .unwrap()
            .clone();
        let account = AccountId::from("SIM-001");
        let filled = TestOrderEventStubs::filled(
            &entry,
            &aud,
            Some(TradeId::from("T-1")),
            Some(PositionId::from("P-1")),
            Some(Price::from("0.70010")),
            None,
            None,
            None,
            Some(UnixNanos::from(sent)),
            Some(account),
        );

        for event in [
            TestOrderEventStubs::submitted(&entry, account),
            TestOrderEventStubs::accepted(&entry, account, VenueOrderId::from("V-1")),
            filled.clone(),
        ] {
            cache.borrow_mut().update_order(&event).unwrap();
        }
        let OrderEventAny::Filled(fill) = filled else {
            panic!("not a fill");
        };
        cache
            .borrow_mut()
            .add_position(&Position::new(&aud, fill), OmsType::Hedging)
            .unwrap();

        let (_strategy, clock) = started(&cache, NOW);

        let clock = clock.borrow();
        let names = clock.timer_names();
        let [alert] = names.as_slice() else {
            panic!("{names:?}")
        };
        assert_eq!(
            clock.next_time_ns(alert),
            Some(UnixNanos::from(NOW + 220 * MINUTE))
        );
    }

    fn aud_in_quarter_ticks() -> InstrumentAny {
        InstrumentAny::CurrencyPair(
            CurrencyPair::builder()
                .instrument_id(InstrumentId::from("AUD/USD.SIM"))
                .raw_symbol(Symbol::from("AUD/USD"))
                .base_currency(Currency::AUD())
                .quote_currency(Currency::USD())
                .price_precision(5)
                .size_precision(0)
                .price_increment(Price::from("0.00025"))
                .size_increment(Quantity::from(1))
                .ts_event(UnixNanos::default())
                .ts_init(UnixNanos::default())
                .build()
                .unwrap(),
        )
    }

    #[rstest]
    fn a_trade_takes_profit_and_stops_on_the_nearest_ticks_its_one_r_to_its_stop() {
        let cache = holding(aud_in_quarter_ticks());
        let (strategy, _) = started(&cache, NOW);
        let close = Price::from("0.70010");
        let bar = Bar::new(
            BarType::from("AUD/USD.SIM-1-HOUR-MID-INTERNAL"),
            close,
            close,
            close,
            close,
            Quantity::from(1),
            UnixNanos::from(NOW),
            UnixNanos::from(NOW),
        );

        let trade = strategy.trade(&bar, OrderSide::Buy).unwrap();

        assert_eq!(
            trade,
            Trade::new(
                InstrumentId::from("AUD/USD.SIM"),
                OrderSide::Buy,
                close,
                price("0.00360"),
                Exits {
                    bracket: Some(Bracket {
                        take_profit: Price::from("0.70700"),
                        stop_loss: Price::from("0.69650"),
                    }),
                    time_limit: Some(SignedDuration::from_hours(4)),
                },
            )
        );
    }

    /// Nautilus' sizer reads P&L as a multiple of a price distance. An inverse instrument's P&L is
    /// not.
    #[rstest]
    fn trading_an_inverse_instrument_it_refuses_to_start() {
        let (handler, sent) = get_typed_into_message_saving_handler::<DataCommand>(None);
        msgbus::register_data_command_endpoint(
            MessagingSwitchboard::data_engine_queue_execute(),
            handler,
        );
        let btc = btcusd_bybit();
        let inverse = btc.id;
        let config = CONFIG.replace("AUD/USD.SIM", &inverse.to_string());
        let cache = holding(InstrumentAny::CryptoPerpetual(btc));
        let (mut strategy, _) = registered(&cache, NOW, &config);

        let err = DataActor::on_start(&mut strategy).unwrap_err();

        assert!(err.to_string().contains(&inverse.to_string()), "{err}");
        let sent = sent.get_messages();
        assert!(sent.is_empty(), "{sent:?}");
    }

    fn ic_aud() -> InstrumentAny {
        let mut pair = audusd_sim();
        pair.id = InstrumentId::from("AUDUSD.ICMARKETS");
        InstrumentAny::CurrencyPair(pair)
    }

    fn converting() -> EmaCrossConfig {
        let toml = CONFIG.replace("AUD/USD.SIM", "AUDUSD.ICMARKETS").replace(
            "risk = \"0.5%\"",
            "risk = \"0.5%\"\n    conversions = [\"EURUSD.ICMARKETS\"]",
        );
        EmaCrossConfig::load(&toml).unwrap()
    }

    /// Live, the strategy requests the quotes of IC's EURUSD over its warmup, which ends now. That
    /// way the cache holds a rate when it sizes a trade.
    #[rstest]
    fn live_it_warms_up_its_conversion_pairs_quotes_then_subscribes_to_them_from_its_start() {
        let (handler, sent) = get_typed_into_message_saving_handler::<DataCommand>(None);
        msgbus::register_data_command_endpoint(
            MessagingSwitchboard::data_engine_queue_execute(),
            handler,
        );
        let eurusd = InstrumentId::from("EURUSD.ICMARKETS");
        let (mut strategy, _) = register(
            EmaCross::live(converting()).unwrap(),
            &holding(ic_aud()),
            NOW,
        );

        DataActor::on_start(&mut strategy).unwrap();

        let sent = sent.get_messages();
        let subscribed_from: Vec<Option<u64>> = sent
            .iter()
            .filter_map(|command| match command {
                DataCommand::Subscribe(SubscribeCommand::Quotes(quotes))
                    if quotes.instrument_ids == [eurusd] =>
                {
                    Some(quotes.params.as_ref().and_then(|p| p.get_u64("start_ns")))
                }
                _ => None,
            })
            .collect();
        assert_eq!(subscribed_from, [Some(NOW)]);
        let warmed_to: Vec<Option<UnixNanos>> = sent
            .iter()
            .filter_map(|command| match command {
                DataCommand::Request(RequestCommand::Quotes(quotes))
                    if quotes.instrument_ids == [eurusd] =>
                {
                    Some(quotes.end.map(UnixNanos::from))
                }
                _ => None,
            })
            .collect();
        assert_eq!(warmed_to, [Some(UnixNanos::from(NOW))]);
    }

    #[rstest]
    fn runnable_in_backtest_mode_warms_up_until_deciding_from() {
        let (handler, sent) = get_typed_into_message_saving_handler::<DataCommand>(None);
        msgbus::register_data_command_endpoint(
            MessagingSwitchboard::data_engine_queue_execute(),
            handler,
        );
        let models = tempfile::tempdir().unwrap();
        let deciding_from = Timestamp::from_nanosecond(i128::from(NOW + 60 * MINUTE)).unwrap();
        let mode = crate::strategy::Mode::Backtest {
            models: models.path().to_path_buf(),
            deciding_from,
        };
        let strategy = <EmaCross as crate::strategy::Runnable>::new(
            EmaCrossConfig::load(CONFIG).unwrap(),
            mode,
        )
        .unwrap();
        let (mut strategy, clock) = register(
            strategy,
            &holding(InstrumentAny::CurrencyPair(audusd_sim())),
            NOW,
        );

        DataActor::on_start(&mut strategy).unwrap();

        let warmup = crate::strategy::Runnable::warmup(&strategy);
        assert!(warmup.is_warming());
        let requests: Vec<_> = sent
            .get_messages()
            .into_iter()
            .filter(|command| matches!(command, DataCommand::Request(_)))
            .collect();
        assert!(requests.is_empty(), "{requests:?}");

        clock
            .borrow_mut()
            .advance_time(UnixNanos::from(deciding_from), true);
        assert!(!warmup.is_warming());
    }

    #[rstest]
    fn runnable_in_live_mode_requests_its_warmup_at_start() {
        let (handler, sent) = get_typed_into_message_saving_handler::<DataCommand>(None);
        msgbus::register_data_command_endpoint(
            MessagingSwitchboard::data_engine_queue_execute(),
            handler,
        );
        let models = tempfile::tempdir().unwrap();
        let mode = crate::strategy::Mode::Live {
            models: models.path().to_path_buf(),
            limits: crate::venues::StreamLimits::default(),
        };
        let strategy = <EmaCross as crate::strategy::Runnable>::new(converting(), mode).unwrap();
        let (mut strategy, _) = register(strategy, &holding(ic_aud()), NOW);

        DataActor::on_start(&mut strategy).unwrap();

        assert!(crate::strategy::Runnable::warmup(&strategy).is_warming());
        let has_request = sent
            .get_messages()
            .iter()
            .any(|command| matches!(command, DataCommand::Request(_)));
        assert!(has_request, "{:?}", sent.get_messages());
    }

    #[rstest]
    fn runnable_refuses_dataset_mode() {
        let mode = crate::model::handle::Mode::Dataset {
            rows: crate::model::handle::SettledRows::default(),
            deciding_from: Timestamp::UNIX_EPOCH,
        };
        let err = <EmaCross as crate::strategy::Runnable>::new(
            EmaCrossConfig::load(CONFIG).unwrap(),
            mode,
        )
        .unwrap_err();
        let message = err.to_string().to_lowercase();
        assert!(
            message.contains("dataset") || message.contains("model"),
            "{err}"
        );
    }
}
