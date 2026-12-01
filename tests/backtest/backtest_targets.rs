//! Tests targets from orders (`model::targets`).
//!
//! A probe decides every hour on one feature. It opens its target on each side, as a bracket or a
//! time-only trade, on a hedging venue through `Backtest::run_dataset`, and records the target rows
//! published. The runs use quotes, trades and minute bars. Exits and paths are chosen so that each
//! target is worked out by hand.
//!
//! - The probe subscribes to the ATR's hourly bars as a model handle does
//!   (`Targets::atr_bar_type`, `strategy::subscriptions`).
//! - Deciding on LAST bars built from the trades alone is deciding on the trades.
//! - A denied order, or a side whose reference size rounds to none, fails the run with its reason.
//! - A dataset run settles the rows a backtest does, net of the run's commission.
//! - Under a `realized_vol` label, the rows on quotes, trades and bars alone hold the realized
//!   volatility over one R worked out by hand, none is stored on a cold or flat trailing window,
//!   and each is published once its horizon has passed.
//!
//! The gold scenarios share `hand_worked_quotes` on IC's gold (`common::ic`) at 4000.00/4000.20,
//! with a dip at 09:20, a spike at 10:45:00.010 (the time limit of the 10:00 decision) and a rise
//! of 0.90 from 11:20. Commission is 30 USD per million, so a fill costs 0.12. A bracket probe
//! trades one ounce with exits 7.5 bps from the mid, so each stop is worth 3 USD. A time-only probe
//! closes each side 30 minutes after its send. The BTC scenarios trade OKX's BTC-USDT-SWAP at a
//! fee of 0.05%, with no spread, so a side enters at the last close or trade.

use std::{cell::RefCell, collections::BTreeSet, path::PathBuf, rc::Rc, thread};

use helix_trader::{
    backtest::{Backtest, Commission},
    model::{
        config::{Band, RealizedVolLabel},
        dataset::DatasetVenue,
        decide::{self, DecisionRule, FeatureRow},
        features::FeatureSet,
        handle::SettledRows,
        targets::{
            BracketSpec, DEFAULT_ATR, Distance, Exit, Outcome, Outcomes, Target, TargetConfig,
            TargetRow, Targets,
        },
    },
    strategy::{
        AtrArgs, Declared, Series, orders,
        requirements::{DataRequirements, TickSeries},
        risk::{R, Risk},
        subscriptions::Subscriptions,
        warmup::Warmup,
    },
};
use jiff::{SignedDuration, Timestamp};
use nautilus_common::{
    actor::{
        DataActor,
        indicators::{ActorIndicator, SharedActorIndicator},
    },
    logging::logger::LoggerConfig,
    msgbus::{self, ShareableMessageHandler, switchboard::get_custom_topic},
    timer::TimeEvent,
};
use nautilus_core::{DurationNanos, UnixNanos};
use nautilus_model::{
    data::{Bar, BarType, CustomData, NautilusDataType, QuoteTick, TradeTick},
    enums::AggressorSide,
    events::{OrderCanceled, OrderDenied, OrderFilled, OrderRejected, PositionClosed},
    identifiers::{InstrumentId, StrategyId, Symbol, TradeId},
    instruments::{CryptoPerpetual, InstrumentAny, stubs::btcusd_bybit},
    types::{Currency, Money, Price, Quantity},
};
use nautilus_persistence::backend::parquet::catalog::ParquetDataCatalog;
use nautilus_trading::{
    nautilus_strategy,
    strategy::{StrategyConfig, StrategyCore},
};
use rstest::rstest;
use rust_decimal::Decimal;

use crate::common::{
    features::{SmaArgs, tables},
    ic,
};

const STRATEGY: &str = "TARGETS-001";

const MID: Declared<SmaArgs> = Declared::new("mid");
const LAST: Declared<SmaArgs> = Declared::new("last");
const CLOSE: Declared<SmaArgs> = Declared::new("close");

#[derive(Debug, Clone, Copy)]
enum Source {
    Quotes(InstrumentId),
    Trades(InstrumentId),
    Bars(BarType),
}

impl Source {
    fn requirements(self) -> DataRequirements {
        let ticks = |data, instrument_id| DataRequirements {
            bar_types: vec![],
            ticks: vec![TickSeries {
                data,
                instrument_id,
            }],
            custom: vec![],
            options: vec![],
            warmup: SignedDuration::ZERO,
        };

        match self {
            Self::Quotes(id) => ticks(NautilusDataType::QuoteTick, id),
            Self::Trades(id) => ticks(NautilusDataType::TradeTick, id),
            Self::Bars(bar_type) => DataRequirements {
                bar_types: vec![bar_type],
                ticks: vec![],
                custom: vec![],
                options: vec![],
                warmup: SignedDuration::ZERO,
            },
        }
    }

    fn instrument_id(self) -> InstrumentId {
        match self {
            Self::Quotes(id) | Self::Trades(id) => id,
            Self::Bars(bar_type) => bar_type.instrument_id(),
        }
    }
}

#[derive(Debug, Default)]
struct Record {
    rows: Vec<TargetRow>,
    closed_orders: usize,
    decisions: usize,
    fills: Vec<UnixNanos>,
    filled: Vec<String>,
    commissions: Vec<Money>,
    rejected: Vec<String>,
    /// Records the first failure of the run (`SettledRows::take`).
    failure: Option<String>,
}

#[derive(Debug)]
struct TargetProbe {
    core: StrategyCore,
    source: Source,
    every: SignedDuration,
    features: Rc<FeatureSet>,
    targets: Rc<Targets>,
    warmup: Warmup,
    settled: SettledRows,
    record: Rc<RefCell<Record>>,
}

impl TargetProbe {
    fn new(
        source: Source,
        targets: TargetConfig,
        backtest: &Backtest,
    ) -> (Self, Rc<RefCell<Record>>) {
        Self::every(source, targets, SignedDuration::from_hours(1), backtest)
    }

    /// Builds the probe that decides every `every`, with its ATR, if any, on bars of `every`.
    fn every(
        source: Source,
        targets: TargetConfig,
        every: SignedDuration,
        backtest: &Backtest,
    ) -> (Self, Rc<RefCell<Record>>) {
        Self::measuring(source, targets, every, None, backtest)
    }

    /// Like `every`, with targets measuring the columns of `label`, if given.
    fn measuring(
        source: Source,
        targets: TargetConfig,
        every: SignedDuration,
        label: Option<RealizedVolLabel>,
        backtest: &Backtest,
    ) -> (Self, Rc<RefCell<Record>>) {
        let tables = tables(
            r#"
            mid = { period = 1, price_type = "MID" }
            last = { period = 1 }
            close = { period = 1 }
            "#,
        );
        let features = match source {
            Source::Quotes(id) => {
                FeatureSet::builder().feature(&[Series::quotes(id)], MID, &tables)
            }
            Source::Trades(id) => {
                FeatureSet::builder().feature(&[Series::trades(id)], LAST, &tables)
            }
            Source::Bars(bar_type) => {
                FeatureSet::builder().feature(&[Series::Bars(bar_type)], CLOSE, &tables)
            }
        }
        .build()
        .unwrap();
        let record = Rc::new(RefCell::new(Record::default()));
        let targets = Targets::sharing(
            targets,
            DecisionRule::Every(every),
            &source.requirements(),
            &DatasetVenue {
                commission: backtest.commission,
                balance: backtest.balance,
                latency: backtest.latency,
            },
            None,
            label.as_ref(),
        )
        .unwrap();
        let warmup = targets.warmed(Warmup::replayed(&source.requirements()).feeding(
            &features.bar_types(),
            Rc::clone(&features) as SharedActorIndicator,
        ));
        let probe = Self {
            core: StrategyCore::new(StrategyConfig {
                strategy_id: Some(StrategyId::from(STRATEGY)),
                order_id_tag: Some("001".to_string()),
                ..Default::default()
            }),
            source,
            every,
            features,
            targets,
            warmup,
            settled: SettledRows::default(),
            record: Rc::clone(&record),
        };
        (probe, record)
    }
}

nautilus_strategy!(TargetProbe, {
    fn on_order_filled(&mut self, event: &OrderFilled) {
        let mut record = self.record.borrow_mut();
        record.fills.push(event.ts_event);
        record.filled.push(event.client_order_id.to_string());
        record.commissions.extend(event.commission);
    }

    fn on_order_canceled(&mut self, event: &OrderCanceled) {
        self.targets.on_order_canceled(self, event);
    }

    fn on_order_denied(&mut self, event: OrderDenied) {
        let settled = self.settled.clone();
        Rc::clone(&self.targets).on_order_denied(self, &event, &settled);
    }

    fn on_order_rejected(&mut self, event: OrderRejected) {
        self.record
            .borrow_mut()
            .rejected
            .push(event.client_order_id.to_string());
        self.targets.on_order_rejected(&event);
    }

    fn on_position_closed(&mut self, event: PositionClosed) {
        Rc::clone(&self.targets).on_position_closed(self, &event);
    }
});

impl DataActor for TargetProbe {
    fn on_start(&mut self) -> anyhow::Result<()> {
        let features = Rc::clone(&self.features);
        features.register(self);
        Rc::clone(&self.targets).start(self)?;
        let now = self.clock().utc_now();
        Subscriptions::new(
            self.targets.atr_bar_type().into_iter().collect(),
            vec![],
            vec![],
        )
        .start(self, now);
        let record = Rc::clone(&self.record);
        let handler = ShareableMessageHandler::from_typed(move |data: &CustomData| {
            let row = data.data.as_any().downcast_ref::<TargetRow>().unwrap();
            record.borrow_mut().rows.push(row.clone());
        });
        let topic = get_custom_topic(&TargetRow::data_type(StrategyId::from(STRATEGY)));
        msgbus::subscribe_any(topic.into(), handler, None);
        match self.source {
            Source::Quotes(id) => self.subscribe_quotes(id, None, None),
            Source::Trades(id) => self.subscribe_trades(id, None, None),
            Source::Bars(bar_type) => self.subscribe_bars(bar_type, None, None),
        }
        decide::start(self, DecisionRule::Every(self.every), SignedDuration::ZERO)
    }

    /// The features read the ticks themselves, and the targets' realized volatility through the
    /// warmup, as a model handle's do.
    fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        self.features.handle_quote(quote)?;
        self.warmup.on_quote(quote)
    }

    fn on_trade(&mut self, trade: &TradeTick) -> anyhow::Result<()> {
        self.features.handle_trade(trade)?;
        self.warmup.on_trade(trade)
    }

    fn on_bar(&mut self, bar: &Bar) -> anyhow::Result<()> {
        self.warmup.on_bar(bar)
    }

    fn on_time_event(&mut self, event: &TimeEvent) -> anyhow::Result<()> {
        if decide::is_decision(event) {
            let instrument_id = self.source.instrument_id();
            let rule = DecisionRule::Every(self.every);
            if let Some(row) = decide::decide(self, event, &self.features, rule, instrument_id) {
                self.record.borrow_mut().decisions += 1;
                let settled = self.settled.clone();
                Rc::clone(&self.targets).open(self, row, &settled)?;
            }
            return Ok(());
        }

        if !Rc::clone(&self.targets).on_time_event(self, event) {
            orders::on_time_event(self, event)?;
        }
        Ok(())
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        let mut record = self.record.borrow_mut();
        record.closed_orders = self
            .cache()
            .orders_closed(None, None, None, None, None)
            .len();
        record.failure = self.settled.take().err().map(|e| format!("{e:#}"));
        drop(record);
        self.targets.on_stop();
        Ok(())
    }
}

fn risking(money: &str) -> Risk {
    let fraction = Decimal::from_str_exact(money).unwrap() / Decimal::from(10_000_000);
    format!("{}%", (fraction * Decimal::ONE_HUNDRED).normalize())
        .parse()
        .unwrap()
}

fn trading(spec: Target, instrument_id: &str, risk: Risk) -> TargetConfig {
    TargetConfig::builder()
        .instrument_id(InstrumentId::from(instrument_id))
        .risk(risk)
        .spec(spec)
        .build()
}

fn bracket(instrument_id: &str, risk: Risk, bps: Decimal) -> TargetConfig {
    let spec = Target::builder()
        .bracket(BracketSpec {
            take_profit: Distance::BasisPoints(bps),
            stop: Distance::BasisPoints(bps),
            atr: None,
        })
        .limit(SignedDuration::from_mins(45))
        .build();
    trading(spec, instrument_id, risk)
}

fn time_only(instrument_id: &str, risk: Risk) -> TargetConfig {
    let spec = Target::builder()
        .limit(SignedDuration::from_mins(30))
        .atr(AtrArgs {
            period: 2,
            ..DEFAULT_ATR
        })
        .build();
    trading(spec, instrument_id, risk)
}

fn decision(at: Timestamp, features: f64) -> FeatureRow {
    let time = UnixNanos::from(at + SignedDuration::from_millis(10));
    FeatureRow {
        strategy_id: StrategyId::from(STRATEGY),
        features: vec![features],
        ts_event: time,
        ts_init: time,
    }
}

fn outcome(pnl: &str, commission: &str, exit: Exit) -> Outcome {
    let pnl = Money::from(pnl);
    Outcome {
        pnl,
        commission: Money::from(commission),
        exit,
        unit: Money::new(1.0, pnl.currency),
    }
}

fn outcomes(long: Outcome, short: Outcome) -> Outcomes {
    Outcomes { long, short }
}

fn of_unit(long: Outcome, short: Outcome, unit: f64) -> Outcomes {
    let unit = |outcome: Outcome| {
        let unit = Decimal::try_from(unit).unwrap();
        Money::from_decimal_native(unit, outcome.pnl.currency).unwrap()
    };
    Outcomes {
        long: Outcome {
            unit: unit(long),
            ..long
        },
        short: Outcome {
            unit: unit(short),
            ..short
        },
    }
}

/// A target row as the tests compare it, the payoff features kept apart (`assert_payoff`).
type Settled = (FeatureRow, Outcomes, UnixNanos);

fn row(decision: FeatureRow, outcomes: Outcomes, settled_at: Timestamp) -> Settled {
    (decision, outcomes, UnixNanos::from(settled_at))
}

fn settled(rows: &[TargetRow]) -> Vec<Settled> {
    rows.iter()
        .map(|row| (row.decision.clone(), row.outcomes, row.settled_at))
        .collect()
}

/// Asserts that each row has the payoff features `long` and `short`, each within 1e-12.
///
/// A bracket has the take profit's R, the stop's nominal loss, the spread and the round trip's
/// commission, a time-only target the spread and the commission.
fn assert_payoff(rows: &[TargetRow], long: &[f64], short: &[f64]) {
    assert!(!rows.is_empty());
    for row in rows {
        for (got, want) in [(&row.payoff.long, long), (&row.payoff.short, short)] {
            assert_eq!(got.len(), want.len(), "{got:?}, not {want:?}");
            for (g, w) in got.iter().zip(want) {
                assert!((g - w).abs() < 1e-12, "{got:?}, not {want:?}");
            }
        }
    }
}

fn gold_quotes(
    overrides: impl Fn(Timestamp) -> Option<(&'static str, &'static str)>,
    extra: &[(Timestamp, &str, &str)],
) -> Vec<QuoteTick> {
    let mut quotes = vec![];
    let mut time = ic::at("08:00:00");
    while time < ic::at("13:00:00") {
        let (bid, ask) = overrides(time).unwrap_or(("4000.00", "4000.20"));
        quotes.push(ic::quote(time, bid, ask));
        time += SignedDuration::from_secs(5);
    }
    quotes.extend(extra.iter().map(|&(t, bid, ask)| ic::quote(t, bid, ask)));
    quotes.sort_by_key(|quote| quote.ts_event);
    quotes
}

fn gold_backtest(catalog: PathBuf) -> Backtest {
    Backtest {
        catalog,
        bar_types: vec![],
        ticks: vec![TickSeries {
            data: NautilusDataType::QuoteTick,
            instrument_id: InstrumentId::from(ic::INSTRUMENT_ID),
        }],
        custom: vec![],
        options: vec![],
        start: ic::at("08:30:00"),
        end: ic::at("12:30:00"),
        commission: Commission::Rate(Decimal::new(3, 5)),
        latency: None,
        pairs: vec![],
        balance: Money::from("10000000 USD"),
        logging: LoggerConfig::default(),
    }
}

pub(crate) fn hand_worked_quotes() -> Vec<QuoteTick> {
    gold_quotes(
        |t| match t {
            t if t == ic::at("09:20:00") => Some(("3996.80", "3997.00")),
            t if t >= ic::at("11:20:00") => Some(("4001.00", "4001.20")),
            _ => None,
        },
        &[(ic::at("10:45:00.010"), "4003.20", "4003.40")],
    )
}

/// A long enters at the ask, 4000.20, and a short at the bid, 4000.00. The payoff features are over
/// 3 USD: a take profit nets 2.90 - 0.24, a stop loses 3.10 + 0.24, the spread is 0.20 and the
/// round trip's commission at the ask and the bid 0.12 + 0.12.
#[rstest]
fn targets_on_quotes_are_the_outcomes_worked_out_by_hand() {
    let (from, to) = (ic::at("08:00:00"), ic::at("13:00:00"));
    let catalog = ic::catalog_of(hand_worked_quotes(), from, to);
    let source = Source::Quotes(InstrumentId::from(ic::INSTRUMENT_ID));
    let backtest = gold_backtest(catalog.path().to_path_buf());
    let (probe, record) = TargetProbe::new(
        source,
        bracket(ic::INSTRUMENT_ID, risking("4"), Decimal::new(75, 1)),
        &backtest,
    );

    backtest.run_dataset(probe).unwrap();

    let at = |hh_mm: &str| ic::at(&format!("{hh_mm}:00"));
    let expected = [
        row(
            decision(at("09:00"), 4000.10),
            of_unit(
                outcome("-3.64 USD", "0.24 USD", Exit::Stop),
                outcome("2.66 USD", "0.24 USD", Exit::TakeProfit),
                3.0,
            ),
            ic::at("09:20:00"),
        ),
        row(
            decision(at("10:00"), 4000.10),
            of_unit(
                outcome("2.66 USD", "0.24 USD", Exit::TakeProfit),
                outcome("-3.64 USD", "0.24 USD", Exit::Stop),
                3.0,
            ),
            ic::at("10:45:00.010"),
        ),
        row(
            decision(at("11:00"), 4000.10),
            of_unit(
                outcome("0.56 USD", "0.24 USD", Exit::Time),
                outcome("-1.44 USD", "0.24 USD", Exit::Time),
                3.0,
            ),
            ic::at("11:45:00.010"),
        ),
        // The 12:00 decision's positions are open at the end, 12:30: unsettled, no row
    ];
    let record = record.borrow();
    assert_eq!(settled(&record.rows), expected);
    let side = [2.66 / 3.0, 3.34 / 3.0, 0.20 / 3.0, 0.24 / 3.0];
    assert_payoff(&record.rows, &side, &side);
    let take_profit = record.rows[1].outcomes.long;
    assert!((take_profit.pnl.as_f64() / take_profit.unit.as_f64() - side[0]).abs() < 1e-12);
}

fn per_ounce() -> Commission {
    Commission::PerQuantity(Money::from_str_exact("0.035 USD").unwrap())
}

fn hand_worked_run(commission: Commission, dataset: bool) -> Record {
    thread::spawn(move || {
        let (from, to) = (ic::at("08:00:00"), ic::at("13:00:00"));
        let catalog = ic::catalog_of(hand_worked_quotes(), from, to);
        let backtest = Backtest {
            commission,
            ..gold_backtest(catalog.path().to_path_buf())
        };
        let source = Source::Quotes(InstrumentId::from(ic::INSTRUMENT_ID));
        let (probe, record) = TargetProbe::new(
            source,
            bracket(ic::INSTRUMENT_ID, risking("4"), Decimal::new(75, 1)),
            &backtest,
        );

        if dataset {
            backtest.run_dataset(probe).unwrap();
        } else {
            backtest.run(probe).unwrap();
        }
        record.take()
    })
    .join()
    .unwrap()
}

/// A fill of an ounce costs 0.035 USD, or 0.04 to the cent, so each side's trade costs 0.08. The
/// backtest charges each of its 14 fills that cost.
#[rstest]
fn a_backtest_and_a_dataset_run_charge_a_commission_per_quantity_alike() {
    let cost = per_ounce()
        .cost(Quantity::from(1), Price::from("4000.20"), &ic::instrument())
        .unwrap();

    let backtest = hand_worked_run(per_ounce(), false);
    let dataset = hand_worked_run(per_ounce(), true);

    assert_eq!(cost, Money::from("0.04 USD"));
    assert_eq!(backtest.commissions, [cost; 14]);
    assert_eq!(dataset.commissions, [cost; 14]);
    let at = |hh_mm: &str| ic::at(&format!("{hh_mm}:00"));
    let expected = [
        row(
            decision(at("09:00"), 4000.10),
            of_unit(
                outcome("-3.48 USD", "0.08 USD", Exit::Stop),
                outcome("2.82 USD", "0.08 USD", Exit::TakeProfit),
                3.0,
            ),
            ic::at("09:20:00"),
        ),
        row(
            decision(at("10:00"), 4000.10),
            of_unit(
                outcome("2.82 USD", "0.08 USD", Exit::TakeProfit),
                outcome("-3.48 USD", "0.08 USD", Exit::Stop),
                3.0,
            ),
            ic::at("10:45:00.010"),
        ),
        row(
            decision(at("11:00"), 4000.10),
            of_unit(
                outcome("0.72 USD", "0.08 USD", Exit::Time),
                outcome("-1.28 USD", "0.08 USD", Exit::Time),
                3.0,
            ),
            ic::at("11:45:00.010"),
        ),
    ];
    assert_eq!(settled(&dataset.rows), expected);
    assert_eq!(settled(&backtest.rows), expected);
    let side = [2.82 / 3.0, 3.18 / 3.0, 0.20 / 3.0, 0.08 / 3.0];
    assert_payoff(&dataset.rows, &side, &side);
    assert_payoff(&backtest.rows, &side, &side);
}

/// Builds a run to 09:50 in which one decision settles, on quotes of 4000.00/4000.01, so the mid
/// is on a half tick.
fn half_tick_run() -> (tempfile::TempDir, Backtest) {
    let (from, to) = (ic::at("08:00:00"), ic::at("13:00:00"));
    let quotes = gold_quotes(|_| Some(("4000.00", "4000.01")), &[]);
    let catalog = ic::catalog_of(quotes, from, to);
    let backtest = Backtest {
        end: ic::at("09:50:00"),
        ..gold_backtest(catalog.path().to_path_buf())
    };
    (catalog, backtest)
}

/// Each stop is 3.005 away and worth 3.005 USD, not the cents around it.
#[rstest]
fn a_stop_from_a_mid_on_a_half_tick_settles_at_its_exact_worth() {
    let (_catalog, backtest) = half_tick_run();
    let source = Source::Quotes(InstrumentId::from(ic::INSTRUMENT_ID));
    let (probe, record) = TargetProbe::new(
        source,
        bracket(ic::INSTRUMENT_ID, risking("4"), Decimal::new(75, 1)),
        &backtest,
    );

    backtest.run_dataset(probe).unwrap();

    let expected = [row(
        decision(ic::at("09:00:00"), 4000.005),
        of_unit(
            outcome("-0.25 USD", "0.24 USD", Exit::Time),
            outcome("-0.25 USD", "0.24 USD", Exit::Time),
            3.005,
        ),
        ic::at("09:45:00.010"),
    )];
    assert_eq!(settled(&record.borrow().rows), expected);
}

/// A stop half a cent from the mid is on the touch, in the market, so the venue rejects it.
#[rstest]
fn a_stop_half_a_tick_from_a_mid_on_a_half_tick_is_rejected_and_stores_no_row() {
    let (_catalog, backtest) = half_tick_run();
    let source = Source::Quotes(InstrumentId::from(ic::INSTRUMENT_ID));
    let (probe, record) = TargetProbe::new(
        source,
        bracket(ic::INSTRUMENT_ID, risking("4"), Decimal::new(1, 2)),
        &backtest,
    );

    backtest.run_dataset(probe).unwrap();

    let record = record.borrow();
    assert_eq!(record.decisions, 1);
    assert_eq!(record.rejected, ["D0-L-SL", "D0-S-SL"]);
    assert_eq!(record.rows, []);
}

/// The unit is the worth of the ATR of 2 hourly bars of the mids: 1.60 at 10:00 and 2.40 at 11:00.
/// The ATR has one bar at 09:00, so that decision opens no target.
#[rstest]
fn time_only_targets_on_quotes_are_the_outcomes_worked_out_by_hand() {
    let (from, to) = (ic::at("08:00:00"), ic::at("13:00:00"));
    let catalog = ic::catalog_of(hand_worked_quotes(), from, to);
    let source = Source::Quotes(InstrumentId::from(ic::INSTRUMENT_ID));
    let backtest = gold_backtest(catalog.path().to_path_buf());
    let (probe, record) = TargetProbe::new(
        source,
        time_only(ic::INSTRUMENT_ID, risking("3")),
        &backtest,
    );

    backtest.run_dataset(probe).unwrap();

    let at = |hh_mm: &str| ic::at(&format!("{hh_mm}:00"));
    let expected = [
        row(
            decision(at("10:00"), 4000.10),
            of_unit(
                outcome("-0.44 USD", "0.24 USD", Exit::Time),
                outcome("-0.44 USD", "0.24 USD", Exit::Time),
                1.6,
            ),
            ic::at("10:30:00.010"),
        ),
        row(
            decision(at("11:00"), 4000.10),
            of_unit(
                outcome("0.56 USD", "0.24 USD", Exit::Time),
                outcome("-1.44 USD", "0.24 USD", Exit::Time),
                2.4,
            ),
            ic::at("11:30:00.010"),
        ),
    ];
    let record = record.borrow();
    assert_eq!(settled(&record.rows), expected);
    for (row, unit) in record.rows.iter().zip([1.6, 2.4]) {
        let side = [0.20 / unit, 0.24 / unit];
        assert_payoff(std::slice::from_ref(row), &side, &side);
    }
    assert!(record.filled[0].starts_with("D0-"), "{:?}", record.filled);
}

#[rstest]
fn a_targets_orders_are_named_by_their_decision_side_and_leg() {
    let (from, to) = (ic::at("08:00:00"), ic::at("13:00:00"));
    let catalog = ic::catalog_of(hand_worked_quotes(), from, to);
    let source = Source::Quotes(InstrumentId::from(ic::INSTRUMENT_ID));
    let backtest = Backtest {
        end: ic::at("09:25:00"),
        ..gold_backtest(catalog.path().to_path_buf())
    };
    let (probe, record) = TargetProbe::new(
        source,
        bracket(ic::INSTRUMENT_ID, risking("4"), Decimal::new(75, 1)),
        &backtest,
    );

    backtest.run_dataset(probe).unwrap();

    let mut filled = record.borrow().filled.clone();
    filled.sort();
    assert_eq!(filled, ["D0-L-E", "D0-L-SL", "D0-S-E", "D0-S-TP"]);
}

/// The size is capped at gold's largest order, 10,000 oz. Margin at IC's 1 / 30 would be beyond the
/// account, but a dataset run's account locks no margin, so nothing is denied.
#[rstest]
fn a_dataset_run_locks_no_margin_so_a_size_beyond_its_balance_settles() {
    let (from, to) = (ic::at("08:00:00"), ic::at("13:00:00"));
    let catalog = ic::catalog_of(hand_worked_quotes(), from, to);
    let source = Source::Quotes(InstrumentId::from(ic::INSTRUMENT_ID));
    let backtest = Backtest {
        pairs: vec![],
        balance: Money::from("100000 USD"),
        ..gold_backtest(catalog.path().to_path_buf())
    };
    let (probe, record) = TargetProbe::new(
        source,
        bracket(
            ic::INSTRUMENT_ID,
            "50%".parse().unwrap(),
            Decimal::new(75, 1),
        ),
        &backtest,
    );

    backtest.run_dataset(probe).unwrap();

    let record = record.borrow();
    assert_eq!(record.failure, None);
    let units: Vec<(UnixNanos, Money, Money)> = record
        .rows
        .iter()
        .map(|row| {
            (
                row.settled_at,
                row.outcomes.long.unit,
                row.outcomes.short.unit,
            )
        })
        .collect();
    let unit = Money::from("30000 USD");
    assert_eq!(
        units,
        [
            (UnixNanos::from(ic::at("09:20:00")), unit, unit),
            (UnixNanos::from(ic::at("10:45:00.010")), unit, unit),
            (UnixNanos::from(ic::at("11:45:00.010")), unit, unit),
        ]
    );
}

/// The commission is 4M USD an order, more than the 10M USD balance in all, but a dataset run's
/// account is frozen, so every later decision settles as the hand-worked targets do.
#[rstest]
fn a_dataset_runs_account_keeps_its_balance_whatever_its_trades_lose() {
    let (from, to) = (ic::at("08:00:00"), ic::at("13:00:00"));
    let catalog = ic::catalog_of(hand_worked_quotes(), from, to);
    let source = Source::Quotes(InstrumentId::from(ic::INSTRUMENT_ID));
    let backtest = Backtest {
        commission: Commission::PerOrder(Money::from("4000000 USD")),
        ..gold_backtest(catalog.path().to_path_buf())
    };
    let (probe, record) = TargetProbe::new(
        source,
        bracket(ic::INSTRUMENT_ID, risking("4"), Decimal::new(75, 1)),
        &backtest,
    );

    backtest.run_dataset(probe).unwrap();

    let record = record.borrow();
    assert_eq!(record.failure, None);
    let settled_at: Vec<UnixNanos> = record.rows.iter().map(|row| row.settled_at).collect();
    assert_eq!(
        settled_at,
        ["09:20:00", "10:45:00.010", "11:45:00.010"].map(|t| UnixNanos::from(ic::at(t)))
    );
}

/// The minimum is 5 oz, so the one ounce is below it. Nautilus' risk engine keeps its checks in a
/// dataset run and denies the first entry.
#[rstest]
fn a_size_below_the_instruments_minimum_fails_the_dataset_run_and_stops_it() {
    let InstrumentAny::Cfd(mut gold) = ic::instrument() else {
        unreachable!("IC's gold is a CFD")
    };
    gold.min_quantity = Some(Quantity::from(5));
    let (from, to) = (ic::at("08:00:00"), ic::at("13:00:00"));
    let catalog = ic::catalog_defining(InstrumentAny::Cfd(gold), hand_worked_quotes(), from, to);
    let source = Source::Quotes(InstrumentId::from(ic::INSTRUMENT_ID));
    let backtest = gold_backtest(catalog.path().to_path_buf());
    let (probe, record) = TargetProbe::new(
        source,
        bracket(ic::INSTRUMENT_ID, risking("4"), Decimal::new(75, 1)),
        &backtest,
    );

    backtest.run_dataset(probe).unwrap();

    let record = record.borrow();
    let err = record.failure.clone().unwrap_or_default();
    assert!(
        err.contains("D0-L-E") && err.contains("QUANTITY_BELOW_MINIMUM"),
        "{err}"
    );
    assert_eq!(record.decisions, 1);
    assert_eq!(record.rows, []);
}

/// The stake of 2 USD buys two thirds of an ounce on a stop worth 3 USD an ounce, which gold's
/// whole ounces round down to none.
#[rstest]
fn a_side_whose_reference_size_rounds_to_none_fails_the_dataset_run_and_stops_it() {
    let (from, to) = (ic::at("08:00:00"), ic::at("13:00:00"));
    let catalog = ic::catalog_of(hand_worked_quotes(), from, to);
    let source = Source::Quotes(InstrumentId::from(ic::INSTRUMENT_ID));
    let backtest = gold_backtest(catalog.path().to_path_buf());
    let (probe, record) = TargetProbe::new(
        source,
        bracket(ic::INSTRUMENT_ID, risking("2"), Decimal::new(75, 1)),
        &backtest,
    );

    backtest.run_dataset(probe).unwrap();

    let record = record.borrow();
    let err = record.failure.clone().unwrap_or_default();
    for named in [
        "2026-10-21T09:00:00.010",
        "long",
        "0.00002%",
        "10000000",
        "3.00",
        "dataset.balance",
    ] {
        assert!(err.contains(named), "{named}: {err}");
    }
    assert_eq!(record.decisions, 1);
    assert_eq!(record.rows, []);
    assert!(record.fills.is_empty(), "{:?}", record.fills);
}

/// The ATR of 2 hourly bars has one bar at 09:00, so that decision opens no target, and the 10:00
/// decision settles at its time limit.
#[rstest]
fn a_decision_on_a_cold_atr_leaves_no_row_and_the_dataset_run_goes_on() {
    let (from, to) = (ic::at("08:00:00"), ic::at("13:00:00"));
    let catalog = ic::catalog_of(hand_worked_quotes(), from, to);
    let source = Source::Quotes(InstrumentId::from(ic::INSTRUMENT_ID));
    let backtest = Backtest {
        end: ic::at("10:50:00"),
        ..gold_backtest(catalog.path().to_path_buf())
    };
    let (probe, record) = TargetProbe::new(
        source,
        time_only(ic::INSTRUMENT_ID, risking("3")),
        &backtest,
    );

    backtest.run_dataset(probe).unwrap();

    let record = record.borrow();
    let decided: Vec<UnixNanos> = record
        .rows
        .iter()
        .map(|row| row.decision.ts_event)
        .collect();
    assert_eq!(record.failure, None);
    assert_eq!(record.decisions, 2);
    assert_eq!(decided, [decision(ic::at("10:00:00"), 4000.10).ts_event]);
}

const BTC: &str = "BTC-USDT-SWAP.OKX";
const BTC_MINUTE: &str = "BTC-USDT-SWAP.OKX-1-MINUTE-LAST-EXTERNAL";

/// Returns BTC-USDT-SWAP as OKX defines it.
fn btc() -> InstrumentAny {
    InstrumentAny::CryptoPerpetual(
        CryptoPerpetual::builder()
            .instrument_id(InstrumentId::from(BTC))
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
            .min_quantity(Quantity::from("0.01"))
            .margin_init(Decimal::ONE)
            .margin_maint(Decimal::ONE)
            .ts_event(UnixNanos::default())
            .ts_init(UnixNanos::default())
            .build()
            .unwrap(),
    )
}

fn btc_bar(open: Timestamp) -> Bar {
    let (high, low) = match open {
        t if t == ic::at("09:10:00") => (100_150.0, 99_850.0),
        t if t == ic::at("10:20:00") => (100_000.0, 99_850.0),
        _ => (100_000.0, 100_000.0),
    };
    let price = |value: f64| Price::new(value, 1);
    Bar::new(
        BarType::from(BTC_MINUTE),
        price(100_000.0),
        price(high),
        price(low),
        price(100_000.0),
        Quantity::from("500.00"),
        UnixNanos::from(open),
        UnixNanos::from(open + SignedDuration::from_mins(1)),
    )
}

fn btc_catalog(bar: impl Fn(Timestamp) -> Bar) -> tempfile::TempDir {
    let (from, to) = (ic::at("08:00:00"), ic::at("13:00:00"));
    let mut bars = vec![];
    let mut open = from;
    while open < to {
        bars.push(bar(open));
        open += SignedDuration::from_mins(1);
    }
    let dir = tempfile::tempdir().unwrap();
    let catalog = ParquetDataCatalog::new(dir.path(), None, None, None, None);
    catalog.write_instruments(vec![btc()]).unwrap();
    catalog
        .write_to_parquet(&bars, Some(from.into()), Some(to.into()), None)
        .unwrap();
    dir
}

fn btc_backtest(catalog: &tempfile::TempDir) -> Backtest {
    Backtest {
        catalog: catalog.path().to_path_buf(),
        bar_types: vec![BarType::from(BTC_MINUTE)],
        ticks: vec![],
        commission: Commission::Rate(Decimal::new(5, 4)),
        pairs: vec![],
        balance: Money::from("10000000 USDT"),
        ..gold_backtest(PathBuf::new())
    }
}

/// The probe trades one contract (0.01 BTC) with exits 10 bps (100) from the close of 100,000, on
/// minute bars alone. The venue replays each bar's open, high, low and close in that order. Each
/// stop is worth 1 USDT, and each fill costs 0.5 at 100,000.
#[rstest]
fn targets_on_minute_bars_are_the_outcomes_worked_out_by_hand() {
    let catalog = btc_catalog(btc_bar);
    let source = Source::Bars(BarType::from(BTC_MINUTE));
    let backtest = btc_backtest(&catalog);
    let (probe, record) = TargetProbe::new(
        source,
        bracket(BTC, risking("1"), Decimal::from(10)),
        &backtest,
    );

    backtest.run_dataset(probe).unwrap();

    let at = |hh_mm: &str| ic::at(&format!("{hh_mm}:00"));
    let flat = || {
        outcomes(
            outcome("-1 USDT", "1 USDT", Exit::Time),
            outcome("-1 USDT", "1 USDT", Exit::Time),
        )
    };
    let expected = [
        row(
            decision(at("09:00"), 100_000.0),
            of_unit(
                outcome("-0.0005 USDT", "1.0005 USDT", Exit::TakeProfit),
                outcome("-2.0005 USDT", "1.0005 USDT", Exit::Stop),
                1.0,
            ),
            ic::at("09:11:00"),
        ),
        row(
            decision(at("10:00"), 100_000.0),
            of_unit(
                outcome("-1.9995 USDT", "0.9995 USDT", Exit::Stop),
                outcome("0.0005 USDT", "0.9995 USDT", Exit::TakeProfit),
                1.0,
            ),
            ic::at("10:21:00"),
        ),
        row(
            decision(at("11:00"), 100_000.0),
            of_unit(flat().long, flat().short, 1.0),
            ic::at("11:45:00.010"),
        ),
    ];
    let record = record.borrow();
    assert_eq!(settled(&record.rows), expected);
    assert_payoff(
        &record.rows,
        &[-0.0005, 1.9995, 0.0, 1.0],
        &[0.0005, 2.0005, 0.0, 1.0],
    );

    // A take profit can lose net of fees, so its sign is the P&L's
    let outcomes = record.rows[0].outcomes;
    assert_eq!((outcomes.long.sign(), outcomes.short.sign()), (-1, -1));
    assert_eq!(record.rows[1].outcomes.short.sign(), 1);
}

/// Each side loses two fees of 0.5 USDT. The unit is the worth of the ATR of Nautilus' hourly bars
/// built from the minute bars (`BTC-USDT-SWAP.OKX-1-HOUR-LAST-INTERNAL@1-MINUTE-EXTERNAL`): 150 at
/// both decisions, or 1.5 USDT on 0.01 BTC.
#[rstest]
fn time_only_targets_on_minute_bars_are_the_outcomes_worked_out_by_hand() {
    let catalog = btc_catalog(btc_bar);
    let source = Source::Bars(BarType::from(BTC_MINUTE));
    let backtest = btc_backtest(&catalog);
    let (probe, record) = TargetProbe::new(source, time_only(BTC, risking("1.5")), &backtest);

    backtest.run_dataset(probe).unwrap();

    let at = |hh_mm: &str| ic::at(&format!("{hh_mm}:00"));
    let flat = || {
        of_unit(
            outcome("-1 USDT", "1 USDT", Exit::Time),
            outcome("-1 USDT", "1 USDT", Exit::Time),
            1.5,
        )
    };
    let expected = [
        row(
            decision(at("10:00"), 100_000.0),
            flat(),
            ic::at("10:30:00.010"),
        ),
        row(
            decision(at("11:00"), 100_000.0),
            flat(),
            ic::at("11:30:00.010"),
        ),
    ];
    let record = record.borrow();
    assert_eq!(settled(&record.rows), expected);

    assert_payoff(&record.rows, &[0.0, 1.0 / 1.5], &[0.0, 1.0 / 1.5]);
    assert_eq!(
        record.fills.first(),
        Some(&UnixNanos::from(ic::at("10:00:00.010")))
    );
}

const INVERSE: &str = "BTCUSD.BYBIT";
const INVERSE_MINUTE: &str = "BTCUSD.BYBIT-1-MINUTE-LAST-EXTERNAL";

fn inverse_run() -> (tempfile::TempDir, Backtest) {
    let (from, to) = (ic::at("08:00:00"), ic::at("13:00:00"));
    let mut bars = vec![];
    let mut open = from;
    while open < to {
        let flat = btc_bar(from);
        bars.push(Bar {
            bar_type: BarType::from(INVERSE_MINUTE),
            volume: Quantity::from(100_000),
            ts_event: UnixNanos::from(open),
            ts_init: UnixNanos::from(open + SignedDuration::from_mins(1)),
            ..flat
        });
        open += SignedDuration::from_mins(1);
    }
    let dir = tempfile::tempdir().unwrap();
    let catalog = ParquetDataCatalog::new(dir.path(), None, None, None, None);
    catalog
        .write_instruments(vec![InstrumentAny::CryptoPerpetual(btcusd_bybit())])
        .unwrap();
    catalog
        .write_to_parquet(&bars, Some(from.into()), Some(to.into()), None)
        .unwrap();
    let backtest = Backtest {
        catalog: dir.path().to_path_buf(),
        bar_types: vec![BarType::from(INVERSE_MINUTE)],
        ticks: vec![],
        commission: Commission::Rate(Decimal::new(5, 4)),
        pairs: vec![],
        balance: Money::from("10 BTC"),
        ..gold_backtest(PathBuf::new())
    };
    (dir, backtest)
}

/// Refuses a target on an inverse instrument as the targets start, before any decision, as an
/// error at a decision would only be logged by Nautilus and leave an empty dataset.
#[rstest]
#[case::bracket(bracket(INVERSE, risking("1"), Decimal::from(10)))]
#[case::time_only(time_only(INVERSE, risking("1")))]
fn a_target_on_an_inverse_instrument_fails_the_dataset_run(#[case] target: TargetConfig) {
    let (err, decisions) = thread::spawn(move || {
        let (_catalog, backtest) = inverse_run();
        let source = Source::Bars(BarType::from(INVERSE_MINUTE));
        let (probe, record) = TargetProbe::new(source, target, &backtest);
        let err = backtest.run_dataset(probe).unwrap_err();
        (format!("{err:#}"), record.borrow().decisions)
    })
    .join()
    .unwrap();

    assert!(err.contains(INVERSE), "{err}");
    assert_eq!(decisions, 0);
}

fn ranging_quotes() -> Vec<QuoteTick> {
    gold_quotes(
        |t| match t {
            t if t == ic::at("08:40:00") => Some(("3999.90", "4000.10")),
            t if t == ic::at("08:50:00") => Some(("4000.20", "4000.40")),
            t if t == ic::at("09:20:00") => Some(("3999.80", "4000.00")),
            t if t == ic::at("09:40:00") => Some(("4000.30", "4000.50")),
            t if t == ic::at("10:20:00") => Some(("4000.90", "4001.10")),
            _ => None,
        },
        &[],
    )
}

/// The run ends at 10:50. The exits are 2 and 1.5 ATRs of 2 hourly bars of the mids, which the
/// targets subscribe to and the probe does not. The ATR is 0.40 at 10:00, so the exits are 0.80 and
/// 0.60 from 4000.10.
#[rstest]
fn targets_an_atr_of_cadence_bars_away_are_the_outcomes_worked_out_by_hand() {
    let (from, to) = (ic::at("08:00:00"), ic::at("13:00:00"));
    let catalog = ic::catalog_of(ranging_quotes(), from, to);
    let backtest = Backtest {
        end: ic::at("10:50:00"),
        ..gold_backtest(catalog.path().to_path_buf())
    };
    let spec = Target {
        bracket: Some(BracketSpec {
            take_profit: Distance::Atr(Decimal::from(2)),
            stop: Distance::Atr(Decimal::new(15, 1)),
            atr: Some(
                AtrArgs {
                    period: 2,
                    ..DEFAULT_ATR
                }
                .into(),
            ),
        }),
        limit: SignedDuration::from_mins(45),
        atr: None,
    };
    let config = trading(spec, ic::INSTRUMENT_ID, risking("1"));
    let source = Source::Quotes(InstrumentId::from(ic::INSTRUMENT_ID));
    let (probe, record) = TargetProbe::new(source, config, &backtest);

    backtest.run_dataset(probe).unwrap();

    let expected = [
        // The rise at 10:20 fills the long's take profit and the short's stop
        row(
            decision(ic::at("10:00:00"), 4000.10),
            of_unit(
                outcome("0.46 USD", "0.24 USD", Exit::TakeProfit),
                outcome("-1.34 USD", "0.24 USD", Exit::Stop),
                0.6,
            ),
            ic::at("10:20:00"),
        ),
    ];
    let record = record.borrow();
    assert_eq!(settled(&record.rows), expected);

    assert_eq!(
        record.fills.first(),
        Some(&UnixNanos::from(ic::at("10:00:00.010")))
    );
    assert!(record.filled[0].starts_with("D0-"), "{:?}", record.filled);
}

/// The stop is a hundredth of the ATR of 0.40, 0.004 from 4000.10, which on gold's cent ticks
/// rounds onto the decision's price.
#[rstest]
fn a_stop_rounding_onto_the_decisions_price_opens_no_target() {
    let (from, to) = (ic::at("08:00:00"), ic::at("13:00:00"));
    let catalog = ic::catalog_of(ranging_quotes(), from, to);
    let backtest = Backtest {
        end: ic::at("10:50:00"),
        ..gold_backtest(catalog.path().to_path_buf())
    };
    let spec = Target {
        bracket: Some(BracketSpec {
            take_profit: Distance::Atr(Decimal::from(2)),
            stop: Distance::Atr(Decimal::new(1, 2)),
            atr: Some(
                AtrArgs {
                    period: 2,
                    ..DEFAULT_ATR
                }
                .into(),
            ),
        }),
        limit: SignedDuration::from_mins(45),
        atr: None,
    };
    let config = trading(spec, ic::INSTRUMENT_ID, risking("1"));
    let source = Source::Quotes(InstrumentId::from(ic::INSTRUMENT_ID));
    let (probe, record) = TargetProbe::new(source, config, &backtest);

    backtest.run_dataset(probe).unwrap();

    let record = record.borrow();
    assert_eq!(record.decisions, 2);
    assert_eq!(record.rows, []);
    assert!(record.fills.is_empty(), "{:?}", record.fills);
}

fn btc_atr_targets() -> TargetConfig {
    let spec = Target {
        bracket: Some(BracketSpec {
            take_profit: Distance::Atr(Decimal::from(2)),
            stop: Distance::Atr(Decimal::new(15, 1)),
            atr: Some(
                AtrArgs {
                    period: 2,
                    ..DEFAULT_ATR
                }
                .into(),
            ),
        }),
        limit: SignedDuration::from_mins(45),
        atr: None,
    };
    trading(spec, BTC, risking("0.825"))
}

/// Builds a trade with no aggressor, which moves the venue's bid and ask both to the price.
fn btc_trade(time: Timestamp, price: f64) -> TradeTick {
    TradeTick::new(
        InstrumentId::from(BTC),
        Price::new(price, 1),
        Quantity::from("1.00"),
        AggressorSide::NoAggressor,
        TradeId::from(time.as_millisecond().to_string().as_str()),
        time.into(),
        time.into(),
    )
}

fn btc_trades_catalog() -> tempfile::TempDir {
    let (from, to) = (ic::at("08:00:00"), ic::at("13:00:00"));
    let mut trades = vec![];
    let mut time = from;
    while time < to {
        let price = match time {
            t if t == ic::at("08:40:00") => 99_990.0,
            t if t == ic::at("08:50:00") => 100_020.0,
            t if t == ic::at("09:20:00") => 99_970.0,
            t if t == ic::at("09:40:00") => 100_050.0,
            t if t == ic::at("10:20:00") => 100_120.0,
            _ => 100_000.0,
        };
        trades.push(btc_trade(time, price));
        time += SignedDuration::from_secs(5);
    }
    let dir = tempfile::tempdir().unwrap();
    let catalog = ParquetDataCatalog::new(dir.path(), None, None, None, None);
    catalog.write_instruments(vec![btc()]).unwrap();
    catalog
        .write_to_parquet(&trades, Some(from.into()), Some(to.into()), None)
        .unwrap();
    dir
}

/// The run uses BTC's trades alone, until 10:50. The ATR's bars are the last prices of the trades
/// at the cadence (`BTC-USDT-SWAP.OKX-1-HOUR-LAST-INTERNAL`), ranging 30 and 80, so the ATR is 55.
/// The exits are 110 and 82.5 from the last trade, and each stop is worth 0.825 USDT.
#[rstest]
fn targets_an_atr_of_cadence_bars_of_trades_away_are_the_outcomes_worked_out_by_hand() {
    let catalog = btc_trades_catalog();
    let backtest = Backtest {
        bar_types: vec![],
        ticks: vec![TickSeries {
            data: NautilusDataType::TradeTick,
            instrument_id: InstrumentId::from(BTC),
        }],
        end: ic::at("10:50:00"),
        ..btc_backtest(&catalog)
    };
    let source = Source::Trades(InstrumentId::from(BTC));
    let (probe, record) = TargetProbe::new(source, btc_atr_targets(), &backtest);

    backtest.run_dataset(probe).unwrap();

    let record = record.borrow();
    assert_eq!(settled(&record.rows), btc_trades_atr_rows());

    assert_payoff(
        &record.rows,
        &[0.09945 / 0.825, 1.8245875 / 0.825, 0.0, 1.0 / 0.825],
        &[0.10055 / 0.825, 1.8254125 / 0.825, 0.0, 1.0 / 0.825],
    );

    assert_eq!(
        record.fills.first(),
        Some(&UnixNanos::from(ic::at("10:00:00.010")))
    );
}

/// Each hourly LAST bar built from the trades alone closes on the hour's last trade, so the
/// decisions, ATR and targets are those of deciding on the trades.
#[rstest]
fn targets_on_last_bars_of_trades_are_those_on_the_trades() {
    let catalog = btc_trades_catalog();
    let hour_last = BarType::from("BTC-USDT-SWAP.OKX-1-HOUR-LAST-INTERNAL");
    let backtest = Backtest {
        bar_types: vec![hour_last],
        ticks: vec![],
        end: ic::at("10:50:00"),
        ..btc_backtest(&catalog)
    };
    let (probe, record) = TargetProbe::new(Source::Bars(hour_last), btc_atr_targets(), &backtest);

    backtest.run_dataset(probe).unwrap();

    assert_eq!(settled(&record.borrow().rows), btc_trades_atr_rows());
}

fn btc_trades_atr_rows() -> [Settled; 1] {
    [
        // The trade at 100,120 fills the long's take profit and the short's stop
        row(
            decision(ic::at("10:00:00"), 100_000.0),
            of_unit(
                outcome("0.09945 USDT", "1.00055 USDT", Exit::TakeProfit),
                outcome("-2.2006 USDT", "1.0006 USDT", Exit::Stop),
                0.825,
            ),
            ic::at("10:20:00"),
        ),
    ]
}

fn ranging_btc_bar(open: Timestamp) -> Bar {
    let (high, low) = match open {
        t if t == ic::at("08:40:00") => (100_020.0, 99_990.0),
        t if t == ic::at("09:20:00") => (100_000.0, 99_970.0),
        t if t == ic::at("09:59:00") => (100_050.0, 100_000.0),
        t if t == ic::at("10:20:00") => (100_120.0, 100_000.0),
        _ => (100_000.0, 100_000.0),
    };
    Bar {
        high: Price::new(high, 1),
        low: Price::new(low, 1),
        ..btc_bar(open)
    }
}

/// The run uses BTC's minute bars alone, until 10:50. The ATR's bars are Nautilus' composite bars
/// of the cadence (`BTC-USDT-SWAP.OKX-1-HOUR-LAST-INTERNAL@1-MINUTE-EXTERNAL`), with the 10:00
/// high in the minute replayed at 10:00, before the timer closing the hour.
#[rstest]
fn targets_an_atr_of_cadence_bars_of_source_bars_away_are_the_outcomes_worked_out_by_hand() {
    let catalog = btc_catalog(ranging_btc_bar);
    let backtest = Backtest {
        end: ic::at("10:50:00"),
        ..btc_backtest(&catalog)
    };
    let source = Source::Bars(BarType::from(BTC_MINUTE));
    let (probe, record) = TargetProbe::new(source, btc_atr_targets(), &backtest);

    backtest.run_dataset(probe).unwrap();

    let expected = [
        // The minute opening 10:20 replays its high first
        row(
            decision(ic::at("10:00:00"), 100_000.0),
            of_unit(
                outcome("0.09945 USDT", "1.00055 USDT", Exit::TakeProfit),
                outcome("-1.8254125 USDT", "1.0004125 USDT", Exit::Stop),
                0.825,
            ),
            ic::at("10:21:00"),
        ),
    ];
    let record = record.borrow();
    assert_eq!(settled(&record.rows), expected);
    assert_eq!(
        record.fills.first(),
        Some(&UnixNanos::from(ic::at("10:00:00.010")))
    );
}

struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> f64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 11) as f64 / (1u64 << 53) as f64
    }
}

fn walk_run(
    catalog: PathBuf,
    start: Timestamp,
    end: Timestamp,
    dataset: bool,
) -> (Vec<TargetRow>, usize) {
    thread::spawn(move || {
        let backtest = Backtest {
            start,
            end,
            ..gold_backtest(catalog)
        };
        let spec = Target::builder()
            .bracket(BracketSpec {
                take_profit: Distance::BasisPoints(Decimal::new(75, 1)),
                stop: Distance::BasisPoints(Decimal::new(75, 1)),
                atr: None,
            })
            .limit(SignedDuration::from_hours(2))
            .build();
        let config = trading(spec, ic::INSTRUMENT_ID, risking("4"));
        let source = Source::Quotes(InstrumentId::from(ic::INSTRUMENT_ID));
        let (probe, record) =
            TargetProbe::every(source, config, SignedDuration::from_mins(15), &backtest);
        if dataset {
            backtest.run_dataset(probe).unwrap();
        } else {
            backtest.run(probe).unwrap();
        }
        let record = record.take();
        (record.rows, record.closed_orders)
    })
    .join()
    .unwrap()
}

#[rstest]
fn targets_are_the_same_with_the_cache_purged_and_without() {
    let (from, to) = (
        ic::at("00:00:00"),
        ic::at("00:00:00") + SignedDuration::from_hours(48),
    );
    let mut walk = Lcg(11);
    let mut bid = 4000.0_f64;
    let mut quotes = vec![];
    let mut time = from;
    while time < to {
        bid = ((bid + (walk.next() - 0.5) * 0.6) * 100.0).round() / 100.0;
        let (b, a) = (format!("{bid:.2}"), format!("{:.2}", bid + 0.2));
        quotes.push(ic::quote(time, &b, &a));
        time += SignedDuration::from_secs(5);
    }
    let catalog = ic::catalog_of(quotes, from, to);
    let (start, end) = (from + SignedDuration::from_mins(30), to);

    let (purged, closed_purged) = walk_run(catalog.path().to_path_buf(), start, end, true);
    let (kept, closed_kept) = walk_run(catalog.path().to_path_buf(), start, end, false);

    let settled: BTreeSet<UnixNanos> = purged.iter().map(|row| row.decision.ts_event).collect();
    let mut due = 0;
    let mut decision = start + SignedDuration::from_millis(10);
    while decision + SignedDuration::from_hours(2) < end {
        assert!(settled.contains(&decision.into()), "{decision} unsettled");
        due += 1;
        decision += SignedDuration::from_mins(15);
    }
    assert_eq!(purged, kept);

    assert!(closed_kept >= 3 * 2 * due, "{closed_kept} kept");
    assert!(closed_purged < 50, "{closed_purged} left after purging");
}

/// A `realized_vol` label on a limit of 30 minutes, in 3 steps of 10 minutes on ticks, with a
/// trailing window of an hour, 6 steps, or 60 minute bars.
fn realized_vol(sub_intervals: Option<u32>) -> RealizedVolLabel {
    RealizedVolLabel {
        band: Band {
            floor: R::new(0.5),
            ceiling: None,
        },
        sub_intervals,
        trailing: SignedDuration::from_hours(1),
    }
}

/// How far the series moves in the hour of `time`: nought at 08:00, then 1, 2, a half and 1 at
/// 09:00 to 12:00, times `scale`.
fn amplitude(time: Timestamp, scale: f64) -> f64 {
    let hour = time.to_zoned(jiff::tz::TimeZone::UTC).hour();
    scale
        * match hour {
            8 => 0.0,
            9 | 12 => 1.0,
            10 => 2.0,
            _ => 0.5,
        }
}

/// The ten-minute steps from 08:00 to 13:00, each with its price: `base`, up by the hour's
/// `amplitude` on each odd step, so each step's return is the hour's.
fn stepped(base: f64, scale: f64) -> Vec<(Timestamp, f64)> {
    let mut steps = vec![];
    let mut time = ic::at("08:00:00");
    let mut odd = false;
    while time < ic::at("13:00:00") {
        let up = if odd { amplitude(time, scale) } else { 0.0 };
        steps.push((time, base + up));
        time += SignedDuration::from_mins(10);
        odd = !odd;
    }
    steps
}

/// The squared log return from `from` to `to`.
fn squared(from: f64, to: f64) -> f64 {
    (to / from).ln().powi(2)
}

/// Asserts the label's columns of `row`: `realized_vol` and `base_vol`, each within 1e-12 of its
/// share.
fn assert_columns(row: &TargetRow, realized_vol: f64, base_vol: f64) {
    let columns = row
        .volatility
        .expect("a row of the label holds its columns");

    for (got, want) in [
        (columns.realized_vol.as_f64(), realized_vol),
        (columns.base_vol.as_f64(), base_vol),
    ] {
        assert!(
            (got - want).abs() <= 1e-12 * want.abs(),
            "{got} != {want} at {}",
            row.decision.ts_event
        );
    }
}

fn decided(rows: &[TargetRow]) -> Vec<UnixNanos> {
    rows.iter().map(|row| row.decision.ts_event).collect()
}

fn decisions_at(times: &[&str]) -> Vec<UnixNanos> {
    times
        .iter()
        .map(|time| UnixNanos::from(ic::at(time) + SignedDuration::from_millis(10)))
        .collect()
}

/// Gold's mids on the ten-minute steps (`stepped`) about 4000.10, a spread of 0.20, and at 12:05
/// a dip that stops the 12:00 decision's long and takes its short's profit.
fn stepped_quotes() -> Vec<QuoteTick> {
    let mut quotes: Vec<QuoteTick> = stepped(4000.10, 1.0)
        .into_iter()
        .map(|(time, mid)| {
            ic::quote(
                time,
                &format!("{:.2}", mid - 0.1),
                &format!("{:.2}", mid + 0.1),
            )
        })
        .collect();
    quotes.push(ic::quote(ic::at("12:05:00"), "3996.80", "3997.00"));
    quotes.sort_by_key(|quote| quote.ts_event);
    quotes
}

fn stepped_quotes_run(label: Option<RealizedVolLabel>, end: Timestamp) -> Vec<TargetRow> {
    let (from, to) = (ic::at("08:00:00"), ic::at("13:00:00"));
    let catalog = ic::catalog_of(stepped_quotes(), from, to);
    let backtest = Backtest {
        start: from,
        end,
        ..gold_backtest(catalog.path().to_path_buf())
    };
    let config = Target::builder()
        .bracket(BracketSpec {
            take_profit: Distance::BasisPoints(Decimal::new(75, 1)),
            stop: Distance::BasisPoints(Decimal::new(75, 1)),
            atr: None,
        })
        .limit(SignedDuration::from_mins(30))
        .build();
    let (probe, record) = TargetProbe::measuring(
        Source::Quotes(InstrumentId::from(ic::INSTRUMENT_ID)),
        trading(config, ic::INSTRUMENT_ID, risking("4")),
        SignedDuration::from_hours(1),
        label,
        &backtest,
    );

    backtest.run_dataset(probe).unwrap();
    record.take().rows
}

/// One R is the stop's 7.5 bps of the mid, so `r = 0.00075`. `σ_base` reads the 6 steps closed
/// by the decision, `√(3 / 6 · Σ)`, and `σ_fwd` the 3 steps of its horizon from the mid at it,
/// `√Σ`. The 08:00 decision has no step behind it, and the 09:00 decision's hour is flat.
#[rstest]
fn rows_on_quotes_hold_the_realized_volatility_over_one_r_of_their_mids() {
    let rows = stepped_quotes_run(Some(realized_vol(Some(3))), ic::at("13:00:00"));

    assert_eq!(
        decided(&rows),
        decisions_at(&["10:00:00", "11:00:00", "12:00:00"])
    );
    let r = 0.00075;
    let step = |up: f64| squared(4000.10, 4000.10 + up);
    for (row, (hour_before, hour)) in rows.iter().zip([(1.0, 2.0), (2.0, 0.5), (0.5, 1.0)]) {
        let base = (3.0 / 6.0 * 6.0 * step(hour_before)).sqrt();
        let forward = (3.0 * step(hour)).sqrt();
        assert_columns(row, forward / r, base / r);
    }
}

/// The 08:00 and 09:00 decisions, the one cold and the other flat, settle without the label.
#[rstest]
fn a_cold_or_flat_trailing_volatility_stores_no_row() {
    let unlabeled = stepped_quotes_run(None, ic::at("13:00:00"));
    let labeled = stepped_quotes_run(Some(realized_vol(Some(3))), ic::at("13:00:00"));

    let at = decisions_at(&["08:00:00", "09:00:00"]);
    assert_eq!(decided(&unlabeled)[..2], at);
    assert!(decided(&labeled).iter().all(|time| !at.contains(time)));
    assert!(unlabeled.iter().all(|row| row.volatility.is_none()));
}

/// The dip at 12:05 closes both sides of the 12:00 decision. Its row settles at its horizon's end,
/// 12:30:00.010, and a run ending before then publishes none.
#[rstest]
fn a_row_of_the_label_is_published_once_its_horizon_has_passed() {
    let label = Some(realized_vol(Some(3)));
    let noon = decisions_at(&["12:00:00"])[0];

    let unlabeled = stepped_quotes_run(None, ic::at("13:00:00"));
    let labeled = stepped_quotes_run(label, ic::at("13:00:00"));
    let cut = stepped_quotes_run(label, ic::at("12:20:00"));

    let at_noon = |rows: &[TargetRow]| {
        rows.iter()
            .find(|row| row.decision.ts_event == noon)
            .cloned()
    };
    assert_eq!(
        at_noon(&unlabeled).map(|row| row.settled_at),
        Some(UnixNanos::from(ic::at("12:05:00")))
    );
    assert_eq!(
        at_noon(&labeled).map(|row| row.settled_at),
        Some(noon + DurationNanos::try_from(SignedDuration::from_mins(30)).unwrap())
    );
    assert_eq!(at_noon(&cut), None);
}

/// BTC's trades on the ten-minute steps about 100,000, moving up to 40. One R is the stop's 10 bps,
/// `r = 0.001`.
#[rstest]
fn rows_on_trades_hold_the_realized_volatility_over_one_r_of_their_prices() {
    let (from, to) = (ic::at("08:00:00"), ic::at("13:00:00"));
    let trades: Vec<TradeTick> = stepped(100_000.0, 20.0)
        .into_iter()
        .map(|(time, price)| btc_trade(time, price))
        .collect();
    let dir = tempfile::tempdir().unwrap();
    let catalog = ParquetDataCatalog::new(dir.path(), None, None, None, None);
    catalog.write_instruments(vec![btc()]).unwrap();
    catalog
        .write_to_parquet(&trades, Some(from.into()), Some(to.into()), None)
        .unwrap();
    let backtest = Backtest {
        bar_types: vec![],
        ticks: vec![TickSeries {
            data: NautilusDataType::TradeTick,
            instrument_id: InstrumentId::from(BTC),
        }],
        start: from,
        end: to,
        ..btc_backtest(&dir)
    };
    let mut config = bracket(BTC, risking("1"), Decimal::from(10));
    config.spec.limit = SignedDuration::from_mins(30);
    let (probe, record) = TargetProbe::measuring(
        Source::Trades(InstrumentId::from(BTC)),
        config,
        SignedDuration::from_hours(1),
        Some(realized_vol(Some(3))),
        &backtest,
    );

    backtest.run_dataset(probe).unwrap();

    let rows = record.take().rows;
    assert_eq!(
        decided(&rows),
        decisions_at(&["10:00:00", "11:00:00", "12:00:00"])
    );
    let r = 0.001;
    let step = |up: f64| squared(100_000.0, 100_000.0 + 20.0 * up);
    for (row, (hour_before, hour)) in rows.iter().zip([(1.0, 2.0), (2.0, 0.5), (0.5, 1.0)]) {
        let base = (3.0 / 6.0 * 6.0 * step(hour_before)).sqrt();
        let forward = (3.0 * step(hour)).sqrt();
        assert_columns(row, forward / r, base / r);
    }
}

/// A minute bar of BTC stamped at its close, ranging the `amplitude` of its open's hour, times 20,
/// either side of 100,000.
fn ranging_close_stamped_bar(open: Timestamp) -> Bar {
    let range = amplitude(open, 20.0);
    let close = UnixNanos::from(open + SignedDuration::from_mins(1));
    let price = |value: f64| Price::new(value, 1);
    Bar::new(
        BarType::from(BTC_MINUTE),
        price(100_000.0),
        price(100_000.0 + range),
        price(100_000.0 - range),
        price(100_000.0),
        Quantity::from("500.00"),
        close,
        close,
    )
}

/// On minute bars alone, a step is a bar: `K = 30` a horizon and `N = 60` a window, so `σ_base` is
/// `√(30 / 60 · Σ)` over the hour's bars and `σ_fwd` `√Σ` over the horizon's 30, each bar's
/// variance Parkinson's `ln(H / L)² / (4 ln 2)`. The 09:00 decision's hour is flat.
#[rstest]
fn rows_on_bars_alone_hold_the_parkinson_volatility_over_one_r_of_their_ranges() {
    let catalog = btc_catalog(ranging_close_stamped_bar);
    let backtest = Backtest {
        start: ic::at("08:00:00"),
        end: ic::at("13:00:00"),
        ..btc_backtest(&catalog)
    };
    let mut config = bracket(BTC, risking("1"), Decimal::from(10));
    config.spec.limit = SignedDuration::from_mins(30);
    let (probe, record) = TargetProbe::measuring(
        Source::Bars(BarType::from(BTC_MINUTE)),
        config,
        SignedDuration::from_hours(1),
        Some(realized_vol(None)),
        &backtest,
    );

    backtest.run_dataset(probe).unwrap();

    let rows = record.take().rows;
    assert_eq!(
        decided(&rows),
        decisions_at(&["10:00:00", "11:00:00", "12:00:00"])
    );
    let r = 0.001;
    let parkinson = |range: f64| {
        ((100_000.0 + 20.0 * range) / (100_000.0 - 20.0 * range))
            .ln()
            .powi(2)
            / (4.0 * std::f64::consts::LN_2)
    };

    for (row, (hour_before, hour)) in rows.iter().zip([(1.0, 2.0), (2.0, 0.5), (0.5, 1.0)]) {
        let base = (30.0 / 60.0 * 60.0 * parkinson(hour_before)).sqrt();
        let forward = (30.0 * parkinson(hour)).sqrt();
        assert_columns(row, forward / r, base / r);
    }
}
