//! Tests option series in a dataset run, on XCEC and OPRA.
//!
//! The catalog defines gold's options on XCEC and SPXW's on OPRA, as fill-catalog stores
//! Databento's definitions, each once, known from its `ts_init`. The run is from 00:00 on Monday
//! 28 December 2026 to 00:00 on Thursday 31 December, the definitions refreshed at midnight UTC.
//!
//! On XCEC, the series reads OG and its Friday weekly OG1 on GC at their nearest expiry:
//! - OGF27's 3700 call and put, the monthly's, until it expires at 18:30 on the 28th.
//! - Then OG1F27's 3700 call, the weekly's, expiring between the two monthlies, at 18:30 on the
//!   30th. Its 3800 call, listed at 15:00 on the 28th, joins at the refresh at midnight.
//! - Then OGG27's 3700 call, the next monthly's.
//!
//! On OPRA, the series reads SPXW, SPX's weekly root, on SPXW, the underlying Nautilus' Databento
//! decoder gives its options, at its nearest expiry: its 6000 call expiring at 21:00 on the 29th,
//! then its January 6000 call.
//!
//! XCEC's trades carry the side the source records, OPRA's none. The catalog also stores trades
//! of each contract while it is out of the set, which the run must not hand any feature: OG1F27's
//! 3700 call at 09:00 on the 28th, its 3800 call at 22:00, OGG27's at 10:00 on the 30th, and
//! SPXW's January call at 15:00 on the 29th.
//!
//! The strategy trades IC's gold, quoted every minute, so each decision, every 6 hours, is fresh.
//! The feature (`OptionFlow`) logs each trade it reads and each set it is told of, with each
//! joining contract's strike read from the cache, and its value is the signed volume of its
//! trades: by the source's side, else by the tick rule.

use std::{cell::RefCell, rc::Rc};

use helix_trader::{
    model::{
        config::ModelConfig,
        decide::DecisionRule,
        features::{Feature, FeatureSet, OptionSetHandler, TickRule},
        handle::{Mode, SettledRows},
    },
    option_series::{OptionProduct, OptionSeries, SetChange},
    strategy::{Declared, IndicatorArgs, Series, requirements::DataRequirements},
};
use jiff::{SignedDuration, Timestamp};
use nautilus_common::{cache::Cache, clock::Clock};
use nautilus_core::UnixNanos;
use nautilus_indicators::indicator::Indicator;
use nautilus_model::{
    data::{NautilusDataType, TradeTick},
    enums::{AggressorSide, AssetClass, OptionKind},
    identifiers::{InstrumentId, Symbol, TradeId},
    instruments::{Instrument, InstrumentAny, OptionContract, stubs::futures_contract_es},
    types::{Currency, Price, Quantity},
};
use nautilus_persistence::backend::parquet::catalog::ParquetDataCatalog;
use rstest::rstest;
use serde::{Deserialize, Serialize};
use ustr::Ustr;

use crate::common::{
    dataset::{self, probe_reading},
    features::tables,
    ic, ts,
};

const OGF27_C: &str = "OGF27 C3700.XCEC";
const OGF27_P: &str = "OGF27 P3700.XCEC";
const OG1F27_C: &str = "OG1F27 C3700.XCEC";
const OG1F27_LATE: &str = "OG1F27 C3800.XCEC";
const OGG27_C: &str = "OGG27 C3700.XCEC";
const SPXW: &str = "SPXW  261229C06000000.OPRA";
const SPXW_JAN: &str = "SPXW  270115C06000000.OPRA";
const GCG27: &str = "GCG27.XCEC";
const GCJ27: &str = "GCJ27.XCEC";

const OGF27: &str = "2026-12-28T18:30:00Z";
const OG1F27: &str = "2026-12-30T18:30:00Z";
const SPXW_EXPIRY: &str = "2026-12-29T21:00:00Z";
const LISTED: &str = "2026-12-01T10:00:00Z";
const LISTED_LATE: &str = "2026-12-28T15:00:00Z";

fn day(day: u8, time: &str) -> Timestamp {
    ts(&format!("2026-12-{day}T{time}Z"))
}

fn start() -> Timestamp {
    day(28, "00:00:00")
}

fn end() -> Timestamp {
    day(31, "00:00:00")
}

/// An option as Nautilus' Databento decoder gives it, known from `known`.
fn option(id: &str, underlying: &str, strike: &str, expiry: &str, known: &str) -> InstrumentAny {
    let id = InstrumentId::from(id);
    let opra = id.venue.as_str() == "OPRA";
    let (precision, increment) = if opra { (2, "0.01") } else { (1, "0.1") };
    InstrumentAny::OptionContract(
        OptionContract::builder()
            .instrument_id(id)
            .raw_symbol(id.symbol)
            .asset_class(if opra {
                AssetClass::Equity
            } else {
                AssetClass::Commodity
            })
            .underlying(underlying.into())
            .option_kind(OptionKind::Call)
            .strike_price(Price::from(strike))
            .strike_currency(Currency::USD())
            .quote_currency(Currency::USD())
            .settlement_currency(Currency::USD())
            .activation_ns(UnixNanos::default())
            .expiration_ns(UnixNanos::from(ts(expiry)))
            .price_precision(precision)
            .price_increment(Price::from(increment))
            .multiplier(Quantity::from(100))
            .lot_size(Quantity::from(1))
            .ts_event(UnixNanos::from(ts(known)))
            .ts_init(UnixNanos::from(ts(known)))
            .build()
            .unwrap(),
    )
}

/// A dated future of GC, as the option series reads the futures its members sit on.
fn future(id: &str, expiry: &str) -> InstrumentAny {
    let mut future = futures_contract_es(
        Some(UnixNanos::from(ts("2025-02-27T00:00:00Z"))),
        Some(UnixNanos::from(ts(expiry))),
    );
    future.id = InstrumentId::from(id);
    future.raw_symbol = Symbol::from(id.split('.').next().unwrap());
    future.underlying = Ustr::from("GC");
    InstrumentAny::FuturesContract(future)
}

fn definitions() -> Vec<InstrumentAny> {
    vec![
        future(GCG27, "2027-02-24T19:30:00Z"),
        future(GCJ27, "2027-04-28T17:30:00Z"),
        option(OGF27_C, "GCG27", "3700.0", OGF27, LISTED),
        option(OGF27_P, "GCG27", "3700.0", OGF27, LISTED),
        option(OG1F27_C, "GCG27", "3700.0", OG1F27, LISTED),
        option(OG1F27_LATE, "GCG27", "3800.0", OG1F27, LISTED_LATE),
        option(OGG27_C, "GCJ27", "3700.0", "2027-01-26T18:30:00Z", LISTED),
        option(SPXW, "SPXW", "6000.00", SPXW_EXPIRY, LISTED),
        option(SPXW_JAN, "SPXW", "6000.00", "2027-01-15T21:00:00Z", LISTED),
    ]
}

fn trade(id: &str, time: Timestamp, price: &str, size: u64, side: AggressorSide) -> TradeTick {
    TradeTick::new(
        InstrumentId::from(id),
        Price::from(price),
        Quantity::from(size),
        side,
        TradeId::from(time.as_nanosecond().to_string().as_str()),
        time.into(),
        time.into(),
    )
}

fn trades() -> Vec<TradeTick> {
    use AggressorSide::{Buy, NoAggressor, Sell};
    vec![
        trade(OGF27_C, day(28, "06:30:00"), "50.0", 2, Buy),
        trade(OG1F27_C, day(28, "09:00:00"), "20.0", 1, Buy),
        trade(OGF27_P, day(28, "12:30:00"), "30.0", 3, Sell),
        trade(SPXW, day(28, "15:00:00"), "12.00", 1, NoAggressor),
        trade(SPXW, day(28, "16:00:00"), "12.50", 2, NoAggressor),
        trade(OG1F27_C, ts(OGF27), "21.0", 1, Sell),
        trade(OG1F27_LATE, day(28, "22:00:00"), "10.0", 4, Buy),
        trade(OG1F27_LATE, day(29, "03:00:00"), "11.0", 5, Buy),
        trade(SPXW_JAN, day(29, "15:00:00"), "40.00", 1, NoAggressor),
        trade(SPXW, day(29, "16:00:00"), "12.20", 1, NoAggressor),
        trade(OGG27_C, day(30, "10:00:00"), "80.0", 1, Buy),
        trade(OG1F27_C, day(30, "12:00:00"), "22.0", 2, Sell),
        trade(SPXW_JAN, day(30, "15:00:00"), "41.00", 3, NoAggressor),
        trade(SPXW_JAN, day(30, "16:00:00"), "41.50", 1, NoAggressor),
        trade(OGG27_C, day(30, "20:00:00"), "81.0", 6, Buy),
    ]
}

fn catalog_of(definitions: Vec<InstrumentAny>) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let catalog = ParquetDataCatalog::new(dir.path(), None, None, None, None);
    let ids: Vec<InstrumentId> = definitions.iter().map(Instrument::id).collect();
    catalog.write_instruments(definitions).unwrap();
    let all = trades();
    for id in ids {
        let of: Vec<TradeTick> = all
            .iter()
            .filter(|trade| trade.instrument_id == id)
            .copied()
            .collect();

        if !of.is_empty() {
            catalog
                .write_to_parquet(&of, Some(start().into()), Some(end().into()), None)
                .unwrap();
        }
    }
    let mut quotes = vec![];
    let mut time = start() + SignedDuration::from_secs(30);
    while time < end() {
        quotes.push(ic::quote(time, "4000.00", "4000.20"));
        time += SignedDuration::from_mins(1);
    }
    ic::store(dir.path(), quotes, start(), end());
    dir
}

fn options(underlying: &str, products: &[&str], expiries: usize) -> OptionSeries {
    OptionSeries::new(
        NautilusDataType::TradeTick,
        InstrumentId::from(underlying),
        products
            .iter()
            .map(|code| OptionProduct::new(code).unwrap())
            .collect(),
        expiries.try_into().unwrap(),
    )
    .unwrap()
}

fn gold() -> OptionSeries {
    options("GC.XCEC", &["OG", "OG1"], 1)
}

fn spxw() -> OptionSeries {
    options("SPXW.OPRA", &["SPXW"], 1)
}

/// What the feature saw, in order.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Seen {
    /// The set of the series on `underlying` changed: the contracts joining, each with its strike
    /// in the cache, and those leaving.
    Set {
        underlying: String,
        joined: Vec<(String, String)>,
        left: Vec<String>,
    },
    /// A trade of a contract, with its source's side.
    Trade(String, AggressorSide),
}

thread_local! {
    static SEEN: RefCell<Vec<Seen>> = const { RefCell::new(Vec::new()) };
}

/// Reads option trades: logs each in `SEEN`, and sums their volume signed by the source's side,
/// else by the tick rule.
#[derive(Debug, Default)]
struct OptionFlow {
    signs: TickRule,
    flow: f64,
    read: bool,
}

impl Indicator for OptionFlow {
    fn name(&self) -> String {
        "OptionFlow".to_string()
    }

    fn has_inputs(&self) -> bool {
        self.read
    }

    fn initialized(&self) -> bool {
        self.read
    }

    fn handle_trade(&mut self, trade: &TradeTick) {
        SEEN.with_borrow_mut(|seen| {
            seen.push(Seen::Trade(
                trade.instrument_id.to_string(),
                trade.aggressor_side,
            ));
        });
        let ruled = self.signs.sign(trade);
        let side = match trade.aggressor_side {
            AggressorSide::NoAggressor => ruled,
            side => side,
        };
        let sign = match side {
            AggressorSide::Buy => 1.0,
            AggressorSide::Sell => -1.0,
            AggressorSide::NoAggressor => 0.0,
        };
        self.flow += sign * trade.size.as_f64();
        self.read = true;
    }

    fn reset(&mut self) {
        *self = Self::default();
    }
}

impl Feature for OptionFlow {
    fn value(&self) -> f64 {
        self.flow
    }

    fn option_set_handler(&mut self) -> Option<&mut dyn OptionSetHandler> {
        Some(self)
    }
}

impl OptionSetHandler for OptionFlow {
    fn on_set_change(
        &mut self,
        change: &SetChange,
        cache: &Rc<RefCell<Cache>>,
        _clock: &Rc<RefCell<dyn Clock>>,
    ) {
        let cache = cache.borrow();
        let joined = change
            .joined
            .iter()
            .map(|id| {
                let Some(InstrumentAny::OptionContract(contract)) = cache.instrument(id) else {
                    panic!("{id} is not an option in the cache");
                };
                (id.to_string(), contract.strike_price.to_string())
            })
            .collect();

        for id in &change.left {
            self.signs.forget(*id);
        }
        SEEN.with_borrow_mut(|seen| {
            seen.push(Seen::Set {
                underlying: change.series.underlying().to_string(),
                joined,
                left: change.left.iter().map(ToString::to_string).collect(),
            });
        });
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct OptionFlowArgs {}

impl IndicatorArgs for OptionFlowArgs {
    type Indicator = OptionFlow;

    fn build(self) -> anyhow::Result<OptionFlow> {
        Ok(OptionFlow::default())
    }
}

const FLOW: Declared<OptionFlowArgs> = Declared::new("flow");

fn flow_on(series: &[OptionSeries]) -> Rc<FeatureSet> {
    let series: Vec<Series> = series.iter().cloned().map(Series::Options).collect();
    FeatureSet::builder()
        .feature(&series, FLOW, &tables("flow = {}"))
        .build()
        .unwrap()
}

fn config() -> ModelConfig {
    ModelConfig {
        decision: DecisionRule::Every(SignedDuration::from_hours(6)),
        ..dataset::config()
    }
}

/// A dataset row: its decision time and its features.
type Row = (Timestamp, Vec<f64>);

/// Runs a dataset run of the feature on `series` over the catalog of `definitions`, returning its
/// rows and what it saw.
fn run(
    series: &[OptionSeries],
    definitions: Vec<InstrumentAny>,
) -> anyhow::Result<(Vec<Row>, Vec<Seen>)> {
    SEEN.with_borrow_mut(Vec::clear);
    let catalog = catalog_of(definitions);
    let mut requirements = dataset::requirements();
    requirements.options = series.to_vec();
    let requirements: DataRequirements = requirements;
    let (probe, record) = probe_reading(
        flow_on(series),
        &config(),
        &requirements,
        &Mode::Dataset {
            rows: SettledRows::default(),
            deciding_from: Timestamp::UNIX_EPOCH,
        },
    );
    let backtest = helix_trader::backtest::Backtest {
        options: requirements.options,
        ..dataset::backtest(catalog.path(), start(), end())
    };
    backtest.run_dataset(probe)?;
    let rows = record
        .take()
        .rows
        .into_iter()
        .map(|row| (Timestamp::from(row.ts_event), row.features))
        .collect();
    Ok((rows, SEEN.take()))
}

fn set(underlying: &str, joined: &[(&str, &str)], left: &[&str]) -> Seen {
    Seen::Set {
        underlying: underlying.to_string(),
        joined: joined
            .iter()
            .map(|&(id, strike)| (id.to_string(), strike.to_string()))
            .collect(),
        left: left.iter().map(ToString::to_string).collect(),
    }
}

fn traded(id: &str, side: AggressorSide) -> Seen {
    Seen::Trade(id.to_string(), side)
}

/// The sets start at the run's start, then change at OGF27's expiry, at the refresh adding
/// OG1F27's 3800 call, at SPXW's expiry and at OG1F27's. Each trade of a contract in its set comes
/// once, between them in time order across both venues, with its source's side. OG1F27's 3700
/// call's trade stamped at OGF27's expiry comes after the change at that instant.
#[rstest]
fn a_feature_reads_each_trade_of_the_sets_once_told_of_each_change() {
    let (_, seen) = run(&[gold(), spxw()], definitions()).unwrap();

    assert_eq!(seen, seen_of_gold_and_spxw());
}

/// A contract stored with a later definition beside its first, as a fill of a later window then
/// of an earlier one stores it, counts from its first: OG1F27's 3800 call still joins at the
/// midnight after its listing, with its trade at 03:00 on the 29th.
#[rstest]
fn a_contract_defined_again_later_counts_from_its_first_definition() {
    let defined_again = option(
        OG1F27_LATE,
        "GCG27",
        "3800.0",
        OG1F27,
        "2026-12-29T06:30:00Z",
    );

    let (_, seen) = run(
        &[gold(), spxw()],
        [definitions(), vec![defined_again]].concat(),
    )
    .unwrap();

    assert_eq!(seen, seen_of_gold_and_spxw());
}

/// What the feature on gold's and SPXW's series sees of the catalog of `definitions`.
fn seen_of_gold_and_spxw() -> Vec<Seen> {
    use AggressorSide::{Buy, NoAggressor, Sell};

    vec![
        set("GC.XCEC", &[(OGF27_C, "3700.0"), (OGF27_P, "3700.0")], &[]),
        set("SPXW.OPRA", &[(SPXW, "6000.00")], &[]),
        traded(OGF27_C, Buy),
        traded(OGF27_P, Sell),
        traded(SPXW, NoAggressor),
        traded(SPXW, NoAggressor),
        set("GC.XCEC", &[(OG1F27_C, "3700.0")], &[OGF27_C, OGF27_P]),
        traded(OG1F27_C, Sell),
        set("GC.XCEC", &[(OG1F27_LATE, "3800.0")], &[]),
        traded(OG1F27_LATE, Buy),
        traded(SPXW, NoAggressor),
        set("SPXW.OPRA", &[(SPXW_JAN, "6000.00")], &[SPXW]),
        traded(OG1F27_C, Sell),
        traded(SPXW_JAN, NoAggressor),
        traded(SPXW_JAN, NoAggressor),
        set("GC.XCEC", &[(OGG27_C, "3700.0")], &[OG1F27_C, OG1F27_LATE]),
        traded(OGG27_C, Buy),
    ]
}

/// The flow is XCEC's volume by its sides and OPRA's by the tick rule: SPXW's second trade is up,
/// its third down, and its January call's first, after December's left, has none, its second up. The first decision
/// with a trade read is at 12:00 on the 28th, 10 ms after the grid time.
#[rstest]
fn the_dataset_rows_carry_the_feature_of_the_sets() {
    let (rows, _) = run(&[gold(), spxw()], definitions()).unwrap();

    let decided = |day_of: u8, time: &str| day(day_of, time) + SignedDuration::from_millis(10);
    assert_eq!(
        rows,
        [
            (decided(28, "12:00:00"), vec![2.0]),
            (decided(28, "18:00:00"), vec![1.0]),
            (decided(29, "00:00:00"), vec![0.0]),
            (decided(29, "06:00:00"), vec![5.0]),
            (decided(29, "12:00:00"), vec![5.0]),
            (decided(29, "18:00:00"), vec![4.0]),
            (decided(30, "00:00:00"), vec![4.0]),
            (decided(30, "06:00:00"), vec![4.0]),
            (decided(30, "12:00:00"), vec![2.0]),
            (decided(30, "18:00:00"), vec![3.0]),
        ]
    );
}

/// OG alone at its nearest expiry holds OGF27's call and put, then OGG27's call from OGF27's
/// expiry, while the series of OG and OG1 holds OG1F27's until its expiry. OGG27's trade at 10:00
/// on the 30th is the OG series' alone, and its trade at 20:00 both series', read once.
#[rstest]
fn a_trade_of_a_contract_in_two_sets_a_feature_reads_comes_once() {
    let (_, seen) = run(&[gold(), options("GC.XCEC", &["OG"], 1)], definitions()).unwrap();

    let trades: Vec<String> = seen
        .into_iter()
        .filter_map(|seen| match seen {
            Seen::Trade(id, _) => Some(id),
            Seen::Set { .. } => None,
        })
        .collect();
    assert_eq!(
        trades,
        [
            OGF27_C,
            OGF27_P,
            OG1F27_C,
            OG1F27_LATE,
            OGG27_C,
            OG1F27_C,
            OGG27_C
        ]
    );
}

/// The catalog defines no OGX, and its SO options are on silver's future, SIH27.
#[rstest]
#[case::a_product_no_definition_names(options("GC.XCEC", &["OG", "OGX"], 1), &["OGX", "XCEC"])]
#[case::a_product_on_another_underlying(
    options("GC.XCEC", &["OG", "SO"], 1),
    &["SO", "SIH27.XCEC", "GC.XCEC"]
)]
fn a_run_of_a_series_naming_a_product_the_catalog_defines_no_option_of_on_its_underlying_is_refused(
    #[case] series: OptionSeries,
    #[case] named: &[&str],
) {
    let defined = [
        definitions(),
        vec![option("SOF27 C3000.XCEC", "SIH27", "30.0", OGF27, LISTED)],
    ]
    .concat();

    let err = run(std::slice::from_ref(&series), defined)
        .unwrap_err()
        .to_string();

    assert!(err.contains(&series.to_string()), "{err}");
    for part in named {
        assert!(err.contains(part), "{part}: {err}");
    }
    assert_eq!(SEEN.take(), []);
}
