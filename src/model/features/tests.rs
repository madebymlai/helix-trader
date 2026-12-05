use std::sync::Arc;

use nautilus_common::{
    actor::DataActor,
    cache::Cache,
    clock::{Clock, VirtualClock},
};
use nautilus_core::Params;
use nautilus_model::{
    data::{BookOrder, CustomDataTrait, DataType, HasTsInit, OrderBookDelta, stubs::stub_depth10},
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
fn a_pair_models_row_is_its_levels_features_then_the_sides_mean_payoffs_then_their_differences() {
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
