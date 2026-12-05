//! The model harness. It holds what a strategy trading on a learned model shares with every other
//! such strategy, in backtest, live and the training table alike.
//!
//! The modules:
//! - `features`: Nautilus indicators fed by Nautilus.
//! - `decide`: when the strategy decides, and the feature row it publishes at each decision.
//! - `targets`: the outcome of each decision, read from real orders on the simulated venue of a
//!   dataset run.
//! - `dataset`: the settled rows of a strategy, stored by day in the catalog. Its coverage is the
//!   cache of the days built.
//! - `learner`: the model port.
//! - `spans`: how much the trade horizons of rows overlap, giving each row's uniqueness for
//!   weighted fits and the Gram overlap kernel for calibration.
//! - `calibration`: maps a pair's predictions of R to each side's expected R, and a meta's
//!   predictions to its expected R.
//! - `payoff`: the side a decision trades, picked by its expected R.
//! - `config`: the model section of a strategy's config.
//! - `blueprint`: what the config alone determines about the model, validated.
//! - `train`: fits a model for each side on a window of the dataset. Calibrates the models
//!   together on their out-of-fold predictions of the window, and publishes them with the meta's
//!   model as one model set in the `store`. It judges none of their figures.
//! - `earnings` and `score`: what a decision took and earned on rows, and how its expected R met
//!   the R realized.
//! - `deciding`: the side picked among the models valid at a time, and the meta's margin.
//! - `handle`: what the strategy decides through. It is the latest model set valid at each
//!   decision, or the decision's target in a dataset run.
//! - `schedule`: when a model is retrained, on a fixed UTC grid, or never.
//! - `launcher`: starts a live strategy's retrains, one at a time, in a child process.
//! - `walk`: a backtest on the models `train` stored. It is refused before its run if there is no
//!   model to trade on at its start, and it scores its models out of sample after.
//! - `meta`: meta-labeling.
//!
//! `ModelStrategy` is what a strategy trading on a model gives the harness. The binary's backtest,
//! live, train and dataset runs are generic over it. The strategy's part of the config builds its
//! features (`ModelPart`). From those, the harness answers what the strategy reads (`reads`), and
//! the load checks `[data]` against that. The blueprint (`ModelStrategy::blueprint`) is built once
//! for each strategy and handed to the strategy (`ModelStrategy::with_blueprint`), which builds
//! its model handle from it.

pub mod blueprint;
pub mod calibration;
pub mod config;
pub mod dataset;
pub mod decide;
pub mod deciding;
pub mod earnings;
pub mod features;
pub mod handle;
pub mod launcher;
pub mod learner;
pub mod meta;
pub mod payoff;
pub mod report;
pub mod schedule;
pub mod score;
pub mod spans;
pub mod store;
pub mod targets;
pub mod train;
pub mod walk;

use std::{fmt::Debug, path::Path, rc::Rc};

use nautilus_common::{
    actor::DataActorNative,
    component::Component,
    config::{ConfigError, ConfigResult},
};
use nautilus_trading::strategy::{Strategy, StrategyNative};

use self::{
    blueprint::ModelBlueprint, dataset::Dataset, features::FeatureSet, handle::Mode,
    train::Training, walk::WalkForward,
};
use crate::strategy::{Part, Series, StandardConfig, requirements::catalog_keys, warmup::Warmup};

/// The part of a strategy trading on a model (`Part::TAKES_MODEL`) that builds the features its
/// model decides on.
///
/// The load and every run build the features here, so the features checked against `[data]` are
/// the features that run.
pub trait ModelPart: Part {
    /// Builds the features its model decides on from `config`.
    ///
    /// It builds one feature for each indicator it declares (`Part::INDICATORS`), from that
    /// indicator's table in `config.indicators`. The load calls
    /// it once those tables build.
    ///
    /// # Errors
    ///
    /// Returns an error if the strategy cannot build them from `config`, reporting its own errors
    /// each under its field.
    fn features(config: &StandardConfig<Self>) -> ConfigResult<Rc<FeatureSet>>;
}

/// Returns what a strategy trading on a model reads (`Part::reads`).
///
/// That is the series its features read, each whole, as the cache keys its points. After them come
/// the `[data]` series that the target's ATR reads (`catalog_keys`). The ATR is built from what the
/// strategy reads of the traded instrument (`TargetConfig::atr_bars`), so a `[data]` series serves
/// it if one does, and none need be listed.
///
/// # Errors
///
/// Returns an error if the part does not trade on a model (`Part::TAKES_MODEL` is false), fails to
/// build the features (`Part::features`), or returns none.
pub fn reads<P: Part>(config: &StandardConfig<P>) -> ConfigResult<Vec<Series>> {
    if !P::TAKES_MODEL {
        return Err(ConfigError::invalid_value(
            "model",
            "the strategy does not trade on a model (`Part::TAKES_MODEL` is false)",
        ));
    }
    let features = P::features(config)?.ok_or_else(|| {
        ConfigError::invalid_value(
            "model",
            "a strategy trading on a model (`Part::TAKES_MODEL`) must build its features in `Part::features`",
        )
    })?;
    let mut read: Vec<Series> = features
        .bar_types()
        .into_iter()
        .map(Series::Bars)
        .chain(features.ticks().into_iter().map(Series::Ticks))
        .chain(features.custom().into_iter().map(Series::Custom))
        .chain(features.options().into_iter().map(Series::Options))
        .collect();
    let model = config.model();

    // An ATR without bars is the target's violation (`ModelConfig::validate`)
    if let Ok(Some(atr)) = model
        .target
        .atr_bars(model.decision, &config.data_requirements())
    {
        let built_of = catalog_keys(&[atr.bar_type]);
        let atr_reads = |series: &Series| match series {
            Series::Bars(bar_type) => *bar_type == atr.bar_type,
            Series::Ticks(ticks) => built_of.contains(&ticks.catalog_key()),
            Series::Custom(_) | Series::Options(_) => false,
        };
        let by_atr: Vec<Series> = config
            .data
            .series
            .iter()
            .filter(|series| atr_reads(series) && !read.contains(series))
            .cloned()
            .collect();
        read.extend(by_atr);
    }
    Ok(read)
}

/// A strategy trading on a model, as the binary runs it.
///
/// Its model handle, dataset, training and walk forward are built from its model's blueprint
/// (`blueprint`).
pub trait ModelStrategy:
    Strategy + StrategyNative + DataActorNative + Component + Debug + Sized + 'static
{
    /// The part of the config that trades on a model.
    type Params: ModelPart;

    /// Returns the strategy for `config`, deciding on the model that `blueprint` describes.
    ///
    /// The strategy's model handle is built in `mode` (`ModelHandle::new`).
    ///
    /// # Errors
    ///
    /// Returns an error if the handle cannot be built in `mode`, or if Nautilus refuses the base.
    fn with_blueprint(
        config: StandardConfig<Self::Params>,
        blueprint: ModelBlueprint,
        mode: Mode,
    ) -> anyhow::Result<Self>;

    /// Returns the warmup of the model handle. A live node sizes its cache from it.
    fn warmup(&self) -> Rc<Warmup>;

    /// Returns the strategy for `config`, deciding on a blueprint built from it.
    ///
    /// Each call builds its own blueprint, and so its own features. The strategy's handle feeds
    /// those features.
    ///
    /// # Errors
    ///
    /// Returns an error if `blueprint` or `with_blueprint` fails.
    fn new(config: StandardConfig<Self::Params>, mode: Mode) -> anyhow::Result<Self> {
        let blueprint = Self::blueprint(&config)?;
        Self::with_blueprint(config, blueprint, mode)
    }

    /// Returns the blueprint for the model of the strategy `config`.
    ///
    /// It is built from the strategy's features, model config and data requirements.
    ///
    /// # Errors
    ///
    /// Returns an error if `ModelPart::features` or `ModelBlueprint::new` fails.
    fn blueprint(config: &StandardConfig<Self::Params>) -> anyhow::Result<ModelBlueprint> {
        let features = <Self::Params as ModelPart>::features(config)?;
        ModelBlueprint::new(
            config.strategy_id(),
            features,
            config.model(),
            config.data_requirements(),
        )
    }

    /// Returns the dataset that the strategy `config` describes, in the catalog at `catalog`.
    ///
    /// Its replay runs the strategy in `Mode::Dataset`.
    ///
    /// # Errors
    ///
    /// Returns an error if `blueprint` or `ModelBlueprint::dataset` fails.
    fn dataset(config: &StandardConfig<Self::Params>, catalog: &Path) -> anyhow::Result<Dataset> {
        Self::blueprint(config)?.dataset(catalog)
    }

    /// Returns the training for the model of the strategy `config`.
    ///
    /// It trains on the dataset at `catalog` and stores the models under `models`.
    ///
    /// # Errors
    ///
    /// Returns an error if `blueprint` or `ModelBlueprint::training` fails.
    fn training(
        config: &StandardConfig<Self::Params>,
        catalog: &Path,
        models: &Path,
    ) -> anyhow::Result<Training> {
        Self::blueprint(config)?.training(catalog, models)
    }

    /// Returns the backtests for the model of the strategy `config`.
    ///
    /// They run on the dataset at `catalog` and the models under `models`.
    ///
    /// # Errors
    ///
    /// Returns an error if `blueprint` or `ModelBlueprint::walk_forward` fails.
    fn walk_forward(
        config: &StandardConfig<Self::Params>,
        catalog: &Path,
        models: &Path,
    ) -> anyhow::Result<WalkForward> {
        Self::blueprint(config)?.walk_forward(catalog, models)
    }
}

#[cfg(test)]
mod tests {
    use std::slice;

    use jiff::SignedDuration;
    use nautilus_common::config::ConfigError;
    use nautilus_indicators::indicator::Indicator;
    use nautilus_model::{
        data::{CustomData, NautilusDataType},
        identifiers::StrategyId,
    };
    use nautilus_trading::strategy::StrategyConfig;
    use rstest::rstest;
    use serde::{Deserialize, Serialize};

    use super::*;
    use crate::{
        model::features::{Feature, LastValueArgs, ReadCustom},
        strategy::{Declaration, Declared, EmaArgs, IndicatorArgs},
    };

    struct Span(SignedDuration);

    impl Indicator for Span {
        fn name(&self) -> String {
            "Span".to_string()
        }

        fn has_inputs(&self) -> bool {
            false
        }

        fn initialized(&self) -> bool {
            true
        }

        fn reset(&mut self) {}
    }

    impl Feature for Span {
        fn value(&self) -> f64 {
            self.0.as_secs_f64()
        }
    }

    #[derive(Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct SpanArgs {
        span: SignedDuration,
    }

    impl IndicatorArgs for SpanArgs {
        type Indicator = Span;

        fn build(self) -> anyhow::Result<Span> {
            anyhow::ensure!(self.span.is_positive(), "span must be positive");
            Ok(Span(self.span))
        }
    }

    const SPAN: Declared<SpanArgs> = Declared::new("span");

    /// Reads 0 of any point.
    struct Zero;

    impl ReadCustom for Zero {
        fn read(_data: &CustomData) -> anyhow::Result<f64> {
            Ok(0.0)
        }
    }

    /// The last point of each custom series among the probe's features.
    const LAST: Declared<LastValueArgs<Zero>> = Declared::new("last");
    /// An EMA that the probe's own logic would build, `[indicators.filter]`. It is not a feature.
    const FILTER: Declared<EmaArgs> = Declared::new("filter");

    #[derive(Debug, Clone, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct ProbeParams {
        features: Vec<Series>,
    }

    impl Part for ProbeParams {
        const INSTRUMENTS: usize = 1;
        const INDICATORS: &'static [&'static dyn Declaration] = &[&SPAN, &LAST, &FILTER];
        const TAKES_MODEL: bool = true;

        fn default_base() -> StrategyConfig {
            StrategyConfig {
                strategy_id: Some(StrategyId::from("PROBE-001")),
                ..Default::default()
            }
        }

        fn features(config: &StandardConfig<Self>) -> ConfigResult<Option<Rc<FeatureSet>>> {
            let tables = &config.indicators;
            let builder =
                config
                    .own
                    .features
                    .iter()
                    .try_fold(FeatureSet::builder(), |builder, series| match series {
                        Series::Bars(_) => {
                            Ok(builder.feature(slice::from_ref(series), SPAN, tables))
                        }
                        Series::Ticks(ticks) => match &ticks.data {
                            NautilusDataType::QuoteTick | NautilusDataType::TradeTick => {
                                Ok(builder.feature(slice::from_ref(series), SPAN, tables))
                            }
                            data => Err(ConfigError::invalid_value(
                                "features",
                                format!("the probe reads no {data}"),
                            )),
                        },
                        Series::Custom(_) => {
                            Ok(builder.feature(slice::from_ref(series), LAST, tables))
                        }
                        Series::Options(options) => Err(ConfigError::invalid_value(
                            "features",
                            format!("the probe reads no {options}"),
                        )),
                    })?;
            builder
                .build()
                .map(Some)
                .map_err(|e| ConfigError::invalid_value("features", format!("{e:#}")))
        }

        fn reads(config: &StandardConfig<Self>) -> ConfigResult<Vec<Series>> {
            reads(config)
        }
    }

    const GOLD_BARS: &str = r#"{ data = "bars", instrument_id = "XAUUSD.ICMARKETS", bar_spec = { step = 1, aggregation = "MINUTE", price_type = "MID" } }"#;
    const GC_TRADES: &str = r#"{ data = "trades", instrument_id = "GC.XCEC" }"#;
    /// The GC root's MID bars, which Nautilus never builds. It builds a root's bars from the
    /// trades of its contracts.
    const GC_ROOT_BARS: &str = r#"{ data = "bars", instrument_id = "GC.XCEC", bar_spec = { step = 1, aggregation = "HOUR", price_type = "MID" } }"#;
    const GOLD_HOURS: &str = r#"{ data = "bars", instrument_id = "XAUUSD.ICMARKETS", bar_spec = { step = 1, aggregation = "HOUR", price_type = "MID" } }"#;
    const GOLD_QUOTES: &str = r#"{ data = "quotes", instrument_id = "XAUUSD.ICMARKETS" }"#;

    const TABLES: &str = r#"
        [indicators.span]
        span = "15m"

        [indicators.last]

        [indicators.filter]
        period = 5
    "#;

    fn load(
        features: &[&str],
        series: &[&str],
        target: &str,
    ) -> anyhow::Result<StandardConfig<ProbeParams>> {
        load_of(features, series, target, TABLES)
    }

    /// Registers the custom data types as the process does at start, then calls `load`.
    fn load_of(
        features: &[&str],
        series: &[&str],
        target: &str,
        tables: &str,
    ) -> anyhow::Result<StandardConfig<ProbeParams>> {
        crate::venues::register_custom_data();
        StandardConfig::load(&toml_of(features, series, target, tables))
    }

    fn toml_of(features: &[&str], series: &[&str], target: &str, tables: &str) -> String {
        format!(
            r#"
            features = [{}]

            [data]
            series = [{}]
            warmup = "14h"

            {tables}

            [trade]
            instruments = [{{ instrument_id = "XAUUSD.ICMARKETS" }}]
            risk = "0.5%"

            [model]
            dataset = {{ commission = {{ rate = "0.00003" }}, balance = "10000000 USD" }}
            decision = {{ every = "1h" }}
            target = {target}
            retrain = "24h"

            [model.primary]
            window = "48h"
            label = {{ net_r = {{ margin = {{ long = "0.5R", short = "0.5R" }} }} }}
            min_horizons = 30
            learner = {{ kind = "baseline" }}
            "#,
            features.join(", "),
            series.join(", "),
        )
    }

    const TIME_ONLY: &str = r#"{ limit = "30m", atr = { period = 14 } }"#;
    const BRACKET: &str =
        r#"{ bracket = { take_profit = { atr = 2 }, stop = { atr = 1 } }, limit = "45m" }"#;
    /// A bracket in basis points, which has no ATR.
    const IN_BPS: &str =
        r#"{ bracket = { take_profit = { bps = 20 }, stop = { bps = 10 } }, limit = "45m" }"#;

    fn refusals(features: &[&str], series: &[&str], target: &str) -> Vec<(String, String)> {
        refusals_of(&load(features, series, target).unwrap_err())
    }

    fn refusals_of(err: &anyhow::Error) -> Vec<(String, String)> {
        let errors = match err.downcast_ref::<ConfigError>() {
            Some(ConfigError::Multiple { errors }) => errors.clone(),
            Some(err) => vec![err.clone()],
            None => panic!("not a config error: {err}"),
        };
        errors
            .into_iter()
            .map(|e| match &e {
                ConfigError::InvalidValue { field, .. } | ConfigError::Duplicate { field, .. } => {
                    (field.clone(), e.to_string())
                }
                e => panic!("unexpected config error {e:?}"),
            })
            .collect()
    }

    #[rstest]
    #[case::of_bars_and_trades(&[GOLD_BARS, GC_TRADES], &[GC_TRADES, GOLD_BARS])]
    #[case::of_a_custom_series(&[GOLD_BARS, US10Y], &[GOLD_BARS, US10Y])]
    fn features_reading_every_series_of_data_and_no_other_load(
        #[case] features: &[&str],
        #[case] series: &[&str],
    ) {
        load(features, series, TIME_ONLY).unwrap();
    }

    /// Nautilus builds a root's bars from the trades of its contracts, so the GC root's MID bars
    /// never come.
    #[rstest]
    #[case::listed_and_read_by_no_feature(
        &[GOLD_BARS],
        &[GOLD_BARS, GC_TRADES],
        TIME_ONLY,
        "data.series[1]",
        "TradeTick of GC.XCEC",
        None
    )]
    #[case::listed_and_read_by_neither_a_feature_nor_the_target_atr(
        &[GOLD_BARS],
        &[GOLD_BARS, GC_TRADES],
        BRACKET,
        "data.series[1]",
        "TradeTick of GC.XCEC",
        None
    )]
    #[case::read_and_not_listed(
        &[GOLD_BARS, GC_TRADES],
        &[GOLD_BARS],
        TIME_ONLY,
        "data.series",
        "TradeTick of GC.XCEC",
        None
    )]
    #[case::bars_on_a_root_not_built_from_its_trades(
        &[GC_ROOT_BARS],
        &[GC_ROOT_BARS],
        TIME_ONLY,
        "data.series[0]",
        "GC.XCEC-1-HOUR-MID-INTERNAL",
        None
    )]
    #[case::a_custom_series_read_and_not_listed(
        &[GOLD_BARS, US10Y, US2Y],
        &[GOLD_BARS, US10Y],
        TIME_ONLY,
        "data.series",
        "TREASURY-2Y",
        Some("TREASURY-10Y")
    )]
    #[case::a_custom_series_listed_and_read_by_no_feature(
        &[GOLD_BARS, US10Y],
        &[GOLD_BARS, US2Y, US10Y],
        TIME_ONLY,
        "data.series[1]",
        "TREASURY-2Y",
        None
    )]
    fn a_series_of_data_no_feature_reads_is_refused_under_its_field_naming_it(
        #[case] features: &[&str],
        #[case] series: &[&str],
        #[case] target: &str,
        #[case] field: &str,
        #[case] named: &str,
        #[case] unnamed: Option<&str>,
    ) {
        let refusals = refusals(features, series, target);

        let [(refused, message)] = &refusals[..] else {
            panic!("not one refusal: {refusals:?}");
        };
        assert_eq!(refused, field);
        assert!(message.contains(named), "{message}");
        if let Some(unnamed) = unnamed {
            assert!(!message.contains(unnamed), "{message}");
        }
    }

    #[rstest]
    fn both_mismatches_are_refused_at_once() {
        let silver_bars = GOLD_BARS
            .replace("XAUUSD", "XAGUSD")
            .replace("MINUTE", "HOUR");

        let mut refusals = refusals(
            &[GOLD_BARS, &silver_bars],
            &[GOLD_BARS, GC_TRADES],
            TIME_ONLY,
        );
        refusals.sort();

        let [(missing, of_missing), (unread, of_unread)] = &refusals[..] else {
            panic!("not two refusals: {refusals:?}");
        };
        assert_eq!(
            (missing.as_str(), unread.as_str()),
            ("data.series", "data.series[1]")
        );
        assert!(
            of_missing.contains("XAGUSD.ICMARKETS-1-HOUR-MID-INTERNAL"),
            "{of_missing}"
        );
        assert!(of_unread.contains("TradeTick of GC.XCEC"), "{of_unread}");
    }

    #[rstest]
    #[case::ticks(GOLD_QUOTES, "QuoteTick of XAUUSD.ICMARKETS")]
    #[case::bars(GOLD_HOURS, "XAUUSD.ICMARKETS-1-HOUR-MID-INTERNAL")]
    fn ticks_the_target_atr_reads_alone_are_read(#[case] read: &str, #[case] named: &str) {
        load(&[GC_TRADES], &[GC_TRADES, read], BRACKET).unwrap();
        load(&[GC_TRADES], &[GC_TRADES, read], TIME_ONLY).unwrap();
        let refusals = refusals(&[GC_TRADES], &[GC_TRADES, read], IN_BPS);
        let [(field, message)] = &refusals[..] else {
            panic!("not one refusal: {refusals:?}");
        };
        assert_eq!(field, "data.series[1]");
        assert!(message.contains(named), "{message}");
    }

    #[rstest]
    #[case::unread(&[GOLD_BARS, GC_TRADES])]
    #[case::listed_twice(&[GOLD_BARS, GOLD_BARS])]
    fn the_series_refusals_are_reported_with_the_other_violations(#[case] series: &[&str]) {
        let mut fields: Vec<String> = refusals(
            &[GOLD_BARS],
            series,
            r#"{ limit = "0s", atr = { period = 14 } }"#,
        )
        .into_iter()
        .map(|(field, _)| field)
        .collect();
        fields.sort();

        assert_eq!(fields, ["data.series[1]", "model.target.limit"]);
    }

    #[rstest]
    fn a_tick_series_listed_twice_is_refused_under_its_second_listing() {
        let err = load(
            &[GOLD_BARS, GC_TRADES],
            &[GC_TRADES, GOLD_BARS, GC_TRADES],
            TIME_ONLY,
        )
        .unwrap_err();

        let Some(ConfigError::Duplicate {
            field,
            value: Some(value),
        }) = err.downcast_ref::<ConfigError>()
        else {
            panic!("not one duplicate naming the series: {err}");
        };
        assert_eq!(field, "data.series[2]");
        assert!(value.contains("TradeTick of GC.XCEC"), "{value}");
    }

    #[rstest]
    fn the_parts_error_building_the_features_is_reported_under_its_field() {
        let refusals = refusals(&[], &[GOLD_BARS], TIME_ONLY);
        let fields: Vec<&str> = refusals.iter().map(|(field, _)| field.as_str()).collect();
        assert_eq!(fields, ["features"]);
    }

    const US10Y: &str = r#"{ data = "Custom:LseRow", identifier = "TREASURY-10Y", metadata = { source = "bond_yields", symbol = "US10Y" } }"#;
    const US2Y: &str = r#"{ data = "Custom:LseRow", identifier = "TREASURY-2Y", metadata = { source = "bond_yields", symbol = "US2Y" } }"#;

    /// The cache keys a point by its whole data type.
    #[rstest]
    fn a_custom_series_listed_under_its_identifier_with_other_metadata_is_refused_both_ways() {
        let under_10y = US2Y.replace("TREASURY-2Y", "TREASURY-10Y");

        let fields: Vec<String> =
            refusals(&[GOLD_BARS, US10Y], &[GOLD_BARS, &under_10y], TIME_ONLY)
                .into_iter()
                .map(|(field, _)| field)
                .collect();

        assert_eq!(fields, ["data.series[1]", "data.series"]);
    }

    fn features_of(tables: &str) -> Rc<FeatureSet> {
        ProbeParams::features(&load_of(&[GOLD_BARS], &[GOLD_BARS], TIME_ONLY, tables).unwrap())
            .unwrap()
            .unwrap()
    }

    #[rstest]
    fn a_feature_is_built_of_its_table() {
        assert_eq!(features_of(TABLES).values(), Some(vec![900.0]));
    }

    #[rstest]
    fn a_features_changed_argument_changes_the_fingerprint() {
        let changed = TABLES.replace(r#""15m""#, r#""30m""#);

        assert_ne!(
            features_of(&changed).fingerprint(),
            features_of(TABLES).fingerprint()
        );
    }

    #[rstest]
    #[case::an_argument_written_otherwise(r#""15m""#, r#""900s""#)]
    #[case::an_indicator_of_the_parts_own_logic("period = 5", "period = 6")]
    fn a_features_argument_written_otherwise_keeps_the_fingerprint(
        #[case] written: &str,
        #[case] otherwise: &str,
    ) {
        let otherwise = TABLES.replace(written, otherwise);

        assert_eq!(
            features_of(&otherwise).fingerprint(),
            features_of(TABLES).fingerprint()
        );
    }

    #[rstest]
    fn the_tables_refusals_are_reported_with_the_other_violations() {
        let tables = TABLES
            .replace(r#""15m""#, r#""0s""#)
            .replace("[indicators.filter]\n        period = 5\n", "");

        let err = load_of(
            &[GOLD_BARS],
            &[GOLD_BARS],
            r#"{ limit = "0s", atr = { period = 14 } }"#,
            &tables,
        )
        .unwrap_err();

        let Some(ConfigError::Multiple { errors }) = err.downcast_ref::<ConfigError>() else {
            panic!("not several config errors: {err}");
        };
        let mut fields: Vec<String> = errors
            .iter()
            .map(|e| match e {
                ConfigError::MissingField { field } | ConfigError::InvalidValue { field, .. } => {
                    field.clone()
                }
                e => panic!("unexpected config error {e:?}"),
            })
            .collect();
        fields.sort();
        assert_eq!(
            fields,
            ["indicators.filter", "indicators.span", "model.target.limit"]
        );
    }

    #[rstest]
    fn reads_refuses_a_part_that_trades_on_no_model() {
        #[derive(Debug, Clone, Deserialize)]
        #[serde(deny_unknown_fields)]
        struct PlainParams {}

        impl Part for PlainParams {
            const INSTRUMENTS: usize = 1;

            fn default_base() -> StrategyConfig {
                StrategyConfig {
                    strategy_id: Some(StrategyId::from("PLAIN-001")),
                    ..Default::default()
                }
            }

            fn reads(config: &StandardConfig<Self>) -> ConfigResult<Vec<Series>> {
                Ok(config.data.series.clone())
            }
        }

        let toml = format!(
            r#"
            [data]
            series = [{GOLD_BARS}]
            warmup = "1h"

            [trade]
            instruments = [{{ instrument_id = "XAUUSD.ICMARKETS" }}]
            risk = "0.5%"
            "#
        );
        let config: StandardConfig<PlainParams> = StandardConfig::load(&toml).unwrap();

        let err = reads(&config).unwrap_err();
        assert!(matches!(err, ConfigError::InvalidValue { ref field, .. } if field == "model"));
    }

    #[rstest]
    fn reads_refuses_a_model_part_returning_no_features() {
        #[derive(Debug, Clone, Deserialize)]
        #[serde(deny_unknown_fields)]
        struct MissingFeatures {}

        impl Part for MissingFeatures {
            const INSTRUMENTS: usize = 1;
            const TAKES_MODEL: bool = true;

            fn default_base() -> StrategyConfig {
                StrategyConfig {
                    strategy_id: Some(StrategyId::from("MISSING-001")),
                    ..Default::default()
                }
            }

            fn reads(config: &StandardConfig<Self>) -> ConfigResult<Vec<Series>> {
                reads(config)
            }
        }

        let toml = format!(
            r#"
            [data]
            series = [{GOLD_BARS}]
            warmup = "14h"

            [trade]
            instruments = [{{ instrument_id = "XAUUSD.ICMARKETS" }}]
            risk = "0.5%"

            [model]
            dataset = {{ commission = {{ rate = "0.00003" }}, balance = "10000000 USD" }}
            decision = {{ every = "1h" }}
            target = {TIME_ONLY}
            retrain = "24h"

            [model.primary]
            window = "48h"
            label = {{ net_r = {{ margin = {{ long = "0.5R", short = "0.5R" }} }} }}
            min_horizons = 30
            learner = {{ kind = "baseline" }}
            "#
        );
        let config: StandardConfig<MissingFeatures> = toml::from_str(&toml).unwrap();

        let direct_err = reads(&config).unwrap_err();
        assert!(
            matches!(direct_err, ConfigError::InvalidValue { ref field, .. } if field == "model"),
            "{direct_err}"
        );

        let load_err = StandardConfig::<MissingFeatures>::load(&toml).unwrap_err();
        let refusals = refusals_of(&load_err);
        let fields: Vec<&str> = refusals.iter().map(|(field, _)| field.as_str()).collect();
        assert_eq!(fields, ["model"]);
    }
}
