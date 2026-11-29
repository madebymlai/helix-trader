//! Defines the features of the `model_option_flow` strategy: the option flow of each option series
//! the strategy reads (`flow::OptionFlow`), built from `[indicators.flow]`.
//!
//! Each reads its option series, whose underlying is a futures root of the roll calendar: Nautilus'
//! `GreeksCalculator` values an option from its last trade and its underlying's in the cache, and
//! the series reads the trades of the dated future each member sits on, which put that price there
//! (`option_series`). A feature is named after its table when one option series is read (`flow`),
//! else after the series and the table.

use std::rc::Rc;

use jiff::Timestamp;

use crate::{
    model::features::FeatureSet,
    rolls::Transition,
    strategy::{Declared, Series},
};

use super::{ModelOptionFlowConfig, flow::FlowArgs};

pub(super) const FLOW: Declared<FlowArgs> = Declared::new("flow");

/// The version of these features, in the fingerprint of the strategy's dataset and models.
///
/// Bumped when what they compute changes and their names and tables do not, such as how a trade is
/// signed or weighted. The window and the series are in the fingerprint by value.
const VERSION: u32 = 1;

// panics-doc-ok (transitive via FeatureSetBuilder::feature)
/// Builds the option flow of each option series in turn, warmed over the warmup.
///
/// # Errors
///
/// Returns an error if `data.series` lists no option series, or one whose underlying is no futures
/// root of the roll calendar.
///
/// # Panics
///
/// Panics if `[indicators]` does not build the flow, which the load refuses.
pub(super) fn features(config: &ModelOptionFlowConfig) -> anyhow::Result<Rc<FeatureSet>> {
    let mut builder = FeatureSet::builder()
        .version(VERSION)
        .warmup(config.data.warmup);
    let mut read = 0;

    for series in &config.data.series {
        let Series::Options(options) = series else {
            continue;
        };
        let underlying = options.underlying();
        anyhow::ensure!(
            Transition::after(underlying, Timestamp::UNIX_EPOCH).is_some(),
            "the option flow values options on a future at a cost of carry of 0 (Black-76), and \
             {options} is on {underlying}, no futures root of the roll calendar"
        );
        builder = builder.feature(std::slice::from_ref(series), FLOW, &config.indicators);
        read += 1;
    }
    anyhow::ensure!(
        read > 0,
        "the option flow reads an option series, and data.series lists none"
    );
    builder.build()
}

#[cfg(all(test, feature = "strategy-tests"))]
mod tests {
    use rstest::rstest;

    use super::*;

    const CONFIG: &str = r#"
        [data]
        series = [
            { data = "bars", instrument_id = "XAUUSD.ICMARKETS", bar_spec = { step = 1, aggregation = "HOUR", price_type = "MID" } },
            { data = "trades", option_underlying = "GC.GLBX", products = ["OG"], expiries = 1 },
        ]
        warmup = "6h"

        [indicators.flow]
        window = "6h"

        [trade]
        instruments = [{ instrument_id = "XAUUSD.ICMARKETS" }]
        risk = "0.5%"

        [model]
        decision = { every = "1h" }
        target = { limit = "30m", atr = { period = 1 } }
        retrain = "24h"
        dataset = { commission = { rate = "0.00003" }, balance = "10000000 USD" }

        [model.primary]
        window = "46h"
        calibration = "12h"
        label = { net_r = { margins = { long = "0.5R" } } }
        min_rows = 1
        learner = { kind = "baseline" }
    "#;

    const GOLD_OPTIONS: &str =
        r#"{ data = "trades", option_underlying = "GC.GLBX", products = ["OG"], expiries = 1 },"#;

    // Built without the load's check of the series against what the features read
    fn built(toml: &str) -> anyhow::Result<Rc<FeatureSet>> {
        let config: ModelOptionFlowConfig = toml::from_str(toml).unwrap();
        features(&config)
    }

    /// The series reads its members' underlyings itself, so no series of the root's trades is
    /// needed beside it.
    #[rstest]
    fn the_flow_reads_each_option_series_alone() {
        let set = built(CONFIG).unwrap();

        assert!(set.ticks().is_empty(), "{:?}", set.ticks());
    }

    #[rstest]
    #[case::no_option_series(CONFIG.replace(GOLD_OPTIONS, ""), &["option series"])]
    #[case::an_underlying_no_futures_root(
        CONFIG.replace(GOLD_OPTIONS, r#"{ data = "trades", option_underlying = "SPXW.OPRA", products = ["SPXW"], expiries = 1 },"#),
        &["SPXW.OPRA", "futures root"]
    )]
    fn a_flow_it_cannot_value_is_refused_naming_why(#[case] toml: String, #[case] named: &[&str]) {
        let err = built(&toml).unwrap_err().to_string();

        for part in named {
            assert!(err.contains(part), "{part}: {err}");
        }
    }
}
