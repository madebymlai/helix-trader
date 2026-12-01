//! Trading behind a volatility primary through the store (`model::deciding`), on a random walk of
//! IC's gold (`common::dataset::walk`). The probe decides every hour from 21:00 of 22 October 2026
//! to midnight of the 25th, on a trailing volatility over 2 hours, warm from the first decision of
//! the 23rd.
//!
//! The model set of the 23rd forecasts `e^20` times `base_vol`, which its band's floor of 0.5R
//! passes, and that of the 24th `e^-20` times, which it holds. Behind each, the meta pair's long
//! expects 0.3R and clears its margin of nought.

use std::{path::Path, rc::Rc};

use helix_trader::{
    model::{
        config::{Band, Margins, ModelConfig, RealizedVolLabel, SideMargin},
        features::FeatureSet,
        handle::Decision,
        store::ModelStore,
        targets::Side,
    },
    strategy::{Series, risk::R},
};
use jiff::{SignedDuration, Timestamp};
use nautilus_core::UnixNanos;
use nautilus_model::{enums::OrderSide, identifiers::InstrumentId};
use rstest::rstest;

use crate::common::{
    dataset::{
        MID, Record, forecast_baseline_of, hourly_trades, labeled, mid_tables, trade_on,
        volatility_baseline_of, volatility_model_set, walk, with_margins,
    },
    ic,
};

/// The mid, its warmup the 2 hours of the trailing volatility.
fn features() -> Rc<FeatureSet> {
    FeatureSet::builder()
        .feature(
            &[Series::quotes(InstrumentId::from(ic::INSTRUMENT_ID))],
            MID,
            &mid_tables(),
        )
        .warmup(SignedDuration::from_hours(2))
        .build()
        .unwrap()
}

/// A volatility primary over 2 hours of open-market time, passing from 0.5R, and the meta trading
/// the long behind it from a margin of nought.
fn config() -> ModelConfig {
    labeled(
        with_margins(
            hourly_trades(),
            Margins {
                long: Some(SideMargin::AtLeast(R::new(0.0))),
                short: None,
            },
        ),
        RealizedVolLabel {
            band: Band {
                floor: R::new(0.5),
                ceiling: None,
            },
            sub_intervals: None,
            trailing: SignedDuration::from_hours(2),
        },
    )
}

fn day(n: i64) -> Timestamp {
    ic::at("00:00:00") + SignedDuration::from_hours(24 * n)
}

fn model_store(models: &Path) -> ModelStore {
    crate::common::dataset::blueprint(features(), config())
        .model_store(models)
        .unwrap()
}

/// Publishes the model set forecasting `ŷ = y` from `valid_from`, its long expecting 0.3R.
fn publish(models: &Path, valid_from: Timestamp, y: f64) {
    let (features, config) = (features(), config());
    model_store(models)
        .publish(&volatility_model_set(
            valid_from,
            volatility_baseline_of(&features, &config, y),
            forecast_baseline_of(&features, &config, Side::Long, 8),
        ))
        .unwrap();
}

fn traded() -> Record {
    let catalog_start = day(2) - SignedDuration::from_hours(3);
    let catalog = walk(catalog_start, day(4) + SignedDuration::from_hours(1));
    let models = tempfile::tempdir().unwrap();
    publish(models.path(), day(2), 20.0);
    publish(models.path(), day(3), -20.0);
    trade_on(
        &catalog,
        features(),
        catalog_start,
        day(4),
        &config(),
        models.path(),
    )
}

fn of_day<T: Copy>(of: &[(UnixNanos, T)], n: i64) -> Vec<T> {
    let (from, to) = (UnixNanos::from(day(n)), UnixNanos::from(day(n + 1)));
    of.iter()
        .filter(|(time, _)| from <= *time && *time < to)
        .map(|&(_, item)| item)
        .collect()
}

#[rstest]
fn a_decision_inside_the_band_trades_the_metas_pick_and_one_outside_it_trades_nothing() {
    let record = traded();

    let passed: Vec<Decision> = of_day(&record.trades, 2);
    let held: Vec<Decision> = of_day(&record.trades, 3);

    assert_eq!(passed.len(), 24, "{passed:?}");
    assert!(
        passed.iter().all(|decision| decision.side == OrderSide::Buy
            && decision.expected_r == R::new(0.3)
            && decision.meta_expected_r.is_none()
            && decision.volatility.is_some()),
        "{passed:?}"
    );
    assert_eq!(held, []);
}

#[rstest]
fn a_trade_behind_a_volatility_primary_is_tagged_with_the_metas_expected_r() {
    let record = traded();

    let tagged: Vec<R> = of_day(&record.expected, 2);

    assert_eq!(tagged.len(), 24, "{tagged:?}");
    assert!(tagged.iter().all(|&r| r == R::new(0.3)), "{tagged:?}");
}
