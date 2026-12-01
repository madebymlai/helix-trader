//! Meta-labeling. The primary's models pick the side of a trade, and a meta model decides whether
//! to take it.
//!
//! `deciding` picks the side by each side's calibrated expected R from the primary's pair
//! (`store::Pair::expect`, `payoff::pick`). The meta decides only when a side is picked. Its
//! input is the features it reads (`features::LevelFeatures`), then the picked side's payoff
//! features, then the side picked, the standardized side call signed by the side and the
//! standardized level (`PICKED_FEATURES`).
//!
//! The meta learns, as a regression, the residual of the realized net R of the trade on the side
//! picked over the primary's `E'` of it. That R is the trade's net P&L over its unit. The meta
//! reads both from its row, as the primary's models do (`dataset::DatasetRow`). A row opens a long
//! and a short at every decision, so the meta needs no replay of its own. It expects the pick's
//! `E'` plus its calibrated residual, and takes the trade when that clears its margin
//! (`R::reached_by`). A meta whose features add nothing to the primary's has its slope shrunk
//! toward nought, so it expects about the primary's `E'` and keeps most of its ranking of the
//! picks. Its slope is exactly nought only where its predictions never vary, as a baseline meta's
//! do, and then it expects the primary's `E'` to the bit.
//!
//! The meta's rows come from its window, which reaches back from its train. Each row is decided
//! through the code a strategy decides through (`deciding::DecidingModels::pick_among`). The
//! decider is the out-of-fold pair that the train fits as of the window's start (`train`), so the
//! rows are out of sample. No store holds the out-of-fold pair. The meta decides beside the primary
//! that its train fits as of its own time, in the one model set the train publishes. A row with no
//! side picked is not a row of the meta.
//!
//! Behind a volatility primary the meta is a pair that picks the side, as a `net_r` primary's pair
//! does, and learns each side's R itself. Its rows are the decisions the out-of-fold volatility
//! primary passes (`passes`), each its pair's row then the primary's forecast over one R
//! (`features::LevelFeatures::forecast_row`).
//!
//! There are two levels at most: a meta section has no meta of its own (`config`).

use super::{
    dataset::DatasetRow, deciding::Picked, earnings::Example, features::LevelFeatures,
    volatility::VolatilityForecast,
};

/// Returns the meta's examples from the dataset `rows`, in time order.
///
/// Each row on which `pick` picks a side gives one example. It holds the meta's row of the pick
/// (`LevelFeatures::meta_row`), the trade on that side with its unit, and the pick's `E'`.
///
/// # Errors
///
/// Returns an error if `pick` fails.
pub(super) fn examples(
    rows: &[&DatasetRow],
    features: &LevelFeatures,
    mut pick: impl FnMut(&DatasetRow) -> anyhow::Result<Option<Picked>>,
) -> anyhow::Result<Vec<Example>> {
    let mut examples = vec![];

    for row in rows {
        let Some(picked) = pick(row)? else {
            continue;
        };
        let meta_row = features.meta_row(&row.features, row.payoffs(), picked);
        examples.push(Example::on(row, picked, meta_row));
    }
    Ok(examples)
}

/// Returns the rows of a meta pair behind a volatility primary, from the dataset `rows`, in time
/// order: each row that `pass` passes, with the primary's forecast of it.
///
/// # Errors
///
/// Returns an error if `pass` fails.
pub(super) fn passes<'a>(
    rows: &[&'a DatasetRow],
    mut pass: impl FnMut(&DatasetRow) -> anyhow::Result<Option<VolatilityForecast>>,
) -> anyhow::Result<Vec<(&'a DatasetRow, VolatilityForecast)>> {
    let mut passed = vec![];

    for &row in rows {
        if let Some(forecast) = pass(row)? {
            passed.push((row, forecast));
        }
    }
    Ok(passed)
}

#[cfg(test)]
mod tests {
    use jiff::SignedDuration;
    use nautilus_core::UnixNanos;
    use rstest::rstest;

    use super::*;
    use crate::{
        model::{
            calibration::Expected,
            config::Level,
            deciding::testing::{at, features},
            targets::{Exit, Side},
        },
        strategy::risk::R,
    };

    /// The decision at `time` on a mid of 0.7, settled an hour later. The long's stop is worth 2
    /// USD and the short's 4.
    fn row(time: &str) -> DatasetRow {
        let ts = UnixNanos::from(at(time));
        DatasetRow {
            features: vec![0.7],
            long_payoff: vec![0.07],
            long_pnl: -2.2,
            long_commission: 0.2,
            long_exit: Exit::Stop.value(),
            long_unit: 2.0,
            short_payoff: vec![0.08],
            short_pnl: -4.2,
            short_commission: 0.2,
            short_exit: Exit::Stop.value(),
            short_unit: 4.0,
            realized_vol: None,
            base_vol: None,
            settled_at: UnixNanos::from(at(time) + SignedDuration::from_hours(1)),
            ts_event: ts,
            ts_init: ts,
        }
    }

    /// The meta's features: the last mid alone.
    fn meta_features() -> LevelFeatures {
        features().level(Level::Meta)
    }

    fn picked(side: Side) -> Picked {
        Picked {
            side,
            expected_r: R::new(0.4),
            expected: Expected {
                level: 0.4,
                side_call: 0.0,
                level_z: 0.0,
                side_call_z: 0.0,
            },
        }
    }

    #[rstest]
    fn the_metas_examples_carry_the_unit_of_their_sides_trade() {
        let rows = [
            row("2026-01-06T05:00:00Z"),
            row("2026-01-06T08:00:00Z"),
            row("2026-01-06T19:00:00Z"),
        ];
        let mut picks = [None, Some(picked(Side::Long)), Some(picked(Side::Short))].into_iter();

        let examples = examples(&rows.iter().collect::<Vec<_>>(), &meta_features(), |_| {
            Ok(picks.next().unwrap())
        })
        .unwrap();

        let sides_and_units: Vec<(f64, f64)> = examples
            .iter()
            .map(|example| (example.features[2], example.trade.unit))
            .collect();
        assert_eq!(sides_and_units, [(1.0, 2.0), (-1.0, 4.0)]);
    }

    #[rstest]
    fn a_pick_failing_fails_the_metas_examples() {
        let rows = [row("2026-01-06T08:00:00Z")];

        let err = examples(&rows.iter().collect::<Vec<_>>(), &meta_features(), |_| {
            anyhow::bail!("the model fails to predict")
        })
        .unwrap_err();

        assert!(format!("{err:#}").contains("fails to predict"), "{err:#}");
    }
}
