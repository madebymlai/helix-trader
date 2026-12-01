//! The baseline predicts the mean of the training labels for every row.

use anyhow::Context;
use serde::{Deserialize, Serialize};

use super::{Learner, Predictor, SavedModel, TrainingSet};

pub(super) struct Baseline;

impl Learner for Baseline {
    fn fit(&self, set: &TrainingSet) -> anyhow::Result<Box<dyn Predictor>> {
        Ok(Box::new(Saved::Baseline {
            width: set.width(),
            mean: set.mean(),
        }))
    }

    fn load(&self, saved: &SavedModel) -> anyhow::Result<Box<dyn Predictor>> {
        let saved: Saved =
            serde_json::from_str(saved.as_str()).context("not a saved baseline model")?;
        Ok(Box::new(saved))
    }
}

/// Saved as JSON with the adapter's tag, so no other adapter loads it.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Saved {
    Baseline { width: usize, mean: f64 },
}

impl Predictor for Saved {
    fn width(&self) -> usize {
        let Self::Baseline { width, .. } = self;
        *width
    }

    fn predict(&self, _row: &[f64]) -> anyhow::Result<f64> {
        let Self::Baseline { mean, .. } = self;
        Ok(*mean)
    }

    fn save(&self) -> anyhow::Result<SavedModel> {
        Ok(SavedModel::from(serde_json::to_string(self)?))
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use crate::model::learner::{LearnerConfig, TrainingSet};

    #[rstest]
    #[case::a_row_fitted_on([0.0, 1.0])]
    #[case::a_row_far_from_those_fitted_on([100.0, -5.0])]
    #[case::a_row_missing_every_feature([f64::NAN, f64::NAN])]
    fn predicts_the_mean_of_the_labels_whatever_the_row(#[case] row: [f64; 2]) {
        let set = TrainingSet::new(
            2,
            vec![0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0],
            vec![2.5, -1.0, 3.5, 2.0],
        )
        .unwrap();
        let model = LearnerConfig::Baseline {}.fit(&set).unwrap();

        assert_eq!(model.predict(&row).unwrap(), 1.75);
    }

    /// `(0.5 * 2.5 + 0.25 * -1.0 + 0.25 * 3.5 + 1.0 * 2.0) / 2.0`.
    #[rstest]
    fn predicts_the_weighted_mean_of_the_labels() {
        let set = TrainingSet::weighted(
            1,
            vec![0.0, 1.0, 2.0, 3.0],
            vec![2.5, -1.0, 3.5, 2.0],
            vec![0.5, 0.25, 0.25, 1.0],
        )
        .unwrap();
        let model = LearnerConfig::Baseline {}.fit(&set).unwrap();

        assert_eq!(model.predict(&[7.0]).unwrap(), 1.9375);
    }
}
