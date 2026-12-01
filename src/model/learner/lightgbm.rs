//! LightGBM trains gradient-boosted trees under L2 regression.

use anyhow::Context;
use lightgbm3::{Booster, Dataset};
use serde::{Deserialize, Serialize};

use super::{Learner, Predictor, SavedModel, TrainingSet};

/// LightGBM's settings, named as LightGBM's parameters are.
///
/// The defaults are regularized for a weak signal.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, bon::Builder)]
#[serde(deny_unknown_fields)]
pub struct LightGbmConfig {
    /// The number of boosting rounds, one tree each.
    #[serde(default = "default_num_iterations")]
    #[builder(default = default_num_iterations())]
    pub num_iterations: u32,
    #[serde(default = "default_learning_rate")]
    #[builder(default = default_learning_rate())]
    pub learning_rate: f64,
    /// The most leaves in a tree.
    #[serde(default = "default_num_leaves")]
    #[builder(default = default_num_leaves())]
    pub num_leaves: u32,
    /// The fewest raw rows in a leaf, at least 20.
    ///
    /// This is LightGBM's raw-row leaf floor alone; the leaf's weighted mass is controlled by
    /// `min_sum_hessian_in_leaf`.
    ///
    /// lightgbm3 builds the dataset without parameters. LightGBM then drops each feature that has
    /// no split leaving 20 rows on each side.
    #[serde(default = "default_min_data_in_leaf")]
    #[builder(default = default_min_data_in_leaf())]
    pub min_data_in_leaf: u32,
    /// The least sum of hessians in a leaf.
    ///
    /// Under L2 regression with helix's uniqueness weights (`model::spans`), each row's hessian is
    /// its uniqueness weight, so this counts the leaf's independent horizons (equal to rows when
    /// spans do not overlap).
    #[serde(default = "default_min_sum_hessian_in_leaf")]
    #[builder(default = default_min_sum_hessian_in_leaf())]
    pub min_sum_hessian_in_leaf: f64,
    /// The share of the features drawn for each tree.
    #[serde(default = "default_feature_fraction")]
    #[builder(default = default_feature_fraction())]
    pub feature_fraction: f64,
    /// The seed for every draw.
    #[serde(default = "default_seed")]
    #[builder(default = default_seed())]
    pub seed: u32,
}

const fn default_num_iterations() -> u32 {
    100
}

const fn default_learning_rate() -> f64 {
    0.05
}

const fn default_num_leaves() -> u32 {
    7
}

/// LightGBM's dataset default, which applies because lightgbm3 builds the dataset without
/// parameters.
const DATASET_MIN_DATA_IN_LEAF: u32 = 20;

const fn default_min_data_in_leaf() -> u32 {
    DATASET_MIN_DATA_IN_LEAF
}

const fn default_min_sum_hessian_in_leaf() -> f64 {
    200.0
}

const fn default_feature_fraction() -> f64 {
    1.0
}

const fn default_seed() -> u32 {
    1
}

/// The relative rounding tolerance below twice `min_sum_hessian_in_leaf` at which a fit is not
/// warned as unsplittable, matching `spans::Horizons::reach`.
const SPLIT_TOLERANCE: f64 = 1e-9;

impl LightGbmConfig {
    /// Checks the settings LightGBM would not honor.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - `min_data_in_leaf` is below 20. That is LightGBM's dataset default, and lightgbm3 applies
    ///   it whatever the setting.
    /// - `min_sum_hessian_in_leaf` is not a positive finite number.
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.min_data_in_leaf >= DATASET_MIN_DATA_IN_LEAF,
            "min_data_in_leaf {} is below {DATASET_MIN_DATA_IN_LEAF}: lightgbm3 builds \
             LightGBM's dataset without parameters, so LightGBM's default of \
             {DATASET_MIN_DATA_IN_LEAF} applies there",
            self.min_data_in_leaf
        );
        anyhow::ensure!(
            self.min_sum_hessian_in_leaf.is_finite() && self.min_sum_hessian_in_leaf > 0.0,
            "min_sum_hessian_in_leaf {} is not a positive finite number",
            self.min_sum_hessian_in_leaf
        );
        Ok(())
    }

    /// Builds the LightGBM parameters.
    ///
    /// LightGBM is built without OpenMP, so it trains on one thread. `deterministic` and
    /// `force_row_wise` keep its results from depending on the machine.
    fn parameters(&self) -> serde_json::Value {
        serde_json::json!({
            "objective": "regression",
            "num_iterations": self.num_iterations,
            "learning_rate": self.learning_rate,
            "num_leaves": self.num_leaves,
            "min_data_in_leaf": self.min_data_in_leaf,
            "min_sum_hessian_in_leaf": self.min_sum_hessian_in_leaf,
            "feature_fraction": self.feature_fraction,
            "seed": self.seed,
            "deterministic": true,
            "force_row_wise": true,
            "num_threads": 1,
            "verbosity": -1,
        })
    }
}

impl Learner for LightGbmConfig {
    fn fit(&self, set: &TrainingSet) -> anyhow::Result<Box<dyn Predictor>> {
        // LightGBM takes weights as f32 alone
        let weights: Vec<f32> = set
            .weights()
            .iter()
            .map(|&weight| {
                let w = weight as f32;
                anyhow::ensure!(
                    w.is_finite() && w > 0.0,
                    "a weight of {weight} is not a positive finite f32 for LightGBM ({w})"
                );
                Ok(w)
            })
            .collect::<anyhow::Result<_>>()?;

        let rows = set.labels().len();
        let total_weight = set.weights().iter().fold(0.0, |sum, &weight| sum + weight);
        let min_rows = 2 * u64::from(self.min_data_in_leaf);
        let min_weight = 2.0 * self.min_sum_hessian_in_leaf;

        if u64::try_from(rows).unwrap_or(u64::MAX) < min_rows
            || total_weight < min_weight * (1.0 - SPLIT_TOLERANCE)
        {
            log::warn!(
                "LightGBM cannot split any leaf and will fit a constant model: {rows} rows \
                 (need at least {min_rows} for min_data_in_leaf={}) weighing {total_weight:.2} \
                 horizons (need at least {min_weight:.2} for min_sum_hessian_in_leaf={}); lower \
                 min_sum_hessian_in_leaf or min_data_in_leaf, or lengthen window",
                self.min_data_in_leaf,
                self.min_sum_hessian_in_leaf,
            );
        }

        let features: Vec<f64> = set.rows().flatten().copied().collect();

        // LightGBM stores labels as f32
        let labels: Vec<f32> = set.labels().iter().map(|&label| label as f32).collect();
        let mut dataset =
            Dataset::from_slice(&features, &labels, i32::try_from(set.width())?, true)?;
        dataset.set_weights(&weights)?;
        Ok(Box::new(LightGbm::new(Booster::train(
            dataset,
            &self.parameters(),
        )?)?))
    }

    fn load(&self, saved: &SavedModel) -> anyhow::Result<Box<dyn Predictor>> {
        let booster = Booster::from_string(saved.as_str()).context("not a saved LightGBM model")?;
        Ok(Box::new(LightGbm::new(booster)?))
    }
}

struct LightGbm {
    booster: Booster,
    width: i32,
}

impl LightGbm {
    fn new(booster: Booster) -> anyhow::Result<Self> {
        let width = booster.num_features();
        anyhow::ensure!(width > 0, "a LightGBM model without features");
        Ok(Self { booster, width })
    }
}

impl Predictor for LightGbm {
    fn width(&self) -> usize {
        self.width.unsigned_abs() as usize
    }

    fn predict(&self, row: &[f64]) -> anyhow::Result<f64> {
        Ok(self.booster.predict(row, self.width, true)?[0])
    }

    fn save(&self) -> anyhow::Result<SavedModel> {
        Ok(SavedModel::from(self.booster.save_string()?))
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::model::learner::LearnerConfig;

    fn missing_is_one() -> TrainingSet {
        let mut features = Vec::new();
        let mut labels = Vec::new();

        for i in 0..900_u32 {
            let missing = i % 3 == 0;
            features.push(if missing {
                f64::NAN
            } else {
                f64::from(i % 7) / 6.0
            });
            features.push(f64::from(i % 11));
            labels.push(if missing { 1.0 } else { 0.0 });
        }
        TrainingSet::new(2, features, labels).unwrap()
    }

    #[rstest]
    fn a_missing_feature_is_learned_apart_from_every_value() {
        let config = LearnerConfig::LightGbm(LightGbmConfig::builder().build());
        let model = config.fit(&missing_is_one()).unwrap();
        assert!(model.predict(&[f64::NAN, 4.0]).unwrap() > 0.9);
        for value in [0.0, 0.5, 1.0] {
            assert!(model.predict(&[value, 4.0]).unwrap() < 0.1, "{value}");
        }
    }

    fn halves() -> TrainingSet {
        let features: Vec<f64> = (0..300_u32).map(|i| f64::from(i % 10) / 10.0).collect();
        let labels: Vec<f64> = features
            .iter()
            .map(|&value| if value < 0.5 { 1.0 } else { 0.0 })
            .collect();
        TrainingSet::new(1, features, labels).unwrap()
    }

    #[rstest]
    fn defaults_restore_min_data_in_leaf_to_20_and_set_min_sum_hessian_in_leaf_to_200() {
        let config = LightGbmConfig::builder().build();

        assert_eq!(config.min_data_in_leaf, 20);
        assert_eq!(config.min_sum_hessian_in_leaf, 200.0);
    }

    #[rstest]
    #[case::zero(0.0)]
    #[case::negative(-1.0)]
    #[case::nan(f64::NAN)]
    #[case::infinity(f64::INFINITY)]
    #[case::neg_infinity(f64::NEG_INFINITY)]
    fn an_invalid_min_sum_hessian_in_leaf_is_refused(#[case] value: f64) {
        let config = LightGbmConfig::builder()
            .min_sum_hessian_in_leaf(value)
            .build();

        let err = config.validate().unwrap_err().to_string();

        assert!(err.contains("min_sum_hessian_in_leaf"), "{err}");
    }

    /// Below 200 horizons on a side, no split is made and the model predicts the mean, 0.5.
    #[rstest]
    #[case::by_default(None, 0.5, 0.5)]
    #[case::set_to_fewer_horizons(
        Some(150.0),
        1.0 - 0.5 * 0.95_f64.powi(100),
        0.5 * 0.95_f64.powi(100)
    )]
    fn a_leaf_weighs_200_horizons_at_least_by_default(
        #[case] min_sum_hessian_in_leaf: Option<f64>,
        #[case] below: f64,
        #[case] above: f64,
    ) {
        let config = LightGbmConfig::builder()
            .maybe_min_sum_hessian_in_leaf(min_sum_hessian_in_leaf)
            .build();
        let model = LearnerConfig::LightGbm(config).fit(&halves()).unwrap();

        for (value, expected) in [(0.2, below), (0.7, above)] {
            let predicted = model.predict(&[value]).unwrap();
            assert!((predicted - expected).abs() < 1e-6, "{value}: {predicted}");
        }
    }

    /// `rows` rows evenly split at 0.5, each weighing `weight`.
    fn halves_of(rows: u32, weight: f64) -> TrainingSet {
        let features: Vec<f64> = (0..rows).map(|i| f64::from(i % 10) / 10.0).collect();
        let labels: Vec<f64> = features
            .iter()
            .map(|&value| if value < 0.5 { 1.0 } else { 0.0 })
            .collect();
        let weights = vec![weight; labels.len()];
        TrainingSet::weighted(1, features, labels, weights).unwrap()
    }

    /// `halves` with each row of `weight`: 150 rows on a side weigh `150 * weight`.
    fn halves_weighing(weight: f64) -> TrainingSet {
        halves_of(300, weight)
    }

    /// 100 overlapping rows of weight 0.1 give 50 raw rows (>= 20) and 5.0 horizons on each side:
    /// `min_sum_hessian_in_leaf` independently controls the split even below 20 horizons.
    #[rstest]
    #[case::splits_below_five_horizons(
        4.0,
        1.0 - 0.5 * 0.95_f64.powi(100),
        0.5 * 0.95_f64.powi(100)
    )]
    #[case::refuses_above_five_horizons(6.0, 0.5, 0.5)]
    fn min_sum_hessian_in_leaf_controls_splits_on_weighted_rows_independently_of_raw_rows(
        #[case] min_sum_hessian_in_leaf: f64,
        #[case] below: f64,
        #[case] above: f64,
    ) {
        let config = LightGbmConfig::builder()
            .min_sum_hessian_in_leaf(min_sum_hessian_in_leaf)
            .build();
        let model = LearnerConfig::LightGbm(config)
            .fit(&halves_of(100, 0.1))
            .unwrap();

        for (value, expected) in [(0.2, below), (0.7, above)] {
            let predicted = model.predict(&[value]).unwrap();
            assert!((predicted - expected).abs() < 1e-6, "{value}: {predicted}");
        }
    }

    /// With `min_sum_hessian_in_leaf` met, `min_data_in_leaf` independently enforces raw rows per
    /// leaf: 100 rows put 50 on each side, splitting at 50 and predicting the mean at 60.
    #[rstest]
    #[case::splits_at_50_rows(
        50,
        1.0 - 0.5 * 0.95_f64.powi(100),
        0.5 * 0.95_f64.powi(100)
    )]
    #[case::refuses_at_60_rows(60, 0.5, 0.5)]
    fn min_data_in_leaf_enforces_raw_rows_independently_of_hessian(
        #[case] min_data_in_leaf: u32,
        #[case] below: f64,
        #[case] above: f64,
    ) {
        let config = LightGbmConfig::builder()
            .min_data_in_leaf(min_data_in_leaf)
            .min_sum_hessian_in_leaf(4.0)
            .build();
        let model = LearnerConfig::LightGbm(config)
            .fit(&halves_of(100, 1.0))
            .unwrap();

        for (value, expected) in [(0.2, below), (0.7, above)] {
            let predicted = model.predict(&[value]).unwrap();
            assert!((predicted - expected).abs() < 1e-6, "{value}: {predicted}");
        }
    }

    /// Fitting warns when either raw rows or total horizons cannot form two leaves, and stays
    /// silent when both reach twice their leaf floor (rounding tolerance included).
    #[rstest]
    fn fitting_warns_when_leaves_cannot_split_and_is_silent_when_they_can() {
        let name = "fitting_warns_when_leaves_cannot_split_and_is_silent_when_they_can";
        if !crate::log_capture::alone(module_path!(), name) {
            return;
        }
        crate::log_capture::capture(log::LevelFilter::Warn);

        // Exact boundary: 100 rows of 0.1 sum to ~10.0 (with f64 rounding slightly below 10.0),
        // meeting 2 * 5.0 = 10.0 and 2 * 20 = 40 without warning.
        let exact = LightGbmConfig::builder()
            .min_data_in_leaf(20)
            .min_sum_hessian_in_leaf(5.0)
            .build();
        LearnerConfig::LightGbm(exact)
            .fit(&halves_of(100, 0.1))
            .unwrap();
        assert!(
            crate::log_capture::lines().is_empty(),
            "{:?}",
            crate::log_capture::lines()
        );

        // Too little weighted mass (10.0 < 2 * 6.0)
        let heavy = LightGbmConfig::builder()
            .min_data_in_leaf(20)
            .min_sum_hessian_in_leaf(6.0)
            .build();
        LearnerConfig::LightGbm(heavy)
            .fit(&halves_of(100, 0.1))
            .unwrap();
        let lines = crate::log_capture::lines();
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(
            lines[0].contains("WARN")
                && lines[0].contains("min_sum_hessian_in_leaf")
                && lines[0].contains("constant"),
            "{lines:?}"
        );

        // Too few raw rows (50 < 2 * 30)
        let wide = LightGbmConfig::builder()
            .min_data_in_leaf(30)
            .min_sum_hessian_in_leaf(4.0)
            .build();
        LearnerConfig::LightGbm(wide)
            .fit(&halves_of(50, 1.0))
            .unwrap();
        let lines = crate::log_capture::lines();
        assert_eq!(lines.len(), 2, "{lines:?}");
        assert!(
            lines[1].contains("WARN")
                && lines[1].contains("min_data_in_leaf")
                && lines[1].contains("constant"),
            "{lines:?}"
        );
    }

    /// The rows above 0.5 weigh half, so the boosting starts from the weighted mean,
    /// `(300 * 2 - 150) / 450 = 1`, and each round takes 5% off what is left of each step.
    #[rstest]
    fn a_step_is_boosted_from_the_weighted_mean_of_its_labels() {
        let set = step();
        let weights = set
            .labels
            .iter()
            .map(|&label| if label > 0.0 { 1.0 } else { 0.5 })
            .collect();
        let set = TrainingSet::weighted(1, set.features, set.labels, weights).unwrap();
        let config = LightGbmConfig::builder()
            .min_sum_hessian_in_leaf(100.0)
            .build();

        let model = LearnerConfig::LightGbm(config).fit(&set).unwrap();

        let left = 0.95_f64.powi(100);
        for (value, expected) in [(0.2, 2.0 - left), (0.7, -1.0 + 2.0 * left)] {
            let predicted = model.predict(&[value]).unwrap();
            assert!((predicted - expected).abs() < 1e-6, "{value}: {predicted}");
        }
    }

    fn step() -> TrainingSet {
        let features: Vec<f64> = (0..600_u32).map(|i| f64::from(i % 10) / 10.0).collect();
        let labels = features
            .iter()
            .map(|&value| if value < 0.5 { 2.0 } else { -1.0 })
            .collect();
        TrainingSet::new(1, features, labels).unwrap()
    }

    #[rstest]
    fn a_step_of_real_labels_is_learned_at_the_default_rate_over_the_default_rounds() {
        let model = LearnerConfig::LightGbm(LightGbmConfig::builder().build())
            .fit(&step())
            .unwrap();
        let left = 1.5 * 0.95_f64.powi(100);
        for (value, expected) in [(0.2, 2.0 - left), (0.7, -1.0 + left)] {
            let predicted = model.predict(&[value]).unwrap();
            assert!((predicted - expected).abs() < 1e-6, "{value}: {predicted}");
        }
    }

    #[rstest]
    fn the_seed_reaches_lightgbm() {
        let fit = |seed| {
            let config = LightGbmConfig::builder()
                .feature_fraction(0.5)
                .seed(seed)
                .build();
            let set = TrainingSet::new(
                3,
                (0..6000_u32)
                    .map(|i| f64::from((i * 7919) % 101) / 100.0)
                    .collect(),
                (0..2000_u32)
                    .map(|i| if (i * 31) % 7 < 3 { 1.0 } else { 0.0 })
                    .collect(),
            )
            .unwrap();
            let model = LearnerConfig::LightGbm(config).fit(&set).unwrap();
            model.predict(&[0.2, 0.5, 0.7]).unwrap().to_bits()
        };
        assert_ne!(fit(1), fit(2));
    }

    #[rstest]
    #[case::sub_f32_underflow(1e-46)]
    #[case::f32_overflow(1e39)]
    fn a_weight_that_loses_positivity_or_finiteness_as_f32_is_refused(#[case] weight: f64) {
        let config = LearnerConfig::LightGbm(LightGbmConfig::builder().build());
        let err = config
            .fit(&halves_weighing(weight))
            .unwrap_err()
            .to_string();

        assert!(
            err.contains("f32") && err.contains(&weight.to_string()),
            "{err}"
        );
    }
}
