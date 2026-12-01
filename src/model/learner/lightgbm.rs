//! LightGBM trains gradient-boosted trees under L2 regression, or Huber's loss where set.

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
    /// The L2 penalty on a leaf's output, in the leaf's hessian: a leaf of hessian `h` steps
    /// `h / (h + lambda_l2)` of its unpenalized step, so under L2 regression with helix's
    /// uniqueness weights it is counted in horizons, as `min_sum_hessian_in_leaf` is.
    #[serde(default, skip_serializing_if = "is_nought")]
    #[builder(default)]
    pub lambda_l2: f64,
    /// The share of the rows each tree is grown on, drawn every `bagging_freq` rounds.
    ///
    /// LightGBM draws each row into the bag with this chance, so a bag holds this share of the
    /// rows and of their horizons on average. Below 1 it needs `bagging_freq` above nought.
    #[serde(
        default = "default_bagging_fraction",
        skip_serializing_if = "is_default_bagging_fraction"
    )]
    #[builder(default = default_bagging_fraction())]
    pub bagging_fraction: f64,
    /// The rounds between bags; nought grows every tree on every row.
    #[serde(default, skip_serializing_if = "is_nought_rounds")]
    #[builder(default)]
    pub bagging_freq: u32,
    /// Whether each feature's split is drawn at random, one threshold a feature, rather than
    /// searched for.
    #[serde(default, skip_serializing_if = "is_false")]
    #[builder(default)]
    pub extra_trees: bool,
    /// The least gain a split must make.
    #[serde(default, skip_serializing_if = "is_nought")]
    #[builder(default)]
    pub min_gain_to_split: f64,
    /// The deepest a tree grows, at least 1. No limit if unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_depth: Option<u32>,
    /// The loss the trees are grown on.
    #[serde(default, skip_serializing_if = "LightGbmObjective::is_l2")]
    #[builder(default)]
    pub objective: LightGbmObjective,
    /// The seed for every draw.
    #[serde(default = "default_seed")]
    #[builder(default = default_seed())]
    pub seed: u32,
}

/// The loss LightGBM's trees are grown on, set as `objective = "l2"` or
/// `objective = { huber = { alpha = 2.0 } }`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum LightGbmObjective {
    /// Squared error, LightGBM's `regression`: the trees fit each row's expected label.
    #[default]
    L2,
    /// Huber's loss, LightGBM's `huber`: squared within `alpha` of the label and linear beyond,
    /// so a row's gradient is held to `alpha`. Each row's hessian stays its weight, so
    /// `min_sum_hessian_in_leaf` and `lambda_l2` count horizons as under `L2`.
    ///
    /// The trees no longer fit the expected label where the labels' tails are skewed: a fat tail
    /// on one side is clipped and its mean lost.
    Huber {
        /// The distance from the label, in the label's units, beyond which the loss is linear.
        alpha: f64,
    },
}

impl LightGbmObjective {
    const fn is_l2(&self) -> bool {
        matches!(self, Self::L2)
    }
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

const fn default_bagging_fraction() -> f64 {
    1.0
}

const fn default_seed() -> u32 {
    1
}

// The predicates leaving a setting at its default out of the learner's JSON, so that the model
// set key (`store::level_settings`) of a config that sets none of them stays as it was.

// Equality, not bits, so that -0.0 is left out as 0.0 is
#[allow(clippy::float_cmp, reason = "a setting equal to its default")]
fn is_nought(value: &f64) -> bool {
    *value == 0.0
}

#[allow(clippy::float_cmp, reason = "a setting equal to its default")]
fn is_default_bagging_fraction(value: &f64) -> bool {
    *value == default_bagging_fraction()
}

const fn is_nought_rounds(value: &u32) -> bool {
    *value == 0
}

const fn is_false(value: &bool) -> bool {
    !*value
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
    /// - `lambda_l2` or `min_gain_to_split` is not a finite number of at least nought.
    /// - `bagging_fraction` is not a finite number above nought and at most 1, or is below 1 with
    ///   a `bagging_freq` of nought, which LightGBM would ignore.
    /// - `max_depth` is nought, which LightGBM reads as no limit.
    /// - A Huber `alpha` is not a positive finite number.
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
        anyhow::ensure!(
            self.lambda_l2.is_finite() && self.lambda_l2 >= 0.0,
            "lambda_l2 {} is not a finite number of at least nought",
            self.lambda_l2
        );
        anyhow::ensure!(
            self.bagging_fraction.is_finite()
                && self.bagging_fraction > 0.0
                && self.bagging_fraction <= 1.0,
            "bagging_fraction {} is not a finite number above nought and at most 1",
            self.bagging_fraction
        );
        anyhow::ensure!(
            self.bagging_fraction >= 1.0 || self.bagging_freq > 0,
            "bagging_fraction {} is ignored by LightGBM at a bagging_freq of 0: set bagging_freq \
             to the rounds between bags",
            self.bagging_fraction
        );
        anyhow::ensure!(
            self.min_gain_to_split.is_finite() && self.min_gain_to_split >= 0.0,
            "min_gain_to_split {} is not a finite number of at least nought",
            self.min_gain_to_split
        );
        anyhow::ensure!(
            self.max_depth != Some(0),
            "max_depth 0 is no limit to LightGBM: set at least 1, or leave it out for no limit"
        );

        if let LightGbmObjective::Huber { alpha } = self.objective {
            anyhow::ensure!(
                alpha.is_finite() && alpha > 0.0,
                "the huber objective's alpha {alpha} is not a positive finite number"
            );
        }
        Ok(())
    }

    /// The share of the rows each tree is grown on: `bagging_fraction` while bagging is on
    /// (`bagging_freq` above nought), else all of them.
    pub(crate) fn bag(&self) -> f64 {
        if self.bagging_freq > 0 {
            self.bagging_fraction
        } else {
            1.0
        }
    }

    /// Builds the LightGBM parameters.
    ///
    /// LightGBM is built without OpenMP, so it trains on one thread. `deterministic` and
    /// `force_row_wise` keep its results from depending on the machine.
    fn parameters(&self) -> serde_json::Value {
        let mut parameters = serde_json::json!({
            "objective": "regression",
            "num_iterations": self.num_iterations,
            "learning_rate": self.learning_rate,
            "num_leaves": self.num_leaves,
            "min_data_in_leaf": self.min_data_in_leaf,
            "min_sum_hessian_in_leaf": self.min_sum_hessian_in_leaf,
            "feature_fraction": self.feature_fraction,
            "lambda_l2": self.lambda_l2,
            "bagging_fraction": self.bagging_fraction,
            "bagging_freq": self.bagging_freq,
            "extra_trees": self.extra_trees,
            "min_gain_to_split": self.min_gain_to_split,
            "max_depth": self.max_depth.map_or(-1, i64::from),
            "seed": self.seed,
            "deterministic": true,
            "force_row_wise": true,
            "num_threads": 1,
            "verbosity": -1,
        });

        if let LightGbmObjective::Huber { alpha } = self.objective {
            parameters["objective"] = "huber".into();
            parameters["alpha"] = alpha.into();
        }
        parameters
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

        let total_weight = set.weights().iter().fold(0.0, |sum, &weight| sum + weight);
        let bag = self.bag();
        #[allow(
            clippy::cast_precision_loss,
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "a count of rows, floored at a share of itself"
        )]
        let rows = (set.labels().len() as f64 * bag).floor() as u64;
        let weight = total_weight * bag;
        let min_rows = 2 * u64::from(self.min_data_in_leaf);
        let min_weight = 2.0 * self.min_sum_hessian_in_leaf;

        if rows < min_rows || weight < min_weight * (1.0 - SPLIT_TOLERANCE) {
            // LightGBM draws each row into a bag by chance, so a bag larger than average can split
            let (outcome, held, raise) = if bag < 1.0 {
                (
                    "most of LightGBM's trees cannot split any leaf",
                    format!("a bag of bagging_fraction={bag} holds on average"),
                    ", raise bagging_fraction",
                )
            } else {
                (
                    "LightGBM cannot split any leaf and will fit a constant model",
                    "the set holds".to_string(),
                    "",
                )
            };
            log::warn!(
                "{outcome}: {held} {rows} rows \
                 (need at least {min_rows} for min_data_in_leaf={}) weighing {weight:.2} \
                 horizons (need at least {min_weight:.2} for min_sum_hessian_in_leaf={}); lower \
                 min_sum_hessian_in_leaf or min_data_in_leaf{raise}, or lengthen window",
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

    #[rstest]
    #[case::lambda_l2_below_nought(LightGbmConfig::builder().lambda_l2(-1.0).build(), "lambda_l2")]
    #[case::lambda_l2_not_a_number(LightGbmConfig::builder().lambda_l2(f64::NAN).build(), "lambda_l2")]
    #[case::lambda_l2_infinite(
        LightGbmConfig::builder().lambda_l2(f64::INFINITY).build(),
        "lambda_l2"
    )]
    #[case::bagging_fraction_of_nought(
        LightGbmConfig::builder().bagging_fraction(0.0).bagging_freq(1).build(),
        "bagging_fraction"
    )]
    #[case::bagging_fraction_above_1(
        LightGbmConfig::builder().bagging_fraction(1.5).bagging_freq(1).build(),
        "bagging_fraction"
    )]
    #[case::bagging_fraction_not_a_number(
        LightGbmConfig::builder().bagging_fraction(f64::NAN).bagging_freq(1).build(),
        "bagging_fraction"
    )]
    #[case::bagging_fraction_at_no_bagging_freq(
        LightGbmConfig::builder().bagging_fraction(0.8).build(),
        "bagging_freq"
    )]
    #[case::min_gain_to_split_below_nought(
        LightGbmConfig::builder().min_gain_to_split(-0.5).build(),
        "min_gain_to_split"
    )]
    #[case::min_gain_to_split_not_a_number(
        LightGbmConfig::builder().min_gain_to_split(f64::NAN).build(),
        "min_gain_to_split"
    )]
    #[case::min_gain_to_split_infinite(
        LightGbmConfig::builder().min_gain_to_split(f64::INFINITY).build(),
        "min_gain_to_split"
    )]
    #[case::max_depth_of_nought(LightGbmConfig::builder().max_depth(0).build(), "max_depth")]
    #[case::huber_alpha_of_nought(huber(0.0), "alpha")]
    #[case::huber_alpha_below_nought(huber(-2.0), "alpha")]
    #[case::huber_alpha_not_a_number(huber(f64::NAN), "alpha")]
    #[case::huber_alpha_infinite(huber(f64::INFINITY), "alpha")]
    fn a_regularization_or_objective_setting_lightgbm_would_not_honor_is_refused(
        #[case] config: LightGbmConfig,
        #[case] setting: &str,
    ) {
        let err = config.validate().unwrap_err().to_string();

        assert!(err.contains(setting), "{err}");
    }

    #[rstest]
    #[case::defaults(LightGbmConfig::builder().build())]
    #[case::each_setting_at_its_bound(
        LightGbmConfig::builder()
            .lambda_l2(0.0)
            .bagging_fraction(1.0)
            .min_gain_to_split(0.0)
            .max_depth(1)
            .build()
    )]
    #[case::bagging(LightGbmConfig::builder().bagging_fraction(0.8).bagging_freq(1).build())]
    #[case::a_bagging_freq_drawing_no_bag(LightGbmConfig::builder().bagging_freq(5).build())]
    #[case::extra_trees(LightGbmConfig::builder().extra_trees(true).build())]
    #[case::huber(huber(2.0))]
    fn a_setting_lightgbm_honors_is_taken(#[case] config: LightGbmConfig) {
        config.validate().unwrap();
    }

    fn huber(alpha: f64) -> LightGbmConfig {
        LightGbmConfig::builder()
            .objective(LightGbmObjective::Huber { alpha })
            .build()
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
    ///
    /// Under Huber's loss LightGBM's hessian is each row's weight too (`RegressionHuberLoss`), so
    /// the leaf counts horizons alike; an `alpha` of 2, past every error of these labels of 0 and
    /// 1, leaves the gradients those of L2 and the predictions with them.
    #[rstest]
    fn min_sum_hessian_in_leaf_controls_splits_on_weighted_rows_independently_of_raw_rows(
        #[values(LightGbmObjective::L2, LightGbmObjective::Huber { alpha: 2.0 })]
        objective: LightGbmObjective,
        #[values(
            (4.0, 1.0 - 0.5 * 0.95_f64.powi(100), 0.5 * 0.95_f64.powi(100)),
            (6.0, 0.5, 0.5)
        )]
        (min_sum_hessian_in_leaf, below, above): (f64, f64, f64),
    ) {
        let config = LightGbmConfig::builder()
            .min_sum_hessian_in_leaf(min_sum_hessian_in_leaf)
            .objective(objective)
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

        // A bag of 0.8 of 100 rows of 0.1 weighs 8.0 horizons on average (< 2 * 4.5), where the
        // set's 10.0 would split
        let bagged_light = LightGbmConfig::builder()
            .min_sum_hessian_in_leaf(4.5)
            .bagging_fraction(0.8)
            .bagging_freq(1)
            .build();
        LearnerConfig::LightGbm(bagged_light)
            .fit(&halves_of(100, 0.1))
            .unwrap();
        let lines = crate::log_capture::lines();
        assert_eq!(lines.len(), 3, "{lines:?}");
        assert!(
            lines[2].contains("bagging_fraction=0.8")
                && lines[2].contains("8.00")
                && lines[2].contains("min_sum_hessian_in_leaf")
                && lines[2].contains("most of LightGBM's trees")
                && !lines[2].contains("constant"),
            "{lines:?}"
        );

        // A bag of 0.7 of 50 rows holds 35 (< 2 * 20), where the set's 50 would split
        let bagged_few = LightGbmConfig::builder()
            .min_sum_hessian_in_leaf(4.0)
            .bagging_fraction(0.7)
            .bagging_freq(1)
            .build();
        LearnerConfig::LightGbm(bagged_few)
            .fit(&halves_of(50, 1.0))
            .unwrap();
        let lines = crate::log_capture::lines();
        assert_eq!(lines.len(), 4, "{lines:?}");
        assert!(
            lines[3].contains("bagging_fraction=0.7")
                && lines[3].contains("35 rows")
                && lines[3].contains("min_data_in_leaf")
                && lines[3].contains("most of LightGBM's trees")
                && !lines[3].contains("constant"),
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

    /// Each leaf of `step`'s 300 rows steps `300 / (300 + lambda_l2)` of its unpenalized step, so
    /// at a `lambda_l2` of 300 each round takes 2.5% off what is left of each step, not 5%.
    #[rstest]
    #[case::unpenalized(0.0, 0.95)]
    #[case::penalized_by_a_leafs_hessian(300.0, 0.975)]
    fn lambda_l2_shrinks_each_leafs_step_by_its_hessian(#[case] lambda_l2: f64, #[case] left: f64) {
        let config = LightGbmConfig::builder().lambda_l2(lambda_l2).build();

        let model = LearnerConfig::LightGbm(config).fit(&step()).unwrap();

        let left = 1.5 * left.powi(100);
        for (value, expected) in [(0.2, 2.0 - left), (0.7, -1.0 + left)] {
            let predicted = model.predict(&[value]).unwrap();
            assert!((predicted - expected).abs() < 1e-6, "{value}: {predicted}");
        }
    }

    /// The first round's split of `halves` gains 75: its 150 rows a side are off the mean of 0.5
    /// by 0.5 each, `2 * 75^2 / 150`. Under a `min_gain_to_split` of 70 that split is made, and the
    /// second round's, gaining `75 * 0.95^2`, is not, which ends the boosting at one step of 5%
    /// of 0.5; under 80 none is made and the model predicts the mean.
    #[rstest]
    #[case::the_first_split_made(70.0, 0.525, 0.475)]
    #[case::no_split_made(80.0, 0.5, 0.5)]
    fn min_gain_to_split_refuses_a_split_gaining_less(
        #[case] min_gain_to_split: f64,
        #[case] below: f64,
        #[case] above: f64,
    ) {
        let config = LightGbmConfig::builder()
            .min_sum_hessian_in_leaf(100.0)
            .min_gain_to_split(min_gain_to_split)
            .build();

        let model = LearnerConfig::LightGbm(config).fit(&halves()).unwrap();

        for (value, expected) in [(0.2, below), (0.7, above)] {
            let predicted = model.predict(&[value]).unwrap();
            assert!((predicted - expected).abs() < 1e-6, "{value}: {predicted}");
        }
    }

    /// 150 rows in each quadrant of two features, labeled 1 where both are low and 0 elsewhere.
    fn both_low() -> TrainingSet {
        let mut features = vec![];
        let mut labels = vec![];

        for i in 0..600_u32 {
            let (first, second) = (
                if i % 2 == 0 { 0.2 } else { 0.7 },
                if i % 4 < 2 { 0.2 } else { 0.7 },
            );
            features.extend([first, second]);
            labels.push(if first < 0.5 && second < 0.5 {
                1.0
            } else {
                0.0
            });
        }
        TrainingSet::new(2, features, labels).unwrap()
    }

    /// A tree of depth 1 splits on one feature, so trees of it sum a function of each feature and
    /// their predictions hold no interaction: `f(low, low) - f(low, high) - f(high, low) +
    /// f(high, high)` is nought. Deeper trees learn the quadrant of both low, an interaction of 1.
    #[rstest]
    #[case::of_stumps(Some(1), 0.0, 1e-9)]
    #[case::unbounded(None, 1.0, 0.1)]
    fn max_depth_bounds_the_depth_of_each_tree(
        #[case] max_depth: Option<u32>,
        #[case] interaction: f64,
        #[case] tolerance: f64,
    ) {
        let config = LightGbmConfig::builder()
            .min_sum_hessian_in_leaf(100.0)
            .maybe_max_depth(max_depth)
            .build();

        let model = LearnerConfig::LightGbm(config).fit(&both_low()).unwrap();

        let f = |first, second| model.predict(&[first, second]).unwrap();
        let fitted = f(0.2, 0.2) - f(0.2, 0.7) - f(0.7, 0.2) + f(0.7, 0.7);
        assert!((fitted - interaction).abs() < tolerance, "{fitted}");
    }

    /// 300 rows at each of two values: at the lower, labels of 0 but for 3 of 50R, and at the
    /// upper, labels of -1. The boosting starts from the mean, -0.25. The upper's rows err within
    /// 1 throughout, so each round takes 5% off their error under either loss. Under L2 the lower
    /// is boosted towards its mean, 0.5. Under Huber's loss of an `alpha` of 1 the 3 outliers'
    /// gradients are held to 1, so each round steps 5% of `(297 s - 3) / 300` from `s`, towards
    /// `3 / 297` at `1 - 0.05 * 297 / 300` a round.
    #[rstest]
    #[case::l2(LightGbmObjective::L2, 0.5 - 0.75 * 0.95_f64.powi(100))]
    #[case::huber(
        LightGbmObjective::Huber { alpha: 1.0 },
        (-0.25_f64 - 3.0 / 297.0).mul_add((1.0_f64 - 0.0495).powi(100), 3.0 / 297.0)
    )]
    fn huber_holds_outliers_to_alpha_where_l2_follows_them(
        #[case] objective: LightGbmObjective,
        #[case] lower: f64,
    ) {
        let features: Vec<f64> = (0..600_u32)
            .map(|i| if i % 2 == 0 { 0.2 } else { 0.7 })
            .collect();
        let labels = (0..600_u32)
            .map(|i| match (i % 2, i) {
                (0, 0 | 200 | 400) => 50.0,
                (0, _) => 0.0,
                _ => -1.0,
            })
            .collect();
        let set = TrainingSet::new(1, features, labels).unwrap();
        let config = LightGbmConfig::builder().objective(objective).build();

        let model = LearnerConfig::LightGbm(config).fit(&set).unwrap();

        let upper = -1.0 + 0.75 * 0.95_f64.powi(100);
        for (value, expected) in [(0.2, lower), (0.7, upper)] {
            let predicted = model.predict(&[value]).unwrap();
            assert!((predicted - expected).abs() < 1e-5, "{value}: {predicted}");
        }
    }

    /// The seed reaches each of LightGBM's draws: of the features, of the bags and of the extra
    /// trees' thresholds.
    #[rstest]
    #[case::features(|seed| LightGbmConfig::builder().feature_fraction(0.5).seed(seed).build())]
    #[case::bags(|seed| {
        LightGbmConfig::builder()
            .bagging_fraction(0.8)
            .bagging_freq(1)
            .seed(seed)
            .build()
    })]
    #[case::extra_trees(|seed| LightGbmConfig::builder().extra_trees(true).seed(seed).build())]
    fn the_seed_reaches_lightgbm(#[case] drawing: fn(u32) -> LightGbmConfig) {
        let fit = |seed| {
            let config = drawing(seed);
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
