//! PerpetualBooster trains gradient-boosted trees on squared loss, or on a Huber loss where set. It
//! stops at a budget, not at tuned settings. The budget stands in for LightGBM's settings, which PerpetualBooster has no
//! equivalent of.

use anyhow::Context;
use perpetual::{Matrix, PerpetualBooster, booster::config::BoosterIO, objective::Objective};
use serde::{Deserialize, Serialize};

use super::{Learner, Predictor, SavedModel, TrainingSet};

/// PerpetualBooster's settings, named and meant as in the library.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, bon::Builder)]
#[serde(deny_unknown_fields)]
pub struct PerpetualConfig {
    /// The memory a fit may take, in GB.
    ///
    /// Required, because unbounded a fit grows past 8 GB on a modest set. Zero or less makes the
    /// library panic, so it is refused.
    pub memory_limit: f32,
    /// How far boosting goes, above nought. A higher budget fits more and finer trees.
    #[serde(default = "default_budget")]
    #[builder(default = default_budget())]
    pub budget: f32,
    /// The most boosting rounds, applied below the budget's own stop. No limit if unset.
    pub iteration_limit: Option<usize>,
    /// The seed for every draw.
    #[serde(default = "default_seed")]
    #[builder(default = default_seed())]
    pub seed: u64,
    /// The loss the trees are grown on.
    ///
    /// Left at its default it is out of the learner's JSON, so the model set key
    /// (`store::level_settings`) of a config that does not set it stays as it was.
    #[serde(default, skip_serializing_if = "PerpetualObjective::is_squared_loss")]
    #[builder(default)]
    pub objective: PerpetualObjective,
}

/// The loss PerpetualBooster's trees are grown on, named as perpetual's `Objective` names it and
/// set as `objective = "squared_loss"` or `objective = { huber_loss = { delta = 2.0 } }`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum PerpetualObjective {
    /// Squared error: the trees fit each row's expected label.
    #[default]
    SquaredLoss,
    /// Huber's loss: squared within `delta` of the label and linear beyond, boosted from the
    /// labels' weighted median.
    ///
    /// The trees no longer fit the expected label where the labels' tails are skewed: a fat tail
    /// on one side is clipped and its mean lost.
    HuberLoss {
        /// The distance from the label, in the label's units, beyond which the loss is linear,
        /// above nought.
        delta: f64,
    },
    /// Huber's loss at a `delta` of the `quantile` of the rows' absolute errors, drawn again at
    /// each round.
    AdaptiveHuberLoss {
        /// The quantile of the absolute errors that sets `delta`, strictly between nought and 1.
        quantile: f64,
    },
}

impl PerpetualObjective {
    const fn is_squared_loss(&self) -> bool {
        matches!(self, Self::SquaredLoss)
    }

    const fn objective(self) -> Objective {
        match self {
            Self::SquaredLoss => Objective::SquaredLoss,
            Self::HuberLoss { delta } => Objective::HuberLoss { delta: Some(delta) },
            Self::AdaptiveHuberLoss { quantile } => Objective::AdaptiveHuberLoss {
                quantile: Some(quantile),
            },
        }
    }

    /// Whether a booster's `objective` is this loss, its parameter to the bit.
    fn is(self, objective: &Objective) -> bool {
        match (self, objective) {
            (Self::SquaredLoss, Objective::SquaredLoss) => true,
            (Self::HuberLoss { delta }, Objective::HuberLoss { delta: Some(saved) }) => {
                delta.to_bits() == saved.to_bits()
            }
            (
                Self::AdaptiveHuberLoss { quantile },
                Objective::AdaptiveHuberLoss {
                    quantile: Some(saved),
                },
            ) => quantile.to_bits() == saved.to_bits(),
            _ => false,
        }
    }
}

const fn default_budget() -> f32 {
    0.5
}

const fn default_seed() -> u64 {
    1
}

/// The metadata key for the row width of a saved model. PerpetualBooster does not record the width.
const WIDTH: &str = "width";

impl PerpetualConfig {
    /// Checks the settings PerpetualBooster would panic on or not honor.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - `memory_limit` or `budget` is not a positive finite number.
    /// - A Huber `delta` is not a positive finite number.
    /// - An adaptive Huber `quantile` is not a finite number strictly between nought and 1.
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.memory_limit.is_finite() && self.memory_limit > 0.0,
            "a memory limit of {} GB leaves PerpetualBooster nothing to fit in",
            self.memory_limit
        );
        anyhow::ensure!(
            self.budget.is_finite() && self.budget > 0.0,
            "budget {} is not a positive finite number",
            self.budget
        );

        match self.objective {
            PerpetualObjective::SquaredLoss => {}
            PerpetualObjective::HuberLoss { delta } => anyhow::ensure!(
                delta.is_finite() && delta > 0.0,
                "the huber_loss objective's delta {delta} is not a positive finite number"
            ),
            PerpetualObjective::AdaptiveHuberLoss { quantile } => anyhow::ensure!(
                quantile.is_finite() && quantile > 0.0 && quantile < 1.0,
                "the adaptive_huber_loss objective's quantile {quantile} is not a finite number \
                 strictly between 0 and 1"
            ),
        }
        Ok(())
    }

    /// Builds a booster of the objective's loss.
    ///
    /// It fits on one thread, as LightGBM does, so results do not depend on the cores. Its splits
    /// give missing values a branch of their own.
    fn booster(&self) -> PerpetualBooster {
        PerpetualBooster::default()
            .set_objective(self.objective.objective())
            .set_budget(self.budget)
            .set_memory_limit(Some(self.memory_limit))
            .set_iteration_limit(self.iteration_limit)
            .set_seed(self.seed)
            .set_num_threads(Some(1))
            .set_create_missing_branch(true)
    }
}

impl Learner for PerpetualConfig {
    fn fit(&self, set: &TrainingSet) -> anyhow::Result<Box<dyn Predictor>> {
        // A config built in code reaches here unchecked, and the library panics on some settings
        self.validate()?;
        let width = set.width();
        let rows: Vec<&[f64]> = set.rows().collect();

        // PerpetualBooster reads a matrix column by column
        let columns: Vec<f64> = (0..width)
            .flat_map(|column| rows.iter().map(move |row| row[column]))
            .collect();
        let mut booster = self.booster();
        booster.fit(
            &Matrix::new(&columns, rows.len(), width),
            set.labels(),
            Some(set.weights()),
            None,
        )?;
        booster.insert_metadata(WIDTH.to_string(), width.to_string());
        Ok(Box::new(Perpetual::new(booster, self.objective)?))
    }

    fn load(&self, saved: &SavedModel) -> anyhow::Result<Box<dyn Predictor>> {
        let booster = PerpetualBooster::from_json(saved.as_str())
            .context("not a saved PerpetualBooster model")?;
        Ok(Box::new(Perpetual::new(booster, self.objective)?))
    }
}

struct Perpetual {
    booster: PerpetualBooster,
    width: usize,
}

impl Perpetual {
    /// Wraps `booster`, refusing one of another loss than `objective`.
    fn new(booster: PerpetualBooster, objective: PerpetualObjective) -> anyhow::Result<Self> {
        let width = booster
            .metadata
            .get(WIDTH)
            .ok_or_else(|| anyhow::anyhow!("a PerpetualBooster model without its width"))?
            .parse()
            .context("the width of a PerpetualBooster model")?;
        anyhow::ensure!(width > 0, "a PerpetualBooster model without features");
        anyhow::ensure!(
            objective.is(&booster.cfg.objective),
            "a PerpetualBooster model of a loss other than the learner's {objective:?}"
        );
        Ok(Self { booster, width })
    }
}

impl Predictor for Perpetual {
    fn width(&self) -> usize {
        self.width
    }

    fn predict(&self, row: &[f64]) -> anyhow::Result<f64> {
        let matrix = Matrix::new(row, 1, self.width);
        Ok(self.booster.predict(&matrix, false)[0])
    }

    fn save(&self) -> anyhow::Result<SavedModel> {
        Ok(SavedModel::from(self.booster.json_dump()?))
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::model::learner::LearnerConfig;

    fn config() -> PerpetualConfig {
        PerpetualConfig::builder().memory_limit(1.0).build()
    }

    fn missing_is_one() -> TrainingSet {
        let mut features = Vec::new();
        let mut labels = Vec::new();

        for i in 0..300_u32 {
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

    /// A model blind to the missing feature predicts the mean label, a third, for every row.
    #[rstest]
    fn a_missing_feature_is_learned_apart_from_every_value() {
        let model = LearnerConfig::Perpetual(config())
            .fit(&missing_is_one())
            .unwrap();
        let mean = 1.0 / 3.0;
        assert!(model.predict(&[f64::NAN, 4.0]).unwrap() > mean);
        for value in [0.0, 0.5, 1.0] {
            assert!(model.predict(&[value, 4.0]).unwrap() < mean, "{value}");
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
    fn a_step_of_real_labels_is_learned_on_its_squared_loss() {
        let model = LearnerConfig::Perpetual(config()).fit(&step()).unwrap();
        for (value, expected) in [(0.2, 2.0), (0.7, -1.0)] {
            let predicted = model.predict(&[value]).unwrap();
            assert!((predicted - expected).abs() < 0.01, "{value}: {predicted}");
        }
    }

    /// One feature of one value leaves nothing to split on: the model predicts the weighted mean of
    /// the labels, `(300 * 2 - 300 * 0.5) / (300 * 1.5) = 1` with the -1s weighing half, where the
    /// unweighted mean is 0.5.
    #[rstest]
    #[case::unweighted(1.0, 0.5)]
    #[case::the_losses_weighing_half(0.5, 1.0)]
    fn a_set_of_one_value_predicts_the_weighted_mean_of_its_labels(
        #[case] loss_weight: f64,
        #[case] mean: f64,
    ) {
        let labels: Vec<f64> = (0..600)
            .map(|i| if i % 2 == 0 { 2.0 } else { -1.0 })
            .collect();
        let weights = labels
            .iter()
            .map(|&label| if label > 0.0 { 1.0 } else { loss_weight })
            .collect();
        let set = TrainingSet::weighted(1, vec![0.5; 600], labels, weights).unwrap();

        let model = LearnerConfig::Perpetual(config()).fit(&set).unwrap();

        let predicted = model.predict(&[0.5]).unwrap();
        assert!((predicted - mean).abs() < 1e-6, "{predicted}");
    }

    /// Pins that PerpetualBooster's budget stops boosting where it would whatever the scale of the
    /// sample weights. In perpetual 3.0.0-rc.2, `fit_trees` averages the weighted squared loss over
    /// the rows (`src/booster/core.rs:2370`), and each tree's target loss decrement is that
    /// average times a factor of the budget (`base_target_loss_decrement`, `core.rs:1812`, through
    /// `adaptive_target_loss_decrement`, `core.rs:1824`, called at `core.rs:2512`). A tree stops
    /// growing once its own weighted loss decrement, averaged over the rows, passes that target
    /// (`src/tree/core.rs:260`), so scaling every weight scales both sides alike.
    ///
    /// `PerpetualConfig::fit` relies on it: it passes the set's weights, the rows' uniqueness
    /// (`model::spans`) not rescaled, as `sample_weight`, and rows overlapping 45 at a time, of
    /// `1/45` each, are to be boosted as rows of weight 1 are, not stopped near their mean.
    ///
    /// 900 rows of `2 x - 3 y` and noise of ±1 hold 20 horizons. Their mean label is -0.5, and
    /// their expected label is 1 at `(0.8, 0.2)` and -2 at `(0.2, 0.8)`. How near a fit comes to
    /// those depends on the draws and the trees, so the model is held to past the midpoints, 0.25
    /// and -1.25: boosted at least half way from the mean.
    #[rstest]
    #[case::at_the_default_budget(0.5)]
    #[case::at_a_budget_of_1(1.0)]
    fn drift_perpetual_boosts_rows_of_small_weights_past_their_mean(#[case] budget: f32) {
        let mut rng = fastrand::Rng::with_seed(0x5eed);
        let mut features = vec![];
        let mut labels = vec![];

        for _ in 0..900 {
            let row = [rng.f64(), rng.f64(), rng.f64()];
            labels.push(2.0f64.mul_add(row[0], -3.0 * row[1]) + 2.0 * (rng.f64() - 0.5));
            features.extend(row);
        }
        let set = TrainingSet::weighted(3, features, labels, vec![1.0 / 45.0; 900]).unwrap();
        let config = PerpetualConfig::builder()
            .memory_limit(1.0)
            .budget(budget)
            .build();

        let model = LearnerConfig::Perpetual(config).fit(&set).unwrap();

        let (high, low) = (
            model.predict(&[0.8, 0.2, 0.5]).unwrap(),
            model.predict(&[0.2, 0.8, 0.5]).unwrap(),
        );
        assert!(high > 0.25 && low < -1.25, "{high}, {low}");
    }

    #[rstest]
    #[case::of_nought(0.0, "0 GB")]
    #[case::below_nought(-1.0, "-1 GB")]
    fn a_memory_limit_of_nothing_is_refused_at_fit(#[case] memory_limit: f32, #[case] limit: &str) {
        let config = PerpetualConfig::builder()
            .memory_limit(memory_limit)
            .build();

        let err = LearnerConfig::Perpetual(config)
            .fit(&missing_is_one())
            .unwrap_err()
            .to_string();

        assert!(err.contains(limit), "{err}");
    }

    fn at(objective: PerpetualObjective) -> PerpetualConfig {
        PerpetualConfig::builder()
            .memory_limit(1.0)
            .objective(objective)
            .build()
    }

    /// A config is checked as it loads, before any fit.
    #[rstest]
    #[case::a_memory_limit_of_nought(PerpetualConfig::builder().memory_limit(0.0).build(), "0 GB")]
    #[case::a_memory_limit_not_a_number(
        PerpetualConfig::builder().memory_limit(f32::NAN).build(),
        "NaN GB"
    )]
    #[case::a_memory_limit_infinite(
        PerpetualConfig::builder().memory_limit(f32::INFINITY).build(),
        "inf GB"
    )]
    #[case::a_budget_of_nought(PerpetualConfig::builder().memory_limit(1.0).budget(0.0).build(), "budget")]
    #[case::a_budget_below_nought(
        PerpetualConfig::builder().memory_limit(1.0).budget(-0.5).build(),
        "budget"
    )]
    #[case::a_budget_not_a_number(
        PerpetualConfig::builder().memory_limit(1.0).budget(f32::NAN).build(),
        "budget"
    )]
    #[case::a_huber_delta_of_nought(at(PerpetualObjective::HuberLoss { delta: 0.0 }), "delta")]
    #[case::a_huber_delta_below_nought(at(PerpetualObjective::HuberLoss { delta: -1.0 }), "delta")]
    #[case::a_huber_delta_not_a_number(at(PerpetualObjective::HuberLoss { delta: f64::NAN }), "delta")]
    #[case::a_huber_delta_infinite(
        at(PerpetualObjective::HuberLoss { delta: f64::INFINITY }),
        "delta"
    )]
    #[case::an_adaptive_quantile_of_nought(
        at(PerpetualObjective::AdaptiveHuberLoss { quantile: 0.0 }),
        "quantile"
    )]
    #[case::an_adaptive_quantile_of_1(
        at(PerpetualObjective::AdaptiveHuberLoss { quantile: 1.0 }),
        "quantile"
    )]
    #[case::an_adaptive_quantile_not_a_number(
        at(PerpetualObjective::AdaptiveHuberLoss { quantile: f64::NAN }),
        "quantile"
    )]
    fn a_setting_perpetual_would_not_honor_is_refused_at_load(
        #[case] config: PerpetualConfig,
        #[case] setting: &str,
    ) {
        let err = LearnerConfig::Perpetual(config)
            .validate()
            .unwrap_err()
            .to_string();

        assert!(err.contains(setting), "{err}");
    }

    #[rstest]
    #[case::defaults(config())]
    #[case::huber(at(PerpetualObjective::HuberLoss { delta: 2.0 }))]
    #[case::adaptive_huber(at(PerpetualObjective::AdaptiveHuberLoss { quantile: 0.9 }))]
    fn a_setting_perpetual_honors_is_taken(#[case] config: PerpetualConfig) {
        LearnerConfig::Perpetual(config).validate().unwrap();
    }

    /// One feature of one value leaves nothing to split on. 597 labels of 0 and 3 of 50R have a
    /// mean of 0.25R, which squared loss predicts; Huber's loss boosts from their median, 0, and
    /// its M-estimate at a `delta` of 1, `3 / 597`, stays within 0.01R of it.
    #[rstest]
    #[case::squared_loss(PerpetualObjective::SquaredLoss, 0.25, 1e-6)]
    #[case::huber_loss(PerpetualObjective::HuberLoss { delta: 1.0 }, 0.0, 0.01)]
    fn huber_loss_holds_outliers_off_where_squared_loss_follows_them(
        #[case] objective: PerpetualObjective,
        #[case] expected: f64,
        #[case] tolerance: f64,
    ) {
        let labels: Vec<f64> = (0..600)
            .map(|i| if i % 200 == 0 { 50.0 } else { 0.0 })
            .collect();
        let set = TrainingSet::new(1, vec![0.5; 600], labels).unwrap();

        let model = LearnerConfig::Perpetual(at(objective)).fit(&set).unwrap();

        let predicted = model.predict(&[0.5]).unwrap();
        assert!((predicted - expected).abs() < tolerance, "{predicted}");
    }

    /// A model loads only by a learner of its loss, its parameter included.
    #[rstest]
    #[case::huber_by_squared_loss(PerpetualObjective::HuberLoss { delta: 2.0 }, PerpetualObjective::SquaredLoss)]
    #[case::squared_by_huber_loss(PerpetualObjective::SquaredLoss, PerpetualObjective::HuberLoss { delta: 2.0 })]
    #[case::huber_by_another_delta(
        PerpetualObjective::HuberLoss { delta: 2.0 },
        PerpetualObjective::HuberLoss { delta: 1.0 }
    )]
    #[case::adaptive_by_huber_loss(
        PerpetualObjective::AdaptiveHuberLoss { quantile: 0.9 },
        PerpetualObjective::HuberLoss { delta: 0.9 }
    )]
    fn a_model_of_another_loss_is_refused_at_load(
        #[case] fitted: PerpetualObjective,
        #[case] loading: PerpetualObjective,
    ) {
        let saved = LearnerConfig::Perpetual(at(fitted))
            .fit(&step())
            .unwrap()
            .save()
            .unwrap();

        let err = LearnerConfig::Perpetual(at(loading))
            .load(&saved)
            .unwrap_err()
            .to_string();

        assert!(err.contains(&format!("{loading:?}")), "{err}");
    }

    // PerpetualBooster draws only on a large set, where each tree fits a sample of the rows, and
    // 50,000 rows of 6 features are a large set.
    #[rstest]
    fn the_seed_reaches_perpetual() {
        let set = TrainingSet::new(
            6,
            (0..300_000_u32)
                .map(|i| f64::from((i * 7919) % 101) / 100.0)
                .collect(),
            (0..50_000_u32)
                .map(|i| if (i * 31) % 7 < 3 { 1.0 } else { 0.0 })
                .collect(),
        )
        .unwrap();
        let fit = |seed| {
            let config = PerpetualConfig::builder()
                .memory_limit(1.0)
                .iteration_limit(3)
                .seed(seed)
                .build();
            let model = LearnerConfig::Perpetual(config).fit(&set).unwrap();
            model
                .predict(&[0.2, 0.5, 0.7, 0.1, 0.9, 0.4])
                .unwrap()
                .to_bits()
        };
        assert_ne!(fit(1), fit(2));
    }
}
