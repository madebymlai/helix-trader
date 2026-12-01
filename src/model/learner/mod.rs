//! The model port. A learner fits a model on a training set or loads a saved one, and the model
//! predicts and saves.
//!
//! Each model library is an adapter behind the port. A variant of `LearnerConfig` chooses it, in
//! the learner section of a strategy's TOML (`kind` names the adapter). Adding a library takes one
//! adapter module and one variant. The adapters:
//!
//! - `lightgbm`: gradient-boosted trees under L2 regression, with defaults regularized for a weak
//!   signal, or under Huber's loss where its `objective` says so.
//! - `perpetual`: gradient-boosted trees on squared loss, or a Huber loss where its `objective`
//!   says so, stopped by a budget. It needs a memory limit, fits far slower than LightGBM and
//!   saves models many times larger.
//! - `ridge`: a line on the standardized features under an L2 penalty, on squared error or Huber's
//!   loss, helix's own with no library.
//! - `baseline`: the training mean, the benchmark every score is read against.
//! - `fake`: the row's first feature, to steer predictions in tests. It is behind the
//!   `test-support` feature.
//!
//! Labels are real values fitted on squared error, or on a Huber loss where a learner's
//! `objective` sets one, each row weighted by its weight in the set (`TrainingSet::weighted`),
//! which each adapter hands its library or, for Ridge, fits by itself. The model predicts a row's
//! expected label, or under a Huber loss a value its tails pull less, from features in the order
//! it was fitted on. NaN means missing in every adapter. The port, not the
//! adapter, checks a row's width before predicting. A wrong width is therefore an error, never a
//! library panic nor a prediction from shifted columns.
//!
//! A saved model is the adapter's own text, loaded back by the same learner config. Some libraries
//! do not save the same bytes twice, so the predictions tell whether a reload is faithful. Fitting
//! is deterministic: the same set and settings, seed included, give the same predictions to the
//! bit.
//!
//! `Model` is neither `Send` nor `Sync` (LightGBM's booster is neither), so a model stays on the
//! thread that loaded it.

mod baseline;
mod lightgbm;
mod perpetual;
mod ridge;

#[cfg(feature = "test-support")]
mod fake;

use std::fmt::Debug;

pub use lightgbm::{LightGbmConfig, LightGbmObjective};
pub use perpetual::{PerpetualConfig, PerpetualObjective};
pub use ridge::{RidgeConfig, RidgeObjective};
use serde::{Deserialize, Serialize};

/// The learner of a strategy's model, loaded from TOML.
///
/// An example is `learner = { kind = "lightgbm", num_iterations = 200 }`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum LearnerConfig {
    /// LightGBM, with its settings.
    #[serde(rename = "lightgbm")]
    LightGbm(LightGbmConfig),
    /// PerpetualBooster, with its settings.
    Perpetual(PerpetualConfig),
    /// A penalized line, with its settings.
    Ridge(RidgeConfig),
    /// The mean of the training labels for every row.
    Baseline {},
    /// The row's first feature, or the mean of the training labels where it is missing.
    ///
    /// Test support, behind the crate's `test-support` feature.
    #[cfg(feature = "test-support")]
    Fake {},
}

impl LearnerConfig {
    /// Checks the learner's settings.
    ///
    /// # Errors
    ///
    /// Returns an error if the settings are ones the learner would not honor (see
    /// `LightGbmConfig::validate`, `PerpetualConfig::validate` and `RidgeConfig::validate`).
    pub fn validate(&self) -> anyhow::Result<()> {
        match self {
            Self::LightGbm(config) => config.validate(),
            Self::Perpetual(config) => config.validate(),
            Self::Ridge(config) => config.validate(),
            Self::Baseline {} => Ok(()),
            #[cfg(feature = "test-support")]
            Self::Fake {} => Ok(()),
        }
    }

    /// Fits a model on `set`.
    ///
    /// It checks the settings by `validate` first, as a config load does, so a config built in
    /// code never reaches a library that would ignore a setting or panic on it. This is the one
    /// place a fit is checked: no learner's own fit validates.
    ///
    /// # Errors
    ///
    /// Returns an error if `validate` refuses the settings, or if the library fails to fit.
    pub fn fit(&self, set: &TrainingSet) -> anyhow::Result<Model> {
        self.validate()?;
        Ok(Model::new(self.kind(), self.learner().fit(set)?))
    }

    /// Loads a model this learner saved.
    ///
    /// # Errors
    ///
    /// Returns an error if `saved` is not a model of this learner's kind.
    pub fn load(&self, saved: &SavedModel) -> anyhow::Result<Model> {
        Ok(Model::new(self.kind(), self.learner().load(saved)?))
    }

    const fn kind(&self) -> &'static str {
        match self {
            Self::LightGbm(_) => "lightgbm",
            Self::Perpetual(_) => "perpetual",
            Self::Ridge(_) => "ridge",
            Self::Baseline {} => "baseline",
            #[cfg(feature = "test-support")]
            Self::Fake {} => "fake",
        }
    }

    fn learner(&self) -> &dyn Learner {
        match self {
            Self::LightGbm(config) => config,
            Self::Perpetual(config) => config,
            Self::Ridge(config) => config,
            Self::Baseline {} => &baseline::Baseline,
            #[cfg(feature = "test-support")]
            Self::Fake {} => &fake::Fake,
        }
    }
}

/// The rows a model is fitted on.
///
/// It holds features row by row, all of one width, and each row's label and weight.
#[derive(Debug, Clone, PartialEq)]
pub struct TrainingSet {
    width: usize,
    features: Vec<f64>,
    labels: Vec<f64>,
    weights: Vec<f64>,
}

impl TrainingSet {
    /// Returns a set of `labels.len()` rows of `width` features each, every row of weight 1.
    ///
    /// `features` holds the rows one after another. NaN marks a missing feature. The labels are
    /// fitted on the learner's loss (see the module doc).
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - There is no row.
    /// - `width` is zero.
    /// - `features` does not hold `width` features for each label.
    /// - A label is not a finite number.
    pub fn new(width: usize, features: Vec<f64>, labels: Vec<f64>) -> anyhow::Result<Self> {
        let weights = vec![1.0; labels.len()];
        Self::weighted(width, features, labels, weights)
    }

    /// Returns the set of `new`, each row's loss weighted by its one of `weights`.
    ///
    /// A weight is not rescaled: a row of weight `w` counts as `w` rows wherever a learner sums
    /// them, such as the leaf mass LightGBM holds to `min_sum_hessian_in_leaf`. LightGBM's
    /// `min_data_in_leaf` counts raw rows.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The set is one `new` refuses.
    /// - `weights` does not hold a weight for each label.
    /// - A weight is not a finite number above nought.
    pub fn weighted(
        width: usize,
        features: Vec<f64>,
        labels: Vec<f64>,
        weights: Vec<f64>,
    ) -> anyhow::Result<Self> {
        if let Some(label) = labels.iter().find(|label| !label.is_finite()) {
            anyhow::bail!("a label of {label} is not a finite number");
        }
        anyhow::ensure!(!labels.is_empty(), "a training set needs a row");
        anyhow::ensure!(width > 0, "a training set needs a feature");
        anyhow::ensure!(
            features.len() == width * labels.len(),
            "{} features are not {} rows of {width}",
            features.len(),
            labels.len()
        );
        anyhow::ensure!(
            weights.len() == labels.len(),
            "{} weights are not one for each of {} rows",
            weights.len(),
            labels.len()
        );

        if let Some(weight) = weights
            .iter()
            .find(|weight| !(weight.is_finite() && **weight > 0.0))
        {
            anyhow::bail!("a weight of {weight} is not a finite number above nought");
        }
        Ok(Self {
            width,
            features,
            labels,
            weights,
        })
    }

    /// Returns the number of features in each row.
    #[must_use]
    pub const fn width(&self) -> usize {
        self.width
    }

    fn rows(&self) -> impl Iterator<Item = &[f64]> {
        self.features.chunks_exact(self.width)
    }

    #[must_use]
    fn labels(&self) -> &[f64] {
        &self.labels
    }

    #[must_use]
    fn weights(&self) -> &[f64] {
        &self.weights
    }

    /// The weighted mean of the labels, `sum(w y) / sum(w)`.
    #[must_use]
    fn mean(&self) -> f64 {
        let weighted: f64 = self
            .labels
            .iter()
            .zip(&self.weights)
            .map(|(label, weight)| label * weight)
            .sum();
        weighted / self.weights.iter().sum::<f64>()
    }
}

/// A model as its adapter saved it.
///
/// It is text, loaded back by the learner config that fitted it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SavedModel(String);

impl SavedModel {
    /// Returns the saved text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<String> for SavedModel {
    fn from(text: String) -> Self {
        Self(text)
    }
}

/// A fitted or loaded model, which predicts on rows of its width.
pub struct Model {
    kind: &'static str,
    predictor: Box<dyn Predictor>,
}

impl Model {
    fn new(kind: &'static str, predictor: Box<dyn Predictor>) -> Self {
        Self { kind, predictor }
    }

    /// Returns the number of features in a row.
    #[must_use]
    pub fn width(&self) -> usize {
        self.predictor.width()
    }

    /// Returns the prediction on `row`, which is its expected label.
    ///
    /// NaN marks a missing feature.
    ///
    /// # Errors
    ///
    /// Returns an error if `row` does not have the model's width, or the library fails to predict.
    pub fn predict(&self, row: &[f64]) -> anyhow::Result<f64> {
        anyhow::ensure!(
            row.len() == self.width(),
            "a row of {} features, the {} model takes {}",
            row.len(),
            self.kind,
            self.width()
        );
        self.predictor.predict(row)
    }

    /// Returns the model as text, for the learner config that fitted it to load.
    ///
    /// # Errors
    ///
    /// Returns an error if the library fails to save.
    pub fn save(&self) -> anyhow::Result<SavedModel> {
        self.predictor.save()
    }
}

impl Debug for Model {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(Model))
            .field("kind", &self.kind)
            .field("width", &self.width())
            .finish()
    }
}

trait Learner {
    fn fit(&self, set: &TrainingSet) -> anyhow::Result<Box<dyn Predictor>>;

    fn load(&self, saved: &SavedModel) -> anyhow::Result<Box<dyn Predictor>>;
}

/// The model side of the port, one per adapter.
///
/// `predict` is given rows of `width` features only.
trait Predictor {
    fn width(&self) -> usize;

    fn predict(&self, row: &[f64]) -> anyhow::Result<f64>;

    fn save(&self) -> anyhow::Result<SavedModel>;
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    const ROWS: usize = 600;
    const WIDTH: usize = 4;

    fn uniform() -> impl FnMut() -> f64 {
        let mut state = 0x5eed_u64;
        move || {
            // splitmix64: a known, dependency-free generator
            state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            (z ^ (z >> 31)) as f64 / u64::MAX as f64
        }
    }

    fn with_missing(row: &[f64], missing: bool) -> impl Iterator<Item = f64> + '_ {
        row.iter().enumerate().map(move |(column, &value)| {
            if column == 2 && missing {
                f64::NAN
            } else {
                value
            }
        })
    }

    fn synthetic() -> TrainingSet {
        let mut uniform = uniform();
        let mut features = Vec::with_capacity(ROWS * WIDTH);
        let mut labels = Vec::with_capacity(ROWS);
        for _ in 0..ROWS {
            let row: Vec<f64> = (0..WIDTH).map(|_| uniform()).collect();
            let missing = uniform() < 0.1;
            let raised = if missing { 1.5 } else { 0.0 };
            labels.push(2.0 * row[0] - 3.0 * row[1] + 0.5 * uniform() + raised);
            features.extend(with_missing(&row, missing));
        }
        TrainingSet::new(WIDTH, features, labels).unwrap()
    }

    fn probes(set: &TrainingSet) -> Vec<Vec<f64>> {
        let mut rows: Vec<Vec<f64>> = set.rows().take(50).map(<[f64]>::to_vec).collect();
        rows.push(vec![f64::NAN; set.width()]);
        rows.push(vec![0.0; set.width()]);
        rows.push(vec![-3.0, 7.0, f64::NAN, 1e-300]);
        rows
    }

    fn predictions(model: &Model, rows: &[Vec<f64>]) -> Vec<u64> {
        rows.iter()
            .map(|row| model.predict(row).unwrap().to_bits())
            .collect()
    }

    fn others(learner: &LearnerConfig) -> Vec<LearnerConfig> {
        [
            LearnerConfig::LightGbm(LightGbmConfig::builder().build()),
            LearnerConfig::Perpetual(PerpetualConfig::builder().memory_limit(1.0).build()),
            LearnerConfig::Ridge(RidgeConfig::builder().build()),
            LearnerConfig::Baseline {},
            LearnerConfig::Fake {},
        ]
        .into_iter()
        .filter(|other| std::mem::discriminant(other) != std::mem::discriminant(learner))
        .collect()
    }

    /// The contract every adapter meets.
    ///
    /// `$name` names the adapter's models in the refusal of another adapter's saved model.
    macro_rules! contract {
        ($adapter:ident, $config:expr, $name:literal) => {
            mod $adapter {
                use rstest::rstest;

                use super::*;

                fn config() -> LearnerConfig {
                    $config
                }

                #[rstest]
                fn a_reloaded_model_predicts_bit_identically() {
                    let set = synthetic();
                    let model = config().fit(&set).unwrap();
                    let reloaded = config().load(&model.save().unwrap()).unwrap();
                    let rows = probes(&set);
                    assert_eq!(predictions(&reloaded, &rows), predictions(&model, &rows));
                }

                #[rstest]
                fn the_same_settings_fit_the_same_predictions() {
                    let set = synthetic();
                    let rows = probes(&set);
                    assert_eq!(
                        predictions(&config().fit(&set).unwrap(), &rows),
                        predictions(&config().fit(&set).unwrap(), &rows)
                    );
                }

                #[rstest]
                #[case::of_no_feature(0)]
                #[case::one_feature_short(WIDTH - 1)]
                #[case::one_feature_over(WIDTH + 1)]
                fn a_row_of_the_wrong_width_is_an_error(#[case] width: usize) {
                    let model = config().fit(&synthetic()).unwrap();

                    let err = model.predict(&vec![0.5; width]).unwrap_err().to_string();

                    assert!(err.contains(&format!("of {width} features")), "{err}");
                    assert!(err.contains(&format!("takes {WIDTH}")), "{err}");
                }

                #[rstest]
                fn a_reloaded_model_keeps_its_width() {
                    let set = synthetic();
                    let model = config().fit(&set).unwrap();
                    let reloaded = config().load(&model.save().unwrap()).unwrap();
                    assert_eq!(reloaded.width(), set.width());
                }

                #[rstest]
                fn a_model_saved_by_another_learner_is_refused() {
                    let set = synthetic();
                    for other in others(&config()) {
                        let saved = other.fit(&set).unwrap().save().unwrap();
                        let err = config().load(&saved).unwrap_err().to_string();
                        assert!(err.contains($name), "{other:?}: {err}");
                    }
                }
            }
        };
    }

    // Drawing features makes the fit depend on the seed, so the contract pins LightGBM's draws too
    contract!(
        lightgbm,
        LearnerConfig::LightGbm(LightGbmConfig::builder().feature_fraction(0.5).build()),
        "LightGBM"
    );
    // Bags and extra trees draw rows and thresholds, so the contract pins those draws too
    contract!(
        lightgbm_bagged_extra_trees,
        LearnerConfig::LightGbm(
            LightGbmConfig::builder()
                .min_sum_hessian_in_leaf(50.0)
                .lambda_l2(200.0)
                .bagging_fraction(0.8)
                .bagging_freq(1)
                .extra_trees(true)
                .build()
        ),
        "LightGBM"
    );
    contract!(
        lightgbm_huber,
        LearnerConfig::LightGbm(
            LightGbmConfig::builder()
                .objective(LightGbmObjective::Huber { alpha: 0.5 })
                .build()
        ),
        "LightGBM"
    );
    contract!(
        perpetual,
        LearnerConfig::Perpetual(PerpetualConfig::builder().memory_limit(1.0).build()),
        "PerpetualBooster"
    );
    contract!(
        perpetual_huber,
        LearnerConfig::Perpetual(
            PerpetualConfig::builder()
                .memory_limit(1.0)
                .objective(PerpetualObjective::HuberLoss { delta: 0.5 })
                .build()
        ),
        "PerpetualBooster"
    );
    contract!(
        ridge,
        LearnerConfig::Ridge(RidgeConfig::builder().build()),
        "ridge"
    );
    contract!(baseline, LearnerConfig::Baseline {}, "baseline");
    contract!(fake, LearnerConfig::Fake {}, "fake");

    /// A config built in code reaches `fit` without passing a config load, so `fit` checks it as
    /// the load does, before the library sees a setting it would ignore or panic on.
    #[rstest]
    #[case::lightgbm_bagging_fraction_at_no_bagging_freq(
        LearnerConfig::LightGbm(LightGbmConfig::builder().bagging_fraction(0.8).build()),
        "bagging_freq"
    )]
    #[case::perpetual_memory_limit_of_nought(
        LearnerConfig::Perpetual(PerpetualConfig::builder().memory_limit(0.0).build()),
        "0 GB"
    )]
    #[case::ridge_lambda_of_nought(
        LearnerConfig::Ridge(RidgeConfig::builder().lambda(0.0).build()),
        "lambda 0"
    )]
    fn a_setting_refused_at_load_is_refused_at_fit(
        #[case] learner: LearnerConfig,
        #[case] setting: &str,
    ) {
        let err = learner.fit(&synthetic()).unwrap_err().to_string();

        assert!(err.contains(setting), "{err}");
        assert_eq!(err, learner.validate().unwrap_err().to_string());
    }

    #[rstest]
    #[case::without_rows(2, vec![], vec![], &["needs a row"])]
    #[case::without_features(0, vec![], vec![1.0], &["needs a feature"])]
    #[case::with_a_short_row(2, vec![1.0, 2.0, 3.0], vec![1.0, -1.0], &["3 features", "2 rows of 2"])]
    #[case::with_a_label_not_a_number(1, vec![1.0, 2.0], vec![0.5, f64::NAN], &["NaN"])]
    #[case::with_an_infinite_label(1, vec![1.0, 2.0], vec![0.5, f64::INFINITY], &["inf"])]
    #[case::with_a_label_infinitely_low(1, vec![1.0, 2.0], vec![0.5, f64::NEG_INFINITY], &["-inf"])]
    fn a_set_is_refused_naming_its_fault(
        #[case] width: usize,
        #[case] features: Vec<f64>,
        #[case] labels: Vec<f64>,
        #[case] facts: &[&str],
    ) {
        let err = TrainingSet::new(width, features, labels)
            .unwrap_err()
            .to_string();

        for fact in facts {
            assert!(err.contains(fact), "{fact}: {err}");
        }
    }

    #[rstest]
    #[case::short_of_a_weight(vec![1.0], &["1 weights", "2 rows"])]
    #[case::of_a_weight_too_many(vec![1.0, 1.0, 1.0], &["3 weights", "2 rows"])]
    #[case::with_a_weight_of_nought(vec![1.0, 0.0], &["weight of 0"])]
    #[case::with_a_weight_below_nought(vec![-0.5, 1.0], &["weight of -0.5"])]
    #[case::with_a_weight_not_a_number(vec![f64::NAN, 1.0], &["weight of NaN"])]
    #[case::with_an_infinite_weight(vec![1.0, f64::INFINITY], &["weight of inf"])]
    fn a_weighted_set_is_refused_naming_its_faulty_weights(
        #[case] weights: Vec<f64>,
        #[case] facts: &[&str],
    ) {
        let err = TrainingSet::weighted(1, vec![1.0, 2.0], vec![0.5, -0.5], weights)
            .unwrap_err()
            .to_string();

        for fact in facts {
            assert!(err.contains(fact), "{fact}: {err}");
        }
    }

    #[derive(Debug, Deserialize)]
    struct Section {
        learner: LearnerConfig,
    }

    fn learner(toml: &str) -> anyhow::Result<LearnerConfig> {
        Ok(toml::from_str::<Section>(toml)?.learner)
    }

    #[rstest]
    #[case::lightgbm_with_defaults(
        r#"learner = { kind = "lightgbm", feature_fraction = 0.5 }"#,
        LearnerConfig::LightGbm(LightGbmConfig {
            num_iterations: 100,
            learning_rate: 0.05,
            num_leaves: 7,
            min_data_in_leaf: 20,
            min_sum_hessian_in_leaf: 200.0,
            feature_fraction: 0.5,
            lambda_l2: 0.0,
            bagging_fraction: 1.0,
            bagging_freq: 0,
            extra_trees: false,
            min_gain_to_split: 0.0,
            max_depth: None,
            objective: LightGbmObjective::L2,
            seed: 1,
        })
    )]
    #[case::lightgbm_setting_each_of_its_settings(
        r#"learner = { kind = "lightgbm", num_iterations = 300, learning_rate = 0.02, num_leaves = 15, min_data_in_leaf = 50, min_sum_hessian_in_leaf = 40.0 }"#,
        LearnerConfig::LightGbm(LightGbmConfig {
            num_iterations: 300,
            learning_rate: 0.02,
            num_leaves: 15,
            min_data_in_leaf: 50,
            min_sum_hessian_in_leaf: 40.0,
            feature_fraction: 1.0,
            lambda_l2: 0.0,
            bagging_fraction: 1.0,
            bagging_freq: 0,
            extra_trees: false,
            min_gain_to_split: 0.0,
            max_depth: None,
            objective: LightGbmObjective::L2,
            seed: 1,
        })
    )]
    #[case::lightgbm_setting_its_regularization_and_huber(
        r#"learner = { kind = "lightgbm", min_sum_hessian_in_leaf = 50.0, lambda_l2 = 200.0, bagging_fraction = 0.8, bagging_freq = 1, extra_trees = true, min_gain_to_split = 0.5, max_depth = 3, objective = { huber = { alpha = 2.0 } } }"#,
        LearnerConfig::LightGbm(LightGbmConfig {
            num_iterations: 100,
            learning_rate: 0.05,
            num_leaves: 7,
            min_data_in_leaf: 20,
            min_sum_hessian_in_leaf: 50.0,
            feature_fraction: 1.0,
            lambda_l2: 200.0,
            bagging_fraction: 0.8,
            bagging_freq: 1,
            extra_trees: true,
            min_gain_to_split: 0.5,
            max_depth: Some(3),
            objective: LightGbmObjective::Huber { alpha: 2.0 },
            seed: 1,
        })
    )]
    #[case::lightgbm_at_l2(
        r#"learner = { kind = "lightgbm", objective = "l2" }"#,
        LearnerConfig::LightGbm(LightGbmConfig::builder().build())
    )]
    #[case::perpetual_with_defaults(
        r#"learner = { kind = "perpetual", memory_limit = 2.5 }"#,
        LearnerConfig::Perpetual(PerpetualConfig {
            memory_limit: 2.5,
            budget: 0.5,
            iteration_limit: None,
            seed: 1,
            objective: PerpetualObjective::SquaredLoss,
        })
    )]
    #[case::perpetual_at_huber_loss(
        r#"learner = { kind = "perpetual", memory_limit = 1.0, objective = { huber_loss = { delta = 2.0 } } }"#,
        LearnerConfig::Perpetual(
            PerpetualConfig::builder()
                .memory_limit(1.0)
                .objective(PerpetualObjective::HuberLoss { delta: 2.0 })
                .build()
        )
    )]
    #[case::perpetual_at_squared_loss(
        r#"learner = { kind = "perpetual", memory_limit = 1.0, objective = "squared_loss" }"#,
        LearnerConfig::Perpetual(PerpetualConfig::builder().memory_limit(1.0).build())
    )]
    #[case::ridge_with_defaults(
        r#"learner = { kind = "ridge" }"#,
        LearnerConfig::Ridge(RidgeConfig {
            lambda: 1.0,
            objective: RidgeObjective::L2,
        })
    )]
    #[case::ridge_on_squared_error(
        r#"learner = { kind = "ridge", lambda = 4, objective = "l2" }"#,
        LearnerConfig::Ridge(RidgeConfig {
            lambda: 4.0,
            objective: RidgeObjective::L2,
        })
    )]
    #[case::ridge_on_huber_loss(
        r#"learner = { kind = "ridge", lambda = 0.5, objective = { huber = { delta = 2.0 } } }"#,
        LearnerConfig::Ridge(RidgeConfig {
            lambda: 0.5,
            objective: RidgeObjective::Huber { delta: 2.0 },
        })
    )]
    fn a_learner_loads_from_toml_its_unset_settings_at_their_defaults(
        #[case] toml: &str,
        #[case] expected: LearnerConfig,
    ) {
        assert_eq!(learner(toml).unwrap(), expected);
    }

    #[rstest]
    #[case::perpetual_without_a_memory_limit(
        r#"learner = { kind = "perpetual", budget = 1.0 }"#,
        "memory_limit"
    )]
    #[case::an_unknown_kind(r#"learner = { kind = "xgboost" }"#, "xgboost")]
    #[case::a_misspelt_setting(r#"learner = { kind = "lightgbm", num_leafs = 7 }"#, "num_leafs")]
    #[case::a_setting_of_the_baseline(r#"learner = { kind = "baseline", seed = 7 }"#, "seed")]
    #[case::an_unknown_lightgbm_objective(
        r#"learner = { kind = "lightgbm", objective = "quantile" }"#,
        "quantile"
    )]
    #[case::a_huber_without_its_alpha(
        r#"learner = { kind = "lightgbm", objective = { huber = {} } }"#,
        "alpha"
    )]
    #[case::a_misspelt_huber_setting(
        r#"learner = { kind = "lightgbm", objective = { huber = { alpha = 2.0, delta = 1.0 } } }"#,
        "delta"
    )]
    #[case::a_lightgbm_objective_named_as_perpetual_names_it(
        r#"learner = { kind = "perpetual", memory_limit = 1.0, objective = { huber = { alpha = 2.0 } } }"#,
        "huber"
    )]
    #[case::a_misspelt_setting_of_ridge(r#"learner = { kind = "ridge", alpha = 1.0 }"#, "alpha")]
    #[case::an_unknown_objective(
        r#"learner = { kind = "ridge", objective = "quantile" }"#,
        "quantile"
    )]
    #[case::a_huber_loss_without_its_delta(
        r#"learner = { kind = "ridge", objective = { huber = {} } }"#,
        "delta"
    )]
    #[case::a_misspelt_setting_of_huber(
        r#"learner = { kind = "ridge", objective = { huber = { delta = 1.0, epsilon = 1.35 } } }"#,
        "epsilon"
    )]
    fn a_learner_is_rejected_at_load_naming_the_key_at_fault(
        #[case] toml: &str,
        #[case] key: &str,
    ) {
        let err = learner(toml).unwrap_err();

        assert!(err.to_string().contains(key), "{err}");
    }
}
