//! Ridge fits a line on the standardized features under an L2 penalty on its slopes, on squared
//! error or, as an option, Huber's loss.
//!
//! Each feature is standardized to the weighted mean and population standard deviation of its
//! values present in the set. A missing value (NaN) sits at the mean, and a feature of one value
//! (within floating-point rounding noise) or none present has no slope: neither moves a prediction. The loss is averaged over the set's
//! total weight, so the penalty `lambda` weighs alike whatever the count of rows or of independent
//! horizons; the intercept is not penalized.
//!
//! Unlike a tree, bounded by the labels of its leaves, the line extrapolates: a feature far beyond
//! the values fitted on moves the prediction as far.

use anyhow::Context;
use serde::{Deserialize, Serialize};

use super::{Learner, Predictor, SavedModel, TrainingSet};

/// Ridge's settings.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, bon::Builder)]
#[serde(deny_unknown_fields)]
pub struct RidgeConfig {
    /// The L2 penalty on the standardized slopes, against a loss averaged over the set's total
    /// weight, its count of independent horizons. A positive finite number.
    #[serde(default = "default_lambda")]
    #[builder(default = default_lambda())]
    pub lambda: f64,
    /// The loss fitted.
    #[serde(default)]
    #[builder(default)]
    pub objective: RidgeObjective,
}

/// The loss Ridge fits, written `"l2"` or `{ huber = { delta = 2.0 } }`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum RidgeObjective {
    /// Squared error.
    #[default]
    L2,
    /// Huber's loss: squared error within `delta` of the line, in the labels' units, and linear
    /// beyond, so a label far off the line pulls it no harder than one at `delta`.
    Huber {
        /// Where the loss turns linear, a positive finite number.
        delta: f64,
    },
}

const fn default_lambda() -> f64 {
    1.0
}

/// Huber's loss is fitted by iteratively reweighted least squares, which stops once no
/// coefficient moves by more than `CONVERGED`, or after `MOST_ROUNDS` rounds.
const MOST_ROUNDS: usize = 50;
const CONVERGED: f64 = 1e-10;

impl RidgeConfig {
    /// Checks the settings.
    ///
    /// # Errors
    ///
    /// Returns an error if `lambda`, or a Huber loss's `delta`, is not a positive finite number.
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.lambda.is_finite() && self.lambda > 0.0,
            "lambda {} is not a positive finite number",
            self.lambda
        );

        if let RidgeObjective::Huber { delta } = self.objective {
            anyhow::ensure!(
                delta.is_finite() && delta > 0.0,
                "a Huber loss's delta {delta} is not a positive finite number"
            );
        }
        Ok(())
    }
}

impl Learner for RidgeConfig {
    fn fit(&self, set: &TrainingSet) -> anyhow::Result<Box<dyn Predictor>> {
        if let Some(value) = set.rows().flatten().find(|value| value.is_infinite()) {
            anyhow::bail!(
                "a feature of {value} has no place on a line: Ridge fits finite features, NaN \
                 marking a missing one"
            );
        }
        let standardized = Standardized::new(set);
        let labels = set.labels();
        let (intercept, slopes) = if labels.iter().all(|&label| label == labels[0]) {
            // Nothing to fit: the labels' one value, to the bit
            (labels[0], vec![0.0; set.width()])
        } else {
            match self.objective {
                RidgeObjective::L2 => standardized.squared(set, self.lambda)?,
                RidgeObjective::Huber { delta } => standardized.huber(set, self.lambda, delta)?,
            }
        };
        Ok(Box::new(Ridge::new(
            set.width(),
            intercept,
            standardized.means,
            standardized.scales,
            slopes,
        )?))
    }

    fn load(&self, saved: &SavedModel) -> anyhow::Result<Box<dyn Predictor>> {
        let Saved::Ridge {
            width,
            intercept,
            means,
            scales,
            slopes,
        } = serde_json::from_str(saved.as_str()).context("not a saved ridge model")?;
        Ok(Box::new(Ridge::new(
            width, intercept, means, scales, slopes,
        )?))
    }
}

/// A set's features standardized: each feature's weighted mean and population standard deviation
/// over the rows where it is present, and each row's features less their means over their
/// standard deviations, nought where a feature is missing or of no variance.
struct Standardized {
    means: Vec<f64>,
    scales: Vec<f64>,
    /// Row by row, as the set holds its features.
    z: Vec<f64>,
}

impl Standardized {
    fn new(set: &TrainingSet) -> Self {
        let width = set.width();
        let (means, scales): (Vec<f64>, Vec<f64>) =
            (0..width).map(|column| moments(set, column)).unzip();
        let z = set
            .rows()
            .flat_map(|row| {
                row.iter()
                    .zip(&means)
                    .zip(&scales)
                    .map(|((&value, mean), &scale)| {
                        if value.is_nan() || scale == 0.0 {
                            0.0
                        } else {
                            (value - mean) / scale
                        }
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        Self { means, scales, z }
    }

    fn rows(&self) -> impl Iterator<Item = &[f64]> {
        self.z.chunks_exact(self.means.len())
    }

    /// The slopes least squares fits under the penalty, and the weighted mean of the labels, the
    /// intercept, apart from them: each standardized feature weighs nought on average.
    fn squared(&self, set: &TrainingSet, lambda: f64) -> anyhow::Result<(f64, Vec<f64>)> {
        let width = self.means.len();
        let total: f64 = set.weights().iter().sum();
        let intercept = set.mean();
        let mut gram = vec![0.0; width * width];
        let mut moment = vec![0.0; width];
        for ((z, &label), &weight) in self.rows().zip(set.labels()).zip(set.weights()) {
            accumulate(&mut gram, &mut moment, z, weight, label - intercept);
        }
        let slopes = solve(
            normalized(gram, total, &vec![lambda; width]),
            moment.iter().map(|m| m / total).collect(),
        )?;
        Ok((intercept, slopes))
    }

    /// The intercept and slopes Huber's loss fits under the penalty, by least squares reweighted
    /// round by round: each row's weight times `min(1, delta / |e|)` at its residual `e`, solving
    /// for the intercept, unpenalized, with the slopes. The penalty is against the loss averaged
    /// over the set's weights, not the round's.
    fn huber(&self, set: &TrainingSet, lambda: f64, delta: f64) -> anyhow::Result<(f64, Vec<f64>)> {
        let width = self.means.len();
        let total: f64 = set.weights().iter().sum();
        let mut penalty = vec![lambda; width + 1];
        penalty[0] = 0.0;
        let mut coefficients = vec![0.0; width + 1];
        coefficients[0] = set.mean();

        for _ in 0..MOST_ROUNDS {
            let mut gram = vec![0.0; (width + 1) * (width + 1)];
            let mut moment = vec![0.0; width + 1];
            let mut with_one = vec![1.0; width + 1];
            for ((z, &label), &weight) in self.rows().zip(set.labels()).zip(set.weights()) {
                with_one[1..].copy_from_slice(z);
                let residual = label - dot(&with_one, &coefficients);
                let reweighted = weight * (delta / residual.abs()).min(1.0);
                accumulate(&mut gram, &mut moment, &with_one, reweighted, label);
            }
            let next = solve(
                normalized(gram, total, &penalty),
                moment.iter().map(|m| m / total).collect(),
            )?;
            let moved = next
                .iter()
                .zip(&coefficients)
                .fold(0.0_f64, |most, (next, last)| most.max((next - last).abs()));
            coefficients = next;

            if moved <= CONVERGED {
                break;
            }
        }
        let slopes = coefficients.split_off(1);
        Ok((coefficients[0], slopes))
    }
}

/// A column whose standard deviation is at most this share of its mean's magnitude holds only
/// floating-point rounding noise and is dropped as constant (`moments`).
const ROUNDING_NOISE: f64 = 1e-12;

/// The weighted mean and population standard deviation of a column over its present values, the
/// deviations summed about the mean, or noughts for a column of no value present. A column of one
/// value, or varying only within `ROUNDING_NOISE` of its mean, has no deviation, whatever the
/// rounding of a weighted sum.
fn moments(set: &TrainingSet, column: usize) -> (f64, f64) {
    let present: Vec<(f64, f64)> = set
        .rows()
        .zip(set.weights())
        .map(|(row, &weight)| (row[column], weight))
        .filter(|(value, _)| !value.is_nan())
        .collect();
    let Some(&(first, _)) = present.first() else {
        return (0.0, 0.0);
    };

    if present.iter().all(|&(value, _)| value == first) {
        return (first, 0.0);
    }
    let total: f64 = present.iter().map(|(_, weight)| weight).sum();
    let mean = present
        .iter()
        .map(|(value, weight)| value * weight)
        .sum::<f64>()
        / total;
    let variance = present
        .iter()
        .map(|(value, weight)| weight * (value - mean).powi(2))
        .sum::<f64>()
        / total;
    let scale = variance.sqrt();
    if scale <= ROUNDING_NOISE * mean.abs() {
        return (mean, 0.0);
    }
    (mean, scale)
}

/// Adds a row's weighted outer product to the upper triangle of `gram` and its weighted `target`
/// to `moment`.
fn accumulate(gram: &mut [f64], moment: &mut [f64], row: &[f64], weight: f64, target: f64) {
    let width = row.len();
    for (j, &zj) in row.iter().enumerate() {
        let weighted = weight * zj;
        moment[j] += weighted * target;
        for (k, &zk) in row.iter().enumerate().skip(j) {
            gram[j * width + k] += weighted * zk;
        }
    }
}

/// The symmetric system of an upper triangle of weighted sums over `total`, plus `penalty` on its
/// diagonal.
fn normalized(mut gram: Vec<f64>, total: f64, penalty: &[f64]) -> Vec<f64> {
    let width = penalty.len();
    for j in 0..width {
        for k in j..width {
            let value = gram[j * width + k] / total + if j == k { penalty[j] } else { 0.0 };
            gram[j * width + k] = value;
            gram[k * width + j] = value;
        }
    }
    gram
}

fn dot(a: &[f64], b: &[f64]) -> f64 {
    a.iter().zip(b).map(|(a, b)| a * b).sum()
}

/// Solves `a x = b` for a symmetric positive definite `a`, row by row, by its Cholesky factor.
fn solve(mut a: Vec<f64>, mut b: Vec<f64>) -> anyhow::Result<Vec<f64>> {
    let n = b.len();
    // The lower factor L of a = L L^T, written over a's lower triangle
    for j in 0..n {
        let pivot = a[j * n + j] - (0..j).map(|k| a[j * n + k].powi(2)).sum::<f64>();
        anyhow::ensure!(
            pivot > 0.0 && pivot.is_finite(),
            "Ridge's normal equations lost positive definiteness at feature {j}, pivot {pivot}"
        );
        let diagonal = pivot.sqrt();
        a[j * n + j] = diagonal;
        for i in j + 1..n {
            let below = a[i * n + j] - (0..j).map(|k| a[i * n + k] * a[j * n + k]).sum::<f64>();
            a[i * n + j] = below / diagonal;
        }
    }

    for i in 0..n {
        b[i] = (b[i] - (0..i).map(|k| a[i * n + k] * b[k]).sum::<f64>()) / a[i * n + i];
    }

    for i in (0..n).rev() {
        b[i] = (b[i] - (i + 1..n).map(|k| a[k * n + i] * b[k]).sum::<f64>()) / a[i * n + i];
    }
    Ok(b)
}

/// Saved as JSON with the adapter's tag, so no other adapter loads it.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Saved {
    Ridge {
        width: usize,
        intercept: f64,
        means: Vec<f64>,
        scales: Vec<f64>,
        slopes: Vec<f64>,
    },
}

/// A fitted line: `intercept` plus each feature's slope times its value less its mean over its
/// scale, a feature of scale nought being dropped.
struct Ridge {
    width: usize,
    intercept: f64,
    means: Vec<f64>,
    scales: Vec<f64>,
    slopes: Vec<f64>,
}

impl Ridge {
    fn new(
        width: usize,
        intercept: f64,
        means: Vec<f64>,
        scales: Vec<f64>,
        slopes: Vec<f64>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(width > 0, "a ridge model without features");
        for (values, named) in [(&means, "means"), (&scales, "scales"), (&slopes, "slopes")] {
            anyhow::ensure!(
                values.len() == width,
                "{} {named} are not one for each of a ridge model's {width} features",
                values.len()
            );
        }

        if let Some(value) = std::iter::once(&intercept)
            .chain(&means)
            .chain(&scales)
            .chain(&slopes)
            .find(|value| !value.is_finite())
        {
            anyhow::bail!("a ridge model of a coefficient of {value}, not a finite number");
        }

        for (&scale, &slope) in scales.iter().zip(&slopes) {
            anyhow::ensure!(
                scale >= 0.0,
                "a ridge model of a scale of {scale}, below nought"
            );
            anyhow::ensure!(
                scale > 0.0 || slope == 0.0,
                "a ridge model of a slope of {slope} on a feature of no scale"
            );
        }
        Ok(Self {
            width,
            intercept,
            means,
            scales,
            slopes,
        })
    }
}

impl Predictor for Ridge {
    fn width(&self) -> usize {
        self.width
    }

    fn predict(&self, row: &[f64]) -> anyhow::Result<f64> {
        let terms = row
            .iter()
            .zip(&self.means)
            .zip(&self.scales)
            .zip(&self.slopes);
        Ok(
            terms.fold(self.intercept, |sum, (((&value, mean), &scale), slope)| {
                // A dropped or missing feature is skipped, never multiplied: nought times an
                // infinite value is NaN
                if scale == 0.0 || value.is_nan() {
                    sum
                } else {
                    slope.mul_add((value - mean) / scale, sum)
                }
            }),
        )
    }

    fn save(&self) -> anyhow::Result<SavedModel> {
        Ok(SavedModel::from(serde_json::to_string(&Saved::Ridge {
            width: self.width,
            intercept: self.intercept,
            means: self.means.clone(),
            scales: self.scales.clone(),
            slopes: self.slopes.clone(),
        })?))
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::model::learner::{LearnerConfig, Model};

    fn ridge(lambda: f64) -> LearnerConfig {
        LearnerConfig::Ridge(RidgeConfig::builder().lambda(lambda).build())
    }

    fn huber(lambda: f64, delta: f64) -> LearnerConfig {
        LearnerConfig::Ridge(
            RidgeConfig::builder()
                .lambda(lambda)
                .objective(RidgeObjective::Huber { delta })
                .build(),
        )
    }

    fn fitted(learner: &LearnerConfig, width: usize, features: &[f64], labels: &[f64]) -> Model {
        learner
            .fit(&TrainingSet::new(width, features.to_vec(), labels.to_vec()).unwrap())
            .unwrap()
    }

    fn assert_near(actual: f64, expected: f64) {
        assert!(
            (actual - expected).abs() <= 1e-12 * expected.abs().max(1.0),
            "{actual} is not {expected}"
        );
    }

    /// `x` of 1, 3, 1, 3 is 2 ± 1, so its standardized values are -1, 1, -1, 1, of which the
    /// labels 1, 5, 1, 5 are 3 ± 2. The slope is their covariance over the variance plus the
    /// penalty, `2 / (1 + lambda)`, so the line is `3 + 2 (x - 2) / (1 + lambda)`.
    #[rstest]
    #[case::at_a_penalty_of_1(1.0, &[(5.0, 6.0), (2.0, 3.0), (0.0, 1.0)])]
    #[case::at_a_penalty_of_3(3.0, &[(5.0, 4.5), (2.0, 3.0), (0.0, 2.0)])]
    fn one_feature_fits_its_shrunk_least_squares_line(
        #[case] lambda: f64,
        #[case] expected: &[(f64, f64)],
    ) {
        let model = fitted(
            &ridge(lambda),
            1,
            &[1.0, 3.0, 1.0, 3.0],
            &[1.0, 5.0, 1.0, 5.0],
        );

        for &(x, y) in expected {
            assert_near(model.predict(&[x]).unwrap(), y);
        }
    }

    /// Six rows of two features of ±1, each of mean nought and variance one, correlated by a
    /// third, and labels of their sum. Least squares recovers slopes of 1; at a penalty of 1 the
    /// normal equations `[[2, 1/3], [1/3, 2]] b = [4/3, 4/3]` give slopes of 4/7 each.
    #[rstest]
    fn correlated_features_fit_the_penalized_normal_equations() {
        let features = [
            1.0, 1.0, 1.0, 1.0, 1.0, -1.0, -1.0, -1.0, -1.0, -1.0, -1.0, 1.0,
        ];
        let labels = [2.0, 2.0, 0.0, -2.0, -2.0, 0.0];

        let model = fitted(&ridge(1.0), 2, &features, &labels);

        assert_near(model.predict(&[1.0, 1.0]).unwrap(), 8.0 / 7.0);
        assert_near(model.predict(&[1.0, -1.0]).unwrap(), 0.0);
        assert_near(model.predict(&[-1.0, 0.0]).unwrap(), -4.0 / 7.0);
    }

    /// `x` of 0 and 4 weighing 3 and 1, and labels of 0 and 4: the weighted means are 1 and 1, the
    /// variance 3 and the covariance 3, so at a penalty of 1 the line is `1 + 3 (x - 1) / (2 * 3)`.
    #[rstest]
    fn weighted_rows_fit_the_weighted_line() {
        let set = TrainingSet::weighted(1, vec![0.0, 4.0], vec![0.0, 4.0], vec![3.0, 1.0]).unwrap();

        let model = ridge(1.0).fit(&set).unwrap();

        assert_near(model.predict(&[3.0]).unwrap(), 2.0);
        assert_near(model.predict(&[-1.0]).unwrap(), 0.0);
    }

    fn noisy_line(rows: usize) -> (Vec<f64>, Vec<f64>) {
        let mut rng = fastrand::Rng::with_seed(0x5eed);
        let mut features = vec![];
        let mut labels = vec![];

        for _ in 0..rows {
            let row = [rng.f64(), 10.0 * rng.f64() - 5.0, rng.f64() + 100.0];
            labels.push(2.0f64.mul_add(row[0], -0.3 * row[1]) + 4.0 * (rng.f64() - 0.5));
            features.extend(row);
        }
        (features, labels)
    }

    fn probes() -> [[f64; 3]; 3] {
        [
            [0.2, -4.0, 100.5],
            [0.9, 3.0, 100.1],
            [0.5, f64::NAN, 100.9],
        ]
    }

    /// A row of weight 2 counts as two rows of weight 1, under either loss.
    #[rstest]
    #[case::on_squared_error(ridge(0.5))]
    #[case::on_huber_loss(huber(0.5, 1.0))]
    fn a_row_of_weight_two_fits_as_two_rows(#[case] learner: LearnerConfig) {
        let (features, labels) = noisy_line(40);
        let weights: Vec<f64> = (0..40)
            .map(|i| if i % 4 == 0 { 2.0 } else { 1.0 })
            .collect();
        let (mut repeated, mut relabeled) = (vec![], vec![]);

        for (i, (row, &label)) in features.chunks(3).zip(&labels).enumerate() {
            for _ in 0..if i % 4 == 0 { 2 } else { 1 } {
                repeated.extend_from_slice(row);
                relabeled.push(label);
            }
        }

        let weighted = learner
            .fit(&TrainingSet::weighted(3, features, labels, weights).unwrap())
            .unwrap();
        let copied = fitted(&learner, 3, &repeated, &relabeled);

        for probe in probes() {
            assert_near(
                weighted.predict(&probe).unwrap(),
                copied.predict(&probe).unwrap(),
            );
        }
    }

    /// The penalty is per horizon: rows overlapping 45 at a time, of `1/45` each, are fitted as
    /// rows of weight 1 are, under either loss.
    #[rstest]
    #[case::on_squared_error(ridge(1.0))]
    #[case::on_huber_loss(huber(1.0, 1.0))]
    fn scaling_every_weight_fits_the_same_line(#[case] learner: LearnerConfig) {
        let (features, labels) = noisy_line(200);
        let whole = fitted(&learner, 3, &features, &labels);
        let overlapping = learner
            .fit(&TrainingSet::weighted(3, features, labels, vec![1.0 / 45.0; 200]).unwrap())
            .unwrap();

        for probe in probes() {
            assert_near(
                overlapping.predict(&probe).unwrap(),
                whole.predict(&probe).unwrap(),
            );
        }
    }

    /// Labels of one value are predicted to the bit, whatever the row and the weights.
    #[rstest]
    #[case::on_squared_error(ridge(1.0))]
    #[case::on_huber_loss(huber(1.0, 0.5))]
    fn labels_of_one_value_are_predicted_to_the_bit(#[case] learner: LearnerConfig) {
        let set = TrainingSet::weighted(
            2,
            vec![1.0, -3.0, 2.0, 7.5, f64::NAN, 0.25, 4.0, 1.0],
            vec![0.1; 4],
            vec![1.0 / 3.0, 0.7, 1.0, 1.0 / 45.0],
        )
        .unwrap();

        let model = learner.fit(&set).unwrap();

        for row in [[1.0, -3.0], [1e9, -1e9], [f64::NAN, f64::NAN], [0.0, 2.5]] {
            assert_eq!(
                model.predict(&row).unwrap().to_bits(),
                0.1_f64.to_bits(),
                "{row:?}"
            );
        }
    }

    /// `x` of 1, 3 and missing: its present values are 2 ± 1, and the missing one sits at the
    /// mean. The labels 1, 5, 3 are 3, -2, 2 and nought about their mean, so the covariance is
    /// 4/3, the variance 2/3, and at a penalty of 1 the slope is 4/5.
    #[rstest]
    fn a_missing_feature_sits_at_its_mean() {
        let model = fitted(&ridge(1.0), 1, &[1.0, 3.0, f64::NAN], &[1.0, 5.0, 3.0]);

        assert_near(model.predict(&[f64::NAN]).unwrap(), 3.0);
        assert_near(model.predict(&[2.0]).unwrap(), 3.0);
        assert_near(model.predict(&[5.0]).unwrap(), 5.4);
    }

    /// A feature missing from every row, or of one value, has no slope: the model fits as if it
    /// were absent, and a row's value there, infinite or missing, moves no prediction.
    #[rstest]
    #[case::missing_throughout(f64::NAN)]
    #[case::of_one_value(7.0)]
    fn a_feature_of_no_variance_moves_no_prediction(#[case] value: f64) {
        let x = [1.0, 3.0, 1.0, 3.0];
        let labels = [1.0, 5.0, 1.0, 5.0];
        let features: Vec<f64> = x.iter().flat_map(|&x| [value, x]).collect();

        let alone = fitted(&ridge(1.0), 1, &x, &labels);
        let beside = fitted(&ridge(1.0), 2, &features, &labels);

        for other in [f64::INFINITY, f64::NEG_INFINITY, f64::NAN, -12.0] {
            assert_eq!(
                beside.predict(&[other, 5.0]).unwrap().to_bits(),
                alone.predict(&[5.0]).unwrap().to_bits(),
                "{other}"
            );
        }
    }

    /// A feature twice over splits its slope: `2 / (2 + lambda)` each, so at a penalty of 1 the
    /// line is `3 + (4/3) (x - 2)`.
    #[rstest]
    fn a_feature_twice_over_splits_its_slope() {
        let x = [1.0, 3.0, 1.0, 3.0];
        let features: Vec<f64> = x.iter().flat_map(|&x| [x, x]).collect();

        let model = fitted(&ridge(1.0), 2, &features, &[1.0, 5.0, 1.0, 5.0]);

        assert_near(model.predict(&[5.0, 5.0]).unwrap(), 7.0);
    }

    /// Two rows of three features: each feature is 1 ± 1, the labels 1 ± 1, so each slope is
    /// `1 / (3 + lambda)`, and at a penalty of 1 the line at (2, 2, 2) is `1 + 3/4`.
    #[rstest]
    fn more_features_than_rows_fit_a_line() {
        let model = fitted(&ridge(1.0), 3, &[0.0, 0.0, 0.0, 2.0, 2.0, 2.0], &[0.0, 2.0]);

        assert_near(model.predict(&[2.0, 2.0, 2.0]).unwrap(), 1.75);
    }

    #[rstest]
    #[case::infinitely_high(f64::INFINITY, "inf")]
    #[case::infinitely_low(f64::NEG_INFINITY, "-inf")]
    fn an_infinite_feature_is_refused_at_fit(#[case] value: f64, #[case] named: &str) {
        let set = TrainingSet::new(2, vec![1.0, 2.0, value, 4.0], vec![0.5, 1.5]).unwrap();

        let err = ridge(1.0).fit(&set).unwrap_err().to_string();

        assert!(err.contains(named), "{err}");
    }

    /// The first-order conditions of the penalized Huber loss, in the standardized features `z`:
    /// the clipped residuals `psi(e) = clamp(e, -delta, delta)` weigh nought on average, and on
    /// each feature `mean(w psi(e) z) = lambda b`.
    #[rstest]
    fn huber_fits_where_its_loss_is_least() {
        let (features, labels) = noisy_line(300);
        let (lambda, delta) = (0.3, 0.8);
        let weights: Vec<f64> = (0..300).map(|i| f64::from(i % 5 + 1) / 5.0).collect();
        let set =
            TrainingSet::weighted(3, features.clone(), labels.clone(), weights.clone()).unwrap();

        let model = huber(lambda, delta).fit(&set).unwrap();

        let total: f64 = weights.iter().sum();
        let column = |j: usize| -> Vec<f64> {
            let values: Vec<f64> = features.chunks(3).map(|row| row[j]).collect();
            let mean = values.iter().zip(&weights).map(|(x, w)| x * w).sum::<f64>() / total;
            let variance = values
                .iter()
                .zip(&weights)
                .map(|(x, w)| w * (x - mean).powi(2))
                .sum::<f64>()
                / total;
            values
                .iter()
                .map(|x| (x - mean) / variance.sqrt())
                .collect()
        };
        let z: Vec<Vec<f64>> = (0..3).map(column).collect();
        let psi: Vec<f64> = features
            .chunks(3)
            .zip(&labels)
            .map(|(row, label)| (label - model.predict(row).unwrap()).clamp(-delta, delta))
            .collect();
        let at_the_mean = model.predict(&[f64::NAN; 3]).unwrap();
        let slopes: Vec<f64> = (0..3)
            .map(|j| {
                let mut row = [f64::NAN; 3];
                // a feature one standard deviation above its mean moves the line by its slope
                let values: Vec<f64> = features.chunks(3).map(|row| row[j]).collect();
                let mean = values.iter().zip(&weights).map(|(x, w)| x * w).sum::<f64>() / total;
                let sd = (values
                    .iter()
                    .zip(&weights)
                    .map(|(x, w)| w * (x - mean).powi(2))
                    .sum::<f64>()
                    / total)
                    .sqrt();
                row[j] = mean + sd;
                model.predict(&row).unwrap() - at_the_mean
            })
            .collect();

        let mean_psi = psi.iter().zip(&weights).map(|(p, w)| p * w).sum::<f64>() / total;
        assert!(mean_psi.abs() < 1e-8, "{mean_psi}");

        for (j, slope) in slopes.iter().enumerate() {
            let gradient = psi
                .iter()
                .zip(&weights)
                .zip(&z[j])
                .map(|((p, w), z)| p * w * z)
                .sum::<f64>()
                / total;
            assert!(
                (gradient - lambda * slope).abs() < 1e-8,
                "{j}: {gradient}, {slope}"
            );
        }
        assert!(
            psi.iter().any(|p| p.abs() == delta),
            "no residual beyond delta"
        );
    }

    /// One label 50 above the line `y = x` through 21 rows pulls squared error's slope up by
    /// `50 * 10 / 770`, about 0.65, and Huber's by about `delta * 10 / 770`.
    #[rstest]
    fn huber_holds_an_outlier_to_delta() {
        let x: Vec<f64> = (0..21).map(f64::from).collect();
        let mut labels = x.clone();
        labels[20] += 50.0;
        let slope =
            |model: &Model| model.predict(&[11.0]).unwrap() - model.predict(&[10.0]).unwrap();

        let squared = fitted(&ridge(1e-9), 1, &x, &labels);
        let robust = fitted(&huber(1e-9, 0.5), 1, &x, &labels);

        assert!((slope(&squared) - 1.65).abs() < 0.01, "{}", slope(&squared));
        assert!((slope(&robust) - 1.0).abs() < 0.01, "{}", slope(&robust));
    }

    #[rstest]
    #[case::of_nought(RidgeConfig::builder().lambda(0.0).build(), "lambda 0")]
    #[case::below_nought(RidgeConfig::builder().lambda(-1.0).build(), "lambda -1")]
    #[case::not_a_number(RidgeConfig::builder().lambda(f64::NAN).build(), "lambda NaN")]
    #[case::infinite(RidgeConfig::builder().lambda(f64::INFINITY).build(), "lambda inf")]
    #[case::a_delta_of_nought(
        RidgeConfig::builder().objective(RidgeObjective::Huber { delta: 0.0 }).build(),
        "delta 0"
    )]
    #[case::a_delta_below_nought(
        RidgeConfig::builder().objective(RidgeObjective::Huber { delta: -2.0 }).build(),
        "delta -2"
    )]
    #[case::a_delta_not_a_number(
        RidgeConfig::builder().objective(RidgeObjective::Huber { delta: f64::NAN }).build(),
        "delta NaN"
    )]
    #[case::an_infinite_delta(
        RidgeConfig::builder().objective(RidgeObjective::Huber { delta: f64::INFINITY }).build(),
        "delta inf"
    )]
    fn a_setting_of_no_positive_finite_number_is_refused(
        #[case] config: RidgeConfig,
        #[case] named: &str,
    ) {
        let err = LearnerConfig::Ridge(config)
            .validate()
            .unwrap_err()
            .to_string();

        assert!(err.contains(named), "{err}");
    }

    #[rstest]
    #[case::by_default(RidgeConfig::builder().build())]
    #[case::on_huber_loss(huber_config(0.25, 2.0))]
    fn positive_finite_settings_are_valid(#[case] config: RidgeConfig) {
        LearnerConfig::Ridge(config).validate().unwrap();
    }

    fn huber_config(lambda: f64, delta: f64) -> RidgeConfig {
        RidgeConfig::builder()
            .lambda(lambda)
            .objective(RidgeObjective::Huber { delta })
            .build()
    }

    const SAVED: &str = r#"{"ridge":{"width":2,"intercept":0.5,"means":[1.0,-2.0],"scales":[2.0,0.0],"slopes":[3.0,0.0]}}"#;

    /// The saved line `0.5 + 3 (x - 1) / 2`, its second feature dropped.
    #[rstest]
    fn a_saved_line_loads_and_predicts() {
        let model = ridge(1.0)
            .load(&SavedModel::from(SAVED.to_string()))
            .unwrap();

        assert_eq!(model.width(), 2);
        assert_eq!(model.predict(&[3.0, f64::INFINITY]).unwrap(), 3.5);
        assert_eq!(model.predict(&[f64::NAN, 9.0]).unwrap(), 0.5);
    }

    #[rstest]
    #[case::not_json("ridge", "not a saved ridge model")]
    #[case::of_an_unknown_field(
        r#"{"ridge":{"width":1,"intercept":0.5,"means":[1.0],"scales":[2.0],"slopes":[3.0],"seed":1}}"#,
        "seed"
    )]
    #[case::of_no_width(
        r#"{"ridge":{"width":0,"intercept":0.5,"means":[],"scales":[],"slopes":[]}}"#,
        "without features"
    )]
    #[case::short_of_a_mean(
        r#"{"ridge":{"width":2,"intercept":0.5,"means":[1.0],"scales":[2.0,1.0],"slopes":[3.0,1.0]}}"#,
        "1 means"
    )]
    #[case::short_of_a_scale(
        r#"{"ridge":{"width":2,"intercept":0.5,"means":[1.0,1.0],"scales":[2.0],"slopes":[3.0,1.0]}}"#,
        "1 scales"
    )]
    #[case::of_a_slope_too_many(
        r#"{"ridge":{"width":1,"intercept":0.5,"means":[1.0],"scales":[2.0],"slopes":[3.0,1.0]}}"#,
        "2 slopes"
    )]
    #[case::of_an_intercept_not_a_number(
        r#"{"ridge":{"width":1,"intercept":null,"means":[1.0],"scales":[2.0],"slopes":[3.0]}}"#,
        "not a saved ridge model"
    )]
    #[case::of_an_infinite_mean(
        r#"{"ridge":{"width":1,"intercept":0.5,"means":[1e400],"scales":[2.0],"slopes":[3.0]}}"#,
        "not a saved ridge model"
    )]
    #[case::of_a_scale_below_nought(
        r#"{"ridge":{"width":1,"intercept":0.5,"means":[1.0],"scales":[-2.0],"slopes":[3.0]}}"#,
        "scale of -2"
    )]
    #[case::of_a_slope_on_a_dropped_feature(
        r#"{"ridge":{"width":1,"intercept":0.5,"means":[1.0],"scales":[0.0],"slopes":[3.0]}}"#,
        "slope of 3"
    )]
    fn a_corrupt_saved_line_is_refused_naming_its_fault(#[case] saved: &str, #[case] fault: &str) {
        let err = ridge(1.0)
            .load(&SavedModel::from(saved.to_string()))
            .unwrap_err();

        assert!(format!("{err:#}").contains(fault), "{err:#}");
    }

    /// A column varying only by IEEE-754 rounding noise around its mean (`-0.03 ± 5e-16`) is
    /// treated as constant so out-of-sample drift never extrapolates by `1e10`, while a zero-mean
    /// feature at tiny magnitude (`±1e-100`) keeps its line.
    #[rstest]
    #[case::l2(ridge(1.0))]
    #[case::huber(LearnerConfig::Ridge(huber_config(1.0, 2.0)))]
    fn a_feature_varying_only_by_rounding_noise_is_dropped(#[case] learner: LearnerConfig) {
        let features = vec![
            -0.03,
            -1e-100,
            -0.03 + 5e-16,
            1e-100,
            -0.03,
            -1e-100,
            -0.03 + 5e-16,
            1e-100,
        ];
        let labels = vec![-1.0, 1.0, -1.0, 1.0];
        let model = learner
            .fit(&TrainingSet::new(2, features, labels).unwrap())
            .unwrap();

        let at_mean = model.predict(&[-0.03, 0.0]).unwrap();
        let moved_const = model.predict(&[-0.02, 0.0]).unwrap();
        let moved_tiny = model.predict(&[-0.03, 1e-100]).unwrap();
        assert!(
            (moved_const - at_mean).abs() < 1e-12,
            "{moved_const} != {at_mean}"
        );
        assert!(moved_tiny > at_mean + 0.2, "{moved_tiny} <= {at_mean}");
    }
}
