//! Calibrates a model's predictions into what a decision weighs.
//!
//! A two-sided primary's level model and side-call model are calibrated together (`Ksplit`) on
//! their out-of-fold predictions (`train`), which no model predicting them was fitted on. Two
//! parts are fitted, each in the coordinates its model learns:
//! - The level: a line on the level model's prediction `C` of the sides' mean R,
//!   `C' = alpha_C + beta_C C`.
//! - The side call: a slope on the side-call model's prediction `D` of the long's R less the
//!   short's, centered on its mean over the rows, `D' = beta_D (D - center)`, with no intercept
//!   of its own.
//!
//! A two-sided primary trades the side call's ranking of the rows, not a drift of the window: a
//! window's trend moves the mean of `D` and of the long's R less the short's, which the centering
//! takes out of both, so it neither inflates `beta_D` nor, reversed, zeroes it. A one-sided
//! primary carries a structural drift in its level's intercept, so it uses a level line alone
//! (`Line`). A meta model uses a centered slope alone (`CenteredSlope`) on its residual over the
//! primary's `E'`: the primary fitted at the train's time sets the level of what the meta expects,
//! and an intercept of the meta's own would add the out-of-fold primary's stale mean and its noise
//! to it.
//!
//! Each slope is the least-squares slope shrunk by how sure it is (`fit_shrunk_slope`). A pick
//! fires where its expected R clears its margin, so it selects the slopes that came out high by
//! chance; shrinking each by its own t-statistic keeps that winner's curse off the picks. The
//! t-statistic is scale-invariant, its variance a heteroskedasticity-consistent (HC2) sandwich
//! over the rows' overlapping spans (`spans::Spans::gram_meat_and_neff`), and the shrinkage the
//! posterior mean under a Horseshoe prior (`horseshoe_weight`). Each slope is never below nought: a
//! part that ranks the rows the wrong way shows no signal. It has no ceiling, so predictions scaled
//! by any factor calibrate to what the unscaled ones do: a learner whose predictions are a fraction
//! of the R they foresee, as a heavily regularized one's are, is calibrated up to it.
//!
//! Nautilus has no calibration.

use serde::{Deserialize, Serialize};

use super::{spans::Spans, targets::Side};

/// A row of at least this leverage fits its own residual, so the slope's variance is unknown.
const FULL_LEVERAGE: f64 = 1.0 - 1e-12;

/// Residuals of at most this share of the variance of R are a fit with no noise.
const NOISELESS: f64 = 1e-30;

/// Predictions whose standard deviation is at most this share of their mean's magnitude hold only
/// floating-point rounding noise and fit no slope.
const ROUNDING_NOISE: f64 = 1e-12;

/// The quadrature drops the part of `[0, 1]` where the Horseshoe's exponential factor is below
/// `e^-30` of its largest, `t^2 (1 - s^2) / 2 > 30`.
const TAIL: f64 = 60.0;

/// Global scale `tau` of the Horseshoe prior on the standardized slope.
const HORSESHOE_TAU: f64 = 2.0;

/// The 24-point Gauss-Legendre rule on `[-1, 1]`: its positive nodes and their weights, the
/// negative nodes mirroring them.
const GAUSS_LEGENDRE: [(f64, f64); 12] = [
    (0.064_056_892_862_605_63, 0.127_938_195_346_752_02),
    (0.191_118_867_473_616_3, 0.125_837_456_346_828_25),
    (0.315_042_679_696_163_4, 0.121_670_472_927_803_3),
    (0.433_793_507_626_045_1, 0.115_505_668_053_725_52),
    (0.545_421_471_388_839_6, 0.107_444_270_115_965_56),
    (0.648_093_651_936_975_5, 0.097_618_652_104_113_93),
    (0.740_124_191_578_554_4, 0.086_190_161_531_953_2),
    (0.820_001_985_973_903, 0.073_346_481_411_080_16),
    (0.886_415_527_004_401_1, 0.059_298_584_915_436_36),
    (0.938_274_552_002_732_8, 0.044_277_438_817_419_41),
    (0.974_728_555_971_309_5, 0.028_531_388_628_933_56),
    (0.995_187_219_997_021_3, 0.012_341_229_799_988_69),
];

/// A line, `alpha + beta x`, with the mean and population standard deviation of the predictions it
/// was fitted on (`z`).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Line {
    pub alpha: f64,
    pub beta: f64,
    /// The mean of the predictions it was fitted on.
    pub center: f64,
    /// The population standard deviation of the predictions it was fitted on, or nought where they
    /// never vary past floating-point rounding.
    pub scale: f64,
}

impl Line {
    /// Fits the line of `realized` R on `predictions`, row `i` spanning `spans`' span `i`: the
    /// shrunk slope (`fit_shrunk_slope`) through their means.
    ///
    /// # Errors
    ///
    /// Returns an error if there is no row, or the slices and `spans` differ in length.
    pub fn fit(predictions: &[f64], realized: &[f64], spans: &Spans) -> anyhow::Result<Self> {
        let (center, scale, beta, y_mean) = fit_rows(predictions, realized, spans)?;
        Ok(Self {
            alpha: beta.mul_add(-center, y_mean),
            beta,
            center,
            scale,
        })
    }

    /// The line at `x`.
    #[must_use]
    pub fn apply(&self, x: f64) -> f64 {
        self.beta.mul_add(x, self.alpha)
    }

    /// The prediction `x` standardized on its calibration window, `(x - center) / scale`, or
    /// nought where the slope or spread is nought.
    #[must_use]
    pub fn z(&self, x: f64) -> f64 {
        if self.beta > 0.0 && self.scale > 0.0 {
            (x - self.center) / self.scale
        } else {
            0.0
        }
    }
}

/// A slope through the mean of its predictions, `beta (x - center)`, with their population
/// standard deviation (`z`).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct CenteredSlope {
    /// The mean of the predictions it was fitted on.
    pub center: f64,
    /// The shrunk slope, at least nought.
    pub beta: f64,
    /// The population standard deviation of the predictions it was fitted on, or nought where they
    /// never vary past floating-point rounding.
    pub scale: f64,
}

impl CenteredSlope {
    /// Fits the slope of `realized` R on `predictions`, row `i` spanning `spans`' span `i`: the
    /// shrunk slope (`fit_shrunk_slope`), centered on the mean prediction, with no intercept.
    ///
    /// # Errors
    ///
    /// Returns an error if there is no row, or the slices and `spans` differ in length.
    pub fn fit(predictions: &[f64], realized: &[f64], spans: &Spans) -> anyhow::Result<Self> {
        let (center, scale, beta, _) = fit_rows(predictions, realized, spans)?;
        Ok(Self {
            center,
            beta,
            scale,
        })
    }

    /// The slope at `x`.
    #[must_use]
    pub fn apply(&self, x: f64) -> f64 {
        self.beta * (x - self.center)
    }

    /// The prediction `x` standardized on its calibration window, `(x - center) / scale`, or
    /// nought where the slope or spread is nought.
    #[must_use]
    pub fn z(&self, x: f64) -> f64 {
        if self.beta > 0.0 && self.scale > 0.0 {
            (x - self.center) / self.scale
        } else {
            0.0
        }
    }
}

/// The calibration of a two-sided primary: the level `C' = alpha_C + beta_C C` of its level
/// model and the side call `D' = beta_D (D - center)` of its side-call model.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Ksplit {
    /// The line of the level.
    pub level: Line,
    /// The slope of the side call.
    pub side_call: CenteredSlope,
}

/// A decision's calibrated level `C'` and side call `D'`, beside their standardized raw signals
/// (`level_z`, `side_call_z`) on their calibration window.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Expected {
    pub level: f64,
    pub side_call: f64,
    pub level_z: f64,
    pub side_call_z: f64,
}

impl Expected {
    /// The expected R of `side`: `C' + D'/2` for the long, `C' - D'/2` for the short.
    #[must_use]
    pub fn of(&self, side: Side) -> f64 {
        match side {
            Side::Long => self.side_call.mul_add(0.5, self.level),
            Side::Short => self.side_call.mul_add(-0.5, self.level),
        }
    }
}

impl Ksplit {
    /// Returns the calibrated expectation of the level model's prediction `level` and the
    /// side-call model's `side_call`.
    #[must_use]
    pub fn apply(&self, level: f64, side_call: f64) -> Expected {
        Expected {
            level: self.level.apply(level),
            side_call: self.side_call.apply(side_call),
            level_z: self.level.z(level),
            side_call_z: self.side_call.z(side_call),
        }
    }
}

/// Returns `fit_shrunk_slope` of `realized` on `predictions` over `spans`.
///
/// # Errors
///
/// Returns an error if there is no row, or the slices and `spans` differ in length.
fn fit_rows(
    predictions: &[f64],
    realized: &[f64],
    spans: &Spans,
) -> anyhow::Result<(f64, f64, f64, f64)> {
    let rows = predictions.len();
    anyhow::ensure!(rows > 0, "no row to calibrate on");
    anyhow::ensure!(
        realized.len() == rows && spans.len() == rows,
        "{rows} predictions to calibrate on {} realized R over {} spans",
        realized.len(),
        spans.len()
    );
    Ok(fit_shrunk_slope(predictions, realized, spans))
}

/// Returns the mean and population standard deviation of `x`, the least-squares slope of `y` on
/// `x` shrunk by its t-statistic, and the mean of `y`, as `(x mean, x scale, slope, y mean)`. Row
/// `i` spans `spans`' span `i`.
///
/// The slope is nought where it is not positive or cannot be judged:
/// - An `x` that never varies, to the bit or within `ROUNDING_NOISE` of its mean.
/// - A covariance not above nought, or a sum or the shrunk slope that is not finite.
/// - A row of full leverage, which fits its own residual, as each of two rows does.
/// - Spans overlapping so much that they count two rows or fewer (`EffectiveCount`).
/// - Residuals that are not nought but whose variance comes to nought.
///
/// The slope's variance is HC2's sandwich, the normalized scores `(x_i / S_xy) e_i / sqrt(1 - h_i)`
/// summed over the spans' overlap and scaled by `N_eff / (N_eff - 2)` for the two fitted
/// parameters, keeping the relative meat `meat / S_xy^2` invariant across scales. Its weight is
/// the Horseshoe's at `t^2 = (N_eff - 2) / (N_eff * meat_rel)`, or 1 for residuals of nought.
#[allow(clippy::many_single_char_names, reason = "the estimator's own symbols")]
fn fit_shrunk_slope(x: &[f64], y: &[f64], spans: &Spans) -> (f64, f64, f64, f64) {
    let (x_mean, y_mean) = (mean(x.iter().copied()), mean(y.iter().copied()));
    let constant = (x_mean, 0.0, 0.0, y_mean);
    if !varies(x.iter().copied()) {
        return constant;
    }
    #[allow(clippy::cast_precision_loss, reason = "a count of rows")]
    let n = x.len() as f64;
    let x: Vec<f64> = x.iter().map(|x| x - x_mean).collect();
    let x_max = x.iter().fold(0.0_f64, |largest, x| largest.max(x.abs()));
    let x_scale = if x_max > 0.0 {
        let sum_sq: f64 = x.iter().map(|x| (x / x_max).powi(2)).sum();
        x_max * (sum_sq / n).sqrt()
    } else {
        0.0
    };

    if !x_scale.is_finite() || x_scale <= ROUNDING_NOISE * x_mean.abs() {
        return constant;
    }
    let none = (x_mean, x_scale, 0.0, y_mean);
    let y: Vec<f64> = y.iter().map(|y| y - y_mean).collect();
    let s_xx: f64 = x.iter().map(|x| x * x).sum();
    let s_xy: f64 = x.iter().zip(&y).map(|(x, y)| x * y).sum();
    if !(s_xx.is_finite() && s_xy.is_finite() && s_xx > 0.0 && s_xy > 0.0) {
        return none;
    }
    let ols = s_xy / s_xx;
    let e: Vec<f64> = x.iter().zip(&y).map(|(x, y)| ols.mul_add(-x, *y)).collect();
    let h: Vec<f64> = x.iter().map(|x| x * x / s_xx + n.recip()).collect();
    if h.iter().any(|&h| h >= FULL_LEVERAGE) {
        return none;
    }
    let u: Vec<f64> = (0..x.len())
        .map(|i| (x[i] / s_xy) * e[i] / (1.0 - h[i]).sqrt())
        .collect();
    let (meat_rel, count) = spans.gram_meat_and_neff(&u);
    let count = count.get();
    if count <= 2.0 {
        return none;
    }
    let y_max = y.iter().fold(0.0_f64, |largest, y| largest.max(y.abs()));
    let (residual, total) = if y_max > 0.0 {
        (
            e.iter().map(|e| (e / y_max).powi(2)).sum::<f64>(),
            y.iter().map(|y| (y / y_max).powi(2)).sum::<f64>(),
        )
    } else {
        (0.0, 0.0)
    };
    let weight = if residual <= NOISELESS * total {
        1.0
    } else if !meat_rel.is_finite() || meat_rel <= 0.0 {
        return none;
    } else {
        let t2 = (count - 2.0) / (count * meat_rel);
        horseshoe_weight(t2)
    };

    let beta = weight * ols;
    if !beta.is_finite() {
        return none;
    }
    (x_mean, x_scale, beta, y_mean)
}

/// The Horseshoe's posterior share of a slope of t-statistic `t^2`, at global scale `tau = 2`
/// (`HORSESHOE_TAU`) and a half-Cauchy prior on the local scale, rising with `t^2` from
/// `4/3 - 2 sqrt(3) / (3 ln(2 + sqrt(3)))` (~0.4565) to 1:
/// `int_0^1 (s^2 / (tau^2 (1 - s^2) + s^2)) exp(t^2 (s^2 - 1) / 2) ds` over the same without
/// `s^2`.
///
/// Both integrals are taken on `[s_0, 1]`, beyond which the exponential factor is below `e^-30` of
/// its largest (and the prior factor is smaller still), split into two halves each integrated by
/// 24-point Gauss-Legendre quadrature, within `1e-12` for `t` up to `1e4`.
fn horseshoe_weight(t2: f64) -> f64 {
    if t2.is_infinite() && t2.is_sign_positive() {
        return 1.0;
    }
    let tau2 = HORSESHOE_TAU * HORSESHOE_TAU;
    let from = (1.0 - TAIL / t2).max(0.0).sqrt();
    let quarter = (1.0 - from) / 4.0;
    let (mut moment, mut mass) = (0.0, 0.0);

    for middle in [from + quarter, 1.0 - quarter] {
        for (node, weight) in GAUSS_LEGENDRE {
            for s in [
                quarter.mul_add(-node, middle),
                quarter.mul_add(node, middle),
            ] {
                let delta = s.mul_add(s, -1.0);
                let prior = (1.0 - tau2).mul_add(delta, 1.0);
                let density = weight * (0.5 * t2 * delta).exp() / prior;
                moment = (s * s).mul_add(density, moment);
                mass += density;
            }
        }
    }
    moment / mass
}

fn mean(values: impl ExactSizeIterator<Item = f64>) -> f64 {
    #[allow(clippy::cast_precision_loss, reason = "a count of rows")]
    let count = values.len() as f64;
    values.sum::<f64>() / count
}

/// Whether any prediction differs from the first, to the bit.
fn varies(mut predictions: impl Iterator<Item = f64>) -> bool {
    let first = predictions.next();
    predictions.any(|prediction| Some(prediction) != first)
}

#[cfg(test)]
mod tests {
    use nautilus_core::UnixNanos;
    use rstest::rstest;

    use super::*;
    use crate::model::spans::Span;

    fn near(actual: f64, expected: f64) {
        assert!((actual - expected).abs() < 1e-12, "{actual} != {expected}");
    }

    /// `count` disjoint hourly spans.
    fn disjoint(count: usize) -> Spans {
        let hour = 3_600_000_000_000_u64;
        Spans::new((0..count as u64).map(|i| Span {
            start: UnixNanos::from(i * hour),
            end: UnixNanos::from(i * hour + hour / 2),
        }))
    }

    /// `count` spans over the same hour.
    fn identical(count: usize) -> Spans {
        Spans::new((0..count).map(|_| Span {
            start: UnixNanos::from(0),
            end: UnixNanos::from(3_600_000_000_000),
        }))
    }

    /// A fit with no noise keeps its least-squares slopes whole: `Ybar = 0.25 + 0.5 C` and
    /// `T = 0.5 + 0.75 D`, the mean `D` 0.5. At `C = 1` and `D = 1` the level is `0.25 + 0.5`, the
    /// side call `0.75 (1 - 0.5)`, and each side's expected R the level plus or less half of it.
    #[rstest]
    fn a_noiseless_pairs_level_and_side_call_are_their_least_squares_slopes() {
        let (cs, ds) = ([0.0, 1.0, 2.0, 3.0], [1.0, -1.0, 2.0, 0.0]);
        let ys = cs.map(|c| 0.5f64.mul_add(c, 0.25));
        let ts = ds.map(|d| 0.75f64.mul_add(d, 0.5));
        let spans = disjoint(4);

        let fit = Ksplit {
            level: Line::fit(&cs, &ys, &spans).unwrap(),
            side_call: CenteredSlope::fit(&ds, &ts, &spans).unwrap(),
        };

        near(fit.level.alpha, 0.25);
        near(fit.level.beta, 0.5);
        near(fit.side_call.center, 0.5);
        near(fit.side_call.beta, 0.75);
        let expected = fit.apply(1.0, 1.0);
        near(expected.level, 0.75);
        near(expected.side_call, 0.375);
        near(expected.of(Side::Long), 0.9375);
        near(expected.of(Side::Short), 0.5625);
    }

    /// The predictions `0..40` and R `0.5 x` plus residuals `±k` in a pattern orthogonal to `x`, so
    /// the least-squares slope stays 0.5 whatever `k`.
    fn noisy_line(k: f64) -> (Vec<f64>, Vec<f64>) {
        let xs: Vec<f64> = (0..40).map(f64::from).collect();
        let ys: Vec<f64> = xs
            .iter()
            .enumerate()
            .map(|(i, x)| {
                let e = if matches!(i % 4, 0 | 3) { k } else { -k };
                0.5f64.mul_add(*x, e)
            })
            .collect();
        (xs, ys)
    }

    /// `count` spans of one, two and three hours in turn, each opening an hour after the one
    /// before: a span of one hour overlaps no later span, of two hours the next, and of three the
    /// next two.
    fn staggered(count: usize) -> Spans {
        let hour = 3_600_000_000_000_u64;
        Spans::new((0..count as u64).map(|i| Span {
            start: UnixNanos::from(i * hour),
            end: UnixNanos::from((i + 1 + i % 3) * hour),
        }))
    }

    /// The least-squares slope 0.5 of `noisy_line(k)` shrunk by its t-statistic, the noisier the
    /// rows the more, towards `w(0) / 2` (~0.2283), the intercept `9.75 - 19.5 beta` through the
    /// means.
    ///
    /// Worked outside the code from the estimator's formulas by adaptive QUADPACK quadrature at
    /// `tau = 2`: `S_xx = 5330`, `S_xy = 2665`, the residuals `±k`, the leverages
    /// `1/40 + x_i^2 / S_xx`, the HC2 scores `x_i e_i / sqrt(1 - h_i)`, the meat `s' K s` with
    /// `K_ij` taken pair by pair from its definition, `N_eff = 40^2 / sum_ij K_ij`,
    /// `t^2 = S_xy^2 (N_eff - 2) / (meat N_eff)` and the Horseshoe's weight at `tau = 2`:
    /// - Disjoint spans, `N_eff = 40`: `t^2` 4707.17, 294.198, 18.3874, 1.14921 and 0.0718258.
    /// - Staggered spans, `N_eff = 21.2135`: `t^2` 22.4282 and 1.40176. The overlaps lower the
    ///   meat, to 0.78 of its disjoint value, by more than the smaller `N_eff` raises it, so the
    ///   slope shrinks less than over disjoint spans.
    #[rstest]
    #[case::barely_noisy(0.5, disjoint(40), 0.499_787_783_003_191_93, 0.004_138_231_437_757_16)]
    #[case::a_little_noisy(2.0, disjoint(40), 0.496_655_040_013_005_9, 0.065_226_719_746_384_28)]
    #[case::noisy(8.0, disjoint(40), 0.452_563_149_548_035, 0.925_018_583_813_317_4)]
    #[case::very_noisy(32.0, disjoint(40), 0.259_331_697_132_232_5, 4.693_031_905_921_467)]
    #[case::all_noise(128.0, disjoint(40), 0.230_210_585_268_396_88, 5.260_893_587_266_261)]
    #[case::noisy_over_staggered_spans(
        8.0,
        staggered(40),
        0.460_676_576_159_248,
        0.766_806_764_894_663_9
    )]
    #[case::very_noisy_over_staggered_spans(
        32.0,
        staggered(40),
        0.266_080_015_734_412_4,
        4.561_439_693_178_958
    )]
    fn a_slope_shrinks_by_its_t_statistic_over_its_rows_spans(
        #[case] k: f64,
        #[case] spans: Spans,
        #[case] beta: f64,
        #[case] alpha: f64,
    ) {
        let (xs, ys) = noisy_line(k);

        let line = Line::fit(&xs, &ys, &spans).unwrap();

        near(line.beta, beta);
        near(line.alpha, alpha);
    }

    /// The weight at `tau = 2`, worked outside the code by adaptive QUADPACK quadrature (and in
    /// closed form at `t^2 = 0`: `4/3 - 2 sqrt(3) / (3 ln(2 + sqrt(3)))`).
    #[rstest]
    #[case(0.0, 0.456_539_518_530_632_8)]
    #[case(0.25, 0.470_064_584_761_596_3)]
    #[case(1.0, 0.510_642_713_838_744_6)]
    #[case(4.0, 0.659_090_020_224_023_1)]
    #[case(9.0, 0.811_138_307_966_225_7)]
    #[case(25.0, 0.928_957_147_007_627_7)]
    #[case(100.0, 0.980_836_597_833_608_4)]
    #[case(1e4, 0.999_800_099_798_505_7)]
    #[case(1e8, 0.999_999_980_000_001_2)]
    fn the_horseshoes_weight_is_its_posterior_share(#[case] t2: f64, #[case] expected: f64) {
        let weight = horseshoe_weight(t2);

        assert!((weight - expected).abs() < 1e-11, "{weight} != {expected}");
    }

    #[rstest]
    fn the_horseshoes_weight_rises_with_the_t_statistic_from_its_null_floor_to_one() {
        let weights: Vec<f64> = (0..=400)
            .map(|i| horseshoe_weight(0.05 * f64::from(i).powi(2)))
            .collect();
        let floor = 4.0 / 3.0 - 2.0 * 3.0_f64.sqrt() / (3.0 * (2.0 + 3.0_f64.sqrt()).ln());

        assert!(weights.windows(2).all(|two| two[0] < two[1]), "{weights:?}");
        assert!((weights[0] - floor).abs() < 1e-12, "{}", weights[0]);
        assert!(weights[400] < 1.0, "{}", weights[400]);
    }

    #[rstest]
    fn the_horseshoes_weight_at_infinite_t_statistic_is_one() {
        assert_eq!(horseshoe_weight(f64::INFINITY), 1.0);
    }

    /// Scaling both `x` and `y` leaves `noisy_line(8.0)`'s shrunk slope unchanged, even where
    /// unscaled `s_xy^2` and `meat` would overflow at `1e100` or underflow at `1e-100`.
    #[rstest]
    #[case::unit(1.0)]
    #[case::huge(1e100)]
    #[case::tiny(1e-100)]
    fn a_shrunk_slope_is_scale_invariant_across_extreme_magnitudes(#[case] scale: f64) {
        let (xs, ys) = noisy_line(8.0);
        let (xs, ys): (Vec<f64>, Vec<f64>) = xs
            .iter()
            .zip(&ys)
            .map(|(x, y)| (x * scale, y * scale))
            .unzip();

        let line = Line::fit(&xs, &ys, &disjoint(40)).unwrap();

        near(line.beta, 0.452_563_149_548_035);
    }

    /// A near-noiseless line of slope 0.1 at `1e80`, whose relative residual variance (~`7.5e-27`)
    /// exceeds `NOISELESS` (`1e-30`) so it takes the Horseshoe branch, stays at 0.1 rather than
    /// overflowing `s_xy^2` into a weight that is not finite, which would fit no slope.
    #[rstest]
    fn a_near_noiseless_line_at_large_scale_keeps_its_slope() {
        let scale = 1e80;
        let xs: Vec<f64> = (0..40).map(|i| f64::from(i) * scale).collect();
        let ys: Vec<f64> = xs
            .iter()
            .enumerate()
            .map(|(i, x)| {
                let e = if matches!(i % 4, 0 | 3) { 1e67 } else { -1e67 };
                0.1_f64.mul_add(*x, e)
            })
            .collect();

        let line = Line::fit(&xs, &ys, &disjoint(40)).unwrap();

        near(line.beta, 0.1);
    }

    /// Predictions scaled by `k` calibrate to what the unscaled ones do: the line and the centered
    /// slope of `noisy_line(8.0)`, worked in `a_slope_shrinks_by_its_t_statistic_over_its_rows_spans`,
    /// at each of its predictions, the slope over the scaled predictions `0.453 / k`, steeper than
    /// one and a half where `k` is below 0.30.
    #[rstest]
    #[case::ten_thousandth(1e-4)]
    #[case::tenth(0.1)]
    #[case::ten_thousandfold(1e4)]
    fn scaled_predictions_calibrate_to_what_the_unscaled_ones_do(#[case] k: f64) {
        let (beta, alpha): (f64, f64) = (0.452_563_149_548_035, 0.925_018_583_813_317_4);
        let (xs, ys) = noisy_line(8.0);
        let scaled: Vec<f64> = xs.iter().map(|x| x * k).collect();

        let line = Line::fit(&scaled, &ys, &disjoint(40)).unwrap();
        let slope = CenteredSlope::fit(&scaled, &ys, &disjoint(40)).unwrap();

        for (x, at) in xs.iter().zip(&scaled) {
            near(line.apply(*at), beta.mul_add(*x, alpha));
            near(slope.apply(*at), beta * (x - 19.5));
        }
    }

    /// Predictions spread `1e-160` apart against R of `1e150` have a least-squares slope past the
    /// largest float, `S_xy / S_xx` about `1e-10 / 1e-320`, which fits no slope: the line is the
    /// mean R and the centered slope nought.
    #[rstest]
    fn a_least_squares_slope_past_the_largest_float_fits_no_slope() {
        let xs = [0.0, 1e-160, 2e-160, 3e-160, 4e-160, 5e-160];
        let ys = [0.0, 2e150, 1e150, 4e150, 3e150, 5e150];

        let line = Line::fit(&xs, &ys, &disjoint(6)).unwrap();
        let slope = CenteredSlope::fit(&xs, &ys, &disjoint(6)).unwrap();

        assert_eq!(line.beta, 0.0);
        assert_eq!(line.alpha, 2.5e150);
        assert_eq!(slope.beta, 0.0);
    }

    /// A row of `x` 1 among noughts has a leverage of 1: `1/n + (1 - 1/n)^2 / ((n - 1)/n)`.
    #[rstest]
    fn a_row_of_full_leverage_fits_no_slope() {
        let line = Line::fit(
            &[0.0, 0.0, 0.0, 0.0, 1.0],
            &[0.1, -0.1, 0.2, 0.0, 1.0],
            &disjoint(5),
        )
        .unwrap();

        assert_eq!(line.beta, 0.0);
        near(line.alpha, 0.24);
    }

    /// `count` spans of 1000 minutes, each a minute after the one before, which count about one.
    fn nearly_identical(count: usize) -> Spans {
        let minute = 60_000_000_000_u64;
        Spans::new((0..count as u64).map(|i| Span {
            start: UnixNanos::from(i * minute),
            end: UnixNanos::from((i + 1000) * minute),
        }))
    }

    /// The mean R of `noisy_line` is 9.75, its rows' spans counting two or fewer.
    #[rstest]
    #[case::wholly(identical(40))]
    #[case::nearly_wholly(nearly_identical(40))]
    fn rows_whose_spans_overlap_wholly_or_nearly_fit_no_slope(#[case] spans: Spans) {
        let (xs, ys) = noisy_line(2.0);

        let line = Line::fit(&xs, &ys, &spans).unwrap();

        assert_eq!(line.beta, 0.0);
        near(line.alpha, 9.75);
    }

    /// The rows of a pair, each its level model's prediction `C`, its mean R, its side-call
    /// model's prediction `D` and its long's R less its short's.
    struct PairRows {
        cs: Vec<f64>,
        ys: Vec<f64>,
        ds: Vec<f64>,
        ts: Vec<f64>,
    }

    /// `count` rows of a pair whose level model predicts 0.1 and side-call model nought, the
    /// long's R `i mod 3 + 0.1` on row `i` and the short's 0.3.
    fn never_varying(count: u8) -> PairRows {
        let (long, short): (Vec<f64>, Vec<f64>) =
            (0..count).map(|i| (f64::from(i % 3) + 0.1, 0.3)).unzip();
        PairRows {
            cs: vec![0.1; count.into()],
            ys: long
                .iter()
                .zip(&short)
                .map(|(l, s)| (l + s) / 2.0)
                .collect(),
            ds: vec![0.0; count.into()],
            ts: long.iter().zip(&short).map(|(l, s)| l - s).collect(),
        }
    }

    /// Two rows of a pair whose predictions vary, `C` 0 and 0.75, the mean R 0.3 and 0.8, `D` 0
    /// and 0.5 and `T` 0.4 and 1.4.
    fn two_rows() -> PairRows {
        PairRows {
            cs: vec![0.0, 0.75],
            ys: vec![0.3, 0.8],
            ds: vec![0.0, 0.5],
            ts: vec![0.4, 1.4],
        }
    }

    /// Predictions that never vary fit no slope even where their mean rounds away from them, as
    /// 0.1's does over 24, 30, 37 and 50 rows, whose mean R is `(i mod 3 + 0.4) / 2` over the
    /// rows. Two rows fit none however they vary.
    #[rstest]
    #[case::never_varying_over_24_rows(never_varying(24), 0.7, 0.0, 0.0)]
    #[case::never_varying_over_30_rows(never_varying(30), 0.7, 0.0, 0.0)]
    #[case::never_varying_over_37_rows(never_varying(37), (36.0 / 37.0 + 0.4) / 2.0, 0.0, 0.0)]
    #[case::never_varying_over_50_rows(never_varying(50), 0.69, 0.0, 0.0)]
    #[case::two_rows(two_rows(), 0.55, 0.25, 0.25)]
    fn predictions_that_never_vary_or_two_rows_fit_no_slope(
        #[case] rows: PairRows,
        #[case] mean_r: f64,
        #[case] center: f64,
        #[case] scale: f64,
    ) {
        let spans = disjoint(rows.cs.len());

        let level = Line::fit(&rows.cs, &rows.ys, &spans).unwrap();
        let side_call = CenteredSlope::fit(&rows.ds, &rows.ts, &spans).unwrap();

        assert_eq!(level.beta, 0.0);
        near(level.alpha, mean_r);
        assert_eq!(level.z(rows.cs[0]), 0.0);
        assert_eq!(
            side_call,
            CenteredSlope {
                center,
                scale,
                beta: 0.0,
            }
        );
        assert_eq!(side_call.z(rows.ds[0]), 0.0);
    }

    /// Standardizing a prediction against its calibration window's mean and standard deviation is
    /// invariant to rescaling the raw predictions, and returns nought when the calibration shrank
    /// its slope to nought or saw no variation.
    #[rstest]
    fn z_is_invariant_to_prediction_scale_and_nought_when_slope_is_nought() {
        let (xs, ys) = noisy_line(2.0);
        let scaled_xs: Vec<f64> = xs.iter().map(|x| x * 100.0 + 7.0).collect();
        let spans = disjoint(xs.len());

        let line = Line::fit(&xs, &ys, &spans).unwrap();
        let scaled_line = Line::fit(&scaled_xs, &ys, &spans).unwrap();
        let slope = CenteredSlope::fit(&xs, &ys, &spans).unwrap();
        let scaled_slope = CenteredSlope::fit(&scaled_xs, &ys, &spans).unwrap();
        let flat_line = Line {
            alpha: 0.2,
            beta: 0.0,
            center: 1.0,
            scale: 0.5,
        };
        let zero_scale_slope = CenteredSlope {
            center: 1.0,
            scale: 0.0,
            beta: 1.0,
        };

        assert!(line.beta > 0.0);
        assert!(slope.beta > 0.0);
        near(line.z(3.0), scaled_line.z(307.0));
        near(slope.z(3.0), scaled_slope.z(307.0));
        assert_eq!(flat_line.z(3.0), 0.0);
        assert_eq!(zero_scale_slope.z(3.0), 0.0);
    }

    /// A prediction varying only by IEEE-754 rounding noise around a nonzero level fits no slope
    /// and yields z-score nought.
    #[rstest]
    fn predictions_varying_only_by_rounding_noise_fit_no_slope() {
        let xs: Vec<f64> = (0..40)
            .map(|i| -0.03 + if i % 2 == 0 { 1e-16 } else { -1e-16 })
            .collect();
        let ys: Vec<f64> = (0..40)
            .map(|i| if i % 2 == 0 { 1.0 } else { -1.0 })
            .collect();
        let spans = disjoint(xs.len());

        let line = Line::fit(&xs, &ys, &spans).unwrap();
        let slope = CenteredSlope::fit(&xs, &ys, &spans).unwrap();

        assert_eq!(line.beta, 0.0);
        assert_eq!(line.scale, 0.0);
        assert_eq!(line.z(-0.03), 0.0);
        assert_eq!(slope.beta, 0.0);
        assert_eq!(slope.scale, 0.0);
        assert_eq!(slope.z(-0.03), 0.0);
    }

    /// A trend over the window moves every long's R by `drift` and every short's by `-drift`, and
    /// a model following it moves `D` by `lean`: neither changes the side call's slope, nor what it
    /// says of a decision as far from the mean `D`.
    #[rstest]
    #[case::a_persistent_trend(0.5, 0.0)]
    #[case::a_reversal(-0.5, 0.0)]
    #[case::followed_by_the_model(0.5, 0.3)]
    #[case::reversed_against_the_model(-0.5, 0.3)]
    fn a_trend_over_the_window_leaves_the_side_call_as_it_is(
        #[case] drift: f64,
        #[case] lean: f64,
    ) {
        let ds = [
            0.4, -0.2, 0.9, -0.7, 0.1, 0.3, -0.5, 0.6, -0.1, 0.8, -0.4, 0.0,
        ];
        let noise = [
            0.3, -0.6, 0.2, 0.5, -0.4, 0.1, 0.7, -0.3, -0.2, 0.4, 0.0, -0.5,
        ];
        let ts: Vec<f64> = ds
            .iter()
            .zip(noise)
            .map(|(d, e)| 0.6f64.mul_add(*d, e))
            .collect();
        let spans = disjoint(12);
        let flat = CenteredSlope::fit(&ds, &ts, &spans).unwrap();
        let ds_leaning = ds.map(|d| d + lean);
        let ts_drifting: Vec<f64> = ts.iter().map(|t| 2.0f64.mul_add(drift, *t)).collect();

        let trending = CenteredSlope::fit(&ds_leaning, &ts_drifting, &spans).unwrap();

        assert!(flat.beta > 0.0, "{flat:?}");
        near(trending.beta, flat.beta);
        near(trending.center, flat.center + lean);
        near(trending.apply(0.6 + lean), flat.apply(0.6));
    }

    /// The line through the means: a noiseless `R = 0.25 + 0.5 x` keeps both, as does a steep
    /// `R = 1 + 2 x`, and R falling as `x` rises fits the mean R 0.4. The shrunk slope of
    /// `noisy_line(8.0)` is the one worked in `a_slope_shrinks_by_its_t_statistic_over_its_rows_spans`.
    #[rstest]
    #[case::noiseless(&[0.0, 1.0, 2.0, 3.0], &[0.25, 0.75, 1.25, 1.75], 0.25, 0.5)]
    #[case::steep(&[0.0, 2.0, 4.0, 6.0], &[1.0, 5.0, 9.0, 13.0], 1.0, 2.0)]
    #[case::the_wrong_way(&[0.0, 1.0, 2.0, 3.0], &[0.9, 0.4, 0.5, -0.2], 0.4, 0.0)]
    #[case::shrunk(
        &noisy_line(8.0).0,
        &noisy_line(8.0).1,
        0.925_018_583_813_317_4,
        0.452_563_149_548_035
    )]
    fn a_line_is_the_shrunk_slope_of_r_on_the_predictions_through_their_means(
        #[case] predictions: &[f64],
        #[case] realized: &[f64],
        #[case] alpha: f64,
        #[case] beta: f64,
    ) {
        let line = Line::fit(predictions, realized, &disjoint(predictions.len())).unwrap();

        near(line.alpha, alpha);
        near(line.beta, beta);
    }

    /// The slope through the mean prediction with no intercept: a noiseless `T = 0.5 + 0.75 D`
    /// over `D` of mean 0.5 keeps its slope, the intercept 0.5 going nowhere, and R falling as the
    /// predictions rise fits none. The shrunk slope of `noisy_line(8.0)`, centered on 19.5, is the
    /// one worked in `a_slope_shrinks_by_its_t_statistic_over_its_rows_spans`.
    #[rstest]
    #[case::noiseless(&[1.0, -1.0, 2.0, 0.0], &[1.25, -0.25, 2.0, 0.5], 0.5, 0.75)]
    #[case::the_wrong_way(&[0.0, 1.0, 2.0, 3.0], &[0.9, 0.4, 0.5, -0.2], 1.5, 0.0)]
    #[case::shrunk(&noisy_line(8.0).0, &noisy_line(8.0).1, 19.5, 0.452_563_149_548_035)]
    fn a_centered_slope_is_the_shrunk_slope_of_r_on_the_predictions_through_their_mean(
        #[case] predictions: &[f64],
        #[case] realized: &[f64],
        #[case] center: f64,
        #[case] beta: f64,
    ) {
        let slope =
            CenteredSlope::fit(predictions, realized, &disjoint(predictions.len())).unwrap();

        near(slope.center, center);
        near(slope.beta, beta);
    }

    /// Each refusal names the counts it was given.
    #[rstest]
    #[case::no_row(&[], &[], 0, &["no row"])]
    #[case::fewer_realized_than_predictions(&[0.0, 1.0, 2.0], &[0.5, 0.75], 3, &["3", "2"])]
    #[case::more_spans_than_rows(&[0.0, 1.0, 2.0], &[0.5, 0.75, 1.0], 5, &["3", "5"])]
    fn a_line_or_centered_slope_of_no_row_or_of_slices_of_other_lengths_is_refused(
        #[case] predictions: &[f64],
        #[case] realized: &[f64],
        #[case] spans: usize,
        #[case] facts: &[&str],
    ) {
        let whys = [
            Line::fit(predictions, realized, &disjoint(spans))
                .unwrap_err()
                .to_string(),
            CenteredSlope::fit(predictions, realized, &disjoint(spans))
                .unwrap_err()
                .to_string(),
        ];

        for why in whys {
            for fact in facts {
                assert!(why.contains(fact), "{why} names no {fact}");
            }
        }
    }
}
