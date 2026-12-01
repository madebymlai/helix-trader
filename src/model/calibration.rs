//! Calibrates a model's predictions into what a decision weighs.
//!
//! The side models of a pair are calibrated together (`Ksplit`) on their out-of-fold predictions
//! (`train`), which no model predicting them was fitted on. Two parts are fitted:
//! - The level: a line on the mean of the sides' predictions, `C' = alpha_C + beta_C C`.
//! - The side call: a slope on the long's prediction less the short's, centered on its mean over
//!   the rows, `D' = beta_D (D - center)`, with no intercept of its own.
//!
//! A two-sided pair trades the side call's ranking of the rows, not a drift of the window: a
//! window's trend moves the mean of `D` and of the long's R less the short's, which the centering
//! takes out of both, so it neither inflates `beta_D` nor, reversed, zeroes it. A one-sided
//! strategy carries a structural drift in its level's intercept. A one-sided strategy and a meta
//! model use the level line alone (`Line`).
//!
//! Each slope is the least-squares slope shrunk by how sure it is (`fit_shrunk_slope`). A pick
//! fires where its expected R clears its margin, so it selects the slopes that came out high by
//! chance; shrinking each by its own t-statistic keeps that winner's curse off the picks. The
//! t-statistic is scale-invariant, its variance a heteroskedasticity-consistent (HC2) sandwich
//! over the rows' overlapping spans (`spans::Spans::gram_meat_and_neff`), and the shrinkage the
//! posterior mean under a Horseshoe prior (`horseshoe_weight`). Each slope is at most 1.5 and never
//! below nought: a part that ranks the rows the wrong way shows no signal.
//!
//! Nautilus has no calibration.

use serde::{Deserialize, Serialize};

use super::{spans::Spans, targets::Side};

/// The largest slope.
const STEEPEST: f64 = 1.5;

/// A row of at least this leverage fits its own residual, so the slope's variance is unknown.
const FULL_LEVERAGE: f64 = 1.0 - 1e-12;

/// Residuals of at most this share of the variance of R are a fit with no noise.
const NOISELESS: f64 = 1e-30;

/// The quadrature drops the part of `[0, 1]` where the Horseshoe's integrand is below `e^-30` of
/// its largest, `t^2 (1 - s^2) / 2 > 30`.
const TAIL: f64 = 60.0;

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

/// A line, `alpha + beta x`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Line {
    pub alpha: f64,
    pub beta: f64,
}

impl Line {
    /// Fits the line of `realized` R on `predictions`, row `i` spanning `spans`' span `i`: the
    /// shrunk slope (`fit_shrunk_slope`) through their means.
    ///
    /// # Errors
    ///
    /// Returns an error if there is no row, or the slices and `spans` differ in length.
    pub fn fit(predictions: &[f64], realized: &[f64], spans: &Spans) -> anyhow::Result<Self> {
        let (x_mean, beta, y_mean) = fit_rows(predictions, realized, spans)?;
        Ok(Self {
            alpha: beta.mul_add(-x_mean, y_mean),
            beta,
        })
    }

    /// The line at `x`.
    #[must_use]
    pub fn apply(&self, x: f64) -> f64 {
        self.beta.mul_add(x, self.alpha)
    }
}

/// A slope through the mean of its predictions, `beta (x - center)`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct CenteredSlope {
    /// The mean of the predictions it was fitted on.
    pub center: f64,
    /// The shrunk slope, in `[0, 1.5]`.
    pub beta: f64,
}

impl CenteredSlope {
    /// Fits the slope of `realized` R on `predictions`, row `i` spanning `spans`' span `i`: the
    /// shrunk slope (`fit_shrunk_slope`), centered on the mean prediction, with no intercept.
    ///
    /// # Errors
    ///
    /// Returns an error if there is no row, or the slices and `spans` differ in length.
    pub fn fit(predictions: &[f64], realized: &[f64], spans: &Spans) -> anyhow::Result<Self> {
        let (center, beta, _) = fit_rows(predictions, realized, spans)?;
        Ok(Self { center, beta })
    }

    /// The slope at `x`.
    #[must_use]
    pub fn apply(&self, x: f64) -> f64 {
        self.beta * (x - self.center)
    }
}

/// The level `C' = alpha_C + beta_C C` and the side call `D' = beta_D (D - center)`.
///
/// The side call is none for one side.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Ksplit {
    /// The line of the level.
    pub level: Line,
    /// The side call, none for one side.
    pub side_call: Option<CenteredSlope>,
}

/// A decision's calibrated level `C'` and side call `D'`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Expected {
    pub level: f64,
    pub side_call: f64,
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
    /// Fits the calibration to `rows`, whose spans are `spans`, one for each row.
    ///
    /// Each row holds one or two sides, the long first, as (prediction, realized R). The level is
    /// the shrunk slope of the mean R on the mean prediction `C`, through their means. The side
    /// call is the shrunk slope of the long's R less the short's on `D`, the long's prediction less
    /// the short's, centered on the mean `D`.
    ///
    /// # Errors
    ///
    /// Returns an error if there is no row, `spans` holds a span for other than each row, or a
    /// row has neither one side nor two.
    pub fn fit(rows: &[Vec<(f64, f64)>], spans: &Spans) -> anyhow::Result<Self> {
        anyhow::ensure!(!rows.is_empty(), "no row to calibrate the models on");
        let pair = match rows[0].len() {
            1 => false,
            2 => true,
            sides => anyhow::bail!("a row of {sides} sides to calibrate"),
        };
        let (c, r): (Vec<f64>, Vec<f64>) = rows
            .iter()
            .map(|sides| {
                (
                    mean(sides.iter().map(|side| side.0)),
                    mean(sides.iter().map(|side| side.1)),
                )
            })
            .unzip();
        let level = Line::fit(&c, &r, spans)?;
        let side_call = if pair {
            let (d, t): (Vec<f64>, Vec<f64>) = rows
                .iter()
                .map(|sides| (sides[0].0 - sides[1].0, sides[0].1 - sides[1].1))
                .unzip();
            Some(CenteredSlope::fit(&d, &t, spans)?)
        } else {
            None
        };
        Ok(Self { level, side_call })
    }

    /// Returns the calibrated expectation of `predictions`, the long's first.
    #[must_use]
    pub fn apply(&self, predictions: &[f64]) -> Expected {
        let level = self.level.apply(mean(predictions.iter().copied()));
        let side_call = match (self.side_call, predictions) {
            (Some(slope), &[long, short]) => slope.apply(long - short),
            _ => 0.0,
        };
        Expected { level, side_call }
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
) -> anyhow::Result<(f64, f64, f64)> {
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

/// Returns the means of `x` and `y` and the least-squares slope of `y` on `x`, shrunk by its
/// t-statistic and clipped to at most 1.5, as `(x mean, slope, y mean)`. Row `i` spans `spans`'
/// span `i`.
///
/// The slope is nought where it is not positive or cannot be judged:
/// - An `x` that never varies, to the bit.
/// - A covariance not above nought, or a sum that is not finite.
/// - A row of full leverage, which fits its own residual, as each of two rows does.
/// - Spans overlapping so much that they count two rows or fewer (`EffectiveCount`).
/// - Residuals that are not nought but whose variance comes to nought.
///
/// The slope's variance is HC2's sandwich, the normalized scores `(x_i / S_xy) e_i / sqrt(1 - h_i)`
/// summed over the spans' overlap and scaled by `N_eff / (N_eff - 2)` for the two fitted
/// parameters, keeping the relative meat `meat / S_xy^2` invariant across scales. Its weight is
/// the Horseshoe's at `t^2 = (N_eff - 2) / (N_eff * meat_rel)`, or 1 for residuals of nought.
#[allow(clippy::many_single_char_names, reason = "the estimator's own symbols")]
fn fit_shrunk_slope(x: &[f64], y: &[f64], spans: &Spans) -> (f64, f64, f64) {
    let (x_mean, y_mean) = (mean(x.iter().copied()), mean(y.iter().copied()));
    let none = (x_mean, 0.0, y_mean);
    if !varies(x.iter().copied()) {
        return none;
    }
    let x: Vec<f64> = x.iter().map(|x| x - x_mean).collect();
    let y: Vec<f64> = y.iter().map(|y| y - y_mean).collect();
    let s_xx: f64 = x.iter().map(|x| x * x).sum();
    let s_xy: f64 = x.iter().zip(&y).map(|(x, y)| x * y).sum();
    if !(s_xx.is_finite() && s_xy.is_finite() && s_xx > 0.0 && s_xy > 0.0) {
        return none;
    }
    let ols = s_xy / s_xx;
    #[allow(clippy::cast_precision_loss, reason = "a count of rows")]
    let n = x.len() as f64;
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

    if !weight.is_finite() {
        return none;
    }
    (x_mean, (weight * ols).min(STEEPEST), y_mean)
}

/// The Horseshoe's posterior share of a slope of t-statistic `t^2`, at a global scale of 1 and a
/// half-Cauchy prior on the local scale, in `[1/3, 1]`, rising with `t^2`:
/// `int_0^1 s^2 exp(t^2 (s^2 - 1) / 2) ds / int_0^1 exp(t^2 (s^2 - 1) / 2) ds`.
///
/// Both integrals are taken on `[s_0, 1]`, beyond which the integrand is below `e^-30` of its
/// largest, by 24-point Gauss-Legendre quadrature, within `1e-11` for `t` up to `1e4`.
fn horseshoe_weight(t2: f64) -> f64 {
    if t2.is_infinite() && t2.is_sign_positive() {
        return 1.0;
    }
    let from = (1.0 - TAIL / t2).max(0.0).sqrt();
    let (half, middle) = ((1.0 - from) / 2.0, f64::midpoint(1.0, from));
    let (mut moment, mut mass) = (0.0, 0.0);

    for (node, weight) in GAUSS_LEGENDRE {
        for s in [half.mul_add(-node, middle), half.mul_add(node, middle)] {
            let density = weight * (0.5 * t2 * s.mul_add(s, -1.0)).exp();
            moment = (s * s).mul_add(density, moment);
            mass += density;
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

    /// The pair's rows of levels `cs` and side calls `ds`, the mean R `ys` and the long's R less
    /// the short's `ts`.
    fn pair_rows(cs: &[f64], ds: &[f64], ys: &[f64], ts: &[f64]) -> Vec<Vec<(f64, f64)>> {
        (0..cs.len())
            .map(|i| {
                vec![
                    (cs[i] + ds[i] / 2.0, ys[i] + ts[i] / 2.0),
                    (cs[i] - ds[i] / 2.0, ys[i] - ts[i] / 2.0),
                ]
            })
            .collect()
    }

    fn one_side(xs: &[f64], ys: &[f64]) -> Vec<Vec<(f64, f64)>> {
        xs.iter().zip(ys).map(|(&x, &y)| vec![(x, y)]).collect()
    }

    /// A fit with no noise keeps its least-squares slopes whole: `R = 0.25 + 0.5 C` and
    /// `T = 0.5 + 0.75 D`, the mean `D` 0.5.
    #[rstest]
    fn a_noiseless_pairs_level_and_side_call_are_their_least_squares_slopes() {
        let (cs, ds) = ([0.0, 1.0, 2.0, 3.0], [1.0, -1.0, 2.0, 0.0]);
        let ys = cs.map(|c| 0.5f64.mul_add(c, 0.25));
        let ts = ds.map(|d| 0.75f64.mul_add(d, 0.5));

        let fit = Ksplit::fit(&pair_rows(&cs, &ds, &ys, &ts), &disjoint(4)).unwrap();

        near(fit.level.alpha, 0.25);
        near(fit.level.beta, 0.5);
        let side_call = fit.side_call.unwrap();
        near(side_call.center, 0.5);
        near(side_call.beta, 0.75);
        let expected = fit.apply(&[1.5, 0.5]);
        near(expected.level, 0.75);
        near(expected.side_call, 0.375);
        near(expected.of(Side::Long), 0.9375);
        near(expected.of(Side::Short), 0.5625);
    }

    /// `R = 2 C + 1` is clipped to 1.5, its intercept through the means, 3 and 7: `7 - 1.5 * 3`.
    #[rstest]
    fn a_slope_above_one_and_a_half_is_clipped_and_its_intercept_refitted_through_the_means() {
        let xs = [0.0, 2.0, 4.0, 6.0];
        let ys = xs.map(|x| 2f64.mul_add(x, 1.0));

        let fit = Ksplit::fit(&one_side(&xs, &ys), &disjoint(4)).unwrap();

        near(fit.level.beta, 1.5);
        near(fit.level.alpha, 2.5);
        assert_eq!(fit.side_call, None);
        let expected = fit.apply(&[1.0]);
        assert_eq!(expected.side_call, 0.0);
        near(expected.of(Side::Long), 4.0);
        near(expected.of(Side::Short), 4.0);
    }

    #[rstest]
    fn a_slope_ranking_the_rows_the_wrong_way_is_nought_and_its_level_the_mean_r() {
        let fit = Ksplit::fit(
            &one_side(&[0.0, 1.0, 2.0, 3.0], &[0.9, 0.4, 0.5, -0.2]),
            &disjoint(4),
        )
        .unwrap();

        assert_eq!(fit.level.beta, 0.0);
        near(fit.level.alpha, 0.4);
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

    /// The rows of one side of `noisy_line(k)`.
    fn noisy(k: f64) -> Vec<Vec<(f64, f64)>> {
        let (xs, ys) = noisy_line(k);
        one_side(&xs, &ys)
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

    /// The least-squares slope 0.5 of `noisy(k)` shrunk by its t-statistic, the noisier the rows
    /// the more, towards a third, the intercept `9.75 - 19.5 beta` through the means.
    ///
    /// Worked outside the code from the estimator's formulas in 50-digit `mpmath`: `S_xx = 5330`,
    /// `S_xy = 2665`, the residuals `±k`, the leverages `1/40 + x_i^2 / S_xx`, the HC2 scores
    /// `x_i e_i / sqrt(1 - h_i)`, the meat `s' K s` with `K_ij` taken pair by pair from its
    /// definition, `N_eff = 40^2 / sum_ij K_ij`, `t^2 = S_xy^2 (N_eff - 2) / (meat N_eff)` and the
    /// Horseshoe's weight by quadrature of its two integrals, checked against SciPy's `dawsn`:
    /// - Disjoint spans, `N_eff = 40`: `t^2` 4707.17, 294.198, 18.3874, 1.14921 and 0.0718258.
    /// - Staggered spans, `N_eff = 21.2135`: `t^2` 22.4282 and 1.40176. The overlaps lower the
    ///   meat, to 0.78 of its disjoint value, by more than the smaller `N_eff` raises it, so the
    ///   slope shrinks less than over disjoint spans.
    #[rstest]
    #[case::barely_noisy(0.5, disjoint(40), 0.499_787_513_129_581_86, 0.004_143_493_973_154_016)]
    #[case::a_little_noisy(2.0, disjoint(40), 0.496_589_177_824_194_37, 0.066_511_032_428_209_23)]
    #[case::noisy(8.0, disjoint(40), 0.441_101_450_010_888_63, 1.148_521_724_787_671_6)]
    #[case::very_noisy(32.0, disjoint(40), 0.193_476_831_819_326_37, 5.977_201_779_523_136)]
    #[case::all_noise(128.0, disjoint(40), 0.168_268_227_769_431_48, 6.468_769_558_496_087)]
    #[case::noisy_over_staggered_spans(
        8.0,
        staggered(40),
        0.452_687_477_931_565_2,
        0.922_594_180_334_478_3
    )]
    #[case::very_noisy_over_staggered_spans(
        32.0,
        staggered(40),
        0.199_661_497_953_413_2,
        5.856_600_789_908_443
    )]
    fn a_slope_shrinks_by_its_t_statistic_over_its_rows_spans(
        #[case] k: f64,
        #[case] spans: Spans,
        #[case] beta: f64,
        #[case] alpha: f64,
    ) {
        let fit = Ksplit::fit(&noisy(k), &spans).unwrap();

        near(fit.level.beta, beta);
        near(fit.level.alpha, alpha);
    }

    /// The weight against Dawson's function `F`: `(sqrt(a) / F(sqrt(a)) - 1) / (2a)` at
    /// `a = t^2 / 2`, from SciPy's `dawsn`.
    #[rstest]
    #[case(0.25, 0.344_574_431_595_964_9)]
    #[case(1.0, 0.379_731_954_740_995_64)]
    #[case(4.0, 0.531_264_557_686_532_8)]
    #[case(9.0, 0.736_705_302_213_618_5)]
    #[case(25.0, 0.915_813_884_499_276_9)]
    #[case(100.0, 0.979_789_179_925_934_5)]
    #[case(1e4, 0.999_799_979_989_992_4)]
    #[case(1e8, 0.999_999_979_999_999_9)]
    fn the_horseshoes_weight_is_its_posterior_share(#[case] t2: f64, #[case] expected: f64) {
        let weight = horseshoe_weight(t2);

        assert!((weight - expected).abs() < 1e-11, "{weight} != {expected}");
    }

    #[rstest]
    fn the_horseshoes_weight_rises_with_the_t_statistic_from_a_third_to_one() {
        let weights: Vec<f64> = (0..=400)
            .map(|i| horseshoe_weight(0.05 * f64::from(i).powi(2)))
            .collect();

        assert!(weights.windows(2).all(|two| two[0] < two[1]), "{weights:?}");
        assert!((weights[0] - 1.0 / 3.0).abs() < 1e-12, "{}", weights[0]);
        assert!(weights[400] < 1.0, "{}", weights[400]);
    }

    #[rstest]
    fn the_horseshoes_weight_at_infinite_t_statistic_is_one() {
        assert_eq!(horseshoe_weight(f64::INFINITY), 1.0);
    }

    /// Scaling both `x` and `y` leaves `noisy(8.0)`'s shrunk slope unchanged, even where unscaled
    /// `s_xy^2` and `meat` would overflow at `1e100` or underflow at `1e-100`.
    #[rstest]
    #[case::unit(1.0)]
    #[case::huge(1e100)]
    #[case::tiny(1e-100)]
    fn a_shrunk_slope_is_scale_invariant_across_extreme_magnitudes(#[case] scale: f64) {
        let rows: Vec<Vec<(f64, f64)>> = noisy(8.0)
            .into_iter()
            .map(|sides| {
                sides
                    .into_iter()
                    .map(|(x, y)| (x * scale, y * scale))
                    .collect()
            })
            .collect();

        let fit = Ksplit::fit(&rows, &disjoint(40)).unwrap();

        near(fit.level.beta, 0.441_101_450_010_888_63);
    }

    /// A near-noiseless line of slope 0.1 at `1e80`, whose relative residual variance (~`7.5e-27`)
    /// exceeds `NOISELESS` (`1e-30`) so it takes the Horseshoe branch, stays at 0.1 rather than
    /// overflowing `s_xy^2` into `NaN.min(1.5) == 1.5`.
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

        let fit = Ksplit::fit(&one_side(&xs, &ys), &disjoint(40)).unwrap();

        near(fit.level.beta, 0.1);
    }

    /// A row of `x` 1 among noughts has a leverage of 1: `1/n + (1 - 1/n)^2 / ((n - 1)/n)`.
    #[rstest]
    fn a_row_of_full_leverage_fits_no_slope() {
        let rows = one_side(&[0.0, 0.0, 0.0, 0.0, 1.0], &[0.1, -0.1, 0.2, 0.0, 1.0]);

        let fit = Ksplit::fit(&rows, &disjoint(5)).unwrap();

        assert_eq!(fit.level.beta, 0.0);
        near(fit.level.alpha, 0.24);
    }

    /// `count` spans of 1000 minutes, each a minute after the one before, which count about one.
    fn nearly_identical(count: usize) -> Spans {
        let minute = 60_000_000_000_u64;
        Spans::new((0..count as u64).map(|i| Span {
            start: UnixNanos::from(i * minute),
            end: UnixNanos::from((i + 1000) * minute),
        }))
    }

    /// The mean R of `noisy` is 9.75, its rows' spans counting two or fewer.
    #[rstest]
    #[case::wholly(identical(40))]
    #[case::nearly_wholly(nearly_identical(40))]
    fn rows_whose_spans_overlap_wholly_or_nearly_fit_no_slope(#[case] spans: Spans) {
        let fit = Ksplit::fit(&noisy(2.0), &spans).unwrap();

        assert_eq!(fit.level.beta, 0.0);
        near(fit.level.alpha, 9.75);
    }

    /// `count` rows of a pair whose sides both predict 0.1, the long's R `i mod 3 + 0.1` on row `i`
    /// and the short's 0.3.
    fn never_varying(count: u8) -> Vec<Vec<(f64, f64)>> {
        (0..count)
            .map(|i| vec![(0.1, f64::from(i % 3) + 0.1), (0.1, 0.3)])
            .collect()
    }

    /// Two rows of a pair whose predictions vary, the mean R 0.3 and 0.8 and `D` 0 and 0.5.
    fn two_rows() -> Vec<Vec<(f64, f64)>> {
        vec![vec![(0.0, 0.5), (0.0, 0.1)], vec![(1.0, 1.5), (0.5, 0.1)]]
    }

    /// Predictions that never vary fit no slope even where their mean rounds away from them, as
    /// 0.1's does over 24, 30, 37 and 50 rows, whose mean R is `(i mod 3 + 0.4) / 2` over the
    /// rows. Two rows fit none however they vary.
    #[rstest]
    #[case::never_varying_over_24_rows(never_varying(24), 0.7, 0.0)]
    #[case::never_varying_over_30_rows(never_varying(30), 0.7, 0.0)]
    #[case::never_varying_over_37_rows(never_varying(37), (36.0 / 37.0 + 0.4) / 2.0, 0.0)]
    #[case::never_varying_over_50_rows(never_varying(50), 0.69, 0.0)]
    #[case::two_rows(two_rows(), 0.55, 0.25)]
    fn predictions_that_never_vary_or_two_rows_fit_no_slope(
        #[case] rows: Vec<Vec<(f64, f64)>>,
        #[case] mean_r: f64,
        #[case] center: f64,
    ) {
        let fit = Ksplit::fit(&rows, &disjoint(rows.len())).unwrap();

        assert_eq!(fit.level.beta, 0.0);
        near(fit.level.alpha, mean_r);
        assert_eq!(fit.side_call, Some(CenteredSlope { center, beta: 0.0 }));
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
        let cs = [0.1; 12];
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
        let ys = [0.0; 12];
        let spans = disjoint(12);
        let flat = Ksplit::fit(&pair_rows(&cs, &ds, &ys, &ts), &spans).unwrap();
        let ds_leaning = ds.map(|d| d + lean);
        let ts_drifting: Vec<f64> = ts.iter().map(|t| 2.0f64.mul_add(drift, *t)).collect();

        let trending =
            Ksplit::fit(&pair_rows(&cs, &ds_leaning, &ys, &ts_drifting), &spans).unwrap();

        let (flat_call, trending_call) = (flat.side_call.unwrap(), trending.side_call.unwrap());
        assert!(flat_call.beta > 0.0, "{flat:?}");
        near(trending_call.beta, flat_call.beta);
        near(trending_call.center, flat_call.center + lean);
        near(trending.level.alpha, flat.level.alpha);
        near(
            trending.apply(&[0.6 + lean, 0.0]).side_call,
            flat.apply(&[0.6, 0.0]).side_call,
        );
    }

    /// The line through the means, 1.5 and 1: a noiseless `R = 0.25 + 0.5 x` keeps both, `2 x + 1`
    /// over `x` of mean 3 is clipped to 1.5 through `7 - 1.5 * 3`, and R falling as `x` rises fits
    /// the mean R 0.4. The shrunk slope of `noisy_line(8.0)` is the one worked in
    /// `a_slope_shrinks_by_its_t_statistic_over_its_rows_spans`.
    #[rstest]
    #[case::noiseless(&[0.0, 1.0, 2.0, 3.0], &[0.25, 0.75, 1.25, 1.75], 0.25, 0.5)]
    #[case::clipped(&[0.0, 2.0, 4.0, 6.0], &[1.0, 5.0, 9.0, 13.0], 2.5, 1.5)]
    #[case::the_wrong_way(&[0.0, 1.0, 2.0, 3.0], &[0.9, 0.4, 0.5, -0.2], 0.4, 0.0)]
    #[case::shrunk(
        &noisy_line(8.0).0,
        &noisy_line(8.0).1,
        1.148_521_724_787_671_6,
        0.441_101_450_010_888_63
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
    #[case::shrunk(&noisy_line(8.0).0, &noisy_line(8.0).1, 19.5, 0.441_101_450_010_888_63)]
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

    #[rstest]
    fn no_row_has_no_ksplit() {
        let err = Ksplit::fit(&[], &Spans::new([])).unwrap_err().to_string();

        assert!(err.contains("no row"), "{err}");
    }
}
