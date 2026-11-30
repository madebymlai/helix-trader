//! Calibrates a model's predictions into what a decision weighs.
//!
//! The side models of a pair are calibrated together (`Ksplit`) on the rows of the calibration
//! period. No model was fitted on those rows. Two parts are fitted:
//! - The level: a line on the mean of the sides' predictions.
//! - The side call: a slope through nought on the long's prediction less the short's.
//!
//! Each slope is shrunk toward nought by its standard error, then clipped to `[0, 1.5]`, so that a
//! slope a short calibration slice gets by chance is not traded on. A one-sided strategy and a meta
//! model use the level line alone (`Line`). Nautilus has no calibration.

use nautilus_core::UnixNanos;
use serde::{Deserialize, Serialize};

use super::targets::Side;

/// The slope bounds. A slope below nought is not allowed: a part that ranks the rows the wrong way
/// shows no signal.
const SLOPES: (f64, f64) = (0.0, 1.5);

/// The standard deviation `tau` of the prior on a slope, normal about nought: half the upper slope
/// bound, so that the bound sits at two deviations. A slope is dimensionless, its prediction and
/// its R sharing their unit, so one prior serves every level.
const PRIOR_SLOPE_SD: f64 = 0.75;

/// A row of the calibration slice.
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    /// When the row's decision was made.
    pub ts_event: UnixNanos,
    /// When the row's trades settled.
    pub settled_at: UnixNanos,
    /// One or two sides, the long first, as (prediction, realized R).
    pub sides: Vec<(f64, f64)>,
}

/// A line, `alpha + beta x`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Line {
    pub alpha: f64,
    pub beta: f64,
}

impl Line {
    /// The line at `x`.
    #[must_use]
    pub fn apply(&self, x: f64) -> f64 {
        self.beta.mul_add(x, self.alpha)
    }
}

/// The level `C' = alpha_C + beta_C C` and the side call `D' = beta_D D`.
///
/// The side call is none for one side.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Ksplit {
    /// The line of the level.
    pub level: Line,
    /// The slope `beta_D` of the side call, none for one side.
    pub side_call: Option<f64>,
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
    /// Fits the calibration to `rows`.
    ///
    /// `beta_C` is fitted on the mean R and `C`, with an intercept, and `beta_D` through nought on
    /// the long's R less the short's and `D`. Each is the least squares slope `beta`, shrunk to
    /// `tau² / (tau² + SE²) beta`, then clipped: the most probable slope under a prior normal about
    /// nought of deviation `tau` (`PRIOR_SLOPE_SD`). A slope is nought where its predictions never
    /// vary, to the bit, or are too small for the shrinkage to be computed (`slope`). `alpha_C` is
    /// the mean R less `beta_C` times the mean `C`, after the clip.
    ///
    /// `SE²` is the sandwich variance of `beta`. Its rows' score terms, regressor times residual,
    /// are weighted pairwise by the overlap of their spans, from decision to settlement, over the
    /// root of the product of their lengths: the correlation of a price's increments over the two
    /// spans. Rows that never overlap give the heteroskedasticity-robust variance.
    ///
    /// # Errors
    ///
    /// Returns an error if there is no row, or a row has neither one side nor two.
    pub fn fit(rows: &[Row]) -> anyhow::Result<Self> {
        anyhow::ensure!(!rows.is_empty(), "no row to calibrate the models on");
        let pair = match rows[0].sides.len() {
            1 => false,
            2 => true,
            sides => anyhow::bail!("a row of {sides} sides to calibrate"),
        };
        let spans = Spans::of(rows);
        let levels: Vec<(f64, f64)> = rows
            .iter()
            .map(|Row { sides, .. }| {
                (
                    mean(sides.iter().map(|side| side.0)),
                    mean(sides.iter().map(|side| side.1)),
                )
            })
            .collect();
        let (c, y) = (
            mean(levels.iter().map(|level| level.0)),
            mean(levels.iter().map(|level| level.1)),
        );

        // A rounded mean of constant levels would give a noise slope
        let beta = if varies(levels.iter().map(|level| level.0)) {
            let centered: Vec<(f64, f64)> = levels.iter().map(|&(x, r)| (x - c, r - y)).collect();
            slope(&centered, &spans)
        } else {
            0.0
        };
        let side_call = pair.then(|| {
            let calls: Vec<(f64, f64)> = rows
                .iter()
                .map(|Row { sides, .. }| (sides[0].0 - sides[1].0, sides[0].1 - sides[1].1))
                .collect();

            if varies(calls.iter().map(|call| call.0)) {
                slope(&calls, &spans)
            } else {
                0.0
            }
        });
        Ok(Self {
            level: Line {
                alpha: beta.mul_add(-c, y),
                beta,
            },
            side_call,
        })
    }

    /// Returns the calibrated expectation of `predictions`, the long's first.
    #[must_use]
    pub fn apply(&self, predictions: &[f64]) -> Expected {
        let level = self.level.apply(mean(predictions.iter().copied()));
        let side_call = match (self.side_call, predictions) {
            (Some(beta), &[long, short]) => beta * (long - short),
            _ => 0.0,
        };
        Expected { level, side_call }
    }
}

fn mean(values: impl ExactSizeIterator<Item = f64>) -> f64 {
    let count = values.len() as f64;
    values.sum::<f64>() / count
}

/// Whether any prediction differs from the first, to the bit.
fn varies(mut predictions: impl Iterator<Item = f64>) -> bool {
    let first = predictions.next();
    predictions.any(|prediction| Some(prediction) != first)
}

/// The least squares slope through nought of `points`, (regressor, response) on the rows of
/// `spans`, shrunk by its overlap-aware variance (`Spans::meat`) and clipped to `SLOPES`.
///
/// With `p` the sum of products, `s` the regressor's sum of squares and `tau²` the prior's
/// variance, the shrunk slope `tau² / (tau² + meat / s²) × p / s` is computed as
/// `tau² p s / (tau² s² + meat)`, which stays finite on a tiny `s` where `p / s` overflows or
/// `s²` underflows. It is nought where that denominator is not a positive finite number.
fn slope(points: &[(f64, f64)], spans: &Spans) -> f64 {
    let (product, square) = points
        .iter()
        .fold((0.0, 0.0), |(product, square), &(x, y)| {
            (x.mul_add(y, product), x.mul_add(x, square))
        });
    let beta = product / square;
    let scores: Vec<f64> = points
        .iter()
        .map(|&(x, y)| x * beta.mul_add(-x, y))
        .collect();
    let prior = PRIOR_SLOPE_SD * PRIOR_SLOPE_SD;
    let denominator = (prior * square).mul_add(square, spans.meat(&scores));
    if denominator > 0.0 && denominator.is_finite() {
        (prior * product * square / denominator).clamp(SLOPES.0, SLOPES.1)
    } else {
        0.0
    }
}

/// The rows' spans, from decision to settlement, each with its row's index, by their start.
struct Spans(Vec<(UnixNanos, UnixNanos, usize)>);

impl Spans {
    fn of(rows: &[Row]) -> Self {
        let mut spans: Vec<_> = rows
            .iter()
            .enumerate()
            .map(|(i, row)| (row.ts_event, row.settled_at, i))
            .collect();
        spans.sort_unstable_by_key(|span| span.0);
        Self(spans)
    }

    /// The middle of the sandwich of the rows' score terms `scores`, by row index.
    ///
    /// Each pair of rows' product counts by its spans' overlap over the root of the product of
    /// their lengths, a positive semidefinite weight of one for a row with itself, so the sum is
    /// never negative. Only the rows whose spans start before a span ends are visited after it.
    fn meat(&self, scores: &[f64]) -> f64 {
        let mut meat: f64 = scores.iter().map(|score| score * score).sum();

        for (k, &(start, end, i)) in self.0.iter().enumerate() {
            for &(later, settled, j) in self.0[k + 1..].iter().take_while(|span| span.0 < end) {
                let overlap = end.min(settled).saturating_duration_since(later).as_u64();
                if overlap > 0 {
                    let lengths = end.saturating_duration_since(start).as_u64() as f64
                        * settled.saturating_duration_since(later).as_u64() as f64;
                    let weight = overlap as f64 / lengths.sqrt();
                    meat = (2.0 * weight * scores[i]).mul_add(scores[j], meat);
                }
            }
        }
        meat
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    fn near(actual: f64, expected: f64) {
        assert!((actual - expected).abs() < 1e-12, "{actual} != {expected}");
    }

    /// Rows of `sides`, each spanning `spans`' entry at its index.
    fn spanned(spans: &[(u64, u64)], sides: Vec<Vec<(f64, f64)>>) -> Vec<Row> {
        spans
            .iter()
            .zip(sides)
            .map(|(&(from, to), sides)| Row {
                ts_event: UnixNanos::from(from),
                settled_at: UnixNanos::from(to),
                sides,
            })
            .collect()
    }

    /// Rows of `sides` whose spans never overlap.
    fn apart(sides: Vec<Vec<(f64, f64)>>) -> Vec<Row> {
        let spans: Vec<(u64, u64)> = (0..sides.len() as u64)
            .map(|i| (20 * i, 20 * i + 4))
            .collect();
        spanned(&spans, sides)
    }

    fn pair_rows<const N: usize>(
        cs: [f64; N],
        ds: [f64; N],
        ys: [f64; N],
        ts: [f64; N],
    ) -> Vec<Vec<(f64, f64)>> {
        (0..N)
            .map(|i| {
                vec![
                    (cs[i] + ds[i] / 2.0, ys[i] + ts[i] / 2.0),
                    (cs[i] - ds[i] / 2.0, ys[i] - ts[i] / 2.0),
                ]
            })
            .collect()
    }

    #[rstest]
    fn a_pairs_level_and_side_call_are_fitted_by_least_squares() {
        let rows = apart(pair_rows(
            [0.0, 1.0, 2.0],
            [1.0, -1.0, 2.0],
            [0.2, 0.8, 1.4],
            [0.5, -0.5, 1.0],
        ));

        let fit = Ksplit::fit(&rows).unwrap();

        near(fit.level.alpha, 0.2);
        near(fit.level.beta, 0.6);
        near(fit.side_call.unwrap(), 0.5);
        let expected = fit.apply(&[1.0, 0.0]);
        near(expected.level, 0.5);
        near(expected.side_call, 0.5);
        near(expected.of(Side::Long), 0.75);
        near(expected.of(Side::Short), 0.25);
    }

    #[rstest]
    #[case::a_level_above_and_a_side_call_below(
        [0.0, 2.0, 4.0],
        [-0.5, 0.5, -1.0],
        (0.5, 1.5),
        0.0,
        (1.25, 1.25)
    )]
    #[case::a_level_below_and_a_side_call_above(
        [1.0, 0.5, 0.0],
        [2.0, -2.0, 4.0],
        (0.5, 0.0),
        1.5,
        (1.25, -0.25)
    )]
    fn a_slope_above_one_and_a_half_is_clipped_to_it_and_one_below_nought_to_nought(
        #[case] ys: [f64; 3],
        #[case] ts: [f64; 3],
        #[case] level: (f64, f64),
        #[case] side_call: f64,
        #[case] long_and_short: (f64, f64),
    ) {
        let rows = apart(pair_rows([0.0, 1.0, 2.0], [1.0, -1.0, 2.0], ys, ts));

        let fit = Ksplit::fit(&rows).unwrap();

        near(fit.level.alpha, level.0);
        near(fit.level.beta, level.1);
        near(fit.side_call.unwrap(), side_call);
        let expected = fit.apply(&[1.0, 0.0]);
        near(expected.of(Side::Long), long_and_short.0);
        near(expected.of(Side::Short), long_and_short.1);
    }

    #[rstest]
    #[case::fitted([0.2, 0.8, 1.4], (0.2, 0.6), 0.5)]
    #[case::clipped_and_its_alpha_refitted([0.0, 2.0, 4.0], (0.5, 1.5), 1.25)]
    fn one_side_fits_the_level_line_alone_on_its_own_r(
        #[case] rs: [f64; 3],
        #[case] level: (f64, f64),
        #[case] expected_r: f64,
    ) {
        let rows = apart(
            [0.0, 1.0, 2.0]
                .into_iter()
                .zip(rs)
                .map(|row| vec![row])
                .collect(),
        );

        let fit = Ksplit::fit(&rows).unwrap();

        near(fit.level.alpha, level.0);
        near(fit.level.beta, level.1);
        assert_eq!(fit.side_call, None);
        let expected = fit.apply(&[0.5]);
        assert_eq!(expected.side_call, 0.0);
        near(expected.of(Side::Long), expected_r);
        near(expected.of(Side::Short), expected_r);
    }

    /// Rows of `sides` sides whose level has the least squares line `0.2 + beta C` and a slope
    /// standard error `se`, on `C` of 0, 1 and 2. Their side call, if any, is `0.5 D` exactly.
    ///
    /// The residuals `e (1, -2, 1)` are orthogonal to the constant and to `C`, so the robust
    /// variance is `(e² + e²) / 2² = e² / 2`.
    fn level_rows(sides: usize, beta: f64, se: f64) -> Vec<Row> {
        let e = se * 2.0_f64.sqrt();
        let ys = [0.2 + e, 0.2 + beta - 2.0 * e, 2.0f64.mul_add(beta, 0.2) + e];
        apart(match sides {
            1 => [0.0, 1.0, 2.0]
                .into_iter()
                .zip(ys)
                .map(|row| vec![row])
                .collect(),
            _ => pair_rows([0.0, 1.0, 2.0], [-1.0, 0.0, 1.0], ys, [-0.5, 0.0, 0.5]),
        })
    }

    #[rstest]
    #[case::barely_when_its_standard_error_is_small_against_the_prior(0.6, 0.075, 0.6 / 1.01)]
    #[case::by_half_when_its_standard_error_is_the_priors(0.6, 0.75, 0.3)]
    #[case::strongly_when_its_standard_error_is_large(0.6, 2.25, 0.06)]
    #[case::before_the_clip(2.4, 0.75, 1.2)]
    #[case::to_nought_when_below_nought(-0.6, 0.075, 0.0)]
    #[case::to_the_bound_when_shrunk_above_it(4.0, 0.75, 1.5)]
    fn a_level_slope_is_shrunk_by_the_prior_over_the_prior_and_its_variance_and_alpha_follows(
        #[values(1, 2)] sides: usize,
        #[case] beta: f64,
        #[case] se: f64,
        #[case] shrunk: f64,
    ) {
        let rows = level_rows(sides, beta, se);

        let fit = Ksplit::fit(&rows).unwrap();

        near(fit.level.beta, shrunk);
        near(fit.level.alpha, 0.2 + beta - shrunk);
    }

    #[rstest]
    fn a_pairs_side_call_and_level_are_each_shrunk() {
        // The level's residuals (1, -2, 1) and the side call's (1, 1, 1) are orthogonal to their
        // regressors, so each robust variance is `e² / 2`: the level's 0.75², the side call's 2.25²
        let level = 0.75 * 2.0_f64.sqrt();
        let call = 2.25 * 2.0_f64.sqrt();
        let rows = apart(pair_rows(
            [0.0, 1.0, 2.0],
            [-1.0, 0.0, 1.0],
            [0.2 + level, 0.8 - 2.0 * level, 1.4 + level],
            [-0.8 + call, call, 0.8 + call],
        ));

        let fit = Ksplit::fit(&rows).unwrap();

        near(fit.level.beta, 0.3);
        near(fit.level.alpha, 0.5);
        near(fit.side_call.unwrap(), 0.08);
    }

    #[rstest]
    #[case::apart_with_the_robust_variance([(0, 4), (20, 24), (40, 44), (60, 64)], 0.5)]
    #[case::touching_with_the_robust_variance([(0, 4), (10, 14), (14, 18), (4, 8)], 0.5)]
    #[case::overlapping_by_half([(0, 4), (10, 14), (10, 11), (2, 6)], 0.4)]
    #[case::overlapping_whole([(0, 4), (10, 14), (10, 14), (0, 4)], 1.0 / 3.0)]
    fn overlapping_rows_give_a_larger_standard_error_than_the_same_rows_apart(
        #[case] spans: [(u64, u64); 4],
        #[case] kept: f64,
    ) {
        // Residuals 1.5 (1, -1, 1, -1) are orthogonal to the constant and to both regressors, so
        // the first and last rows' score terms are -1.5 and the middle two's 1.5. Apart, the
        // variance is 4 × 1.5² / 4² = 0.75², the prior's, which keeps half of each slope. A
        // weight w on both overlapping pairs adds 2 w × 2 × 1.5² / 4², so w of 0.5 keeps 1 / 2.5
        // and w of 1 keeps 1 / 3.
        let regressors = [-1.0, -1.0, 1.0, 1.0];
        let residuals = [1.5, -1.5, 1.5, -1.5];
        let rows = spanned(
            &spans,
            pair_rows(
                regressors,
                regressors,
                std::array::from_fn(|i| 0.6f64.mul_add(regressors[i], 0.2) + residuals[i]),
                std::array::from_fn(|i| 0.8f64.mul_add(regressors[i], residuals[i])),
            ),
        );

        let fit = Ksplit::fit(&rows).unwrap();

        near(fit.level.beta, 0.6 * kept);
        near(fit.level.alpha, 0.2);
        near(fit.side_call.unwrap(), 0.8 * kept);
    }

    #[rstest]
    fn predictions_that_never_vary_fit_no_slope() {
        let rows = apart(
            [(0.5, -0.5), (1.5, 0.5)]
                .into_iter()
                .map(|(long, short)| vec![(0.2, long), (0.1, short)])
                .collect(),
        );

        let fit = Ksplit::fit(&rows).unwrap();

        assert_eq!((fit.level.beta, fit.side_call), (0.0, Some(0.0)));
        near(fit.level.alpha, 0.5);
        let expected = fit.apply(&[0.2, 0.1]);
        near(expected.of(Side::Long), 0.5);
        near(expected.of(Side::Short), 0.5);
    }

    #[rstest]
    #[case::of_24_rows(24, 0.7)]
    #[case::of_30_rows(30, 0.7)]
    #[case::of_37_rows(37, (36.0 / 37.0 + 0.4) / 2.0)]
    #[case::of_50_rows(50, 0.69)]
    fn a_level_that_never_varies_over_many_rows_has_no_slope(
        #[case] count: u8,
        #[case] mean_r: f64,
    ) {
        let rows = apart(
            (0..count)
                .map(|i| vec![(0.1, f64::from(i % 3) + 0.1), (0.1, 0.3)])
                .collect(),
        );

        let fit = Ksplit::fit(&rows).unwrap();

        assert_eq!(fit.level.beta, 0.0);
        near(fit.level.alpha, mean_r);
        assert_eq!(fit.side_call, Some(0.0));
    }

    /// Rows of a pair whose level never varies and whose side call is `D` of `a (1, -1, 1, -1)`
    /// on `b (1, -1, 1, -1) + e (1, 1, -1, -1)`, the noise orthogonal to `D`. The sum of squares
    /// `s` of `D` is `4 a²`, its least squares slope `b / a` and its meat `4 a² e²`.
    fn tiny_side_call_rows(a: f64, b: f64, e: f64) -> Vec<Row> {
        apart(pair_rows(
            [0.0; 4],
            [a, -a, a, -a],
            [0.0; 4],
            [b + e, -b + e, b - e, -b - e],
        ))
    }

    #[rstest]
    // `s²` underflows to nought while `s` and the meat do not: the slope `b / a` of 5e25 is many
    // standard errors from nought, so it is kept, then clipped
    #[case::whose_square_underflows_kept_and_clipped(2e-82, 1e-56, 1e-71, 1.5)]
    // `s` is 4e-320, nonzero, but `b / a` of 1e310 overflows, and its meat with it: nought
    #[case::whose_slope_overflows_nought(1e-160, 1e150, 0.0, 0.0)]
    fn a_regressor_of_a_tiny_sum_of_squares_has_a_finite_clipped_slope(
        #[case] a: f64,
        #[case] b: f64,
        #[case] e: f64,
        #[case] expected: f64,
    ) {
        let rows = tiny_side_call_rows(a, b, e);

        let fit = Ksplit::fit(&rows).unwrap();

        assert_eq!(fit.side_call, Some(expected));
        assert_eq!(fit.level.beta, 0.0);
    }

    #[rstest]
    fn an_exact_fit_whose_square_of_the_sum_of_squares_underflows_has_no_slope() {
        // `D` of 2^-270 fits `T` of 2^-190 with a slope of 2^80 exactly, so the meat is nought,
        // and `s²`, 2^-1076, underflows to nought: the variance would be 0 / 0
        let rows = tiny_side_call_rows(2.0_f64.powi(-270), 2.0_f64.powi(-190), 0.0);

        let fit = Ksplit::fit(&rows).unwrap();

        assert_eq!(fit.side_call, Some(0.0));
    }

    #[rstest]
    fn no_row_has_no_ksplit() {
        let err = Ksplit::fit(&[]).unwrap_err().to_string();

        assert!(err.contains("no row"), "{err}");
    }
}
