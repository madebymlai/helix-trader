//! The spans of time over which rows' trades are open, each `[ts_event, settled_at]` (`Span`), and
//! how much they overlap (`Spans`).
//!
//! When a target's limit outlasts the decision cadence, or an event filter fires in bursts, trade
//! spans overlap, and rows whose spans overlap realize returns over shared time:
//!
//! - **Sample uniqueness (`Spans::uniqueness`)**: the average, over a row's span, of one over the
//!   number of spans covering each instant, in `(0, 1]`. A span alone in its time has a uniqueness
//!   of 1, `n` identical spans have `1/n` each, and a span of no duration has one over the spans
//!   covering its instant, ends included, itself among them. The weights are not rescaled: their
//!   sum is the slice's count of independent horizons (`Horizons`), which a train holds to a
//!   level's `min_rows` and LightGBM's leaf mass to its `min_data_in_leaf` (`learner`).
//! - **Gram overlap kernel (`Spans::gram_meat_and_neff`)**: the Gram matrix of the spans'
//!   unit-norm indicators, `phi_i = 1{t in [a_i, b_i]} / sqrt(b_i - a_i)`, a span of no length
//!   being a unit point mass at its time:
//!   - Two spans of positive length overlap by `K_ij = |[a_i, b_i] ∩ [a_j, b_j]| /
//!     sqrt((b_i - a_i)(b_j - a_j))`, the correlation of Brownian increments over them.
//!   - Two spans of no length overlap by 1 at the same time and by nought otherwise.
//!   - A span of no length has no overlap with a span of positive length, whatever their times.
//!   As a Gram matrix, `K` is positive semi-definite: `s' K s` is the squared norm of
//!   `sum s_i phi_i`, never below nought. On a grid of spans of one length, `K` is the Bartlett
//!   kernel.
//!
//! Both `uniqueness` and `gram_meat_and_neff` run over one sweep of the positive-duration spans'
//! endpoints in time order (`Spans::sweep`), `O(n log n)` with the sort. Nautilus has no sample
//! weighting or overlap of spans; this is helix's own.

use std::fmt::Display;

use nautilus_core::UnixNanos;

/// A row's trade horizon: from its decision, `start`, to its settlement, `end`, not before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span {
    pub start: UnixNanos,
    pub end: UnixNanos,
}

/// The relative rounding error below a count that horizons still reach it at (`Horizons::reach`).
const REACH_TOLERANCE: f64 = 1e-9;

/// A slice's count of independent trade horizons: the sum of its rows' uniqueness.
///
/// It is the row count when no spans overlap.
#[derive(Debug, Clone, Copy, Default, PartialEq, PartialOrd)]
pub struct Horizons(f64);

impl Horizons {
    /// The horizons that rows of uniqueness `weights` hold.
    #[must_use]
    pub fn of(weights: &[f64]) -> Self {
        // `Sum` of no f64 is -0.0
        Self(weights.iter().fold(0.0, |sum, weight| sum + weight))
    }

    #[must_use]
    pub const fn as_f64(self) -> f64 {
        self.0
    }

    /// Whether they reach `count`, a count of rows such as a `min_rows`.
    ///
    /// A sum of weights that is a whole count exactly can come out a rounding error below it, so
    /// horizons within `REACH_TOLERANCE` of `count`, relatively, reach it.
    #[must_use]
    #[allow(
        clippy::cast_precision_loss,
        reason = "a count of rows is far below 2^52"
    )]
    pub fn reach(self, count: usize) -> bool {
        self.0 >= count as f64 * (1.0 - REACH_TOLERANCE)
    }
}

impl Display for Horizons {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:.2}", self.0)
    }
}

/// The spans of rows, in the rows' order, each `[start, end]`.
#[derive(Debug, Clone, PartialEq)]
pub struct Spans {
    /// The spans in input order.
    spans: Vec<Span>,
    /// The length of each span, in nanoseconds.
    lengths: Vec<f64>,
    /// The endpoints of the spans of positive length in time order, a span's close before another's
    /// open at the same time.
    endpoints: Vec<Endpoint>,
    /// The spans of no length, as (time offset, span), in time order.
    points: Vec<(u64, usize)>,
}

/// An endpoint of a span of positive length, its time in nanoseconds since the first span's start.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Endpoint {
    time: u64,
    kind: Kind,
    span: usize,
}

/// Whether an endpoint closes or opens its span. A close orders before an open at the same time:
/// touching disjoint spans share no length and drop the cover to zero between them so running sums
/// restart.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Close,
    Open,
}

/// What a sweep of the endpoints meets, in time order (`Spans::sweep`).
#[derive(Debug, Clone, Copy, PartialEq)]
enum Step {
    /// A span opens.
    Open(usize),
    /// A span closes. `idle` if no span is left open.
    Close { span: usize, idle: bool },
    /// Time passes, in nanoseconds, with at least one span open.
    Segment(f64),
}

/// The effective number of independent rows among overlapping spans,
/// `N_eff = n^2 / sum_ij K_ij`, in `[1, n]`.
///
/// Disjoint spans count each, `n` identical spans count one, and a grid of spans each overlapping
/// the next `H` counts about `n / H`.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd)]
pub struct EffectiveCount(f64);

impl EffectiveCount {
    #[must_use]
    pub const fn get(self) -> f64 {
        self.0
    }
}

impl Spans {
    /// Returns the spans of `intervals`, each a row's `[start, end]`.
    ///
    /// Every span must satisfy `span.end >= span.start`.
    #[must_use]
    pub fn new(intervals: impl IntoIterator<Item = Span>) -> Self {
        let spans: Vec<Span> = intervals
            .into_iter()
            .inspect(|span| {
                debug_assert!(
                    span.end >= span.start,
                    "a span's end ({}) precedes its start ({})",
                    span.end,
                    span.start
                );
            })
            .collect();
        let origin = spans
            .iter()
            .map(|span| span.start.as_u64())
            .min()
            .unwrap_or(0);
        let mut endpoints = vec![];
        let mut points = vec![];

        for (span, &interval) in spans.iter().enumerate() {
            let (from, to) = (
                interval.start.as_u64() - origin,
                interval.end.as_u64() - origin,
            );

            if from == to {
                points.push((from, span));
            } else {
                endpoints.push(Endpoint {
                    time: from,
                    kind: Kind::Open,
                    span,
                });
                endpoints.push(Endpoint {
                    time: to,
                    kind: Kind::Close,
                    span,
                });
            }
        }
        endpoints.sort_unstable();
        points.sort_unstable();
        #[allow(
            clippy::cast_precision_loss,
            reason = "nanoseconds within 2^53 are exact"
        )]
        let lengths = spans
            .iter()
            .map(|span| (span.end.as_u64() - span.start.as_u64()) as f64)
            .collect();
        Self {
            spans,
            lengths,
            endpoints,
            points,
        }
    }

    /// The number of spans.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.spans.len()
    }

    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.spans.is_empty()
    }

    /// Returns the uniqueness of each span, in input order, in `(0, 1]`.
    ///
    /// A span of positive duration `[a, b]` has `1/(b - a)` times the integral over `[a, b)` of one
    /// over the number of spans of positive duration covering each instant, `c(t) = #{j : a_j <= t
    /// < b_j}`. The sweep restarts its running sum whenever the cover drops to zero, between
    /// touching disjoint spans as across gaps, so a span alone in its time integrates its own
    /// length exactly, and its uniqueness is 1 to the bit.
    ///
    /// A span of no duration at `a` has `1 / #{j : a_j <= a <= b_j}`, every span counted.
    ///
    /// A span far shorter than the cover it lies in loses its integral to the running sum's
    /// rounding, so each uniqueness is held to its bounds, `[1/n, 1]` of `n` spans.
    #[must_use]
    pub fn uniqueness(&self) -> Vec<f64> {
        let n = self.spans.len();
        if n == 0 {
            return vec![];
        }
        let mut start_sum = vec![0.0_f64; n];
        let mut integral = vec![0.0_f64; n];
        let (mut covering, mut sum) = (0_usize, 0.0_f64);

        self.sweep(|step| match step {
            Step::Open(span) => {
                start_sum[span] = sum;
                covering += 1;
            }
            Step::Close { span, idle } => {
                integral[span] = sum - start_sum[span];
                covering -= 1;
                if idle {
                    sum = 0.0;
                }
            }
            Step::Segment(duration) => {
                #[allow(
                    clippy::cast_precision_loss,
                    reason = "a count of rows is far below 2^52"
                )]
                let segment = duration / covering as f64;
                sum += segment;
            }
        });

        let (starts, settles) = if self.points.is_empty() {
            (vec![], vec![])
        } else {
            let mut starts: Vec<UnixNanos> = self.spans.iter().map(|span| span.start).collect();
            let mut settles: Vec<UnixNanos> = self.spans.iter().map(|span| span.end).collect();
            starts.sort_unstable();
            settles.sort_unstable();
            (starts, settles)
        };
        let covering_instant = |at: UnixNanos| {
            starts.partition_point(|&start| start <= at)
                - settles.partition_point(|&end| end < at)
        };

        #[allow(
            clippy::cast_precision_loss,
            reason = "a count of rows is far below 2^52"
        )]
        let least = 1.0 / n as f64;
        self.spans
            .iter()
            .enumerate()
            .map(|(i, span)| {
                #[allow(
                    clippy::cast_precision_loss,
                    reason = "counts and spans far below 2^52"
                )]
                let weight = if span.end > span.start {
                    integral[i] / self.lengths[i]
                } else {
                    1.0 / covering_instant(span.start) as f64
                };
                weight.clamp(least, 1.0)
            })
            .collect()
    }

    /// Returns the count of independent trade horizons these spans hold (`Horizons`).
    #[must_use]
    pub fn horizons(&self) -> Horizons {
        Horizons::of(&self.uniqueness())
    }

    /// Returns `s' K s` of the `scores` `s`, one for each span, and the effective count of the
    /// spans.
    ///
    /// The scores are scaled by the largest in size before the sweep and the result scaled back,
    /// so the sums neither overflow nor underflow. The running sums restart at nought whenever no
    /// span is open, so their rounding does not carry from one cluster of spans to the next. No
    /// span gives a count of nought.
    #[must_use]
    pub fn gram_meat_and_neff(&self, scores: &[f64]) -> (f64, EffectiveCount) {
        debug_assert_eq!(scores.len(), self.spans.len(), "a score for each span");
        let largest = scores
            .iter()
            .fold(0.0_f64, |largest, s| largest.max(s.abs()));
        let scaled: Vec<f64> = if largest > 0.0 {
            scores.iter().map(|s| s / largest).collect()
        } else {
            vec![0.0; scores.len()]
        };
        let norm: Vec<f64> = self
            .lengths
            .iter()
            .map(|length| length.sqrt().recip())
            .collect();
        let (mut scored, mut unit) = (0.0, 0.0);
        let (mut meat, mut total) = (0.0, 0.0);

        self.sweep(|step| match step {
            Step::Open(span) => {
                scored += scaled[span] * norm[span];
                unit += norm[span];
            }
            Step::Close { idle: true, .. } => {
                (scored, unit) = (0.0, 0.0);
            }
            Step::Close { span, idle: false } => {
                scored -= scaled[span] * norm[span];
                unit -= norm[span];
            }
            Step::Segment(duration) => {
                meat = (duration * scored).mul_add(scored, meat);
                total = (duration * unit).mul_add(unit, total);
            }
        });

        for at in self.points.chunk_by(|a, b| a.0 == b.0) {
            let sum: f64 = at.iter().map(|&(_, span)| scaled[span]).sum();
            meat = sum.mul_add(sum, meat);
            #[allow(clippy::cast_precision_loss, reason = "a count of rows")]
            let count = at.len() as f64;
            total = count.mul_add(count, total);
        }
        #[allow(clippy::cast_precision_loss, reason = "a count of rows")]
        let n = self.spans.len() as f64;
        let count = if self.spans.is_empty() {
            0.0
        } else {
            n * n / total
        };
        (meat * largest * largest, EffectiveCount(count))
    }

    /// Walks the endpoints of the spans of positive length in time order, handing `visit` each
    /// opening, closing and stretch of time with a span open.
    fn sweep(&self, mut visit: impl FnMut(Step)) {
        let mut open = 0_usize;
        let mut last = 0_u64;

        for endpoint in &self.endpoints {
            if open > 0 && endpoint.time > last {
                #[allow(
                    clippy::cast_precision_loss,
                    reason = "nanoseconds within 2^53 are exact"
                )]
                visit(Step::Segment((endpoint.time - last) as f64));
            }
            last = endpoint.time;
            match endpoint.kind {
                Kind::Open => {
                    open += 1;
                    visit(Step::Open(endpoint.span));
                }
                Kind::Close => {
                    open -= 1;
                    visit(Step::Close {
                        span: endpoint.span,
                        idle: open == 0,
                    });
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    fn nanos(ends: &[(u64, u64)]) -> Spans {
        Spans::new(ends.iter().map(|&(start, end)| Span {
            start: UnixNanos::from(start),
            end: UnixNanos::from(end),
        }))
    }

    /// The spans `[from, to]`, in hours.
    fn hours(intervals: &[(f64, f64)]) -> Spans {
        #[allow(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "test hours"
        )]
        let ns = |hours: f64| UnixNanos::from((hours * 3.6e12) as u64);
        Spans::new(intervals.iter().map(|&(from, to)| Span {
            start: ns(from),
            end: ns(to),
        }))
    }

    fn close(actual: &[f64], expected: &[f64]) {
        assert_eq!(actual.len(), expected.len(), "{actual:?} != {expected:?}");
        for (a, e) in actual.iter().zip(expected) {
            assert!((a - e).abs() < 1e-12, "{actual:?} != {expected:?}");
        }
    }

    /// `K_ij` of the module's definition, pair by pair.
    fn kernel(intervals: &[(f64, f64)]) -> Vec<Vec<f64>> {
        intervals
            .iter()
            .map(|&(a_i, b_i)| {
                intervals
                    .iter()
                    .map(|&(a_j, b_j)| match (b_i > a_i, b_j > a_j) {
                        (true, true) => {
                            (b_i.min(b_j) - a_i.max(a_j)).max(0.0)
                                / ((b_i - a_i) * (b_j - a_j)).sqrt()
                        }
                        (false, false) => f64::from(u8::from(a_i == a_j)),
                        _ => 0.0,
                    })
                    .collect()
            })
            .collect()
    }

    /// `s' K s` and `n^2 / sum K_ij`, pair by pair.
    fn brute_force(intervals: &[(f64, f64)], scores: &[f64]) -> (f64, f64) {
        let k = kernel(intervals);
        let quadratic = |s: &[f64]| -> f64 {
            (0..s.len())
                .map(|i| (0..s.len()).map(|j| s[i] * k[i][j] * s[j]).sum::<f64>())
                .sum()
        };
        let n = intervals.len() as f64;
        (
            quadratic(scores),
            n * n / quadratic(&vec![1.0; intervals.len()]),
        )
    }

    fn near(actual: f64, expected: f64) {
        assert!(
            (actual - expected).abs() < 1e-12 * expected.abs().max(1.0),
            "{actual} != {expected}"
        );
    }

    /// Spans touching at an end share no instant.
    #[rstest]
    fn disjoint_spans_are_each_unique_to_the_bit_and_hold_a_horizon_each() {
        let weights = nanos(&[(0, 10), (10, 20), (25, 3_600_000_000_007)]).uniqueness();

        assert_eq!(weights, [1.0, 1.0, 1.0]);
        assert_eq!(Horizons::of(&weights).as_f64(), 3.0);
    }

    /// A 1ns span touching the end of a long disjoint span shares no cover with it, so the
    /// sweep's running sum restarts between them and both hold 1 to the bit.
    #[rstest]
    fn a_tiny_span_touching_a_long_disjoint_span_is_unique_to_the_bit() {
        let weights = nanos(&[
            (0, 40_000_000_000_000_000),
            (40_000_000_000_000_000, 40_000_000_000_000_001),
        ])
        .uniqueness();

        assert_eq!(weights, [1.0, 1.0]);
    }

    /// 180 days of touching hourly spans followed by a touching 1ns span: each span stands alone
    /// and holds 1 to the bit.
    #[rstest]
    fn a_tiny_span_touching_a_180_day_chain_of_hourly_spans_is_unique_to_the_bit() {
        let hour = 3_600_000_000_000_u64;
        let hours = 180 * 24;
        let mut ends: Vec<(u64, u64)> = (0..hours).map(|k| (k * hour, (k + 1) * hour)).collect();
        ends.push((hours * hour, hours * hour + 1));

        let weights = nanos(&ends).uniqueness();

        assert_eq!(weights[hours as usize], 1.0);
        assert!(weights.iter().all(|&weight| weight == 1.0));
    }

    #[rstest]
    fn n_identical_spans_share_one_horizon() {
        let weights = nanos(&[(5, 15); 4]).uniqueness();

        close(&weights, &[0.25; 4]);
        close(&[Horizons::of(&weights).as_f64()], &[1.0]);
    }

    /// `A = [0, 10]`, `B = [5, 20]` and `C = [8, 12]` cut time into `[0, 5)` covered once,
    /// `[5, 8)` twice, `[8, 10)` three times, `[10, 12)` twice and `[12, 20)` once. So `A` holds
    /// `(5 + 3/2 + 2/3) / 10`, `B` `(3/2 + 2/3 + 2/2 + 8) / 15` and `C` `(2/3 + 2/2) / 4`.
    #[rstest]
    fn partly_overlapping_spans_hold_the_integral_of_one_over_their_cover() {
        let weights = nanos(&[(0, 10), (5, 20), (8, 12)]).uniqueness();

        close(&weights, &[43.0 / 60.0, 67.0 / 90.0, 5.0 / 12.0]);
        close(&[Horizons::of(&weights).as_f64()], &[338.0 / 180.0]);
    }

    /// An isolated span, then a burst of 10 identical spans.
    #[rstest]
    fn a_burst_of_identical_spans_counts_as_one_horizon_beside_an_isolated_one() {
        let mut ends = vec![(0, 3_600)];
        ends.extend([(7_200, 9_000); 10]);

        let weights = nanos(&ends).uniqueness();

        assert_eq!(weights[0], 1.0);
        close(&weights[1..], &[0.1; 10]);
        close(&[Horizons::of(&weights).as_f64()], &[2.0]);
    }

    /// A span of no duration within `[0, 10]`, one at its end, two at 30 and one alone at 50. The
    /// span of positive duration is covered by itself alone: an instant has no length.
    #[rstest]
    fn a_span_of_no_duration_shares_its_instant_with_every_span_covering_it() {
        let weights = nanos(&[
            (0, 10),
            (5, 5),
            (10, 10),
            (30, 30),
            (30, 30),
            (50, 50),
        ])
        .uniqueness();

        assert_eq!(weights, [1.0, 0.5, 0.5, 0.5, 0.5, 1.0]);
    }

    /// Five spans `[0, 4e16]`, about 460 days, and one of a nanosecond at `3e16`. The sweep's
    /// running sum is `3e16 / 5 = 6e15` at `3e16`, where an f64's spacing is 1, so the tiny span's
    /// sixth of a nanosecond leaves it at `6e15`: the tiny span integrates to nought and is held
    /// to the floor, `1/6`. `1e16 - 1` nanoseconds remain, which an f64 rounds to `1e16`, so the
    /// sum ends at `6e15 + 1e16 / 5 = 8e15`, every term exact, and a long span holds `8e15 / 4e16`,
    /// the f64 nearest `0.2`. Its exact uniqueness, `(4e16 - 1) / 5 + 1/6` over `4e16`, is `1/5 -
    /// 1/1.2e18`, which rounds to that f64 too: the rounding costs the long spans nothing.
    #[rstest]
    fn a_span_lost_in_the_rounding_of_a_long_cover_keeps_a_uniqueness_in_bounds() {
        let mut ends = vec![(0, 40_000_000_000_000_000); 5];
        ends.push((30_000_000_000_000_000, 30_000_000_000_000_001));

        let weights = nanos(&ends).uniqueness();

        assert_eq!(weights, [0.2, 0.2, 0.2, 0.2, 0.2, 1.0 / 6.0]);
    }

    /// 1m decisions with a 45m limit over one stretch: 91 spans hold `(91 + 44) / 45 = 3`
    /// horizons exactly, which their sum misses by a rounding error.
    #[rstest]
    fn horizons_that_are_a_count_exactly_reach_it_through_rounding() {
        let minute = 60_000_000_000_u64;
        let ends: Vec<(u64, u64)> = (0..91).map(|k| (k * minute, (k + 45) * minute)).collect();

        let horizons = nanos(&ends).horizons();

        assert!(horizons.reach(3), "{horizons:?}");
        assert!(!horizons.reach(4), "{horizons:?}");
    }

    #[rstest]
    #[case::below(2.99, 3, false)]
    #[case::at(3.0, 3, true)]
    #[case::above(3.5, 3, true)]
    fn horizons_reach_a_count_they_are_not_below(
        #[case] horizons: f64,
        #[case] count: usize,
        #[case] reach: bool,
    ) {
        assert_eq!(Horizons(horizons).reach(count), reach);
    }

    #[cfg(debug_assertions)]
    #[rstest]
    #[should_panic(expected = "precedes its start")]
    fn an_inverted_span_is_refused_in_debug_builds() {
        let _ = nanos(&[(10, 5)]);
    }

    #[rstest]
    #[case::of_varied_lengths(
        &[(0.0, 2.0), (1.0, 4.0), (3.0, 5.0), (3.5, 3.75), (10.0, 11.0), (10.5, 20.0)],
        &[0.7, -1.3, 2.1, 0.4, -0.9, 1.6]
    )]
    #[case::with_spans_of_no_length(
        &[(0.0, 2.0), (1.0, 1.0), (1.0, 1.0), (1.0, 3.0), (2.0, 2.0), (5.0, 5.0), (4.0, 6.0)],
        &[1.1, -0.6, 2.5, -1.7, 0.3, 0.8, -2.2]
    )]
    #[case::meeting_at_their_ends(
        &[(0.0, 1.0), (1.0, 2.0), (2.0, 3.0), (2.0, 3.0), (2.5, 4.0)],
        &[1.0, -1.0, 0.5, 0.25, -3.0]
    )]
    #[case::of_large_scores(
        &[(0.0, 24.0), (6.0, 30.0), (12.0, 13.0), (29.0, 72.0)],
        &[3.0e150, -1.0e151, 4.0e150, 2.5e150]
    )]
    fn the_sweep_matches_the_kernel_pair_by_pair(
        #[case] intervals: &[(f64, f64)],
        #[case] scores: &[f64],
    ) {
        let (meat, count) = hours(intervals).gram_meat_and_neff(scores);

        let (expected_meat, expected_count) = brute_force(intervals, scores);
        near(meat, expected_meat);
        near(count.get(), expected_count);
    }

    /// Spans on a quarter-hour grid, so that their ends often meet and spans of no length often
    /// share their time, one in five of no length.
    #[rstest]
    fn the_sweep_matches_the_kernel_pair_by_pair_on_drawn_spans() {
        for seed in 0..50 {
            let mut rng = fastrand::Rng::with_seed(seed);
            let quarters = |rng: &mut fastrand::Rng, most| f64::from(rng.u8(0..most)) / 4.0;
            let intervals: Vec<(f64, f64)> = (0..40)
                .map(|_| {
                    let from = quarters(&mut rng, 200);
                    let length = if rng.u8(0..5) == 0 {
                        0.0
                    } else {
                        quarters(&mut rng, 40) + 0.25
                    };
                    (from, from + length)
                })
                .collect();
            let scores: Vec<f64> = (0..40).map(|_| rng.f64().mul_add(4.0, -2.0)).collect();

            let (meat, count) = hours(&intervals).gram_meat_and_neff(&scores);

            let (expected_meat, expected_count) = brute_force(&intervals, &scores);
            let k = kernel(&intervals);
            let scale: f64 = (0..40)
                .map(|i| {
                    (0..40)
                        .map(|j| (scores[i] * k[i][j] * scores[j]).abs())
                        .sum::<f64>()
                })
                .sum();
            assert!(
                (meat - expected_meat).abs() < 1e-12 * scale,
                "seed {seed}: {meat} != {expected_meat}"
            );
            assert!(
                (count.get() - expected_count).abs() < 1e-12 * expected_count,
                "seed {seed}: {count:?} != {expected_count}"
            );
        }
    }

    /// `W_ij = 1{spans meet}` has the eigenvalue `1 - sqrt(2)` here, with the eigenvector
    /// `(1, -sqrt(2), 1) / 2`, so `s' W s` of it is negative.
    #[rstest]
    fn the_kernel_of_three_chained_spans_gives_no_negative_variance_where_meeting_does() {
        let intervals = [(0.0, 2.0), (1.0, 4.0), (3.0, 5.0)];
        let s = [1.0, -std::f64::consts::SQRT_2, 1.0];
        let w = [[1.0, 1.0, 0.0], [1.0, 1.0, 1.0], [0.0, 1.0, 1.0]];
        let meeting: f64 = (0..3)
            .map(|i| (0..3).map(|j| s[i] * w[i][j] * s[j]).sum::<f64>())
            .sum();

        let (meat, _) = hours(&intervals).gram_meat_and_neff(&s);

        assert!(meeting < 0.0, "{meeting}");
        assert!(meat >= 0.0, "{meat}");
        near(meat, brute_force(&intervals, &s).0);
    }

    #[rstest]
    #[case::disjoint(&[(0.0, 1.0), (2.0, 3.0), (3.0, 4.5), (7.0, 7.0), (8.0, 8.0)], 5.0)]
    #[case::identical(&[(1.0, 3.0), (1.0, 3.0), (1.0, 3.0), (1.0, 3.0)], 1.0)]
    #[case::at_one_time(&[(2.0, 2.0), (2.0, 2.0), (2.0, 2.0)], 1.0)]
    fn disjoint_spans_count_each_and_identical_ones_count_one(
        #[case] intervals: &[(f64, f64)],
        #[case] expected: f64,
    ) {
        let (_, count) = hours(intervals).gram_meat_and_neff(&vec![1.0; intervals.len()]);

        near(count.get(), expected);
    }

    /// 1000 hourly spans each 10 hours long: `sum_ij K_ij` is `n` times `1 + 2 sum_{k<10} (1 -
    /// k / 10)`, 10, less the edges' `2 sum_{k<10} k (1 - k / 10)`, 33.
    #[rstest]
    fn a_grid_of_spans_overlapping_the_next_h_counts_about_n_over_h() {
        let intervals: Vec<(f64, f64)> = (0..1000)
            .map(|i| (f64::from(i), f64::from(i) + 10.0))
            .collect();

        let (_, count) = hours(&intervals).gram_meat_and_neff(&vec![1.0; 1000]);

        near(count.get(), 1.0e6 / (10.0 * 1000.0 - 33.0));
    }

    #[rstest]
    fn scores_of_nought_have_a_meat_of_nought() {
        let (meat, count) = hours(&[(0.0, 1.0), (0.5, 2.0)]).gram_meat_and_neff(&[0.0, 0.0]);

        assert_eq!(meat, 0.0);
        near(count.get(), 4.0 / (2.0 + 2.0 * 0.5 / 1.5_f64.sqrt()));
    }
}
