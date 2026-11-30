//! How much the trade horizons of a slice of rows overlap.
//!
//! A row's trade runs from its decision to its settlement, `[ts_event, settled_at]` (`Span`). When
//! a target's limit outlasts the decision cadence, or an event filter fires in bursts, the spans
//! overlap, and rows whose spans overlap share one outcome of the market. Counting each such row
//! as a sample overstates what a slice holds, and a learner weighing them alike learns clustered
//! regimes `k` times over.
//!
//! A row's uniqueness (`uniqueness`) is the average, over its span, of one over the number of
//! spans covering each instant, in `(0, 1]`:
//!
//! - A span alone in its time has a uniqueness of 1, so disjoint spans weigh as unweighted rows.
//! - `n` identical spans have `1/n` each, together 1.
//! - A span of no duration, which a bars-only or zero-latency exit can settle, has one over the
//!   spans covering its instant, ends included, itself among them.
//!
//! The weights are not rescaled: their sum is the slice's count of independent horizons
//! (`Horizons`), which a train holds to a level's `min_rows` and LightGBM's leaf mass to its
//! `min_data_in_leaf` (`learner`). Nautilus has no sample weighting.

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

/// Returns the uniqueness of each of `spans`, in their order, in `(0, 1]`.
///
/// A span of positive duration `[a, b]` has `1/(b - a)` times the integral over `[a, b)` of one
/// over the number of spans of positive duration covering each instant, `c(t) = #{j : a_j <= t <
/// b_j}`. A sweep of the sorted ends cuts the covered time into segments of constant `c`, and a
/// running sum of each segment's length over its `c` gives each span's integral as a difference,
/// in `O(n log n)`. The sum restarts at each gap in the cover, so a span alone in its time
/// integrates its own length exactly, and its uniqueness is 1 to the bit.
///
/// A span of no duration at `a` has `1 / #{j : a_j <= a <= b_j}`, every span counted.
///
/// A span far shorter than the cover it lies in loses its integral to the running sum's rounding,
/// so each uniqueness is held to its bounds, `[1/n, 1]` of `n` spans.
#[must_use]
pub fn uniqueness(spans: &[Span]) -> Vec<f64> {
    let mut ends: Vec<(u64, i64)> = spans
        .iter()
        .filter(|span| span.end > span.start)
        .flat_map(|span| [(span.start.as_u64(), 1), (span.end.as_u64(), -1)])
        .collect();
    ends.sort_unstable();

    // The running sum at each end, before the segment it starts
    let mut sums: Vec<(u64, f64)> = vec![];
    let (mut covering, mut sum) = (0_i64, 0.0_f64);
    let mut i = 0;

    while i < ends.len() {
        let at = ends[i].0;
        sums.push((at, sum));
        while i < ends.len() && ends[i].0 == at {
            covering += ends[i].1;
            i += 1;
        }

        match ends.get(i) {
            Some(&(next, _)) if covering > 0 => {
                #[allow(clippy::cast_precision_loss, reason = "segments are far below 2^52 ns")]
                let segment = (next - at) as f64 / covering as f64;
                sum += segment;
            }
            _ => sum = 0.0,
        }
    }
    let sum_at = |at: UnixNanos| {
        let i = sums.partition_point(|&(time, _)| time < at.as_u64());
        sums[i].1
    };

    let mut starts: Vec<UnixNanos> = spans.iter().map(|span| span.start).collect();
    let mut settles: Vec<UnixNanos> = spans.iter().map(|span| span.end).collect();
    starts.sort_unstable();
    settles.sort_unstable();
    let covering_instant = |at: UnixNanos| {
        starts.partition_point(|&start| start <= at) - settles.partition_point(|&end| end < at)
    };

    #[allow(
        clippy::cast_precision_loss,
        reason = "a count of rows is far below 2^52"
    )]
    let least = 1.0 / spans.len() as f64;
    spans
        .iter()
        .map(|span| {
            #[allow(
                clippy::cast_precision_loss,
                reason = "counts and spans far below 2^52"
            )]
            let uniqueness = if span.end > span.start {
                (sum_at(span.end) - sum_at(span.start))
                    / (span.end.as_u64() - span.start.as_u64()) as f64
            } else {
                1.0 / covering_instant(span.start) as f64
            };
            uniqueness.clamp(least, 1.0)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    fn spans(ends: &[(u64, u64)]) -> Vec<Span> {
        ends.iter()
            .map(|&(start, end)| Span {
                start: UnixNanos::from(start),
                end: UnixNanos::from(end),
            })
            .collect()
    }

    fn close(actual: &[f64], expected: &[f64]) {
        assert_eq!(actual.len(), expected.len(), "{actual:?} != {expected:?}");
        for (a, e) in actual.iter().zip(expected) {
            assert!((a - e).abs() < 1e-12, "{actual:?} != {expected:?}");
        }
    }

    /// Spans touching at an end share no instant.
    #[rstest]
    fn disjoint_spans_are_each_unique_to_the_bit_and_hold_a_horizon_each() {
        let weights = uniqueness(&spans(&[(0, 10), (10, 20), (25, 3_600_000_000_007)]));

        assert_eq!(weights, [1.0, 1.0, 1.0]);
        assert_eq!(Horizons::of(&weights).as_f64(), 3.0);
    }

    #[rstest]
    fn n_identical_spans_share_one_horizon() {
        let weights = uniqueness(&spans(&[(5, 15); 4]));

        close(&weights, &[0.25; 4]);
        close(&[Horizons::of(&weights).as_f64()], &[1.0]);
    }

    /// `A = [0, 10]`, `B = [5, 20]` and `C = [8, 12]` cut time into `[0, 5)` covered once,
    /// `[5, 8)` twice, `[8, 10)` three times, `[10, 12)` twice and `[12, 20)` once. So `A` holds
    /// `(5 + 3/2 + 2/3) / 10`, `B` `(3/2 + 2/3 + 2/2 + 8) / 15` and `C` `(2/3 + 2/2) / 4`.
    #[rstest]
    fn partly_overlapping_spans_hold_the_integral_of_one_over_their_cover() {
        let weights = uniqueness(&spans(&[(0, 10), (5, 20), (8, 12)]));

        close(&weights, &[43.0 / 60.0, 67.0 / 90.0, 5.0 / 12.0]);
        close(&[Horizons::of(&weights).as_f64()], &[338.0 / 180.0]);
    }

    /// An isolated span, then a burst of 10 identical spans.
    #[rstest]
    fn a_burst_of_identical_spans_counts_as_one_horizon_beside_an_isolated_one() {
        let mut ends = vec![(0, 3_600)];
        ends.extend([(7_200, 9_000); 10]);

        let weights = uniqueness(&spans(&ends));

        assert_eq!(weights[0], 1.0);
        close(&weights[1..], &[0.1; 10]);
        close(&[Horizons::of(&weights).as_f64()], &[2.0]);
    }

    /// A span of no duration within `[0, 10]`, one at its end, two at 30 and one alone at 50. The
    /// span of positive duration is covered by itself alone: an instant has no length.
    #[rstest]
    fn a_span_of_no_duration_shares_its_instant_with_every_span_covering_it() {
        let weights = uniqueness(&spans(&[
            (0, 10),
            (5, 5),
            (10, 10),
            (30, 30),
            (30, 30),
            (50, 50),
        ]));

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

        let weights = uniqueness(&spans(&ends));

        assert_eq!(weights, [0.2, 0.2, 0.2, 0.2, 0.2, 1.0 / 6.0]);
    }

    /// 1m decisions with a 45m limit over one stretch: 91 spans hold `(91 + 44) / 45 = 3`
    /// horizons exactly, which their sum misses by a rounding error.
    #[rstest]
    fn horizons_that_are_a_count_exactly_reach_it_through_rounding() {
        let minute = 60_000_000_000_u64;
        let ends: Vec<(u64, u64)> = (0..91).map(|k| (k * minute, (k + 45) * minute)).collect();

        let horizons = Horizons::of(&uniqueness(&spans(&ends)));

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
}
