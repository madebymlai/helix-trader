//! Mirrors Nautilus' time-range requests (`time_range_generator`,
//! `crates/data/src/engine/time_range.rs`, `DefaultTimeRangeGenerator::next_window`).
//!
//! The data engine asks for one window at a time and ends the request with an empty envelope,
//! logging a warning. A request carries its window lengths in order (`durations_seconds`), and the
//! data engine:
//! - Asks the first window from the request's start, and each next window from 1 ns after the end
//!   of the one before, ending it one length after that end, at the request's end at the latest.
//! - Takes the next length after an empty window.
//! - Takes the first length again after a window with data.
//! - Ends the request, reporting success, when the lengths run out or a window reaches the end.
//!
//! So an empty run of windows that starts from any end reaches the request's end if the lengths
//! sum to more than the request's span (`Windows::durations`). Nautilus documents none of this.
//! `node_fill` and `node_warmup` test it.

use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};

/// The windows a time-range request is asked in, each length positive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Windows {
    /// Every window is the same length.
    Every(SignedDuration),
    /// The first window is `first` long, and each after an empty window twice the one before, up
    /// to `longest`. A window after one with data is `first` long again.
    ///
    /// A series with data in each window stays at `first`, while an empty stretch costs a window
    /// for each doubling.
    Growing {
        /// The length of a request's first window and of each after one with data.
        first: SignedDuration,
        /// The length no window grows past.
        longest: SignedDuration,
    },
}

impl Windows {
    /// Returns the window lengths of a request over a span `span` long: the fewest, in order,
    /// whose sum exceeds the span.
    ///
    /// The data engine takes the lengths from the first again after each window with data, so an
    /// empty run starting at the end of any window, or at the request's start, has every length.
    /// Their sum exceeds what is left of the span, so the run reaches the request's end before
    /// they run out.
    fn durations(self, span: SignedDuration) -> Vec<SignedDuration> {
        let (mut length, longest) = match self {
            Self::Every(length) => (length, length),
            Self::Growing { first, longest } => (first, longest),
        };
        assert!(
            length.is_positive() && longest.is_positive(),
            "windows of positive lengths, not {self:?}"
        );
        let mut durations = Vec::new();
        let mut sum = SignedDuration::ZERO;

        while sum <= span {
            durations.push(length);
            sum += length;
            length = length.saturating_mul(2).min(longest);
        }
        durations
    }
}

/// Returns the params that split a request over `[from, to]` into `windows`.
pub(crate) fn params(from: Timestamp, to: Timestamp, windows: Windows) -> [(String, Value); 2] {
    let durations: Vec<f64> = windows
        .durations(to.duration_since(from))
        .iter()
        .map(SignedDuration::as_secs_f64)
        .collect();
    [
        ("time_range_generator".to_string(), json!("")),
        ("durations_seconds".to_string(), json!(durations)),
    ]
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    const CASES: u64 = 1000;

    fn days(days: &[i64]) -> Vec<SignedDuration> {
        days.iter()
            .map(|&days| SignedDuration::from_hours(24 * days))
            .collect()
    }

    fn day_to_a_month() -> Windows {
        Windows::Growing {
            first: SignedDuration::from_hours(24),
            longest: SignedDuration::from_hours(24 * 32),
        }
    }

    #[rstest]
    #[case::of_no_span(SignedDuration::ZERO, &[1])]
    #[case::of_three_days(SignedDuration::from_hours(72), &[1, 1, 1, 1])]
    #[case::of_two_and_a_half_days(SignedDuration::from_hours(60), &[1, 1, 1])]
    fn every_window_is_one_length_one_more_than_the_span_holds(
        #[case] span: SignedDuration,
        #[case] expected: &[i64],
    ) {
        assert_eq!(
            Windows::Every(SignedDuration::from_hours(24)).durations(span),
            days(expected)
        );
    }

    /// 1 + 2 + 4 + 8 + 16 is 31 days, and 63 with 32 more.
    #[rstest]
    #[case::of_no_span(0, &[1])]
    #[case::of_two_days(2, &[1, 2])]
    #[case::of_thirty_days(30, &[1, 2, 4, 8, 16])]
    #[case::of_thirty_one_days(31, &[1, 2, 4, 8, 16, 32])]
    #[case::of_a_hundred_days(100, &[1, 2, 4, 8, 16, 32, 32, 32])]
    fn growing_windows_double_from_the_first_up_to_the_longest(
        #[case] span_days: i64,
        #[case] expected: &[i64],
    ) {
        assert_eq!(
            day_to_a_month().durations(SignedDuration::from_hours(24 * span_days)),
            days(expected)
        );
    }

    /// Draws a first length of up to two days, a longest of up to 40 days at least as long, and a
    /// span of up to 400 days, to the nanosecond.
    #[rstest]
    fn prop_growing_windows_are_the_fewest_doubling_lengths_whose_sum_exceeds_the_span() {
        for seed in 0..CASES {
            let mut rng = fastrand::Rng::with_seed(seed);
            let nanos = |rng: &mut fastrand::Rng, up_to: i64| {
                SignedDuration::from_nanos(i64::try_from(rng.u64(1..=up_to as u64)).unwrap())
            };
            let first = nanos(&mut rng, 2 * 86_400_000_000_000);
            let longest = first + nanos(&mut rng, 40 * 86_400_000_000_000);
            let span = nanos(&mut rng, 400 * 86_400_000_000_000);

            let durations = Windows::Growing { first, longest }.durations(span);

            let sum = |durations: &[SignedDuration]| {
                durations
                    .iter()
                    .fold(SignedDuration::ZERO, |sum, &length| sum + length)
            };
            let (last, before) = durations.split_last().unwrap();
            assert!(sum(&durations) > span, "seed {seed}: {durations:?}");
            assert!(
                sum(before) <= span,
                "seed {seed}: {durations:?} past {last}"
            );
            assert_eq!(durations[0], first, "seed {seed}");
            for pair in durations.windows(2) {
                assert_eq!(pair[1], (pair[0] * 2).min(longest), "seed {seed}");
            }
        }
    }
}
