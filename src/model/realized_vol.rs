//! Measures the realized volatility of the traded instrument's series over the target's limit `T`:
//! the trailing estimator a decision reads its baseline from (`TrailingVol`, `σ_base`), and the
//! forward one over a decision's own horizon (`ForwardVol`, `σ_fwd`). Nautilus has no
//! realized-variance estimator (its volatility indicators are the ATR, Donchian, fuzzy candles,
//! Keltner channel and position, RVI, VPIN and volatility ratio), so the trailing estimator is a
//! Nautilus `Indicator` of helix's own.
//!
//! It reads the mid of quotes or the price of trades (`TickSource`), or bars alone by their high
//! and low (`TrailingVol::bars`), as its caller picks the series: by the target ATR's rule, quotes,
//! else trades, else the shortest of the strategy's bars dividing `T` at least twice.
//!
//! Steps. On quotes and trades a step is `δ = T / M`, `M` the sub-intervals, at least 2, in exact
//! nanoseconds. On bars a step is one bar, of a length dividing `T` into `K ≥ 2` bars. Step `k`
//! covers `(k·δ − δ, k·δ]`, counted from the Unix epoch for the trailing estimator and from the
//! decision for the forward one. A tick or bar sits in the step of its `ts_event`, so one on a
//! step's end belongs to that step, and the last delivered in a step is its close. One whose
//! `ts_event` is before the latest already read is ignored, and one equal to it, a resend, changes
//! nothing.
//!
//! `σ_base` time-weights the trailing window of open-market time with no calendar of sessions. A
//! step is active when an update arrived in it. For consecutive active steps `a < b`, `k = b − a`,
//! the silence between them is their `k − 1` steps with no update:
//! - Under `BREAK` (`(k − 1)·δ < BREAK`), the return is spread over the time it took: `k` entries
//!   of `ln(c_b / c_a)² / k`.
//! - At `BREAK` or more it is a closure, a weekend, a daily break, an overnight close or a long
//!   halt, and pushes nothing.
//!
//! So neighboring steps are never a closure, and a step of `BREAK` or more warms.
//!
//! On bars each bar pushes Parkinson's `ln(H / L)² / (4 ln 2)`, and each of the `k − 1` missing bars
//! of a silence under `BREAK` (`(k − 1)·length < BREAK`) pushes a zero. The window is the last
//! `N = round(trailing / δ)` entries of the steps closed by the read's time, the step that closed by
//! it committed at the read, and `σ_base = √((M / N) · Σ window)`, `M` being `K` on bars. Below `N`
//! entries the estimator is cold, and on a sum of exactly nought flat.
//!
//! A read counts no update stamped after its time, though one was delivered before it, as a quote
//! can be live before the callback of the decision reading. Entries are pushed once an update ends
//! their steps, so the newest push (`Push`) is held apart until the next: a read counts it once its
//! last step has closed, a bar's once its time reaches the bar's `ts_event`. A read is so exact
//! while the latest update delivered is stamped at most one step after its time.
//!
//! The window is a ring of `N` entries (`Window`) summed at each read oldest first, then the newest
//! push and the step committed at the read, never kept as a running sum, so an estimator started
//! late reads, bit for bit, what one fed from the start reads once its window is full, and a read
//! before an update is committed what one after it reads. A read costs `O(N)`, and updates `O(1)`
//! per open-market step they cover: a tick ending a quiet stretch of `k` steps writes `min(k, N)`
//! entries.
//!
//! `σ_fwd` is wall-clock over `[t, t + T]`, on the steps anchored at the decision `t`:
//! `√(Σⱼ ln(m_τⱼ / m_τⱼ₋₁)²)` over the `M` steps, `m_τ` the close at or before `τ`, so a quiet step
//! or a closure inside the horizon gives zero returns, as the trade's time close sees. On bars it is
//! `√(Σₖ ln(Hₖ / Lₖ)² / (4 ln 2))` over the `K` bars of the horizon. It is not floored.
//!
//! A non-positive price has no log return; such a series is not one this estimates.

use std::{f64::consts::LN_2, iter};

use jiff::SignedDuration;
use nautilus_core::UnixNanos;
use nautilus_indicators::indicator::Indicator;
use nautilus_model::{
    data::{Bar, QuoteTick, TradeTick},
    enums::PriceType,
};

/// The shortest silence between two updates that is a closure of the market rather than a quiet
/// stretch of it. It lies between quiet stretches in session and the closures of the supported
/// venues, which last an hour or more.
pub const BREAK: SignedDuration = SignedDuration::from_mins(30);

/// The ticks a series on quotes or trades reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TickSource {
    /// The mid of each quote.
    Quotes,
    /// The price of each trade.
    Trades,
}

/// The standard deviation of the series' log returns over one target limit.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd)]
pub struct RealizedVol(f64);

impl RealizedVol {
    /// Returns the standard deviation.
    #[must_use]
    pub const fn as_f64(self) -> f64 {
        self.0
    }
}

/// Why a trailing estimator has no `σ_base` at a read. The caller sets no target on either.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoVol {
    /// The window holds fewer than its `N` entries.
    Cold,
    /// The window sums to nought, as on a frozen feed.
    Flat,
}

/// The trailing estimator of `σ_base`, on the steps anchored at the Unix epoch.
#[derive(Debug)]
pub struct TrailingVol {
    tape: Tape,
    steps: Steps,
    latest: Option<UnixNanos>,
    window: Window,
}

/// The forward estimator of `σ_fwd` over one decision's horizon, on the steps anchored at it.
///
/// It is fed with the series' updates after the decision, as the trailing estimator it is opened
/// from (`TrailingVol::forward`), and read once the horizon has passed.
#[derive(Debug)]
pub struct ForwardVol {
    tape: ForwardTape,
    steps: Steps,
    /// The decision, where its steps are anchored.
    start: UnixNanos,
    latest: Option<UnixNanos>,
}

/// The steps an estimator places its updates on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Steps {
    /// A step's length in nanoseconds, `δ` or a bar's.
    length: u64,
    /// The steps of one limit, `M` or `K`.
    per_horizon: u64,
}

/// An active step and its close.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Close {
    step: u64,
    price: f64,
}

/// `count` entries of one value.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Run {
    entry: f64,
    count: u64,
}

/// The entries one update pushes, and the time from which a read counts them.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Push {
    /// Its runs, oldest first: on bars the zeros of the missing bars, then the bar's.
    runs: [Run; 2],
    /// When its last step has closed: the end of the step a tick's return runs to, or a bar's
    /// `ts_event`.
    due: UnixNanos,
}

/// The newest of the entries pushed, at most `N`: the newest push, held apart until the next as its
/// steps may not have closed by a read, and before it a ring of `N` allocated once, a commit
/// overwriting the oldest.
#[derive(Debug)]
struct Window {
    /// The `N` slots, whose entries run oldest first from `len` before `head` to it, wrapping.
    slots: Vec<f64>,
    /// The slot the next entry is written to.
    head: usize,
    /// The entries held in the slots.
    len: usize,
    /// The newest push, committed to the slots by the next.
    newest: Option<Push>,
}

/// What a trailing estimator holds of its series beside its entries.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Tape {
    Ticks {
        source: TickSource,
        /// The active step before `open`, whose return to it is pushed once `open` closes.
        previous: Option<Close>,
        /// The latest active step, whose close a later tick of the step moves.
        open: Option<Close>,
    },
    Bars {
        /// The step of the latest bar.
        last: Option<u64>,
    },
}

/// What a forward estimator holds of its horizon.
#[derive(Debug, Clone, Copy, PartialEq)]
enum ForwardTape {
    Ticks {
        source: TickSource,
        /// The close of the latest step whose return is summed, or the close at the decision.
        committed: f64,
        /// The latest active step, whose close a later tick of the step moves.
        open: Option<Close>,
        /// The squared returns up to `committed`.
        sum: f64,
    },
    Bars {
        /// The Parkinson variances of the bars read.
        sum: f64,
    },
}

/// `BREAK` in nanoseconds.
const BREAK_NANOS: u64 = BREAK.as_nanos() as u64;

impl Steps {
    /// The step from `origin` that holds `ts`, the `k` of `(k·δ − δ, k·δ]`. `ts` is not before
    /// `origin`.
    fn of(self, ts: UnixNanos, origin: UnixNanos) -> u64 {
        (ts.as_u64() - origin.as_u64()).div_ceil(self.length)
    }

    /// The end of step `step` from the Unix epoch, when it closes.
    fn end(self, step: u64) -> UnixNanos {
        UnixNanos::from(step.saturating_mul(self.length))
    }

    /// Whether step `step`, from the Unix epoch, has closed by `at`.
    fn closed_by(self, step: u64, at: UnixNanos) -> bool {
        self.end(step) <= at
    }

    /// Whether `quiet` steps with no update, between two active steps, are a closure of the market.
    fn is_closure(self, quiet: u64) -> bool {
        quiet.saturating_mul(self.length) >= BREAK_NANOS
    }

    /// The entries the return from `from` to `to` pushes, none across a closure.
    fn spread(self, from: Close, to: Close) -> Option<Run> {
        let k = to.step - from.step;
        (!self.is_closure(k - 1)).then(|| Run {
            entry: squared_return(from.price, to.price) / k as f64,
            count: k,
        })
    }
}

/// The most entries a trailing window holds. The window's `N` slots are allocated when it is
/// built, so the bound keeps a short step from making its memory and its read time unbounded.
pub const MAX_WINDOW: u64 = 1 << 22;

impl TrailingVol {
    /// Returns the estimator over the ticks of `source`, `limit` split into `sub_intervals` steps,
    /// with a window of `trailing` open-market time.
    ///
    /// # Errors
    ///
    /// Returns an error if `sub_intervals` is below 2, `limit` is not a positive whole number of
    /// nanoseconds per step, or `trailing` rounds to no step or to more than `MAX_WINDOW`.
    pub fn ticks(
        source: TickSource,
        limit: SignedDuration,
        sub_intervals: u32,
        trailing: SignedDuration,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            sub_intervals >= 2,
            "{sub_intervals} sub-intervals of the limit are fewer than 2"
        );
        let (limit_nanos, per_horizon) = (nanos(limit)?, u64::from(sub_intervals));
        anyhow::ensure!(
            limit_nanos % per_horizon == 0,
            "the limit {limit:#} over {sub_intervals} sub-intervals is no whole number of \
             nanoseconds"
        );
        let tape = Tape::Ticks {
            source,
            previous: None,
            open: None,
        };
        let steps = Steps {
            length: limit_nanos / per_horizon,
            per_horizon,
        };
        Self::new(tape, steps, trailing)
    }

    /// Returns the estimator over bars of `length`, with a window of `trailing` open-market time.
    ///
    /// # Errors
    ///
    /// Returns an error if `length` does not divide `limit` at least twice, or `trailing` rounds to
    /// no bar or to more than `MAX_WINDOW`.
    pub fn bars(
        length: SignedDuration,
        limit: SignedDuration,
        trailing: SignedDuration,
    ) -> anyhow::Result<Self> {
        let (length_nanos, limit_nanos) = (nanos(length)?, nanos(limit)?);
        anyhow::ensure!(
            limit_nanos % length_nanos == 0 && limit_nanos / length_nanos >= 2,
            "bars of {length:#} do not divide the limit {limit:#} at least twice"
        );
        let steps = Steps {
            length: length_nanos,
            per_horizon: limit_nanos / length_nanos,
        };
        Self::new(Tape::Bars { last: None }, steps, trailing)
    }

    fn new(tape: Tape, steps: Steps, trailing: SignedDuration) -> anyhow::Result<Self> {
        let trailing_nanos = nanos(trailing)?;
        let (whole, rest) = (trailing_nanos / steps.length, trailing_nanos % steps.length);
        // Rounded half up
        let window = whole + u64::from(rest >= steps.length - rest);
        anyhow::ensure!(
            window > 0,
            "the trailing window {trailing:#} rounds to no step"
        );
        anyhow::ensure!(
            window <= MAX_WINDOW,
            "the trailing window {trailing:#} holds {window} steps, more than {MAX_WINDOW}"
        );
        Ok(Self {
            tape,
            steps,
            latest: None,
            window: Window::new(usize::try_from(window)?),
        })
    }

    /// Returns `σ_base` at `at`, over the window of the steps closed by then.
    ///
    /// # Errors
    ///
    /// Returns an error if the window holds fewer than `N` entries (`NoVol::Cold`) or sums to nought
    /// (`NoVol::Flat`).
    pub fn value(&self, at: UnixNanos) -> Result<RealizedVol, NoVol> {
        let pending = match self.tape {
            Tape::Ticks {
                previous: Some(from),
                open: Some(to),
                ..
            } if self.steps.closed_by(to.step, at) => self.steps.spread(from, to),
            _ => None,
        };
        let sum = self.window.sum(at, pending).ok_or(NoVol::Cold)?;

        if sum == 0.0 {
            Err(NoVol::Flat)
        } else {
            let scale = self.steps.per_horizon as f64 / self.window.size() as f64;
            Ok(RealizedVol((scale * sum).sqrt()))
        }
    }

    /// Opens the forward estimator of a decision at `at`, starting from the latest close read, which
    /// is the close at or before `at`. None on ticks until a tick has been read.
    #[must_use]
    pub fn forward(&self, at: UnixNanos) -> Option<ForwardVol> {
        let tape = match self.tape {
            Tape::Ticks { source, open, .. } => ForwardTape::Ticks {
                source,
                committed: open?.price,
                open: None,
                sum: 0.0,
            },
            Tape::Bars { .. } => ForwardTape::Bars { sum: 0.0 },
        };
        Some(ForwardVol {
            tape,
            steps: self.steps,
            start: at,
            latest: Some(at),
        })
    }

    const fn source(&self) -> Option<TickSource> {
        match self.tape {
            Tape::Ticks { source, .. } => Some(source),
            Tape::Bars { .. } => None,
        }
    }

    fn read_tick(&mut self, ts: UnixNanos, price: f64) {
        if !advance(&mut self.latest, ts) {
            return;
        }
        let step = self.steps.of(ts, UnixNanos::default());
        let Tape::Ticks { previous, open, .. } = &mut self.tape else {
            return;
        };

        match open {
            Some(close) if close.step == step => close.price = price,
            _ => {
                let push = previous.zip(*open).and_then(|(from, to)| {
                    let run = self.steps.spread(from, to)?;
                    Some(Push {
                        runs: [Run::NONE, run],
                        due: self.steps.end(to.step),
                    })
                });
                *previous = *open;
                *open = Some(Close { step, price });
                if let Some(push) = push {
                    self.window.push(push);
                }
            }
        }
    }

    fn read_bar(&mut self, ts: UnixNanos, variance: f64) {
        if !advance(&mut self.latest, ts) {
            return;
        }
        let step = self.steps.of(ts, UnixNanos::default());
        let Tape::Bars { last } = &mut self.tape else {
            return;
        };
        let zeros = last
            .replace(step)
            .map(|last| step - last)
            .filter(|&k| k > 1 && !self.steps.is_closure(k - 1))
            .map_or(Run::NONE, |k| Run {
                entry: 0.0,
                count: k - 1,
            });
        self.window.push(Push {
            runs: [
                zeros,
                Run {
                    entry: variance,
                    count: 1,
                },
            ],
            due: ts,
        });
    }
}

impl Run {
    /// No entry.
    const NONE: Self = Self {
        entry: 0.0,
        count: 0,
    };
}

impl Window {
    fn new(size: usize) -> Self {
        Self {
            slots: vec![0.0; size],
            head: 0,
            len: 0,
            newest: None,
        }
    }

    /// `N`.
    const fn size(&self) -> usize {
        self.slots.len()
    }

    /// Whether the slots and the newest push hold `N` entries.
    fn is_full(&self) -> bool {
        let newest = self.newest.map_or(0, |push| {
            push.runs
                .iter()
                .map(|run| kept(run.count, self.size()))
                .sum()
        });
        self.len + newest >= self.size()
    }

    /// Holds `push` apart as the newest, committing the one before it.
    fn push(&mut self, push: Push) {
        if let Some(newest) = self.newest.replace(push) {
            for run in newest.runs {
                self.commit(run);
            }
        }
    }

    /// Commits `run` to the slots, overwriting the oldest entries.
    fn commit(&mut self, run: Run) {
        let size = self.size();
        let count = kept(run.count, size);
        let to_end = count.min(size - self.head);
        self.slots[self.head..self.head + to_end].fill(run.entry);
        self.slots[..count - to_end].fill(run.entry);
        self.head = (self.head + count) % size;
        self.len = (self.len + count).min(size);
    }

    /// The sum of the window at `at`, as it will be once the newest push and `pending`'s entries are
    /// committed: the newest entries of the slots, then the newest push's if due by `at`, then
    /// `pending`'s, added one by one oldest first, as the slots would hold them, so the sum before
    /// either is committed is the one after it bit for bit. None below `N` entries.
    fn sum(&self, at: UnixNanos, pending: Option<Run>) -> Option<f64> {
        let size = self.size();
        let [zeros, last] = self
            .newest
            .filter(|push| push.due <= at)
            .map_or([Run::NONE; 2], |push| push.runs);
        let after = [zeros, last, pending.unwrap_or(Run::NONE)];
        // The entries each run keeps of the newest `N`, from the newest back, and the slots' rest
        let mut held = size;
        let mut taken = [0; 3];
        for (taken, run) in taken.iter_mut().zip(&after).rev() {
            *taken = kept(run.count, held);
            held -= *taken;
        }

        if self.len < held {
            return None;
        }
        let start = (self.head + size - held) % size;
        let to_end = held.min(size - start);
        let entries = self.slots[start..start + to_end]
            .iter()
            .chain(&self.slots[..held - to_end])
            .chain(
                after
                    .iter()
                    .zip(taken)
                    .flat_map(|(run, taken)| iter::repeat_n(&run.entry, taken)),
            );
        Some(entries.fold(0.0, |sum, entry| sum + entry))
    }

    fn clear(&mut self) {
        self.head = 0;
        self.len = 0;
        self.newest = None;
    }
}

impl Indicator for TrailingVol {
    fn name(&self) -> String {
        stringify!(TrailingVol).to_string()
    }

    fn has_inputs(&self) -> bool {
        self.latest.is_some()
    }

    /// Whether the window holds its `N` entries pushed. A read before the newest push is due counts
    /// fewer, and one may also count the step that closed by its time (`value`).
    fn initialized(&self) -> bool {
        self.window.is_full()
    }

    /// Reads `quote`'s mid on quotes.
    fn handle_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        if self.source() == Some(TickSource::Quotes) {
            let mid = quote.extract_price(PriceType::Mid)?.as_f64();
            self.read_tick(quote.ts_event, mid);
        }
        Ok(())
    }

    /// Reads `trade`'s price on trades.
    fn handle_trade(&mut self, trade: &TradeTick) {
        if self.source() == Some(TickSource::Trades) {
            self.read_tick(trade.ts_event, trade.price.as_f64());
        }
    }

    /// Reads `bar`'s range on bars.
    fn handle_bar(&mut self, bar: &Bar) {
        if self.source().is_none() {
            self.read_bar(bar.ts_event, parkinson(bar));
        }
    }

    fn reset(&mut self) {
        self.tape = match self.tape {
            Tape::Ticks { source, .. } => Tape::Ticks {
                source,
                previous: None,
                open: None,
            },
            Tape::Bars { .. } => Tape::Bars { last: None },
        };
        self.latest = None;
        self.window.clear();
    }
}

impl ForwardVol {
    /// Reads `quote`'s mid on quotes.
    ///
    /// # Errors
    ///
    /// Returns an error if Nautilus cannot extract the mid.
    pub fn handle_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        if self.source() == Some(TickSource::Quotes) {
            let mid = quote.extract_price(PriceType::Mid)?.as_f64();
            self.read_tick(quote.ts_event, mid);
        }
        Ok(())
    }

    /// Reads `trade`'s price on trades.
    pub fn handle_trade(&mut self, trade: &TradeTick) {
        if self.source() == Some(TickSource::Trades) {
            self.read_tick(trade.ts_event, trade.price.as_f64());
        }
    }

    /// Reads `bar`'s range on bars.
    pub fn handle_bar(&mut self, bar: &Bar) {
        if self.step(bar.ts_event).is_some()
            && let ForwardTape::Bars { sum } = &mut self.tape
        {
            *sum += parkinson(bar);
        }
    }

    /// Returns `σ_fwd` over the updates read, which is the horizon's once it has passed.
    #[must_use]
    pub fn value(&self) -> RealizedVol {
        let sum = match self.tape {
            ForwardTape::Ticks {
                committed,
                open,
                sum,
                ..
            } => open.map_or(sum, |close| sum + squared_return(committed, close.price)),
            ForwardTape::Bars { sum } => sum,
        };
        RealizedVol(sum.sqrt())
    }

    const fn source(&self) -> Option<TickSource> {
        match self.tape {
            ForwardTape::Ticks { source, .. } => Some(source),
            ForwardTape::Bars { .. } => None,
        }
    }

    /// The step of the horizon that holds `ts`, if `ts` is after the latest read and inside the
    /// horizon.
    fn step(&mut self, ts: UnixNanos) -> Option<u64> {
        if !advance(&mut self.latest, ts) {
            return None;
        }
        let step = self.steps.of(ts, self.start);
        (step <= self.steps.per_horizon).then_some(step)
    }

    fn read_tick(&mut self, ts: UnixNanos, price: f64) {
        let Some(step) = self.step(ts) else {
            return;
        };
        let ForwardTape::Ticks {
            committed,
            open,
            sum,
            ..
        } = &mut self.tape
        else {
            return;
        };

        match open {
            Some(close) if close.step == step => close.price = price,
            _ => {
                if let Some(close) = open {
                    *sum += squared_return(*committed, close.price);
                    *committed = close.price;
                }
                *open = Some(Close { step, price });
            }
        }
    }
}

/// The newest of `count` entries that `room` slots keep.
fn kept(count: u64, room: usize) -> usize {
    usize::try_from(count).map_or(room, |count| count.min(room))
}

/// Moves `latest` to `ts` and returns true if `ts` is after it.
fn advance(latest: &mut Option<UnixNanos>, ts: UnixNanos) -> bool {
    if latest.is_some_and(|latest| ts <= latest) {
        return false;
    }
    *latest = Some(ts);
    true
}

fn squared_return(from: f64, to: f64) -> f64 {
    (to / from).ln().powi(2)
}

/// Parkinson's variance of `bar`, `ln(H / L)² / (4 ln 2)`.
fn parkinson(bar: &Bar) -> f64 {
    (bar.high.as_f64() / bar.low.as_f64()).ln().powi(2) / (4.0 * LN_2)
}

/// `duration` in nanoseconds.
fn nanos(duration: SignedDuration) -> anyhow::Result<u64> {
    u64::try_from(duration.as_nanos())
        .ok()
        .filter(|&nanos| nanos > 0)
        .ok_or_else(|| anyhow::anyhow!("{duration:#} is not a positive duration"))
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        data::BarType,
        enums::AggressorSide,
        identifiers::{InstrumentId, TradeId},
        types::{Price, Quantity},
    };
    use rstest::rstest;

    use super::*;

    const INSTRUMENT: &str = "XAUUSD.SIM";
    /// `T = 60 s` in 3 steps, `δ = 20 s`.
    const LIMIT: SignedDuration = SignedDuration::from_secs(60);
    const SUB_INTERVALS: u32 = 3;
    const MINUTE: SignedDuration = SignedDuration::from_mins(1);

    fn near(actual: f64, expected: f64) {
        assert!(
            (actual - expected).abs() <= 1e-12 * expected.abs().max(1.0),
            "{actual} != {expected}"
        );
    }

    const SECOND: u64 = 1_000_000_000;

    fn at(seconds: u64) -> UnixNanos {
        UnixNanos::from(seconds * SECOND)
    }

    fn later(ts: UnixNanos, nanos: u64) -> UnixNanos {
        UnixNanos::from(ts.as_u64() + nanos)
    }

    fn quote(ts: UnixNanos, mid: f64) -> QuoteTick {
        QuoteTick::new(
            InstrumentId::from(INSTRUMENT),
            Price::new(mid - 0.5, 2),
            Price::new(mid + 0.5, 2),
            Quantity::from(1),
            Quantity::from(1),
            ts,
            ts,
        )
    }

    fn trade(ts: UnixNanos, price: f64) -> TradeTick {
        TradeTick::new(
            InstrumentId::from(INSTRUMENT),
            Price::new(price, 2),
            Quantity::from(1),
            AggressorSide::Buy,
            TradeId::from("T-1"),
            ts,
            ts,
        )
    }

    fn bar(ts: UnixNanos, high: f64, low: f64) -> Bar {
        Bar::new(
            BarType::from(format!("{INSTRUMENT}-1-MINUTE-LAST-EXTERNAL").as_str()),
            Price::new(low, 2),
            Price::new(high, 2),
            Price::new(low, 2),
            Price::new(low, 2),
            Quantity::from(1),
            ts,
            ts,
        )
    }

    /// Parkinson's variance of a bar of `high` over `low`.
    fn parkinson(high: f64, low: f64) -> f64 {
        (high / low).ln().powi(2) / (4.0 * LN_2)
    }

    /// The quote estimator of `T = 60 s` in 3 steps whose window is `entries` steps of 20 s.
    fn on_quotes(entries: u64) -> TrailingVol {
        TrailingVol::ticks(
            TickSource::Quotes,
            LIMIT,
            SUB_INTERVALS,
            SignedDuration::from_secs(20 * entries as i64),
        )
        .unwrap()
    }

    fn fed_quotes(entries: u64, mids: &[(UnixNanos, f64)]) -> TrailingVol {
        let mut estimator = on_quotes(entries);
        for &(ts, mid) in mids {
            estimator.handle_quote(&quote(ts, mid)).unwrap();
        }
        estimator
    }

    /// `σ_base = √((M / N) · Σ)` with `M = 3`.
    fn base(entries: u64, sum: f64) -> f64 {
        (3.0 / entries as f64 * sum).sqrt()
    }

    fn sigma(value: Result<RealizedVol, NoVol>) -> f64 {
        value.unwrap().as_f64()
    }

    #[rstest]
    fn a_quiet_stretch_under_the_break_spreads_its_return_over_its_steps() {
        // Steps 1 and 6: five steps of 20 s, each an entry of a fifth of the return
        let estimator = fed_quotes(5, &[(at(20), 100.0), (at(120), 110.0)]);

        near(
            sigma(estimator.value(at(120))),
            base(5, 1.1f64.ln().powi(2)),
        );
        assert_eq!(
            fed_quotes(6, &[(at(20), 100.0), (at(120), 110.0)]).value(at(120)),
            Err(NoVol::Cold)
        );
    }

    #[rstest]
    fn a_return_spread_over_more_steps_than_the_window_fills_it_with_its_newest_entries() {
        // Steps 1 and 11: ten entries of a tenth of the return, the window the last four
        let estimator = fed_quotes(4, &[(at(20), 100.0), (at(220), 110.0)]);

        near(
            sigma(estimator.value(at(220))),
            base(4, 0.4 * 1.1f64.ln().powi(2)),
        );
    }

    /// The silence between ticks on the ends of steps `k` apart is their `k − 1` steps of 20 s
    /// with no update, so ticks `BREAK` apart close to close leave a silence of 29 min 40 s, under
    /// it, and spread their return; a silence of `BREAK` is ticks 30 min 20 s apart.
    #[rstest]
    #[case::of_88_steps(SignedDuration::from_secs(1780), Some(89))]
    #[case::of_89_steps_the_break_close_to_close(BREAK, Some(90))]
    #[case::of_the_break(SignedDuration::from_secs(1820), None)]
    #[case::of_a_daily_break(SignedDuration::from_hours(1), None)]
    #[case::of_an_overnight_close(SignedDuration::from_hours(16), None)]
    #[case::of_a_weekend(SignedDuration::from_hours(49), None)]
    fn a_silence_of_the_break_or_more_pushes_nothing(
        #[case] close_to_close: SignedDuration,
        #[case] spread_over: Option<u32>,
    ) {
        // A step's return of 5% either side of the silence, and a doubling across it
        let reopen = later(at(40), u64::try_from(close_to_close.as_nanos()).unwrap());
        let after = later(reopen, 20 * SECOND);
        let estimator = fed_quotes(
            2,
            &[
                (at(20), 100.0),
                (at(40), 105.0),
                (reopen, 210.0),
                (after, 220.5),
            ],
        );

        let step = 1.05f64.ln().powi(2);
        let expected = spread_over.map_or(base(2, 2.0 * step), |k| {
            // k entries of a kth of the doubling, the newest of them in the window
            base(2, step + 2f64.ln().powi(2) / f64::from(k))
        });
        near(sigma(estimator.value(after)), expected);
    }

    #[rstest]
    fn neighboring_steps_of_the_break_are_no_closure() {
        // T = 1 h in 2 steps, δ = 30 min, and a window of 1 h, N = 2
        let mut estimator = TrailingVol::ticks(
            TickSource::Quotes,
            SignedDuration::from_hours(1),
            2,
            SignedDuration::from_hours(1),
        )
        .unwrap();

        for (minute, mid) in [(30, 100.0), (60, 110.0), (90, 99.0)] {
            estimator
                .handle_quote(&quote(at(60 * minute), mid))
                .unwrap();
        }

        let sum = 1.1f64.ln().powi(2) + 0.9f64.ln().powi(2);
        // M = N = 2
        near(sigma(estimator.value(at(60 * 90))), sum.sqrt());
    }

    #[rstest]
    fn a_tick_on_a_steps_end_belongs_to_that_step() {
        // 110 closes step 2 at its end, 40 s, and 121 opens step 3 a nanosecond later
        let estimator = fed_quotes(
            2,
            &[(at(20), 100.0), (at(40), 110.0), (later(at(40), 1), 121.0)],
        );

        near(
            sigma(estimator.value(at(60))),
            base(2, 1.1f64.ln().powi(2) * 2.0),
        );
    }

    #[rstest]
    fn a_read_commits_the_step_that_closed_by_its_time_and_no_later_one() {
        // Step 2, (20 s, 40 s], closes at 40 s
        let estimator = fed_quotes(1, &[(at(20), 100.0), (at(30), 110.0)]);

        assert_eq!(estimator.value(at(39)), Err(NoVol::Cold));
        near(sigma(estimator.value(at(40))), base(1, 1.1f64.ln().powi(2)));
    }

    #[rstest]
    fn the_last_tick_of_a_step_is_its_close() {
        let estimator = fed_quotes(
            1,
            &[
                (at(5), 90.0),
                (at(20), 100.0),
                (at(25), 95.0),
                (at(40), 110.0),
            ],
        );

        near(sigma(estimator.value(at(40))), base(1, 1.1f64.ln().powi(2)));
    }

    #[rstest]
    fn a_late_tick_is_ignored_and_a_resend_changes_nothing() {
        let estimator = fed_quotes(
            2,
            &[
                (at(20), 100.0),
                (at(40), 110.0),
                // Before the latest read, in step 2
                (at(30), 500.0),
                // At the latest read
                (at(40), 999.0),
                (at(60), 121.0),
            ],
        );

        near(
            sigma(estimator.value(at(60))),
            base(2, 2.0 * 1.1f64.ln().powi(2)),
        );
    }

    #[rstest]
    fn a_window_summing_to_nought_is_flat() {
        let estimator = fed_quotes(2, &[(at(20), 100.0), (at(40), 100.0), (at(60), 100.0)]);

        assert_eq!(estimator.value(at(60)), Err(NoVol::Flat));
    }

    #[rstest]
    fn a_window_is_cold_below_its_entries_and_warm_at_them() {
        let mut estimator = fed_quotes(3, &[(at(20), 100.0), (at(40), 110.0), (at(60), 121.0)]);

        assert_eq!(estimator.value(at(60)), Err(NoVol::Cold));
        assert!(!estimator.initialized());

        estimator.handle_quote(&quote(at(80), 133.1)).unwrap();

        near(
            sigma(estimator.value(at(80))),
            base(3, 3.0 * 1.1f64.ln().powi(2)),
        );
        // Two entries committed by the tick and the third by the read
        assert!(!estimator.initialized());
        estimator.handle_quote(&quote(at(100), 133.1)).unwrap();
        assert!(estimator.initialized());
    }

    #[rstest]
    fn trades_give_their_price_and_the_quotes_are_not_read() {
        let mut estimator = TrailingVol::ticks(
            TickSource::Trades,
            LIMIT,
            SUB_INTERVALS,
            SignedDuration::from_secs(20),
        )
        .unwrap();
        estimator.handle_trade(&trade(at(20), 100.0));
        estimator.handle_quote(&quote(at(30), 500.0)).unwrap();
        estimator.handle_trade(&trade(at(40), 110.0));

        near(sigma(estimator.value(at(40))), base(1, 1.1f64.ln().powi(2)));
    }

    #[rstest]
    fn quotes_give_their_mid_and_the_trades_are_not_read() {
        let mut estimator = on_quotes(1);
        estimator.handle_quote(&quote(at(20), 100.0)).unwrap();
        estimator.handle_trade(&trade(at(30), 500.0));
        estimator.handle_quote(&quote(at(40), 110.0)).unwrap();

        near(sigma(estimator.value(at(40))), base(1, 1.1f64.ln().powi(2)));
    }

    /// One-minute bars of `T = 5 min`, `K = 5`, a window of `entries` bars.
    fn on_bars(entries: i64) -> TrailingVol {
        TrailingVol::bars(
            MINUTE,
            SignedDuration::from_mins(5),
            SignedDuration::from_mins(entries),
        )
        .unwrap()
    }

    #[rstest]
    fn each_bar_pushes_its_parkinson_variance_and_a_missing_bar_a_zero() {
        let mut estimator = on_bars(5);
        for (minute, high, low) in [
            (1, 102.0, 100.0),
            (2, 101.0, 99.0),
            (3, 105.0, 100.0),
            (5, 100.0, 98.0),
        ] {
            estimator.handle_bar(&bar(at(60 * minute), high, low));
        }

        let sum = parkinson(102.0, 100.0)
            + parkinson(101.0, 99.0)
            + parkinson(105.0, 100.0)
            + 0.0
            + parkinson(100.0, 98.0);
        // M = K = N = 5
        near(sigma(estimator.value(at(300))), sum.sqrt());
    }

    /// The silence between bars is the bars missing between them, so bars 30 min apart leave 29
    /// missing, under `BREAK`, and push their zeros; 30 missing are a closure.
    #[rstest]
    #[case::of_29_missing_bars(31, true)]
    #[case::of_30_missing_bars_the_break(32, false)]
    fn a_silence_of_the_break_or_more_between_bars_pushes_no_zero(
        #[case] reopen_minute: u64,
        #[case] zeros: bool,
    ) {
        let mut estimator = on_bars(2);
        estimator.handle_bar(&bar(at(60), 102.0, 100.0));
        estimator.handle_bar(&bar(at(60 * reopen_minute), 101.0, 99.0));

        let before = if zeros { 0.0 } else { parkinson(102.0, 100.0) };
        let sum = before + parkinson(101.0, 99.0);
        near(
            sigma(estimator.value(at(60 * reopen_minute))),
            (5.0 / 2.0 * sum).sqrt(),
        );
    }

    #[rstest]
    fn a_missing_bar_of_under_the_break_pushes_a_zero() {
        // 15-minute bars of T = 1 h, K = 4, a window of 3 bars, the bar to 45 min missing
        let mut estimator = TrailingVol::bars(
            SignedDuration::from_mins(15),
            SignedDuration::from_hours(1),
            SignedDuration::from_mins(45),
        )
        .unwrap();

        for (minute, high, low) in [(15, 102.0, 100.0), (30, 101.0, 99.0), (60, 105.0, 100.0)] {
            estimator.handle_bar(&bar(at(60 * minute), high, low));
        }

        let sum = parkinson(101.0, 99.0) + 0.0 + parkinson(105.0, 100.0);
        near(
            sigma(estimator.value(at(60 * 60))),
            (4.0 / 3.0 * sum).sqrt(),
        );
    }

    #[rstest]
    fn a_late_bar_is_ignored_and_a_resent_one_changes_nothing() {
        let mut estimator = on_bars(2);
        estimator.handle_bar(&bar(at(60), 102.0, 100.0));
        estimator.handle_bar(&bar(at(120), 101.0, 99.0));
        estimator.handle_bar(&bar(at(60), 200.0, 100.0));
        estimator.handle_bar(&bar(at(120), 200.0, 100.0));

        let sum = parkinson(102.0, 100.0) + parkinson(101.0, 99.0);
        near(sigma(estimator.value(at(120))), (5.0 / 2.0 * sum).sqrt());
    }

    #[rstest]
    #[case::not_dividing_the_limit(SignedDuration::from_secs(90))]
    #[case::once_a_limit(SignedDuration::from_mins(1))]
    fn bars_dividing_the_limit_less_than_twice_are_refused(#[case] limit: SignedDuration) {
        let err = TrailingVol::bars(
            SignedDuration::from_secs(40),
            limit,
            SignedDuration::from_hours(1),
        )
        .unwrap_err()
        .to_string();

        assert!(
            err.contains("40s") && err.contains(&format!("{limit:#}")),
            "{err}"
        );
    }

    #[rstest]
    #[case::one_sub_interval(SignedDuration::from_secs(60), 1, "2")]
    #[case::steps_of_no_whole_nanosecond(SignedDuration::from_secs(10), 3, "nanosecond")]
    fn sub_intervals_giving_no_steps_are_refused(
        #[case] limit: SignedDuration,
        #[case] sub_intervals: u32,
        #[case] fact: &str,
    ) {
        let err = TrailingVol::ticks(
            TickSource::Quotes,
            limit,
            sub_intervals,
            SignedDuration::from_hours(1),
        )
        .unwrap_err()
        .to_string();

        assert!(err.contains(fact), "{err}");
    }

    fn bits(value: Result<RealizedVol, NoVol>) -> Result<u64, NoVol> {
        value.map(|sigma| sigma.as_f64().to_bits())
    }

    /// A seeded walk of quotes on steps of 20 s, with quiet stretches under the break and
    /// closures over it, several quotes to a step.
    fn walk(seed: u64, count: usize) -> Vec<(UnixNanos, f64)> {
        let mut rng = fastrand::Rng::with_seed(seed);
        let mut ts = 1_000_000_000_000u64;
        let mut mid = 2000.0;
        (0..count)
            .map(|_| {
                ts += match rng.u8(0..100) {
                    0 => rng.u64(1_800..200_000) * SECOND,
                    1..=10 => rng.u64(20..1_800) * SECOND,
                    _ => rng.u64(1..15 * SECOND),
                };
                mid = (mid + f64::from(rng.i8(-20..=20)) / 10.0).max(1.0);
                (UnixNanos::from(ts), mid)
            })
            .collect()
    }

    /// The steps of `step` nanoseconds the open market spans from `start`: those from each update to
    /// the next, but for gaps of `BREAK` or more, which hold the closures.
    fn open_steps(updates: &[UnixNanos], start: usize, step: u64) -> u64 {
        updates[start..]
            .windows(2)
            .map(|pair| pair[1].as_u64() - pair[0].as_u64())
            .filter(|&gap| gap < BREAK_NANOS)
            .map(|gap| gap / step)
            .sum()
    }

    /// Whether `updates` from `start` hold a gap under `BREAK` of more than `entries + 1` steps, a
    /// quiet stretch whose return spreads over more steps than the window holds.
    fn has_quiet_stretch_over(
        updates: &[UnixNanos],
        start: usize,
        step: u64,
        entries: u64,
    ) -> bool {
        updates[start..]
            .windows(2)
            .map(|pair| pair[1].as_u64() - pair[0].as_u64())
            .any(|gap| gap < BREAK_NANOS && gap > (entries + 1) * step)
    }

    /// Feeds `full` every quote and `late` those from `start`, and asserts each read of `late` once
    /// warm is `full`'s bit for bit. Returns the reads compared.
    fn compare_late_quotes(quotes: &[(UnixNanos, f64)], start: usize, entries: u64) -> usize {
        let (mut full, mut late) = (on_quotes(entries), on_quotes(entries));
        let mut compared = 0;

        for (i, &(ts, mid)) in quotes.iter().enumerate() {
            full.handle_quote(&quote(ts, mid)).unwrap();
            if i >= start {
                late.handle_quote(&quote(ts, mid)).unwrap();
            }
            let read = later(ts, 7 * SECOND);
            let late = late.value(read);
            if late != Err(NoVol::Cold) {
                assert_eq!(bits(full.value(read)), bits(late), "at {i}");
                compared += 1;
            }
        }
        compared
    }

    #[rstest]
    #[case::of_seed_1(1, 37)]
    #[case::of_seed_2(2, 400)]
    #[case::of_seed_3(3, 1_111)]
    fn a_late_started_estimator_reads_a_full_run_bit_for_bit_once_its_window_is_full(
        #[case] seed: u64,
        #[case] start: usize,
    ) {
        let quotes = walk(seed, 3_000);
        let times: Vec<_> = quotes.iter().map(|&(ts, _)| ts).collect();
        // The late window fills and is overwritten several times over
        assert!(open_steps(&times, start, 20 * SECOND) > 5 * 180);

        let compared = compare_late_quotes(&quotes, start, 180);

        assert!(compared > 1_000, "seed {seed}: {compared} reads compared");
    }

    #[rstest]
    fn a_late_started_estimator_reads_a_full_run_bit_for_bit_across_a_quiet_stretch_longer_than_its_window()
     {
        // A window of 30 steps, 10 min, under the quiet stretches of the walk
        let (quotes, start) = (walk(4, 3_000), 500);
        let times: Vec<_> = quotes.iter().map(|&(ts, _)| ts).collect();
        assert!(has_quiet_stretch_over(&times, start, 20 * SECOND, 30));
        assert!(open_steps(&times, start, 20 * SECOND) > 5 * 30);

        let compared = compare_late_quotes(&quotes, start, 30);

        assert!(compared > 1_000, "{compared} reads compared");
    }

    #[rstest]
    #[case::of_a_window_under_the_quiet_stretches(30)]
    #[case::of_a_window_over_them(180)]
    fn a_read_before_a_step_is_committed_reads_as_one_after_it_bit_for_bit(#[case] entries: u64) {
        let mut estimator = on_quotes(entries);
        let mut compared = 0;

        for (ts, mid) in walk(5, 3_000) {
            // The step of the latest tick closed by then, unless `ts` is in it, and that of `ts`
            // not yet
            let read = UnixNanos::from(ts.as_u64() - 1);
            let before = estimator.value(read);
            estimator.handle_quote(&quote(ts, mid)).unwrap();
            if before != Err(NoVol::Cold) {
                assert_eq!(bits(before), bits(estimator.value(read)), "at {ts}");
                compared += 1;
            }
        }
        assert!(compared > 1_000, "{compared} reads compared");
    }

    /// A seeded series of one-minute bars, with gaps of up to 200 minutes.
    fn bar_walk(seed: u64, count: usize) -> Vec<Bar> {
        let mut rng = fastrand::Rng::with_seed(seed);
        let mut minute = 1_000_000;
        (0..count)
            .map(|_| {
                minute += if rng.u8(0..20) == 0 {
                    rng.u64(2..200)
                } else {
                    1
                };
                let low = 100.0 + f64::from(rng.u8(0..50));
                bar(at(60 * minute), low + f64::from(rng.u8(0..5)) / 4.0, low)
            })
            .collect()
    }

    /// Feeds `full` a seeded series of one-minute bars, with gaps of up to 200 minutes, and `late`
    /// those from `start`, and asserts each read of `late` once warm is `full`'s bit for bit and the
    /// late window overwritten several times over. Returns the bars' times.
    fn compare_late_bars(start: usize, entries: i64) -> Vec<UnixNanos> {
        let (mut full, mut late) = (on_bars(entries), on_bars(entries));
        let mut times = Vec::new();
        let mut compared = 0;

        for (i, bar) in bar_walk(7, 2_000).into_iter().enumerate() {
            times.push(bar.ts_event);
            full.handle_bar(&bar);
            if i >= start {
                late.handle_bar(&bar);
            }
            let late = late.value(bar.ts_event);
            if late != Err(NoVol::Cold) {
                assert_eq!(bits(full.value(bar.ts_event)), bits(late), "at {i}");
                compared += 1;
            }
        }
        assert!(open_steps(&times, start, 60 * SECOND) > 5 * entries.unsigned_abs());
        assert!(compared > 1_000, "{compared} reads compared");
        times
    }

    #[rstest]
    fn a_late_started_bar_estimator_reads_a_full_run_bit_for_bit_once_its_window_is_full() {
        compare_late_bars(333, 30);
    }

    #[rstest]
    fn a_late_started_bar_estimator_reads_a_full_run_bit_for_bit_across_missing_bars_longer_than_its_window()
     {
        // A window of 10 bars, under the gaps of up to 29 missing bars that push zeros
        let times = compare_late_bars(333, 10);

        assert!(has_quiet_stretch_over(&times, 333, 60 * SECOND, 10));
    }

    /// The read time between tick `i`, stamped `latest`, and the next, stamped `next`.
    #[derive(Debug, Clone, Copy)]
    enum Between {
        AtTheLatest,
        Midway,
    }

    impl Between {
        fn of(self, latest: UnixNanos, next: UnixNanos) -> UnixNanos {
            match self {
                Self::AtTheLatest => latest,
                Self::Midway => UnixNanos::from(latest.as_u64().midpoint(next.as_u64())),
            }
        }
    }

    #[rstest]
    #[case::at_the_latest_tick(Between::AtTheLatest)]
    #[case::midway_to_the_next(Between::Midway)]
    fn a_read_after_a_later_stamped_tick_is_delivered_reads_as_one_before_it_bit_for_bit(
        #[case] between: Between,
    ) {
        let quotes = walk(6, 3_000);
        let mut estimator = on_quotes(30);
        estimator
            .handle_quote(&quote(quotes[0].0, quotes[0].1))
            .unwrap();
        let mut compared = 0;

        for pair in quotes.windows(2) {
            let (latest, (next, mid)) = (pair[0].0, pair[1]);
            let read = between.of(latest, next);
            let before = estimator.value(read);
            estimator.handle_quote(&quote(next, mid)).unwrap();
            assert_eq!(bits(before), bits(estimator.value(read)), "at {next}");
            compared += usize::from(before != Err(NoVol::Cold));
        }
        assert!(compared > 1_000, "{compared} reads compared");
    }

    #[rstest]
    fn a_read_after_a_later_stamped_bar_is_delivered_reads_as_one_before_it_bit_for_bit() {
        let bars = bar_walk(8, 2_000);
        let mut estimator = on_bars(30);
        estimator.handle_bar(&bars[0]);
        let mut compared = 0;

        for pair in bars.windows(2) {
            let read = pair[0].ts_event;
            let before = estimator.value(read);
            estimator.handle_bar(&pair[1]);
            assert_eq!(bits(before), bits(estimator.value(read)), "at {read}");
            compared += usize::from(before != Err(NoVol::Cold));
        }
        assert!(compared > 1_000, "{compared} reads compared");
    }

    #[rstest]
    fn a_reset_estimator_reads_as_a_new_one() {
        let mids = [(at(20), 100.0), (at(40), 110.0), (at(60), 99.0)];
        let mut estimator = fed_quotes(
            2,
            &[(at(1_000), 50.0), (at(1_020), 80.0), (at(1_040), 60.0)],
        );
        estimator.reset();
        assert!(!estimator.has_inputs());
        for &(ts, mid) in &mids {
            estimator.handle_quote(&quote(ts, mid)).unwrap();
        }

        assert_eq!(estimator.value(at(60)), fed_quotes(2, &mids).value(at(60)));
    }

    #[rstest]
    fn the_forward_estimator_sums_its_steps_returns_from_the_close_at_the_decision() {
        let decision = at(1_000);
        let mut forward = fed_quotes(1, &[(at(990), 100.0)])
            .forward(decision)
            .unwrap();
        for (ts, mid) in [
            // At the decision, before the horizon
            (decision, 500.0),
            // Step 1, (0, 20 s], closed at its end by 99
            (later(decision, 5 * SECOND), 110.0),
            (later(decision, 20 * SECOND), 99.0),
            // Step 2 quiet, step 3 closes at 108.9
            (later(decision, 55 * SECOND), 108.9),
            // A late tick and one past the horizon
            (later(decision, 50 * SECOND), 10.0),
            (later(decision, 61 * SECOND), 500.0),
        ] {
            forward.handle_quote(&quote(ts, mid)).unwrap();
        }

        let expected = (0.99f64.ln().powi(2) + 1.1f64.ln().powi(2)).sqrt();
        near(forward.value().as_f64(), expected);
    }

    #[rstest]
    fn a_forward_horizon_with_no_tick_has_no_volatility() {
        let estimator = fed_quotes(1, &[(at(990), 100.0)]);

        assert_eq!(estimator.forward(at(1_000)).unwrap().value().as_f64(), 0.0);
    }

    #[rstest]
    fn a_forward_estimator_on_trades_reads_their_price() {
        let mut estimator = TrailingVol::ticks(
            TickSource::Trades,
            LIMIT,
            SUB_INTERVALS,
            SignedDuration::from_secs(20),
        )
        .unwrap();
        estimator.handle_trade(&trade(at(990), 100.0));
        let mut forward = estimator.forward(at(1_000)).unwrap();
        forward.handle_trade(&trade(at(1_010), 110.0));
        forward.handle_quote(&quote(at(1_030), 500.0)).unwrap();

        near(forward.value().as_f64(), 1.1f64.ln());
    }

    #[rstest]
    fn no_forward_estimator_opens_on_ticks_before_a_tick_is_read() {
        assert!(on_quotes(1).forward(at(1_000)).is_none());
    }

    #[rstest]
    fn the_forward_estimator_on_bars_sums_the_parkinson_variances_of_its_horizon() {
        let decision = at(6_000);
        let mut forward = on_bars(5).forward(decision).unwrap();
        for (ts, high, low) in [
            (decision, 200.0, 100.0),
            (later(decision, 60 * SECOND), 102.0, 100.0),
            (later(decision, 120 * SECOND), 101.0, 99.0),
            (later(decision, 300 * SECOND), 105.0, 100.0),
            (later(decision, 360 * SECOND), 200.0, 100.0),
        ] {
            forward.handle_bar(&bar(ts, high, low));
        }

        let expected = ((102f64 / 100.0).ln().powi(2)
            + (101f64 / 99.0).ln().powi(2)
            + (105f64 / 100.0).ln().powi(2))
            / (4.0 * LN_2);
        near(forward.value().as_f64(), expected.sqrt());
    }
}
