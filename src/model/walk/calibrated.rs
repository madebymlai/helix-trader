//! The out-of-fold calibration end to end: a strategy trading both sides, trained by
//! `Training::train_at` on each day of a span and judged out of sample by `WalkForward` on
//! synthetic rows of a known edge.
//!
//! A decision every 15 minutes reads one feature, `x`, drawn standard normal, and opens one of
//! three kinds of target (`Trades`):
//! - Time-only at one cost. Its trade moves by `m = ic x + sqrt(1 - ic^2) e + drift`, in R: the
//!   long realizes `m - 0.05` and the short `-m - 0.05`, the 0.05 its commission, so the feature's
//!   correlation with each side's R is `ic`. The noise `e` is standard normal, over a span of one
//!   decision or, overlapping, of the sum of the steps of the decisions it spans, as Brownian
//!   increments over shared time are. The drift moves every row of the windows before the scored
//!   span by `before` and those of the span by `after`.
//! - Time-only at a cost of its own: as above, with no drift, at a round trip's spread drawn
//!   uniform in `[0, 0.25]` R and a commission in `[0.02, 0.05]` R at each decision, so that the
//!   cost of each side spans 0.02R to 0.30R.
//! - A bracket of a take profit of 1R or 2R and a stop of 1R, at a spread of 0R to 0.25R in steps
//!   of 0.025R and a commission as above, drawn at each decision. The mid walks steps of 0.025R,
//!   up with probability `(1 + theta) / 2`, `theta = ic x / (40 sqrt(1 - ic^2))`, so the feature's
//!   correlation with the mid's move over 1,600 steps, a standard deviation of 1R, is `ic`. The
//!   long buys at the ask, half the spread above the mid, and its exits trigger on the bid; the
//!   short sells at the bid, and its exits trigger on the ask. Each fills at its exit's price, so
//!   a side realizes its take profit or loses 1R, less the commission. The walk runs until each
//!   side has reached an exit, as under a limit no trade reaches. On no edge the mid has no drift,
//!   so each side's expected R is its spread and commission lost (optional stopping): neither side
//!   nor both together pays.
//!
//! A row's payoff features are its target's, the same for both sides: the take profit and the
//! stop of a bracket, then the spread and the commission. Each side's expected R given the
//! decision is known: `ic x` or `-ic x` less the cost for a time-only target, the drift left out
//! as no ranking can foresee it, and for a bracket the walk's expected mid at its first exit
//! (gambler's ruin) less the spread and the commission. The true level, the mean of the sides'
//! expected R, is minus the cost, and also varies with `|x|` on a bracket with an edge.
//!
//! The learner is LightGBM at its defaults (`min_data_in_leaf = 20`), with
//! `min_sum_hessian_in_leaf` scaled by `1 / spans` (200.0 for disjoint spans, 20.0 for 10-span
//! overlapping ones: a 20-day window of 10-span trades holds ~153 fold horizons, so
//! `min_sum_hessian_in_leaf = 20.0` sizes leaves to ~13% of fold horizons), trained daily on a
//! window of 20 days, 1920 rows, each side trading from 0.05R. A regularized learner
//! (`Learner::Regularized`) boosts fewer rounds at a lower learning rate instead, so its
//! predictions sit well under the R they rank. On an edge, at 30 rounds and a learning rate of
//! 0.01, its trees take up about a quarter of what they foresee, and the side call's slope comes
//! out far steeper than one. On no edge, at a learning rate of 0.001, the side call's slope, fitted
//! on noise, comes out above 1.5 on about a third of the trains. Each scenario scores 20 days, 1920
//! rows, on each of four seeds, and pools them. The oracle trades the side of the higher expected
//! R where it clears 0.05R, the ranking's whole worth, which no drift moves. A pick's bias is its
//! realized R less its expected R.
//!
//! A scenario's level error is the root mean square of its calibrated level `C'`, the mean of the
//! sides' expected R, less the true level over the rows scored. It prints that error beside its
//! figures, with the mean slopes of the level and the side call of its trains
//! (`calibration::Ksplit`).
//!
//! The scenarios take about 2 minutes, so a plain `cargo test` and CI skip them: run them with
//! `cargo test calibrated -- --ignored` when the calibration or the train changes.

use std::{collections::BTreeMap, rc::Rc};

use jiff::{SignedDuration, Timestamp};
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::NautilusDataType,
    identifiers::{InstrumentId, StrategyId},
    types::{Currency, Money},
};
use rstest::rstest;
use rust_decimal::Decimal;

use super::WalkForward;
use crate::{
    backtest::Commission,
    model::{
        blueprint::ModelBlueprint,
        calibration::Ksplit,
        config::{Label, LevelConfig, Levels, Margin, Margins, ModelConfig, NetR, SideMargin},
        dataset::DatasetVenue,
        decide::{DecisionRule, FeatureRow},
        features::{FeatureSet, testing::last_mid},
        learner::{LearnerConfig, LightGbmConfig},
        store::StoredLevel,
        targets::{
            BracketSpec, Distance, Exit, Outcome, Outcomes, PerSide, Target, TargetConfig,
            TargetRow,
        },
        train::Training,
    },
    strategy::{requirements::DataRequirements, risk::R},
};

const GOLD: &str = "XAUUSD.ICMARKETS";
const STRATEGY: &str = "CALIBRATED-001";

/// Each side's cost on a time-only target at one cost, and each side's margin, in R.
const COST: f64 = 0.05;
const MARGIN: f64 = 0.05;

/// The widest spread drawn, and the range of the commissions drawn, in R.
const WIDEST_SPREAD: f64 = 0.25;
const COMMISSIONS: (f64, f64) = (0.02, 0.05);

/// The steps of a bracket's mid in an R.
const TICKS_A_R: i64 = 40;

const WINDOW_DAYS: i64 = 20;
const SCORED_DAYS: i64 = 20;
const DECISIONS_A_DAY: i64 = 96;

/// The seeds each scenario is drawn on.
const SEEDS: [u64; 4] = [1, 2, 3, 108];

/// A synthetic stream of rows.
#[derive(Debug, Clone, Copy)]
struct Stream {
    ic: f64,
    learner: Learner,
    /// The drift of a time-only target before the scored span, and over it.
    drift: (f64, f64),
    /// The decisions each trade spans, one for trades that share no time.
    spans: i64,
    trades: Trades,
    seed: u64,
}

/// The learner each model fits.
#[derive(Debug, Clone, Copy)]
enum Learner {
    /// LightGBM at its defaults.
    Default,
    /// LightGBM boosting `rounds` rounds at `learning_rate`.
    Regularized { rounds: u32, learning_rate: f64 },
}

/// The target each decision opens.
#[derive(Debug, Clone, Copy)]
enum Trades {
    /// Time-only, at `COST`.
    TimeOnly,
    /// Time-only, at a cost drawn at each decision.
    TimeOnlyAtCosts,
    /// A bracket of a take profit of `take_profit` R and a stop of 1R, at a cost drawn at each
    /// decision.
    Bracket { take_profit: i64 },
}

/// A decision's trades: each side's expected R given the decision, the payoff features and each
/// side's realized R and exit.
#[derive(Debug, Clone)]
struct Drawn {
    expected: PerSide<f64>,
    payoff: Vec<f64>,
    commission: f64,
    realized: PerSide<(f64, Exit)>,
}

/// What a scenario's picks did over the scored span: sums of R over the picks and the oracle's,
/// of the squared errors of the calibrated level, and of its trains' slopes.
#[derive(Debug, Clone, Copy, Default)]
struct Figures {
    rows: usize,
    picks: usize,
    realized: f64,
    expected: f64,
    oracle: f64,
    /// The rows decided, each with a calibrated level.
    levels: usize,
    level_error: f64,
    trains: usize,
    level_slope: f64,
    side_call_slope: f64,
}

impl Figures {
    fn plus(self, other: Self) -> Self {
        Self {
            rows: self.rows + other.rows,
            picks: self.picks + other.picks,
            realized: self.realized + other.realized,
            expected: self.expected + other.expected,
            oracle: self.oracle + other.oracle,
            levels: self.levels + other.levels,
            level_error: self.level_error + other.level_error,
            trains: self.trains + other.trains,
            level_slope: self.level_slope + other.level_slope,
            side_call_slope: self.side_call_slope + other.side_call_slope,
        }
    }

    /// The mean realized R of the picks.
    fn realized_r(self) -> f64 {
        #[allow(clippy::cast_precision_loss, reason = "a count of picks")]
        let picks = self.picks as f64;
        self.realized / picks
    }

    /// The mean of the picks' realized R less their expected R.
    fn bias(self) -> f64 {
        #[allow(clippy::cast_precision_loss, reason = "a count of picks")]
        let picks = self.picks as f64;
        (self.realized - self.expected) / picks
    }

    /// The picks' realized R over the oracle's.
    fn captured(self) -> f64 {
        self.realized / self.oracle
    }

    /// The root mean square of the calibrated level less the true level.
    fn level_rmse(self) -> f64 {
        #[allow(clippy::cast_precision_loss, reason = "a count of rows")]
        let levels = self.levels as f64;
        (self.level_error / levels).sqrt()
    }

    /// The mean slopes of the level and the side call.
    fn slopes(self) -> (f64, f64) {
        #[allow(clippy::cast_precision_loss, reason = "a count of trains")]
        let trains = self.trains as f64;
        (self.level_slope / trains, self.side_call_slope / trains)
    }
}

fn start() -> Timestamp {
    "2026-01-01T00:00:00Z".parse().unwrap()
}

fn quarter() -> SignedDuration {
    SignedDuration::from_mins(15)
}

fn scored() -> (Timestamp, Timestamp) {
    let from = start() + SignedDuration::from_hours(24 * (WINDOW_DAYS + 1));
    (from, from + SignedDuration::from_hours(24 * SCORED_DAYS))
}

fn config(stream: Stream) -> ModelConfig {
    // A 20-day window of 10-span trades holds ~153 fold horizons, so min_sum_hessian_in_leaf =
    // 20.0 (200.0 / 10) sizes leaves to ~13% of fold horizons, matching 200.0 on disjoint spans.
    #[allow(clippy::cast_precision_loss, reason = "a few decisions")]
    let min_sum_hessian_in_leaf = 200.0 / stream.spans as f64;
    let learner = LearnerConfig::LightGbm(match stream.learner {
        Learner::Default => LightGbmConfig::builder()
            .min_sum_hessian_in_leaf(min_sum_hessian_in_leaf)
            .build(),
        Learner::Regularized {
            rounds,
            learning_rate,
        } => LightGbmConfig::builder()
            .min_sum_hessian_in_leaf(min_sum_hessian_in_leaf)
            .num_iterations(rounds)
            .learning_rate(learning_rate)
            .build(),
    });
    let limit = quarter() * i32::try_from(stream.spans).unwrap();
    let spec = match stream.trades {
        Trades::TimeOnly | Trades::TimeOnlyAtCosts => Target::builder()
            .limit(limit)
            .atr(crate::model::targets::DEFAULT_ATR)
            .build(),
        Trades::Bracket { take_profit } => Target::builder()
            .bracket(BracketSpec {
                take_profit: Distance::Atr(Decimal::from(take_profit)),
                stop: Distance::Atr(Decimal::ONE),
                atr: None,
            })
            .limit(limit)
            .build(),
    };
    ModelConfig::builder()
        .decision(DecisionRule::Every(quarter()))
        .target(
            TargetConfig::builder()
                .instrument_id(InstrumentId::from(GOLD))
                .risk("0.5%".parse().unwrap())
                .spec(spec)
                .build(),
        )
        .retrain(SignedDuration::from_hours(24))
        .dataset(DatasetVenue {
            commission: Commission::Rate(Decimal::ZERO),
            balance: Money::from("10000000 USD"),
            latency: None,
        })
        .levels(Levels {
            primary: LevelConfig::builder()
                .label(Label::NetR(NetR {
                    margin: Margin::PerSide(Margins {
                        long: Some(SideMargin::AtLeast(R::new(MARGIN))),
                        short: Some(SideMargin::AtLeast(R::new(MARGIN))),
                    }),
                }))
                .window(SignedDuration::from_hours(24 * WINDOW_DAYS))
                .min_horizons(100)
                .learner(learner)
                .build(),
            meta: None,
        })
        .build()
}

fn blueprint(stream: Stream) -> ModelBlueprint {
    let features: Rc<FeatureSet> = last_mid(InstrumentId::from(GOLD)).build().unwrap();
    let requirements = DataRequirements {
        bar_types: vec![],
        ticks: vec![crate::strategy::requirements::TickSeries {
            data: NautilusDataType::QuoteTick,
            instrument_id: InstrumentId::from(GOLD),
        }],
        custom: vec![],
        options: vec![],
        warmup: SignedDuration::ZERO,
    };
    ModelBlueprint::new(
        StrategyId::from(STRATEGY),
        features,
        config(stream),
        requirements,
    )
    .unwrap()
}

fn normal(rng: &mut fastrand::Rng) -> f64 {
    let (u, v) = (1.0 - rng.f64(), rng.f64());
    (-2.0 * u.ln()).sqrt() * (std::f64::consts::TAU * v).cos()
}

/// The commission of a decision at a cost of its own.
fn commission(rng: &mut fastrand::Rng) -> f64 {
    (COMMISSIONS.1 - COMMISSIONS.0).mul_add(rng.f64(), COMMISSIONS.0)
}

/// A time-only target's trades, at the move `m` of which the ranking foresees `ranked`.
fn time_only(ranked: f64, m: f64, spread: f64, commission: f64) -> Drawn {
    let cost = spread + commission;
    Drawn {
        expected: PerSide {
            long: ranked - cost,
            short: -ranked - cost,
        },
        payoff: vec![spread, commission],
        commission,
        realized: PerSide {
            long: (m - cost, Exit::Time),
            short: (-m - cost, Exit::Time),
        },
    }
}

/// A bracket's trades of a take profit of `take_profit` R on a walk whose drift has the feature
/// `x` correlate with its move by `ic`.
fn bracket(rng: &mut fastrand::Rng, ic: f64, x: f64, take_profit: i64) -> Drawn {
    let spread = rng.i64(0..=10);
    let commission = commission(rng);
    #[allow(clippy::cast_precision_loss, reason = "a few ticks")]
    let (r, spread_r) = (TICKS_A_R as f64, spread as f64 / TICKS_A_R as f64);
    let up = f64::midpoint(1.0, ic * x / ((1.0 - ic.powi(2)).sqrt() * r));
    // Each side's exits on the mid, the lower then the upper, in ticks from its value at the
    // decision: the long buys half the spread above it and sells half below.
    let long = (spread - TICKS_A_R, spread + take_profit * TICKS_A_R);
    let short = (-spread - take_profit * TICKS_A_R, TICKS_A_R - spread);
    let (mut mid, mut long_upper, mut short_upper) = (0, None, None);
    while long_upper.is_none() || short_upper.is_none() {
        mid += if rng.f64() < up { 1 } else { -1 };
        long_upper = long_upper.or_else(|| reached(mid, long));
        short_upper = short_upper.or_else(|| reached(mid, short));
    }
    #[allow(clippy::cast_precision_loss, reason = "a few R")]
    let won = take_profit as f64 - commission;
    let lost = -1.0 - commission;
    let exit = |profit: bool| {
        if profit {
            (won, Exit::TakeProfit)
        } else {
            (lost, Exit::Stop)
        }
    };
    #[allow(clippy::cast_precision_loss, reason = "a few R")]
    let payoff = vec![take_profit as f64, 1.0, spread_r, commission];
    Drawn {
        expected: PerSide {
            long: expected_mid(up, long) / r - spread_r - commission,
            short: -expected_mid(up, short) / r - spread_r - commission,
        },
        payoff,
        commission,
        realized: PerSide {
            long: exit(long_upper.unwrap()),
            short: exit(!short_upper.unwrap()),
        },
    }
}

/// Whether `mid` is at the upper of `exits`, or at the lower, or at neither.
fn reached(mid: i64, (lower, upper): (i64, i64)) -> Option<bool> {
    (mid == lower || mid == upper).then_some(mid == upper)
}

/// The expected mid, in ticks, at the first of `exits` that a walk from nought stepping up with
/// probability `up` reaches: the gambler's ruin's chance of the upper, `(1 - q^a) / (1 - q^(a+b))`
/// for `q = (1 - up) / up`, the lower `a` ticks below and the upper `b` above.
fn expected_mid(up: f64, (lower, upper): (i64, i64)) -> f64 {
    #[allow(clippy::cast_precision_loss, reason = "a few ticks")]
    let (below, above) = (-lower as f64, upper as f64);
    let ratio = (1.0 - up) / up;
    let upper_first = if (up - 0.5).abs() < f64::EPSILON {
        below / (below + above)
    } else {
        let (below_steps, steps) = (
            i32::try_from(-lower).unwrap(),
            i32::try_from(upper - lower).unwrap(),
        );
        (1.0 - ratio.powi(below_steps)) / (1.0 - ratio.powi(steps))
    };
    above.mul_add(upper_first, -below * (1.0 - upper_first))
}

/// The stream's rows, each with each side's expected R given its decision.
fn rows(stream: Stream) -> Vec<(PerSide<f64>, TargetRow)> {
    let mut rng = fastrand::Rng::with_seed(stream.seed);
    let count = DECISIONS_A_DAY * (WINDOW_DAYS + SCORED_DAYS + 2);
    let steps: Vec<f64> = (0..count + stream.spans)
        .map(|_| normal(&mut rng))
        .collect();
    #[allow(clippy::cast_precision_loss, reason = "a few decisions")]
    let spread = (stream.spans as f64).sqrt();
    let scored = UnixNanos::from(scored().0);
    let usd = Currency::USD();
    let outcome = |(r, exit): (f64, Exit), commission: f64| Outcome {
        pnl: Money::new(r * 100.0, usd),
        commission: Money::new(commission * 100.0, usd),
        exit,
        unit: Money::new(100.0, usd),
    };
    (0..count)
        .map(|i| {
            let x = normal(&mut rng);
            let at = start() + quarter() * i32::try_from(i).unwrap();
            let ns = UnixNanos::from(at);
            let i = usize::try_from(i).unwrap();
            let spans = usize::try_from(stream.spans).unwrap();
            let noise = steps[i..i + spans].iter().sum::<f64>() / spread;
            let drift = if ns < scored {
                stream.drift.0
            } else {
                stream.drift.1
            };
            let m = stream
                .ic
                .mul_add(x, (1.0 - stream.ic.powi(2)).sqrt() * noise)
                + drift;
            let drawn = match stream.trades {
                Trades::TimeOnly => time_only(stream.ic * x, m, 0.0, COST),
                Trades::TimeOnlyAtCosts => {
                    let spread = WIDEST_SPREAD * rng.f64();
                    time_only(stream.ic * x, m, spread, commission(&mut rng))
                }
                Trades::Bracket { take_profit } => bracket(&mut rng, stream.ic, x, take_profit),
            };
            let row = TargetRow {
                decision: FeatureRow {
                    strategy_id: StrategyId::from(STRATEGY),
                    features: vec![x],
                    ts_event: ns,
                    ts_init: ns,
                },
                payoff: PerSide {
                    long: drawn.payoff.clone(),
                    short: drawn.payoff,
                },
                outcomes: Outcomes {
                    long: outcome(drawn.realized.long, drawn.commission),
                    short: outcome(drawn.realized.short, drawn.commission),
                },
                settled_at: UnixNanos::from(at + quarter() * i32::try_from(stream.spans).unwrap()),
            };
            (drawn.expected, row)
        })
        .collect()
}

/// Trains the stream's strategy on each day of the scored span and returns its picks' figures
/// there.
fn figures(stream: Stream) -> Figures {
    let dir = tempfile::tempdir().unwrap();
    let (catalog, models) = (dir.path().join("catalog"), dir.path().join("models"));
    std::fs::create_dir_all(&catalog).unwrap();
    let rows = rows(stream);
    let target_rows: Vec<TargetRow> = rows.iter().map(|(_, row)| row.clone()).collect();
    let blueprint = blueprint(stream);
    let end = start() + SignedDuration::from_hours(24 * (WINDOW_DAYS + SCORED_DAYS + 2));
    blueprint
        .dataset(&catalog)
        .unwrap()
        .write(&target_rows, start(), end)
        .unwrap();
    let (from, to) = scored();
    let calibrations = train(
        &blueprint.training(&catalog, &models).unwrap(),
        &blueprint,
        &models,
        (from, to),
    );
    let walk = blueprint.walk_forward(&catalog, &models).unwrap();
    Figures {
        trains: calibrations.len(),
        level_slope: calibrations.iter().map(|ksplit| ksplit.level.beta).sum(),
        side_call_slope: calibrations
            .iter()
            .map(|ksplit| ksplit.side_call.beta)
            .sum(),
        ..judge(&walk, &rows, (from, to))
    }
}

/// Trains at each retrain time of the span and returns the calibration each train published.
fn train(
    training: &Training,
    blueprint: &ModelBlueprint,
    models: &std::path::Path,
    (from, to): (Timestamp, Timestamp),
) -> Vec<Ksplit> {
    let store = blueprint.model_store(models).unwrap();
    training
        .retrain_times(from, to)
        .unwrap()
        .into_iter()
        .map(|at| {
            let trained =
                training.train_at(at, |_, _| anyhow::bail!("the dataset holds every day"));
            assert!(trained.succeeded(), "{at}: {trained:?}");
            let StoredLevel::Orthogonal { calibration, .. } =
                store.read(at).unwrap().levels.primary
            else {
                panic!("{at}: a primary trading both sides holds an orthogonal pair");
            };
            calibration
        })
        .collect()
}

fn judge(
    walk: &WalkForward,
    rows: &[(PerSide<f64>, TargetRow)],
    (from, to): (Timestamp, Timestamp),
) -> Figures {
    let mut scored = walk.dataset.read(from, to).unwrap();
    scored.retain(|row| row.ts_event < UnixNanos::from(to));
    let judged = walk.judged(&scored).unwrap();
    let (long, short) = (judged.long.unwrap(), judged.short.unwrap());
    let in_span: BTreeMap<UnixNanos, (PerSide<f64>, &TargetRow)> = rows
        .iter()
        .filter(|(_, row)| {
            let ns = row.decision.ts_event;
            UnixNanos::from(from) <= ns && ns < UnixNanos::from(to)
        })
        .map(|(expected, row)| (row.decision.ts_event, (*expected, row)))
        .collect();
    let level_errors: Vec<f64> = long
        .iter()
        .zip(&short)
        .map(|(long, short)| {
            assert_eq!(long.ts_event, short.ts_event);
            let (truth, _) = in_span[&long.ts_event];
            f64::midpoint(long.expected, short.expected) - f64::midpoint(truth.long, truth.short)
        })
        .collect();
    let picks: Vec<(f64, f64)> = [long, short]
        .into_iter()
        .flatten()
        .filter(|judged| judged.taken)
        .map(|judged| (judged.trade.realized(), judged.expected))
        .collect();
    let r = |outcome: &Outcome| outcome.pnl.as_f64() / outcome.unit.as_f64();
    let oracle: f64 = in_span
        .values()
        .filter_map(|(expected, row)| {
            if expected.long >= expected.short {
                (expected.long >= MARGIN).then(|| r(&row.outcomes.long))
            } else {
                (expected.short >= MARGIN).then(|| r(&row.outcomes.short))
            }
        })
        .sum();
    Figures {
        rows: scored.len(),
        picks: picks.len(),
        realized: picks.iter().map(|pick| pick.0).sum(),
        expected: picks.iter().map(|pick| pick.1).sum(),
        oracle,
        levels: level_errors.len(),
        level_error: level_errors.iter().map(|gap| gap.powi(2)).sum(),
        ..Figures::default()
    }
}

const fn stream(ic: f64, drift: (f64, f64), spans: i64) -> Stream {
    Stream {
        ic,
        learner: Learner::Default,
        drift,
        spans,
        trades: Trades::TimeOnly,
        seed: 0,
    }
}

/// A disjoint stream of no drift of `trades`.
const fn opening(ic: f64, trades: Trades) -> Stream {
    Stream {
        ic,
        learner: Learner::Default,
        drift: (0.0, 0.0),
        spans: 1,
        trades,
        seed: 0,
    }
}

/// `stream` fitted by LightGBM boosting `rounds` rounds at `learning_rate`.
const fn regularized(stream: Stream, rounds: u32, learning_rate: f64) -> Stream {
    Stream {
        learner: Learner::Regularized {
            rounds,
            learning_rate,
        },
        ..stream
    }
}

/// The figures of `stream` on each of `SEEDS`, pooled, printed as `--nocapture` shows them.
fn pooled(stream: Stream) -> Figures {
    let pooled = SEEDS
        .into_iter()
        .map(|seed| figures(Stream { seed, ..stream }))
        .fold(Figures::default(), Figures::plus);
    let (level_slope, side_call_slope) = pooled.slopes();
    println!(
        "{stream:?}: {pooled:?}, realized {:.4}R a pick, bias {:.4}R, captured {:.3}, level error \
         {:.4}R, level slope {level_slope:.3}, side call slope {side_call_slope:.3}",
        pooled.realized_r(),
        pooled.bias(),
        pooled.captured(),
        pooled.level_rmse(),
    );
    pooled
}

/// A pick realizes the level on average while expecting at least its margin, so no calibration
/// firing on no edge is unbiased on its picks: the calibration shrinks the side call of a ranking
/// no better than chance, and centers it on the window's drift, so it fires on hardly any row.
#[rstest]
#[case::disjoint(stream(0.0, (0.0, 0.0), 1))]
#[case::overlapping(stream(0.0, (0.0, 0.0), 10))]
#[case::trending_then_flat(stream(0.0, (0.5, 0.0), 1))]
#[case::reversing(stream(0.0, (0.5, -0.5), 1))]
#[case::trending_throughout(stream(0.0, (0.5, 0.5), 1))]
#[case::at_costs(opening(0.0, Trades::TimeOnlyAtCosts))]
#[case::symmetric_bracket(opening(0.0, Trades::Bracket { take_profit: 1 }))]
#[case::asymmetric_bracket(opening(0.0, Trades::Bracket { take_profit: 2 }))]
#[case::regularized(regularized(stream(0.0, (0.0, 0.0), 1), 30, 0.001))]
#[ignore = "trains about 19,200 LightGBM models; run with `cargo test calibrated -- --ignored`"]
fn on_no_edge_the_calibration_fires_on_hardly_any_row(#[case] stream: Stream) {
    let figures = pooled(stream);

    assert!(figures.picks * 100 <= figures.rows, "{figures:?}");
}

/// The picks capture at least 30% of the oracle's profit, and realize what they expect to within
/// 0.1R, about twice the error of the mean of a few hundred picks' R.
#[rstest]
#[case::weak(stream(0.08, (0.0, 0.0), 1))]
#[case::moderate(stream(0.14, (0.0, 0.0), 1))]
#[case::strong(stream(0.2, (0.0, 0.0), 1))]
#[case::moderate_reversing(stream(0.14, (0.5, -0.5), 1))]
#[case::moderate_overlapping(stream(0.14, (0.0, 0.0), 10))]
#[ignore = "trains about 19,200 LightGBM models; run with `cargo test calibrated -- --ignored`"]
fn on_a_known_edge_the_picks_earn_what_they_expect(#[case] stream: Stream) {
    let figures = pooled(stream);

    assert!(figures.picks > 0, "{figures:?}");
    assert!(figures.realized > 0.0, "{figures:?}");
    assert!(figures.captured() > 0.3, "{figures:?}");
    assert!(figures.bias().abs() < 0.1, "{figures:?}");
}

/// A regularized learner's predictions are a fraction of the R they foresee, so its side call's
/// mean slope is steeper than one and a half: calibrated up to that R, its picks capture at least
/// 60% of the oracle's profit, as the default learner's do, and realize what they expect to within
/// 0.1R.
#[rstest]
#[case::moderate(regularized(stream(0.14, (0.0, 0.0), 1), 30, 0.01))]
#[ignore = "trains about 19,200 LightGBM models; run with `cargo test calibrated -- --ignored`"]
fn a_regularized_learners_picks_are_calibrated_up_to_what_they_foresee(#[case] stream: Stream) {
    let figures = pooled(stream);

    assert!(figures.slopes().1 > 1.5, "{figures:?}");
    assert!(figures.captured() > 0.6, "{figures:?}");
    assert!(figures.bias().abs() < 0.1, "{figures:?}");
}

/// At a cost of its own or on a bracket, the share of the oracle's profit that the picks capture
/// swings from seed to seed, below nought on some at a cost of its own and on a 1R bracket: the
/// picks capture a part of it, and realize what they expect to within 0.1R.
#[rstest]
#[case::moderate_at_costs(opening(0.14, Trades::TimeOnlyAtCosts))]
#[case::moderate_symmetric_bracket(opening(0.14, Trades::Bracket { take_profit: 1 }))]
#[case::moderate_asymmetric_bracket(opening(0.14, Trades::Bracket { take_profit: 2 }))]
#[ignore = "trains about 19,200 LightGBM models; run with `cargo test calibrated -- --ignored`"]
fn on_a_known_edge_at_a_cost_of_its_own_the_picks_earn_what_they_expect(#[case] stream: Stream) {
    let figures = pooled(stream);

    assert!(figures.picks > 0, "{figures:?}");
    assert!(figures.captured() > 0.0, "{figures:?}");
    assert!(figures.bias().abs() < 0.1, "{figures:?}");
}

/// The level model reads the cost in the payoff features, which its label holds with none of the
/// move's noise, so the calibrated level is the true level, minus the cost, to within 0.01R, the
/// costs' standard deviation being 0.073R, whether the feature has an edge or none.
#[rstest]
#[case::no_edge(opening(0.0, Trades::TimeOnlyAtCosts))]
#[case::moderate(opening(0.14, Trades::TimeOnlyAtCosts))]
#[ignore = "trains about 19,200 LightGBM models; run with `cargo test calibrated -- --ignored`"]
fn at_a_cost_of_its_own_the_calibrated_level_is_the_cost(#[case] stream: Stream) {
    let figures = pooled(stream);

    assert!(figures.level_rmse() < 0.01, "{figures:?}");
}
