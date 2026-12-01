//! The out-of-fold calibration end to end: a strategy trained by `Training::train_at` on each day
//! of a span and judged out of sample by `WalkForward` on synthetic rows of a known edge.
//!
//! A decision every 15 minutes reads one feature, `x`, drawn standard normal. Its trade moves by
//! `m = ic x + sqrt(1 - ic^2) e + drift`, in R: the long realizes `m - 0.05` and the short
//! `-m - 0.05`, the 0.05 its cost, so the feature's correlation with each side's R is `ic`. The
//! noise `e` is standard normal, over a span of one decision or, overlapping, of the sum of the
//! steps of the decisions it spans, as Brownian increments over shared time are. The drift moves
//! every row of the windows before the scored span by `before` and those of the span by `after`.
//!
//! The learner is LightGBM at its defaults (`min_data_in_leaf = 20`), with
//! `min_sum_hessian_in_leaf` scaled by `1 / spans` (200.0 for disjoint spans, 20.0 for 10-span
//! overlapping ones: a 20-day window of 10-span trades holds ~153 fold horizons, so
//! `min_sum_hessian_in_leaf = 20.0` sizes leaves to ~13% of fold horizons), trained daily on a
//! window of 20 days, 1920 rows, each side trading from 0.05R. Each scenario scores 20 days, 1920
//! rows, on each of four seeds, and pools them. The oracle trades the side whose `ic x - 0.05`
//! clears 0.05R, the ranking's whole worth, which no drift moves. A pick's bias is its realized R
//! less its expected R.
//!
//! The scenarios take about 40 s, so a plain `cargo test` and CI skip them: run them with
//! `cargo test calibrated -- --ignored` when the calibration or the train changes.

use std::rc::Rc;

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
        config::{Label, LevelConfig, Levels, Margin, Margins, ModelConfig, NetR},
        dataset::DatasetVenue,
        decide::{DecisionRule, FeatureRow},
        features::{FeatureSet, testing::last_mid},
        learner::{LearnerConfig, LightGbmConfig},
        targets::{Exit, Outcome, Outcomes, PerSide, Target, TargetConfig, TargetRow},
        train::Training,
    },
    strategy::{requirements::DataRequirements, risk::R},
};

const GOLD: &str = "XAUUSD.ICMARKETS";
const STRATEGY: &str = "CALIBRATED-001";

/// Each side's cost and margin, in R.
const COST: f64 = 0.05;
const MARGIN: f64 = 0.05;

const WINDOW_DAYS: i64 = 20;
const SCORED_DAYS: i64 = 20;
const DECISIONS_A_DAY: i64 = 96;

/// The seeds each scenario is drawn on.
const SEEDS: [u64; 4] = [1, 2, 3, 108];

/// A synthetic stream of rows.
#[derive(Debug, Clone, Copy)]
struct Stream {
    ic: f64,
    /// The drift before the scored span, and over it.
    drift: (f64, f64),
    /// The decisions each trade spans, one for trades that share no time.
    spans: i64,
    seed: u64,
}

/// What a scenario's picks did over the scored span: sums of R over the picks and the oracle's.
#[derive(Debug, Clone, Copy, Default)]
struct Figures {
    rows: usize,
    picks: usize,
    realized: f64,
    expected: f64,
    oracle: f64,
}

impl Figures {
    fn plus(self, other: Self) -> Self {
        Self {
            rows: self.rows + other.rows,
            picks: self.picks + other.picks,
            realized: self.realized + other.realized,
            expected: self.expected + other.expected,
            oracle: self.oracle + other.oracle,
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
    let learner = LearnerConfig::LightGbm(
        LightGbmConfig::builder()
            .min_sum_hessian_in_leaf(min_sum_hessian_in_leaf)
            .build(),
    );
    ModelConfig::builder()
        .decision(DecisionRule::Every(quarter()))
        .target(
            TargetConfig::builder()
                .instrument_id(InstrumentId::from(GOLD))
                .risk("0.5%".parse().unwrap())
                .spec(
                    Target::builder()
                        .limit(quarter() * i32::try_from(stream.spans).unwrap())
                        .atr(crate::model::targets::DEFAULT_ATR)
                        .build(),
                )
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
                        long: Some(R::new(MARGIN)),
                        short: Some(R::new(MARGIN)),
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

/// The stream's rows, each with its feature `x`.
fn rows(stream: Stream) -> Vec<(f64, TargetRow)> {
    let mut rng = fastrand::Rng::with_seed(stream.seed);
    let count = DECISIONS_A_DAY * (WINDOW_DAYS + SCORED_DAYS + 2);
    let steps: Vec<f64> = (0..count + stream.spans)
        .map(|_| normal(&mut rng))
        .collect();
    #[allow(clippy::cast_precision_loss, reason = "a few decisions")]
    let spread = (stream.spans as f64).sqrt();
    let scored = UnixNanos::from(scored().0);
    let usd = Currency::USD();
    let outcome = |r: f64| Outcome {
        pnl: Money::new(r * 100.0, usd),
        commission: Money::new(0.0, usd),
        exit: Exit::Time,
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
            let row = TargetRow {
                decision: FeatureRow {
                    strategy_id: StrategyId::from(STRATEGY),
                    features: vec![x],
                    ts_event: ns,
                    ts_init: ns,
                },
                payoff: PerSide {
                    long: vec![0.0, COST],
                    short: vec![0.0, COST],
                },
                outcomes: Outcomes {
                    long: outcome(m - COST),
                    short: outcome(-m - COST),
                },
                settled_at: UnixNanos::from(at + quarter() * i32::try_from(stream.spans).unwrap()),
            };
            (x, row)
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
    train(&blueprint.training(&catalog, &models).unwrap(), (from, to));
    let walk = blueprint.walk_forward(&catalog, &models).unwrap();
    judge(&walk, stream, &rows, (from, to))
}

fn train(training: &Training, (from, to): (Timestamp, Timestamp)) {
    for at in training.retrain_times(from, to).unwrap() {
        let trained = training.train_at(at, |_, _| anyhow::bail!("the dataset holds every day"));
        assert!(trained.succeeded(), "{at}: {trained:?}");
    }
}

fn judge(
    walk: &WalkForward,
    stream: Stream,
    rows: &[(f64, TargetRow)],
    (from, to): (Timestamp, Timestamp),
) -> Figures {
    let mut scored = walk.dataset.read(from, to).unwrap();
    scored.retain(|row| row.ts_event < UnixNanos::from(to));
    let judged = walk.judged(&scored).unwrap();
    let picks: Vec<(f64, f64)> = [judged.long.unwrap(), judged.short.unwrap()]
        .into_iter()
        .flatten()
        .filter(|judged| judged.taken)
        .map(|judged| (judged.example.realized(), judged.expected))
        .collect();
    let oracle: f64 = rows
        .iter()
        .filter(|(_, row)| {
            let ns = row.decision.ts_event;
            UnixNanos::from(from) <= ns && ns < UnixNanos::from(to)
        })
        .filter_map(|&(x, ref row)| {
            let ranked = stream.ic * x;
            let r = |outcome: &Outcome| outcome.pnl.as_f64() / outcome.unit.as_f64();
            if ranked - COST >= MARGIN {
                Some(r(&row.outcomes.long))
            } else if -ranked - COST >= MARGIN {
                Some(r(&row.outcomes.short))
            } else {
                None
            }
        })
        .sum();
    Figures {
        rows: scored.len(),
        picks: picks.len(),
        realized: picks.iter().map(|pick| pick.0).sum(),
        expected: picks.iter().map(|pick| pick.1).sum(),
        oracle,
    }
}

const fn stream(ic: f64, drift: (f64, f64), spans: i64) -> Stream {
    Stream {
        ic,
        drift,
        spans,
        seed: 0,
    }
}

/// The figures of `stream` on each of `SEEDS`, pooled, printed as `--nocapture` shows them.
fn pooled(stream: Stream) -> Figures {
    let pooled = SEEDS
        .into_iter()
        .map(|seed| figures(Stream { seed, ..stream }))
        .fold(Figures::default(), Figures::plus);
    println!(
        "{stream:?}: {pooled:?}, realized {:.4}R a pick, bias {:.4}R, captured {:.3}",
        pooled.realized_r(),
        pooled.bias(),
        pooled.captured()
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
#[ignore = "trains about 9,600 LightGBM models; run with `cargo test calibrated -- --ignored`"]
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
#[ignore = "trains about 9,600 LightGBM models; run with `cargo test calibrated -- --ignored`"]
fn on_a_known_edge_the_picks_earn_what_they_expect(#[case] stream: Stream) {
    let figures = pooled(stream);

    assert!(figures.picks > 0, "{figures:?}");
    assert!(figures.realized > 0.0, "{figures:?}");
    assert!(figures.captured() > 0.3, "{figures:?}");
    assert!(figures.bias().abs() < 0.1, "{figures:?}");
}
