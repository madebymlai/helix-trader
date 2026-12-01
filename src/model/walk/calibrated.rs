//! The out-of-fold calibration end to end: a strategy trading both sides, trained by
//! `Training::train_at` on each day of a span and judged out of sample by `WalkForward` on
//! synthetic rows of a known edge.
//!
//! A decision every 15 minutes reads one feature, or 8, 10 or 15 (`FEATURES`), each drawn standard
//! normal, and ranks its trades by `x`, of unit variance (`Edge`): the one feature, the mean of
//! the first three over its standard deviation, or the one feature beyond 1.645 on either side,
//! its 10% of tails, and nought between. It opens one of three kinds of target (`Trades`):
//! - Time-only at one cost. Its trade moves by `m = ic x + sqrt(1 - ic^2) e + drift`, in R: the
//!   long realizes `m - 0.05` and the short `-m - 0.05`, the 0.05 its commission, so the ranking's
//!   correlation with each side's R is `ic`. The noise `e` is standard normal, or of fat tails on
//!   both sides (`Noise`): Student's t of 3 degrees of freedom over its standard deviation, or a
//!   standard normal with a jump of 8R, up or down, on 1% of the decisions. The jumps raise the
//!   noise's variance to 1.64, so under them the correlation is
//!   `ic / sqrt(ic^2 + 1.64 (1 - ic^2))`, about 0.11 at an `ic` of 0.14. It is over a span of
//!   one decision or, overlapping, the sum of the steps of the decisions it spans, as Brownian
//!   increments over shared time are. The drift moves every row of the windows before the scored
//!   span by `before` and those of the span by `after`. A tight stream costs, and trades from,
//!   0.01R rather than 0.05R.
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
//! on noise, comes out above 1.5 on about a third of the trains. A small window is 112 hours, 448
//! rows, about a meta's: its folds of about 358 rows cannot hold the default's two leaves of 200
//! horizons, so a bagged learner (`Learner::Bagged`) lowers that floor to 50 and regularizes by
//! `lambda_l2` and bags instead. A Huber learner (`Learner::Huber`) is the default under Huber's
//! loss, PerpetualBooster (`Learner::Perpetual`) is fitted at its default budget, and Ridge
//! (`Learner::Ridge`) fits fifteen features at its default penalty on squared error or Huber's
//! loss at a cost and margin of 0.03R. Each
//! scenario scores 20 days, 1920 rows, on each of four seeds, `SEEDS`, and pools them; a figure a
//! scenario's doc quotes is that pooled figure, as `--nocapture` prints it, unless it says it is
//! of 16 seeds. The bounds of the scenarios added with the bagged, Huber and PerpetualBooster
//! learners are set to hold on each of 16 seeds alone, `SEEDS` and 4 to 15, so that the four
//! pooled pass by a margin; their docs give the worst seed of those 16 where it sets a bound. The oracle trades
//! the side of the higher expected R where it clears the margin, the ranking's whole worth, which
//! no drift moves. A pick's bias is its realized R less its expected R.
//!
//! A scenario's level error is the root mean square of its calibrated level `C'`, the mean of the
//! sides' expected R, less the true level over the rows scored. It prints that error beside its
//! figures, with the mean slopes of the level and the side call of its trains
//! (`calibration::Ksplit`).
//!
//! A meta reads a feature of its own, `z`, drawn standard normal at each decision, and on one
//! scenario five more features of noise, behind a primary of the same learner that trades both
//! sides from any expected R (`SideMargin::Any`), so the meta's margin of 0.05R alone takes or
//! leaves each pick. Its window is 20 days, so its stream starts 20 days earlier, for its
//! out-of-fold pair. On a regime-conditional edge the feature `x` has its edge `ic` where `z` is
//! above nought and none elsewhere, so the meta filters the primary's picks by regime; on noise `z`
//! says nothing of the edge; on no edge neither feature does. The primary alone is the same
//! primary's picks held to 0.05R. A meta's scenario asserts its bounds on each seed apart. A train
//! whose out-of-fold pair's side call is shrunk to nought ties both sides on every decision, so its
//! meta has no row and the train fails, as it does on no edge on some days: the model set before it
//! keeps deciding.
//!
//! The scenarios take up to an hour, most of it PerpetualBooster's, so a plain `cargo test`
//! and CI skip them: run them with `cargo test calibrated -- --ignored` when the calibration, the
//! train or a learner's defaults change.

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

use super::{LevelJudged, WalkForward};
use crate::{
    backtest::Commission,
    model::{
        blueprint::ModelBlueprint,
        calibration::Ksplit,
        config::{Label, LevelConfig, Levels, Margin, Margins, ModelConfig, NetR, SideMargin},
        dataset::DatasetVenue,
        decide::{DecisionRule, FeatureRow},
        features::FeatureSet,
        learner::{
            LearnerConfig, LightGbmConfig, LightGbmObjective, PerpetualConfig, RidgeConfig,
            RidgeObjective,
        },
        store::StoredLevel,
        targets::{
            BracketSpec, Distance, Exit, Outcome, Outcomes, PerSide, Target, TargetConfig,
            TargetRow,
        },
        train::{self, Failure, Training},
    },
    strategy::{
        Declared, EmaArgs, IndicatorsConfig, Series, requirements::DataRequirements, risk::R,
    },
};

const GOLD: &str = "XAUUSD.ICMARKETS";
const STRATEGY: &str = "CALIBRATED-001";

/// Each side's cost on a time-only target at one cost, and each side's margin, in R, unless a
/// stream's `cost` is tighter.
const COST: f64 = 0.05;

/// The widest spread drawn, and the range of the commissions drawn, in R.
const WIDEST_SPREAD: f64 = 0.25;
const COMMISSIONS: (f64, f64) = (0.02, 0.05);

/// The steps of a bracket's mid in an R.
const TICKS_A_R: i64 = 40;

const WINDOW_DAYS: i64 = 20;
/// A small window, of 448 decisions, about a meta level's.
const SMALL_WINDOW_HOURS: i64 = 112;
const SCORED_DAYS: i64 = 20;
const DECISIONS_A_DAY: i64 = 96;

/// The meta's feature, read by it alone.
const REGIME: Declared<EmaArgs> = Declared::new("regime");

/// The meta's features of noise, read by it alone.
const NOISE: [Declared<EmaArgs>; 5] = [
    Declared::new("noise_1"),
    Declared::new("noise_2"),
    Declared::new("noise_3"),
    Declared::new("noise_4"),
    Declared::new("noise_5"),
];

/// The share of the oracle's profit by which a meta filtering a regime-conditional edge by regime
/// may capture less than the primary alone on a seed, a little past the most it fell short by over
/// seeds 1 to 15 and 108: 0.099 at IC 0.2, 0.013 at IC 0.28 and 0.032 among features of noise.
const SHORTFALL_WEAK: f64 = 0.12;
const SHORTFALL_MODERATE: f64 = 0.03;
const SHORTFALL_AMONG_NOISE: f64 = 0.05;

/// The seeds each scenario is drawn on.
const SEEDS: [u64; 4] = [1, 2, 3, 108];

/// The features a decision reads, of which a stream reads its `features` first.
const FEATURES: [&str; 15] = [
    "x0", "x1", "x2", "x3", "x4", "x5", "x6", "x7", "x8", "x9", "x10", "x11", "x12", "x13", "x14",
];

/// The features a linear edge is spread over, equally.
const INFORMATIVE: usize = 3;

/// The quantile of the standard normal beyond which a tail edge pays, on either side: 10% of the
/// decisions.
const TAIL: f64 = 1.645;

/// The standard deviation of `x` where `|x| > TAIL` and of nought elsewhere, for a standard normal
/// `x`: `sqrt(2 (TAIL phi(TAIL) + 1 - Phi(TAIL)))`, `phi(1.645) = 0.10314`.
const TAIL_SD: f64 = 0.662_8;

/// The chance of a jump on a decision of `Noise::Jumps`, and its size in R.
const JUMPS: (f64, f64) = (0.01, 8.0);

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
    /// The features each decision reads, the first of them ranked by the edge.
    features: usize,
    edge: Edge,
    noise: Noise,
    /// The hours of each train's window.
    window_hours: i64,
    /// Each side's cost on a time-only target at one cost, and each side's margin, in R.
    cost: f64,
    meta: Meta,
    /// The meta's features of noise beside `z`, each drawn standard normal at each decision.
    meta_noise: usize,
    seed: u64,
}

/// The meta behind the primary, and what its feature `z` says of the edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Meta {
    /// No meta: the primary trades each side from `MARGIN`.
    None,
    /// A regime-conditional edge: the feature `x` has its edge where `z` is above nought, and none
    /// elsewhere.
    RegimeConditional,
    /// `z` says nothing of the edge.
    Noise,
}

/// The learner each model fits.
#[derive(Debug, Clone, Copy)]
enum Learner {
    /// LightGBM at its defaults.
    Default,
    /// LightGBM boosting `rounds` rounds at `learning_rate`.
    Regularized { rounds: u32, learning_rate: f64 },
    /// LightGBM at its defaults under Huber's loss of `alpha`.
    Huber { alpha: f64 },
    /// LightGBM at a leaf floor of `min_sum_hessian_in_leaf`, penalized by `lambda_l2` and
    /// growing each tree on a bag of `bagging_fraction`, drawn every round.
    Bagged {
        min_sum_hessian_in_leaf: f64,
        lambda_l2: f64,
        bagging_fraction: f64,
    },
    /// PerpetualBooster at `budget`.
    Perpetual { budget: f32 },
    /// Ridge at its default penalty, on its loss.
    Ridge(RidgeObjective),
}

/// How the features rank the trades: the ranking `s`, of unit variance, that the move holds `ic`
/// of.
#[derive(Debug, Clone, Copy)]
enum Edge {
    /// The mean of the first `INFORMATIVE` features, or of every feature where fewer, scaled to
    /// unit variance.
    Linear,
    /// The first feature where it is beyond `TAIL` on either side, and nought elsewhere, over
    /// `TAIL_SD`.
    Tails,
}

/// The noise of a time-only target's move.
#[derive(Debug, Clone, Copy)]
enum Noise {
    /// Standard normal.
    Normal,
    /// Student's t of 3 degrees of freedom, over its standard deviation, `sqrt(3)`.
    StudentT3,
    /// Standard normal, and a jump of `JUMPS.1` R, up or down alike, on `JUMPS.0` of the
    /// decisions.
    Jumps,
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
    /// The trains that failed, publishing nothing.
    failed: usize,
    level_slope: f64,
    side_call_slope: f64,
}

/// The figures of the primary's picks held to `MARGIN`, and of the meta's, if the stream has one.
#[derive(Debug, Clone, Copy)]
struct Picks {
    primary: Figures,
    meta: Option<Figures>,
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
            failed: self.failed + other.failed,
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

/// The days of the stream before the scored span's eve: a window, and with a meta its window too.
const fn history_days(stream: Stream) -> i64 {
    match stream.meta {
        Meta::None => WINDOW_DAYS,
        Meta::RegimeConditional | Meta::Noise => 2 * WINDOW_DAYS,
    }
}

fn scored(stream: Stream) -> (Timestamp, Timestamp) {
    let from = start() + SignedDuration::from_hours(24 * (history_days(stream) + 1));
    (from, from + SignedDuration::from_hours(24 * SCORED_DAYS))
}

/// The end of the stream's rows.
fn end(stream: Stream) -> Timestamp {
    start() + SignedDuration::from_hours(24 * (history_days(stream) + SCORED_DAYS + 2))
}

fn config(stream: Stream) -> ModelConfig {
    // A 20-day window of 10-span trades holds ~153 fold horizons, so the default
    // min_sum_hessian_in_leaf over 10 (20.0 of 200.0) sizes leaves to ~13% of fold horizons, as
    // the default does on disjoint spans.
    #[allow(clippy::cast_precision_loss, reason = "a few decisions")]
    let min_sum_hessian_in_leaf =
        LightGbmConfig::builder().build().min_sum_hessian_in_leaf / stream.spans as f64;
    let lightgbm = LightGbmConfig::builder().min_sum_hessian_in_leaf(min_sum_hessian_in_leaf);
    let learner = match stream.learner {
        Learner::Default => LearnerConfig::LightGbm(lightgbm.build()),
        Learner::Regularized {
            rounds,
            learning_rate,
        } => LearnerConfig::LightGbm(
            lightgbm
                .num_iterations(rounds)
                .learning_rate(learning_rate)
                .build(),
        ),
        Learner::Huber { alpha } => LearnerConfig::LightGbm(
            lightgbm
                .objective(LightGbmObjective::Huber { alpha })
                .build(),
        ),
        Learner::Bagged {
            min_sum_hessian_in_leaf,
            lambda_l2,
            bagging_fraction,
        } => LearnerConfig::LightGbm(
            LightGbmConfig::builder()
                .min_sum_hessian_in_leaf(min_sum_hessian_in_leaf)
                .lambda_l2(lambda_l2)
                .bagging_fraction(bagging_fraction)
                .bagging_freq(1)
                .build(),
        ),
        Learner::Perpetual { budget } => LearnerConfig::Perpetual(
            PerpetualConfig::builder()
                .memory_limit(1.0)
                .budget(budget)
                .build(),
        ),
        Learner::Ridge(objective) => {
            LearnerConfig::Ridge(RidgeConfig::builder().objective(objective).build())
        }
    };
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
    let (side_margin, meta) = match stream.meta {
        Meta::None => (SideMargin::AtLeast(R::new(stream.cost)), None),
        Meta::RegimeConditional | Meta::Noise => (
            SideMargin::Any,
            Some(
                LevelConfig::builder()
                    .label(Label::NetR(NetR {
                        margin: Margin::Single(R::new(stream.cost)),
                    }))
                    .window(SignedDuration::from_hours(24 * WINDOW_DAYS))
                    .min_horizons(100)
                    .learner(learner.clone())
                    .build(),
            ),
        ),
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
                        long: Some(side_margin),
                        short: Some(side_margin),
                    }),
                }))
                .window(SignedDuration::from_hours(stream.window_hours))
                .min_horizons(100)
                .learner(learner)
                .build(),
            meta,
        })
        .build()
}

/// The stream's features, each a last mid under a name of `FEATURES`; the rows' values are the
/// stream's own.
fn features(stream: Stream) -> Rc<FeatureSet> {
    let names = &FEATURES[..stream.features];
    let meta_names = [
        "regime", "noise_1", "noise_2", "noise_3", "noise_4", "noise_5",
    ];
    let tables: IndicatorsConfig = toml::from_str(
        &names
            .iter()
            .chain(&meta_names)
            .map(|name| format!(r#"{name} = {{ period = 1, price_type = "MID" }}"#))
            .collect::<Vec<_>>()
            .join("\n"),
    )
    .unwrap();
    let quotes = [Series::quotes(InstrumentId::from(GOLD))];
    let builder = names.iter().fold(FeatureSet::builder(), |builder, &name| {
        builder.feature(&quotes, Declared::<EmaArgs>::new(name), &tables)
    });
    let builder = match stream.meta {
        Meta::None => builder,
        Meta::RegimeConditional | Meta::Noise => NOISE[..stream.meta_noise].iter().fold(
            builder.feature(&quotes, REGIME.meta(), &tables),
            |features, noise| features.feature(&quotes, noise.meta(), &tables),
        ),
    };
    builder.build().unwrap()
}

fn blueprint(stream: Stream) -> ModelBlueprint {
    let features = features(stream);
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

/// A step of the move's noise.
fn noise(rng: &mut fastrand::Rng, noise: Noise) -> f64 {
    match noise {
        Noise::Normal => normal(rng),
        Noise::StudentT3 => {
            let z = normal(rng);
            let chi_squared: f64 = (0..3).map(|_| normal(rng).powi(2)).sum();
            z / (chi_squared / 3.0).sqrt() / 3.0_f64.sqrt()
        }
        Noise::Jumps => {
            let jump = if rng.f64() < JUMPS.0 {
                if rng.bool() { JUMPS.1 } else { -JUMPS.1 }
            } else {
                0.0
            };
            normal(rng) + jump
        }
    }
}

/// The ranking of a decision of `features`, of unit variance.
fn ranking(edge: Edge, features: &[f64]) -> f64 {
    match edge {
        Edge::Linear => {
            let informative = &features[..INFORMATIVE.min(features.len())];
            #[allow(clippy::cast_precision_loss, reason = "a few features")]
            let count = informative.len() as f64;
            informative.iter().sum::<f64>() / count.sqrt()
        }
        Edge::Tails => {
            let x = features[0];
            if x.abs() > TAIL { x / TAIL_SD } else { 0.0 }
        }
    }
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
    let count = DECISIONS_A_DAY * (history_days(stream) + SCORED_DAYS + 2);
    let steps: Vec<f64> = (0..count + stream.spans)
        .map(|_| noise(&mut rng, stream.noise))
        .collect();
    #[allow(clippy::cast_precision_loss, reason = "a few decisions")]
    let spread = (stream.spans as f64).sqrt();
    let scored = UnixNanos::from(scored(stream).0);
    let usd = Currency::USD();
    let outcome = |(r, exit): (f64, Exit), commission: f64| Outcome {
        pnl: Money::new(r * 100.0, usd),
        commission: Money::new(commission * 100.0, usd),
        exit,
        unit: Money::new(100.0, usd),
    };
    (0..count)
        .map(|i| {
            let features: Vec<f64> = (0..stream.features).map(|_| normal(&mut rng)).collect();
            let x = ranking(stream.edge, &features);
            let z = (stream.meta != Meta::None).then(|| normal(&mut rng));
            let meta_noise: Vec<f64> = (0..stream.meta_noise).map(|_| normal(&mut rng)).collect();
            let ic = match (stream.meta, z) {
                (Meta::RegimeConditional, Some(z)) if z <= 0.0 => 0.0,
                _ => stream.ic,
            };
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
            let m = ic.mul_add(x, (1.0 - ic.powi(2)).sqrt() * noise) + drift;
            let drawn = match stream.trades {
                Trades::TimeOnly => time_only(ic * x, m, 0.0, stream.cost),
                Trades::TimeOnlyAtCosts => {
                    let spread = WIDEST_SPREAD * rng.f64();
                    time_only(ic * x, m, spread, commission(&mut rng))
                }
                Trades::Bracket { take_profit } => bracket(&mut rng, ic, x, take_profit),
            };
            let row = TargetRow {
                decision: FeatureRow {
                    strategy_id: StrategyId::from(STRATEGY),
                    features: features.into_iter().chain(z).chain(meta_noise).collect(),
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
                volatility: None,
            };
            (drawn.expected, row)
        })
        .collect()
}

/// Trains the stream's strategy on each day of the scored span and returns its picks' figures
/// there.
fn figures(stream: Stream) -> Picks {
    let dir = tempfile::tempdir().unwrap();
    let (catalog, models) = (dir.path().join("catalog"), dir.path().join("models"));
    std::fs::create_dir_all(&catalog).unwrap();
    let rows = rows(stream);
    let target_rows: Vec<TargetRow> = rows.iter().map(|(_, row)| row.clone()).collect();
    let blueprint = blueprint(stream);
    blueprint
        .dataset(&catalog)
        .unwrap()
        .write(&target_rows, start(), end(stream))
        .unwrap();
    let (from, to) = scored(stream);
    let (calibrations, failed) = train(
        &blueprint.training(&catalog, &models).unwrap(),
        &blueprint,
        &models,
        stream,
    );
    let walk = blueprint.walk_forward(&catalog, &models).unwrap();
    let picks = judge(&walk, &rows, (from, to), stream.cost);
    Picks {
        primary: Figures {
            trains: calibrations.len(),
            failed,
            level_slope: calibrations.iter().map(|ksplit| ksplit.level.beta).sum(),
            side_call_slope: calibrations
                .iter()
                .map(|ksplit| ksplit.side_call.beta)
                .sum(),
            ..picks.primary
        },
        ..picks
    }
}

/// Trains at each retrain time of the stream's scored span and returns the calibration each train
/// published, beside the count of the trains that failed. A train of a stream with no meta fails
/// none. A train of a stream with a meta fails only where its out-of-fold pair ties both sides on
/// every decision of the meta's window, its side call shrunk to nought, so the meta has no row.
fn train(
    training: &Training,
    blueprint: &ModelBlueprint,
    models: &std::path::Path,
    stream: Stream,
) -> (Vec<Ksplit>, usize) {
    let store = blueprint.model_store(models).unwrap();
    let (from, to) = scored(stream);
    let (mut calibrations, mut failed) = (vec![], 0);

    for at in training.retrain_times(from, to).unwrap() {
        let trained = training.train_at(at, |_, _| anyhow::bail!("the dataset holds every day"));
        if let train::Outcome::Failed(failure) = &trained.outcome {
            assert_ne!(stream.meta, Meta::None, "{at}: {trained:?}");
            let Failure::Error(why) = failure else {
                panic!("{at}: {trained:?}");
            };
            assert!(
                why.contains("fitting the meta model") && why.contains("no row in the window"),
                "{at}: {why}"
            );
            assert_eq!(
                trained.reached.meta.map(|rows| rows.window.rows),
                Some(0),
                "{at}: {trained:?}"
            );
            failed += 1;
            continue;
        }
        let StoredLevel::Orthogonal { calibration, .. } = store.read(at).unwrap().levels.primary
        else {
            panic!("{at}: a primary trading both sides holds an orthogonal pair");
        };
        calibrations.push(calibration);
    }
    (calibrations, failed)
}

/// The figures of the picks over `[from, to)`: the primary's, held to `MARGIN`, and the meta's,
/// those its margin takes, if the stream has one.
fn judge(
    walk: &WalkForward,
    rows: &[(PerSide<f64>, TargetRow)],
    (from, to): (Timestamp, Timestamp),
    margin: f64,
) -> Picks {
    let mut scored = walk.dataset.read(from, to).unwrap();
    scored.retain(|row| row.ts_event < UnixNanos::from(to));
    let Levels {
        primary: LevelJudged::Sides(primary),
        meta,
    } = walk.judged(&scored).unwrap()
    else {
        unreachable!("a stream's primary is a pair")
    };
    let (long, short) = (primary.long.unwrap(), primary.short.unwrap());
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
    let primary: Vec<(f64, f64)> = [long, short]
        .into_iter()
        .flatten()
        .filter(|judged| matches!(judged.trade, Some((true, _))) && judged.expected >= margin)
        .map(|judged| (judged.actual, judged.expected))
        .collect();
    let meta: Option<Vec<(f64, f64)>> = meta.map(|meta| {
        let LevelJudged::One(meta) = meta else {
            unreachable!("a stream's meta filters")
        };
        meta.into_iter()
            .filter(|judged| matches!(judged.trade, Some((true, _))))
            .map(|judged| (judged.actual, judged.expected))
            .collect()
    });
    let r = |outcome: &Outcome| outcome.pnl.as_f64() / outcome.unit.as_f64();
    let oracle: f64 = in_span
        .values()
        .filter_map(|(expected, row)| {
            if expected.long >= expected.short {
                (expected.long >= margin).then(|| r(&row.outcomes.long))
            } else {
                (expected.short >= margin).then(|| r(&row.outcomes.short))
            }
        })
        .sum();
    let of = |picks: &[(f64, f64)]| Figures {
        rows: scored.len(),
        picks: picks.len(),
        realized: picks.iter().map(|pick| pick.0).sum(),
        expected: picks.iter().map(|pick| pick.1).sum(),
        oracle,
        ..Figures::default()
    };
    Picks {
        primary: Figures {
            levels: level_errors.len(),
            level_error: level_errors.iter().map(|gap| gap.powi(2)).sum(),
            ..of(&primary)
        },
        meta: meta.as_deref().map(of),
    }
}

const fn stream(ic: f64, drift: (f64, f64), spans: i64) -> Stream {
    Stream {
        ic,
        learner: Learner::Default,
        drift,
        spans,
        trades: Trades::TimeOnly,
        features: 1,
        edge: Edge::Linear,
        noise: Noise::Normal,
        window_hours: 24 * WINDOW_DAYS,
        cost: COST,
        meta: Meta::None,
        meta_noise: 0,
        seed: 0,
    }
}

/// A disjoint stream of no drift of `trades`.
const fn opening(ic: f64, trades: Trades) -> Stream {
    Stream {
        trades,
        ..stream(ic, (0.0, 0.0), 1)
    }
}

/// A disjoint time-only stream of no drift whose decisions read `features` features.
const fn wide(ic: f64, features: usize) -> Stream {
    Stream {
        features,
        ..stream(ic, (0.0, 0.0), 1)
    }
}

/// `stream` trained on windows of `SMALL_WINDOW_HOURS`.
const fn small(stream: Stream) -> Stream {
    Stream {
        window_hours: SMALL_WINDOW_HOURS,
        ..stream
    }
}

/// A disjoint time-only stream of no drift ranked by its one feature's tails.
const fn tails(ic: f64) -> Stream {
    Stream {
        edge: Edge::Tails,
        ..stream(ic, (0.0, 0.0), 1)
    }
}

/// `stream` of `noise`.
const fn noisy(stream: Stream, noise: Noise) -> Stream {
    Stream { noise, ..stream }
}

/// `stream` at a cost and a margin of `cost`.
const fn costing(stream: Stream, cost: f64) -> Stream {
    Stream { cost, ..stream }
}

/// LightGBM at its defaults under Huber's loss of an `alpha` of 2R.
const HUBER: Learner = Learner::Huber { alpha: 2.0 };

/// LightGBM at a leaf floor of 50 horizons, penalized by a `lambda_l2` of 200 and bagged at 0.8.
const BAGGED: Learner = Learner::Bagged {
    min_sum_hessian_in_leaf: 50.0,
    lambda_l2: 200.0,
    bagging_fraction: 0.8,
};

/// PerpetualBooster at its default budget.
const PERPETUAL: Learner = Learner::Perpetual { budget: 0.5 };

/// `stream` fitted by `learner`.
const fn learned(stream: Stream, learner: Learner) -> Stream {
    Stream { learner, ..stream }
}

/// A disjoint time-only stream of no drift behind a meta of `meta`.
const fn behind(ic: f64, meta: Meta) -> Stream {
    Stream {
        meta,
        ..opening(ic, Trades::TimeOnly)
    }
}

/// `stream` with `meta_noise` features of noise beside the meta's `z`.
const fn among_noise(stream: Stream, meta_noise: usize) -> Stream {
    Stream {
        meta_noise,
        ..stream
    }
}
/// `stream` fitted by LightGBM boosting `rounds` rounds at `learning_rate`.
const fn regularized(stream: Stream, rounds: u32, learning_rate: f64) -> Stream {
    learned(
        stream,
        Learner::Regularized {
            rounds,
            learning_rate,
        },
    )
}

/// A disjoint stream of no drift reading all of `FEATURES`, of `noise`, at 0.03R cost and margin,
/// fitted by Ridge on squared error.
const fn many(ic: f64, noise: Noise) -> Stream {
    learned(
        costing(noisy(wide(ic, FEATURES.len()), noise), 0.03),
        Learner::Ridge(RidgeObjective::L2),
    )
}

/// `stream` fitted by Ridge on Huber's loss, linear beyond `delta` R off its line.
const fn ridge_huber(stream: Stream, delta: f64) -> Stream {
    learned(stream, Learner::Ridge(RidgeObjective::Huber { delta }))
}

/// The figures of `stream`'s primary on each of `SEEDS`, pooled, printed as `--nocapture` shows
/// them.
fn pooled(stream: Stream) -> Figures {
    let pooled = SEEDS
        .into_iter()
        .map(|seed| figures(Stream { seed, ..stream }).primary)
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

/// The figures of `stream` behind a meta on each of `SEEDS` apart, its seed, the primary alone's
/// and the meta's, each printed as `--nocapture` shows them.
fn each_seed(stream: Stream) -> Vec<(u64, Figures, Figures)> {
    SEEDS
        .into_iter()
        .map(|seed| {
            let Picks { primary, meta } = figures(Stream { seed, ..stream });
            let meta = meta.unwrap();
            println!(
                "{stream:?} on seed {seed}: the primary alone realized {:.4}R a pick, captured \
                 {:.3}; the meta {meta:?}, realized {:.4}R a pick, bias {:.4}R, captured {:.3}",
                primary.realized_r(),
                primary.captured(),
                meta.realized_r(),
                meta.bias(),
                meta.captured(),
            );
            (seed, primary, meta)
        })
        .collect()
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
#[case::student_t3(noisy(stream(0.0, (0.0, 0.0), 1), Noise::StudentT3))]
#[case::huber_jumps(learned(noisy(stream(0.0, (0.0, 0.0), 1), Noise::Jumps), HUBER))]
#[case::perpetual_wide(learned(wide(0.0, 10), PERPETUAL))]
#[case::many_features(many(0.0, Noise::Normal))]
#[ignore = "trains about 19,200 models; run with `cargo test calibrated -- --ignored`"]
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

/// On fifteen features, three sharing a weak linear edge and twelve of noise, Ridge's picks capture
/// a part of the oracle's profit and realize what they expect to within 0.1R, whether the move's
/// noise is normal or fat-tailed, on squared error or on Huber's loss.
#[rstest]
#[case::weak(many(0.06, Noise::Normal))]
#[case::fat_tailed(many(0.08, Noise::StudentT3))]
#[case::fat_tailed_on_huber_loss(ridge_huber(many(0.08, Noise::StudentT3), 1.0))]
#[ignore = "trains about 19,200 Ridge models; run with `cargo test calibrated -- --ignored`"]
fn on_many_features_of_a_linear_edge_ridges_picks_earn_what_they_expect(#[case] stream: Stream) {
    let figures = pooled(stream);

    assert!(figures.picks > 0, "{figures:?}");
    assert!(figures.captured() > 0.0, "{figures:?}");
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

/// Ten features, of which none ranks the trades, give the trees more noise to split on, and
/// jumps a few rows' outliers; a bagged learner on a small window splits where the default cannot
/// (see `on_a_small_window_the_default_learner_fits_constant_models_and_picks_nothing`). Pooled,
/// they fire on none of the rows, 0.04% and 2.5%. Alone, the worst of 16 seeds fires on 4.7%,
/// 1.1% and 5.7%, past the 1% of `on_no_edge_the_calibration_fires_on_hardly_any_row`, so the
/// bound is 6%.
#[rstest]
#[case::wide(wide(0.0, 10))]
#[case::jumps(noisy(stream(0.0, (0.0, 0.0), 1), Noise::Jumps))]
#[case::bagged_small_window(learned(small(wide(0.0, 8)), BAGGED))]
#[ignore = "trains about 19,200 LightGBM models; run with `cargo test calibrated -- --ignored`"]
fn on_no_edge_of_many_features_or_jumps_the_calibration_fires_on_few_rows(#[case] stream: Stream) {
    let figures = pooled(stream);

    assert!(figures.picks * 100 <= 6 * figures.rows, "{figures:?}");
}

/// At a cost and a margin of 0.01R, a ranking no better than chance clears the margin by chance:
/// pooled, on 5.5% of the rows of one feature and 4.0% of ten. Alone, the worst of 16 seeds
/// fires on 22% and 37%, so the bound is 40%.
#[rstest]
#[case::disjoint(costing(stream(0.0, (0.0, 0.0), 1), 0.01))]
#[case::wide(costing(wide(0.0, 10), 0.01))]
#[ignore = "trains about 19,200 LightGBM models; run with `cargo test calibrated -- --ignored`"]
fn on_no_edge_at_a_tight_margin_the_calibration_fires_on_many_rows(#[case] stream: Stream) {
    let figures = pooled(stream);

    assert!(figures.picks * 100 <= 40 * figures.rows, "{figures:?}");
}

/// A small window's folds of about 358 rows cannot hold the default's two leaves of 200 horizons
/// each, so each fold's model is constant, the calibration's slopes nought, and no row is picked,
/// whether the features rank the trades or not.
#[rstest]
#[case::moderate(small(wide(0.14, 8)))]
#[case::no_edge(small(wide(0.0, 8)))]
#[ignore = "trains about 19,200 LightGBM models; run with `cargo test calibrated -- --ignored`"]
fn on_a_small_window_the_default_learner_fits_constant_models_and_picks_nothing(
    #[case] stream: Stream,
) {
    let figures = pooled(stream);

    assert_eq!(figures.picks, 0, "{figures:?}");
}

/// A leaf floor of 50 horizons, with `lambda_l2` and bags to hold the leaves off noise, splits a
/// small window where the default's 200 cannot: pooled, its picks capture 11% of the oracle's
/// profit, against none, and realize 0.03R less than they expect. Alone, the worst of 16 seeds
/// captures -4% and errs by 0.15R, so the bounds are -5% and 0.2R.
#[rstest]
#[case::moderate(learned(small(wide(0.14, 8)), BAGGED))]
#[ignore = "trains about 19,200 LightGBM models; run with `cargo test calibrated -- --ignored`"]
fn a_bagged_learner_splits_a_small_window_the_default_learner_cannot(#[case] stream: Stream) {
    let figures = pooled(stream);

    assert!(figures.picks > 0, "{figures:?}");
    assert!(figures.captured() > -0.05, "{figures:?}");
    assert!(figures.bias().abs() < 0.2, "{figures:?}");
}

/// The same learner isolates a feature's 10% of tails, which a leaf of 200 horizons cannot:
/// pooled, its picks capture 54% of the oracle's profit against the default's 5%, and realize
/// 0.01R more than they expect. Alone, the worst of 16 seeds captures none of it, picking no row,
/// and the worst that picks errs by 0.16R, so the bounds are -5% and, where it picks, 0.2R.
#[rstest]
#[case::moderate(learned(tails(0.1), BAGGED))]
#[ignore = "trains about 19,200 LightGBM models; run with `cargo test calibrated -- --ignored`"]
fn a_bagged_learner_isolates_an_edge_in_a_features_tails(#[case] stream: Stream) {
    let figures = pooled(stream);

    assert!(figures.captured() > -0.05, "{figures:?}");
    assert!(
        figures.picks == 0 || figures.bias().abs() < 0.2,
        "{figures:?}"
    );
}

/// Noise of fat tails on both sides. Huber's loss, holding each row's gradient to 2R, keeps a few
/// outliers from steering the splits: pooled, it captures 0.66 of the oracle's profit on jumps
/// against L2's 0.46, and 0.71 on Student's t against 0.59. A few jumps of 8R swing a seed's picks
/// far more than Student's t does: alone, the worst of 16 seeds errs by 0.07R on t under L2,
/// 0.05R under Huber, 0.31R on jumps under L2 and 0.13R under Huber, so the bounds of `bias` are
/// 0.1R, 0.1R, 0.35R and 0.15R.
#[rstest]
#[case::student_t3(noisy(stream(0.14, (0.0, 0.0), 1), Noise::StudentT3), 0.1)]
#[case::huber_student_t3(learned(noisy(stream(0.14, (0.0, 0.0), 1), Noise::StudentT3), HUBER), 0.1)]
#[case::jumps(noisy(stream(0.14, (0.0, 0.0), 1), Noise::Jumps), 0.35)]
#[case::huber_jumps(learned(noisy(stream(0.14, (0.0, 0.0), 1), Noise::Jumps), HUBER), 0.15)]
#[ignore = "trains about 19,200 LightGBM models; run with `cargo test calibrated -- --ignored`"]
fn on_a_fat_tailed_edge_the_picks_earn_what_they_expect(#[case] stream: Stream, #[case] bias: f64) {
    let figures = pooled(stream);

    assert!(figures.picks > 0, "{figures:?}");
    assert!(figures.bias().abs() < bias, "{figures:?}");
}

/// A weak edge spread over 3 of 10 features, and an edge in one feature's tails, are ones the
/// default learner barely finds: pooled, its picks capture 3% and 5% of the oracle's profit, and
/// PerpetualBooster's -1% of the weak edge. On some seeds the few picks lose: alone, the worst of
/// 16 seeds gives back 17%, 11% and 25%, so the bound is -30%.
#[rstest]
#[case::weak_wide(wide(0.08, 10))]
#[case::tails(tails(0.1))]
#[case::perpetual_weak_wide(learned(wide(0.08, 10), PERPETUAL))]
#[ignore = "trains about 19,200 LightGBM models; run with `cargo test calibrated -- --ignored`"]
fn on_an_edge_the_default_learner_barely_finds_the_picks_lose_little(#[case] stream: Stream) {
    let figures = pooled(stream);

    assert!(figures.captured() > -0.3, "{figures:?}");
}

/// On a regime-conditional edge the meta filters the primary's picks by regime, its feature `z`
/// alone or among five features of noise. Its picks capture on each seed what the primary alone's
/// do, less at most `shortfall` of the oracle's profit, and on a moderate edge they earn more a
/// pick than the primary alone's on each seed. Pooled over seeds 1 to 15 and 108 the meta captures
/// more than the primary alone in each scenario.
#[rstest]
#[case::weak(behind(0.2, Meta::RegimeConditional), SHORTFALL_WEAK, false)]
#[case::moderate(behind(0.28, Meta::RegimeConditional), SHORTFALL_MODERATE, true)]
#[case::weak_among_noise(
    among_noise(behind(0.2, Meta::RegimeConditional), 5),
    SHORTFALL_AMONG_NOISE,
    false
)]
#[ignore = "trains about 19,200 LightGBM models; run with `cargo test calibrated -- --ignored`"]
fn on_a_regime_conditional_edge_the_meta_filtering_by_regime_keeps_the_primary_alones_capture(
    #[case] stream: Stream,
    #[case] shortfall: f64,
    #[case] more_a_pick: bool,
) {
    for (seed, primary, meta) in each_seed(stream) {
        assert_eq!(primary.failed, 0, "seed {seed}: {primary:?}");
        assert!(
            meta.captured() > primary.captured() - shortfall,
            "seed {seed}: {meta:?}"
        );
        assert!(
            !more_a_pick || meta.realized_r() > primary.realized_r(),
            "seed {seed}: {meta:?}"
        );
    }
}

/// Where the meta's feature is noise, the meta does the primary alone's picks no material harm: on
/// each seed they capture what the primary alone's do, less at most 0.3 of the oracle's profit,
/// and earn as much a pick, less at most 0.08R, a little past the most it fell short by over seeds
/// 1 to 15 and 108, its captured share swinging by about 0.1 from seed to seed either way.
#[rstest]
#[case::weak(behind(0.12, Meta::Noise))]
#[case::moderate(behind(0.14, Meta::Noise))]
#[ignore = "trains about 19,200 LightGBM models; run with `cargo test calibrated -- --ignored`"]
fn on_noise_of_the_metas_feature_the_meta_does_the_primary_alones_picks_no_material_harm(
    #[case] stream: Stream,
) {
    for (seed, primary, meta) in each_seed(stream) {
        assert_eq!(primary.failed, 0, "seed {seed}: {primary:?}");
        assert!(
            meta.captured() > primary.captured() - 0.3,
            "seed {seed}: {meta:?}"
        );
        assert!(
            meta.realized_r() > primary.realized_r() - 0.08,
            "seed {seed}: {meta:?}"
        );
    }
}

/// Where neither feature has an edge, the meta's picks are false ones: pooled over seeds 1 to 15
/// and 108 they come to about a seventh of a percent of the rows, as a meta regressing the pick's R
/// directly picks, and on each seed to at most 2% of its rows, 1.46% at the most. Any meta adding a
/// term of its own to the primary's `E'` lifts a few of its picks over the margin, so it picks more
/// than the primary alone.
#[rstest]
#[case::null(behind(0.0, Meta::Noise))]
#[ignore = "trains about 19,200 LightGBM models; run with `cargo test calibrated -- --ignored`"]
fn on_no_edge_the_metas_false_picks_stay_under_two_percent_of_the_rows(#[case] stream: Stream) {
    for (seed, _, meta) in each_seed(stream) {
        assert!(meta.picks * 50 <= meta.rows, "seed {seed}: {meta:?}");
    }
}
