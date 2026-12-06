//! Backtests a strategy trading on its models as they are in the store.
//!
//! It trains nothing. Its models are those the binary's `train` published
//! (`train::Training::train_at`), so no backtest trains over the range it judges.
//!
//! Before the run (`WalkForward::untrained`), a backtest is refused if the store holds no model
//! set to trade on at its start (`ModelStore::trades_by`, as a live start checks). The refusal
//! names the first train time of the span (`Schedule::times`). The run then trades on the store as
//! it is. At each decision it uses the latest model set valid then (`handle`), so if the store
//! lacks a retrain time, the earlier model set keeps deciding through that period.
//!
//! After the run (`WalkForward::scores`), each model is scored on the row of each decision in the
//! dataset. The score uses the model set the strategy used at that decision, swapped in as the
//! handle swaps it (`store::Swap`). A row whose model set fails its checks is decided by none.
//! - A side's calibrated expected R, `E'`, is scored against the realized R of its trade.
//! - The meta's `E'` is scored on the rows a side is picked on, against the R of the trade of the
//!   side picked.
//!
//! Every model is out of sample on its rows. It is trained by the valid-from of its model set, on
//! rows settled by then.
//!
//! Each model is scored on the rows it decided, beside its own baseline. The baseline is the
//! uniqueness-weighted training mean of R on the rows that model was fitted on: a side's is its
//! pair's (`store::Pair::baseline`), and the meta's its own (`store::ModelManifest::baseline`). A
//! row decided with no model set has no score. The score gives skill, mean `R - E'`, calibration
//! slope and top-decile gap (`score::ExpectedScore`), per retrain period and over the span. Beside
//! it are the earnings in R (`earnings::Earnings`), with every trade of those rows, at the
//! commission and at 1.5 times it.
//!
//! The trades a side takes are those the decision itself picks for it (`DecidingModels::evaluate`),
//! before any meta.
//! - A row where both sides clear counts one trade, for the side expected the most.
//! - A tie counts none.
//!
//! A meta takes the trades of the side picked that its margin accepts (`R::reached_by`).
//! This judges the decision the handle returns, on the target's trade, at the events the strategy's
//! event filter marks. What the strategy actually traded differs from it only where it filters the
//! model's answer on account or execution state, such as an open position or a loss limit.

use std::{collections::BTreeSet, fmt::Display};

use jiff::Timestamp;
use nautilus_core::UnixNanos;

use super::{
    blueprint::Stored,
    dataset::{self, Dataset, DatasetRow},
    deciding::{DecidingModels, MetaVerdict},
    earnings::{Earnings, STRESS, Trade, in_r},
    schedule::{Models, Schedule},
    score::ExpectedScore,
    store::{LoadedLevel, ModelStore},
};

/// Checks the store before a backtest and scores the backtest after it, for one strategy.
#[derive(Debug)]
pub struct WalkForward {
    dataset: Dataset,
    schedule: Schedule,
    models: ModelStore,
}

/// The out-of-sample scores of a backtest, one per model.
///
/// The meta's scores are on the rows a side is picked on.
pub type Scores = Models<ModelScores>;

/// The out-of-sample scores of one model.
#[derive(Debug, Clone, PartialEq)]
pub struct ModelScores {
    pub periods: Vec<Period>,
    /// The score over the span, on its rows with a model, beside the baselines.
    pub score: ExpectedScore,
    /// What was earned over the span.
    pub earnings: Earnings,
}

/// The scores of one retrain period.
#[derive(Debug, Clone, PartialEq)]
pub struct Period {
    /// The period's start: its retrain time, or the span's start.
    pub from: Timestamp,
    /// The period's end: the next retrain time, or the span's end.
    pub to: Timestamp,
    /// The valid-froms of the model sets used. There is more than one if a model set was
    /// published off the schedule.
    pub models: Vec<Timestamp>,
    /// The model's score on the rows decided with one, beside the baselines of the models that
    /// decided them.
    pub score: ExpectedScore,
    /// What was earned on those rows: the trades taken, beside every trade.
    pub earnings: Earnings,
}

impl WalkForward {
    pub(super) fn new(model: Stored<'_>) -> Self {
        let Stored {
            dataset,
            models,
            schedule,
            ..
        } = model;
        Self {
            dataset,
            schedule,
            models,
        }
    }

    /// Returns the train time that a backtest over `[start, end)` lacks at its start.
    ///
    /// That is the first train time of the span, whose train fills the gap. It applies if the
    /// store holds no model set to trade on there.
    ///
    /// # Errors
    ///
    /// Returns an error if the span is empty or a store cannot be read.
    pub fn untrained(&self, start: Timestamp, end: Timestamp) -> anyhow::Result<Option<Timestamp>> {
        let first = self.schedule.times(start, end)?[0];
        Ok((!self.models.trades_by(start)?).then_some(first))
    }

    /// Returns the scores of a backtest over `[start, end)`, whose dataset is built over it.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The span is empty.
    /// - The dataset lacks a day of it.
    /// - A model fails to predict.
    /// - The dataset or the store cannot be read.
    pub fn scores(&self, start: Timestamp, end: Timestamp) -> anyhow::Result<Scores> {
        let times = self.schedule.times(start, end)?;
        let (first, last) = dataset::days(start, end);
        let missing = self.dataset.missing(first, last)?;
        anyhow::ensure!(
            missing.is_empty(),
            "the dataset lacks the days {missing:?} of the backtest: build it first"
        );
        let mut rows = self.dataset.read(start, end)?;
        rows.retain(|row| row.ts_event < UnixNanos::from(end));
        let judged = self.judged(&rows)?;
        let scores = |judged: &Vec<Judged>| score(&times, (start, end), judged);
        Ok(Scores {
            long: judged.long.as_ref().map(scores),
            short: judged.short.as_ref().map(scores),
            meta: judged.meta.as_ref().map(scores),
        })
    }

    /// Returns what the model set in use at each of `rows` says of each model's trade.
    ///
    /// A side's trade is its own. The meta's is the trade of the side picked
    /// (`DecidingModels::evaluate`).
    ///
    /// # Errors
    ///
    /// Returns an error if the store cannot be listed, or a model fails to predict.
    fn judged(&self, rows: &[DatasetRow]) -> anyhow::Result<Models<Vec<Judged>>> {
        let listed = self.models.model_sets()?;
        let mut model_sets = self.models.swap();
        let levels = self.models.levels();
        let mut judged = Models {
            long: None,
            short: None,
            meta: levels.meta.as_ref().map(|_| vec![]),
        };

        for side in levels.primary.sides() {
            judged.set_side(side, vec![]);
        }

        for row in rows {
            let Ok(Some((valid_from, model_set))) =
                model_sets.at(Timestamp::from(row.ts_event), &listed)
            else {
                continue;
            };
            let evaluation = DecidingModels::evaluate(model_set, &row.features, row.payoffs())?;
            let loaded = model_set.levels();
            let LoadedLevel::Pair { pair, .. } = &loaded.primary else {
                unreachable!("a primary with a `margin` is refused at load")
            };

            for side in levels.primary.sides() {
                if let Some(judged) = judged.side_mut(side) {
                    judged.push(Judged {
                        valid_from,
                        ts_event: row.ts_event,
                        trade: row.trade(side),
                        expected: evaluation.expected.of(side),
                        baseline: pair.baseline(side),
                        taken: evaluation
                            .pick
                            .as_ref()
                            .is_some_and(|pick| pick.picked.side == side),
                    });
                }
            }

            if let (Some(pick), Some(LoadedLevel::Filter { model: meta, .. }), Some(judged)) =
                (evaluation.pick, &loaded.meta, judged.meta.as_mut())
                && let Some(verdict) = pick.meta
            {
                let (expected, taken) = match verdict {
                    MetaVerdict::Accepted(r) => (r.as_f64(), true),
                    MetaVerdict::Declined(r) => (r, false),
                };
                judged.push(Judged {
                    valid_from,
                    expected,
                    baseline: meta.baseline(),
                    taken,
                    ts_event: row.ts_event,
                    trade: row.trade(pick.picked.side),
                });
            }
        }
        Ok(judged)
    }
}

/// A model's expectation of a trade it decided, beside its baseline and whether it took it.
struct Judged {
    valid_from: Timestamp,
    /// The decision's time.
    ts_event: UnixNanos,
    trade: Trade,
    expected: f64,
    baseline: f64,
    taken: bool,
}

fn score(
    times: &[Timestamp],
    (start, end): (Timestamp, Timestamp),
    judged: &[Judged],
) -> ModelScores {
    let (mut model_rows, mut model_trades) = (vec![], vec![]);
    let mut periods = vec![];

    for (i, &at) in times.iter().enumerate() {
        let (from, to) = (at.max(start), times.get(i + 1).copied().unwrap_or(end));
        let (from_ns, to_ns) = (UnixNanos::from(from), UnixNanos::from(to));
        let (mut period_models, mut rows, mut trades) = (BTreeSet::new(), vec![], vec![]);
        for judged in judged
            .iter()
            .filter(|judged| from_ns <= judged.ts_event && judged.ts_event < to_ns)
        {
            period_models.insert(judged.valid_from);
            rows.push((judged.expected, judged.trade.realized(), judged.baseline));
            trades.push((judged.taken, judged.trade));
        }
        periods.push(Period {
            from,
            to,
            models: period_models.into_iter().collect(),
            score: ExpectedScore::of(&rows),
            earnings: Earnings::of(&trades),
        });
        model_rows.extend(rows);
        model_trades.extend(trades);
    }
    ModelScores {
        periods,
        score: ExpectedScore::of(&model_rows),
        earnings: Earnings::of(&model_trades),
    }
}

impl Display for Scores {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (model, scores) in [
            ("Long model", &self.long),
            ("Short model", &self.short),
            ("Meta model", &self.meta),
        ] {
            if let Some(scores) = scores {
                sections(f, model, scores)?;
            }
        }
        Ok(())
    }
}

fn sections(
    f: &mut std::fmt::Formatter<'_>,
    model: &str,
    scores: &ModelScores,
) -> std::fmt::Result {
    for period in &scores.periods {
        writeln!(
            f,
            "\n{model} scores, out of sample, from {} to {}",
            period.from, period.to
        )?;
        let models = if period.models.is_empty() {
            "none".to_string()
        } else {
            let models: Vec<String> = period.models.iter().map(ToString::to_string).collect();
            models.join(", ")
        };
        writeln!(f, "  Model valid from: {models}")?;
        lines(f, period.score)?;
        earned(f, &period.earnings)?;
    }
    writeln!(f, "\n{model} scores, out of sample, over the span")?;
    lines(f, scores.score)?;
    earned(f, &scores.earnings)
}

fn lines(f: &mut std::fmt::Formatter<'_>, score: ExpectedScore) -> std::fmt::Result {
    let value = |value: Option<f64>| value.map_or_else(|| "n/a".to_string(), |v| format!("{v:.6}"));
    writeln!(f, "  Skill: {}", value(score.skill))?;
    writeln!(f, "  Mean R - E': {}", value(score.mean_error))?;
    writeln!(f, "  Calibration slope: {}", value(score.slope))?;
    writeln!(f, "  Top-decile gap: {}", value(score.top_decile_gap))?;
    writeln!(f, "  Rows: {}", score.rows)
}

fn earned(f: &mut std::fmt::Formatter<'_>, earnings: &Earnings) -> std::fmt::Result {
    let value = |value: Option<f64>| value.map_or_else(|| "n/a".to_string(), |v| format!("{v:.6}"));
    let Earnings {
        taken,
        every,
        taken_stressed,
        every_stressed,
    } = earnings;
    writeln!(f, "  Trades taken: {}", taken.count)?;
    writeln!(
        f,
        "  Expectancy of the trades taken: {}",
        in_r(taken.expectancy)
    )?;
    writeln!(f, "  Win rate of trades taken: {}", value(taken.win_rate))?;
    writeln!(f, "  Every trade: {}", every.count)?;
    writeln!(f, "  Expectancy of every trade: {}", in_r(every.expectancy))?;
    writeln!(f, "  Win rate, every trade: {}", value(every.win_rate))?;
    writeln!(
        f,
        "  Expectancy of the trades taken at {STRESS}x the commission: {}",
        in_r(taken_stressed.expectancy)
    )?;
    writeln!(
        f,
        "  Expectancy of every trade at {STRESS}x the commission: {}",
        in_r(every_stressed.expectancy)
    )
}

#[cfg(test)]
mod calibrated {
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

    use super::WalkForward;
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
        "x0", "x1", "x2", "x3", "x4", "x5", "x6", "x7", "x8", "x9", "x10", "x11", "x12", "x13",
        "x14",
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
                let meta_noise: Vec<f64> =
                    (0..stream.meta_noise).map(|_| normal(&mut rng)).collect();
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
                    settled_at: UnixNanos::from(
                        at + quarter() * i32::try_from(stream.spans).unwrap(),
                    ),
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
            let trained =
                training.train_at(at, |_, _| anyhow::bail!("the dataset holds every day"));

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
            let StoredLevel::Orthogonal { calibration, .. } =
                store.read(at).unwrap().levels.primary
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
                f64::midpoint(long.expected, short.expected)
                    - f64::midpoint(truth.long, truth.short)
            })
            .collect();
        let primary: Vec<(f64, f64)> = [long, short]
            .into_iter()
            .flatten()
            .filter(|judged| judged.taken && judged.expected >= margin)
            .map(|judged| (judged.trade.realized(), judged.expected))
            .collect();
        let meta: Option<Vec<(f64, f64)>> = judged.meta.map(|meta| {
            meta.into_iter()
                .filter(|judged| judged.taken)
                .map(|judged| (judged.trade.realized(), judged.expected))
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
    fn on_many_features_of_a_linear_edge_ridges_picks_earn_what_they_expect(
        #[case] stream: Stream,
    ) {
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
    fn on_a_known_edge_at_a_cost_of_its_own_the_picks_earn_what_they_expect(
        #[case] stream: Stream,
    ) {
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
    fn on_no_edge_of_many_features_or_jumps_the_calibration_fires_on_few_rows(
        #[case] stream: Stream,
    ) {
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
    fn on_a_fat_tailed_edge_the_picks_earn_what_they_expect(
        #[case] stream: Stream,
        #[case] bias: f64,
    ) {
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
}

#[cfg(test)]
mod tests {
    use std::{path::Path, rc::Rc};

    use jiff::SignedDuration;
    use nautilus_model::{
        data::NautilusDataType,
        identifiers::{InstrumentId, StrategyId},
        types::{Currency, Money},
    };
    use rstest::rstest;
    use rust_decimal::Decimal;

    use super::*;
    use crate::{
        backtest::Commission,
        model::{
            blueprint::ModelBlueprint,
            calibration::{CenteredSlope, Ksplit, Line},
            config::{
                Label, Level, LevelConfig, Levels, Margin, Margins, ModelConfig, NetR, SideMargin,
                Traded,
            },
            dataset::DatasetVenue,
            decide::{DecisionRule, FeatureRow},
            deciding::testing::AS_PREDICTED,
            earnings::Trades,
            features::{FeatureSet, testing::last_mid},
            learner::{LearnerConfig, TrainingSet},
            schedule::Retrain,
            store::{
                ModelCalibration, ModelManifest, ModelRole, StoredLevel, StoredModel,
                StoredModelSet,
            },
            targets::{
                BracketSpec, Distance, Exit, Outcome, Outcomes, PerSide, Side, Target,
                TargetConfig, TargetRow,
            },
        },
        strategy::{requirements::DataRequirements, risk::R},
    };

    const GOLD: &str = "XAUUSD.ICMARKETS";
    const STRATEGY: &str = "WALK-001";

    fn features() -> Rc<FeatureSet> {
        last_mid(InstrumentId::from(GOLD)).build().unwrap()
    }

    /// A fake learner on hourly decisions with a time-only target of 1 hour. It is retrained
    /// daily.
    fn config() -> ModelConfig {
        ModelConfig::builder()
            .decision(DecisionRule::Every(SignedDuration::from_hours(1)))
            .target(
                TargetConfig::builder()
                    .instrument_id(InstrumentId::from(GOLD))
                    .risk("0.5%".parse().unwrap())
                    .spec(
                        Target::builder()
                            .limit(SignedDuration::from_hours(1))
                            .atr(crate::model::targets::DEFAULT_ATR)
                            .build(),
                    )
                    .build(),
            )
            .retrain(SignedDuration::from_hours(24))
            .dataset(venue())
            .levels(Levels {
                primary: level(
                    24,
                    NetR {
                        margin: Margin::PerSide(Margins {
                            long: Some(SideMargin::AtLeast(R::new(0.0))),
                            short: Some(SideMargin::AtLeast(R::new(0.0))),
                        }),
                    },
                ),
                meta: None,
            })
            .build()
    }

    /// A fake learner labeled with the net R `rule`, its window `window` hours.
    fn level(window: i64, rule: NetR) -> LevelConfig {
        LevelConfig::builder()
            .label(Label::NetR(rule))
            .window(SignedDuration::from_hours(window))
            .min_horizons(1)
            .learner(LearnerConfig::Fake {})
            .build()
    }

    fn margins_of(config: &ModelConfig) -> Margins {
        let Label::NetR(NetR {
            margin: Margin::PerSide(margins),
        }) = config.levels.primary.label
        else {
            panic!("{config:?}");
        };
        margins
    }

    fn requirements() -> DataRequirements {
        DataRequirements {
            bar_types: vec![],
            ticks: vec![crate::strategy::requirements::TickSeries {
                data: NautilusDataType::QuoteTick,
                instrument_id: InstrumentId::from(GOLD),
            }],
            custom: vec![],
            options: vec![],
            warmup: SignedDuration::ZERO,
        }
    }

    fn venue() -> DatasetVenue {
        DatasetVenue {
            commission: Commission::Rate(Decimal::new(3, 5)),
            balance: Money::from("10000000 USD"),
            latency: None,
        }
    }

    fn blueprint(config: &ModelConfig) -> ModelBlueprint {
        ModelBlueprint::new(
            StrategyId::from(STRATEGY),
            features(),
            config.clone(),
            requirements(),
        )
        .unwrap()
    }

    fn walk(dir: &Path) -> WalkForward {
        walk_of(dir, &config())
    }

    fn walk_of(dir: &Path, config: &ModelConfig) -> WalkForward {
        std::fs::create_dir_all(dir.join("catalog")).unwrap();
        blueprint(config)
            .walk_forward(&dir.join("catalog"), &dir.join("models"))
            .unwrap()
    }

    fn at(time: &str) -> Timestamp {
        time.parse().unwrap()
    }

    /// The long gains 1 USD if `wins`, else loses 1, and the short does the reverse. Each is net of
    /// 0.1 USD commission and has a unit of 1 USD.
    fn row(time: &str, feature: f64, wins: bool) -> TargetRow {
        let ns = UnixNanos::from(at(time));
        let outcome = |pnl: &str| Outcome {
            pnl: Money::from(pnl),
            commission: Money::from("0.1 USD"),
            exit: Exit::Time,
            unit: Money::from("1 USD"),
        };
        let (long, short) = if wins {
            ("1 USD", "-1 USD")
        } else {
            ("-1 USD", "1 USD")
        };
        TargetRow {
            decision: FeatureRow {
                strategy_id: StrategyId::from(STRATEGY),
                features: vec![feature],
                ts_event: ns,
                ts_init: ns,
            },
            payoff: PerSide {
                long: vec![0.05, 0.07],
                short: vec![0.05, 0.08],
            },
            outcomes: Outcomes {
                long: outcome(long),
                short: outcome(short),
            },
            settled_at: UnixNanos::from(at(time) + SignedDuration::from_hours(1)),
        }
    }

    /// The rows run from the 6th to the 8th. On each, the long's R is 1 or -1 and the short's R is
    /// the reverse.
    fn rows() -> Vec<TargetRow> {
        vec![
            row("2026-01-06T10:00:00Z", 0.5, true),
            row("2026-01-06T12:00:00Z", 0.5, false),
            row("2026-01-06T14:00:00Z", 0.5, true),
            row("2026-01-06T20:00:00Z", 0.5, false),
            row("2026-01-07T04:00:00Z", 0.8, true),
            row("2026-01-07T08:00:00Z", 0.3, false),
            row("2026-01-07T12:00:00Z", 0.6, false),
            row("2026-01-08T06:00:00Z", 0.9, true),
            row("2026-01-08T10:00:00Z", 0.2, true),
        ]
    }

    fn dataset(dir: &Path, config: &ModelConfig) -> Dataset {
        blueprint(config).dataset(&dir.join("catalog")).unwrap()
    }

    fn build(dir: &Path) {
        dataset(dir, &config())
            .write(
                &rows(),
                at("2026-01-06T00:00:00Z"),
                at("2026-01-09T01:00:00Z"),
            )
            .unwrap();
    }

    /// The centered slope of the meta, `x - 0.6`, over the primary's `E'`.
    const CALIBRATION: CenteredSlope = CenteredSlope {
        center: 0.6,
        scale: 1.0,
        beta: 1.0,
    };

    /// A fake model of `role`. It predicts the first feature of its row, and its baseline is
    /// `baseline`. A one-sided primary's model is calibrated by `AS_PREDICTED`, a meta's by
    /// `CALIBRATION`.
    fn model_of(
        config: &ModelConfig,
        role: ModelRole,
        fingerprint: String,
        baseline: f64,
    ) -> StoredModel {
        let (payoff, primary) = (
            config.target.payoff_names(),
            features().level(Level::Primary),
        );
        let (names, calibration) = match role {
            ModelRole::Level | ModelRole::SideCall => (primary.pair_names(&payoff), None),
            ModelRole::Long | ModelRole::Short => (
                primary.side_names(&payoff),
                Some(ModelCalibration::Line(AS_PREDICTED)),
            ),
            ModelRole::Meta => (
                primary.side_names(&payoff),
                Some(ModelCalibration::Centered(CALIBRATION)),
            ),
        };
        let set = TrainingSet::new(names.len(), vec![0.5; names.len()], vec![1.0]).unwrap();
        let model = LearnerConfig::Fake {}.fit(&set).unwrap();
        StoredModel {
            manifest: ModelManifest {
                fingerprint,
                feature_names: names,
                target: config.target.clone(),
                role,
                learner: LearnerConfig::Fake {},
                calibration,
                baseline,
                out_of_fold: None,
                probes: vec![],
            },
            model: model.save().unwrap(),
        }
    }

    /// The calibration of two fakes each predicting the first feature of its row, `x`, under which
    /// the long expects `x` and the short `short`: `C' = short / 2 + x / 2` and
    /// `D' = x - short`.
    const fn opposed(short: f64) -> Ksplit {
        Ksplit {
            level: Line {
                alpha: short / 2.0,
                beta: 0.5,
                center: 0.0,
                scale: 1.0,
            },
            side_call: CenteredSlope {
                center: short,
                scale: 1.0,
                beta: 1.0,
            },
        }
    }

    /// The calibration of two fakes each predicting the first feature of its row, `x`, under which
    /// both sides expect `x`: `C' = x` and `D' = 0`.
    const TIED: Ksplit = Ksplit {
        level: AS_PREDICTED,
        side_call: CenteredSlope {
            center: 0.0,
            scale: 1.0,
            beta: 0.0,
        },
    };

    /// A two-sided pair of fakes calibrated by `calibration`, whose sides' baselines are `long` and
    /// `short`: its level model's is their mean and its side-call model's the long's less the
    /// short's.
    fn pair_of(
        config: &ModelConfig,
        fingerprint: &str,
        (long, short): (f64, f64),
        calibration: Ksplit,
    ) -> StoredLevel {
        let model =
            |role, baseline| Box::new(model_of(config, role, fingerprint.to_string(), baseline));
        StoredLevel::Orthogonal {
            level: model(ModelRole::Level, (long + short) / 2.0),
            side_call: model(ModelRole::SideCall, long - short),
            calibration,
        }
    }

    fn models(dir: &Path, config: &ModelConfig) -> ModelStore {
        blueprint(config).model_store(&dir.join("models")).unwrap()
    }

    fn publish_model_set(
        dir: &Path,
        config: &ModelConfig,
        valid_from: Timestamp,
        primary: StoredLevel,
        meta: Option<StoredModel>,
    ) {
        models(dir, config)
            .publish(&StoredModelSet {
                valid_from,
                levels: Levels {
                    primary,
                    meta: meta.map(|meta| StoredLevel::One(Box::new(meta))),
                },
            })
            .unwrap();
    }

    /// Fakes of each side the config trades, both expecting the first feature of the row and each
    /// side's baseline its `trained_baseline`.
    fn publish(dir: &Path, config: &ModelConfig, valid_from: Timestamp) {
        let fingerprint = dataset(dir, config).fingerprint().to_string();
        let primary = match margins_of(config).traded() {
            Traded::Both => pair_of(
                config,
                &fingerprint,
                Side::BOTH
                    .map(|side| trained_baseline(side, valid_from))
                    .into(),
                TIED,
            ),
            Traded::One(side) => StoredLevel::One(Box::new(model_of(
                config,
                ModelRole::of(side),
                fingerprint,
                trained_baseline(side, valid_from),
            ))),
        };
        publish_model_set(dir, config, valid_from, primary, None);
    }

    /// The training mean of the side's R on `rows` at the 7th and the 8th, nought at any other
    /// time.
    fn trained_baseline(side: Side, valid_from: Timestamp) -> f64 {
        let long = if valid_from == at("2026-01-07T00:00:00Z") {
            1.0 / 3.0
        } else if valid_from == at("2026-01-08T00:00:00Z") {
            -1.0 / 3.0
        } else {
            0.0
        };

        match side {
            Side::Long => long,
            Side::Short => -long,
        }
    }

    fn trained(dir: &Path, config: &ModelConfig) {
        build(dir);
        for valid_from in [at("2026-01-07T00:00:00Z"), at("2026-01-08T00:00:00Z")] {
            publish(dir, config, valid_from);
        }
    }

    fn close(actual: Option<f64>, expected: f64) {
        let actual = actual.unwrap();
        assert!((actual - expected).abs() < 1e-6, "{actual} != {expected}");
    }

    #[rstest]
    fn each_period_scores_its_model_beside_that_models_own_baseline_on_the_same_rows() {
        let dir = tempfile::tempdir().unwrap();
        let walk = walk(dir.path());
        trained(dir.path(), &config());

        let scores = walk
            .scores(at("2026-01-07T00:00:00Z"), at("2026-01-09T00:00:00Z"))
            .unwrap();

        let long = scores.long.as_ref().unwrap();
        let [first, second] = &long.periods[..] else {
            panic!("{scores:?}");
        };
        assert_eq!(
            (first.from, first.to, first.models.clone()),
            (
                at("2026-01-07T00:00:00Z"),
                at("2026-01-08T00:00:00Z"),
                vec![at("2026-01-07T00:00:00Z")]
            )
        );
        let first = first.score;
        assert_eq!(first.rows, 3);
        close(first.skill, 1.0 - 4.29 / 4.0);
        close(first.mean_error, -0.9);
        close(first.slope, 70.0 / 19.0);
        close(first.top_decile_gap, 0.2);
        assert_eq!(second.models, [at("2026-01-08T00:00:00Z")]);
        let second = second.score;
        assert_eq!(second.rows, 2);
        close(second.skill, 1.0 - 0.65 * 9.0 / 32.0);
        close(second.mean_error, 0.45);
        close(second.slope, 0.0);
        close(second.top_decile_gap, 0.1);
        let span = long.score;
        assert_eq!(span.rows, 5);
        close(span.skill, 1.0 - 4.94 * 9.0 / 68.0);
        close(span.mean_error, -1.8 / 5.0);
        close(span.slope, 0.44 / 0.372);
        let short = scores.short.as_ref().unwrap().periods[0].score;
        close(short.skill, 1.0 - 3.89 / 4.0);
        close(short.slope, -70.0 / 19.0);
    }

    fn one_sided_scores(dir: &Path, side: Side) -> Scores {
        let margin = |traded| (traded == side).then_some(SideMargin::AtLeast(R::new(0.5)));
        let mut config = config();
        config.levels.primary.label = Label::NetR(NetR {
            margin: Margin::PerSide(Margins {
                long: margin(Side::Long),
                short: margin(Side::Short),
            }),
        });
        let walk = walk_of(dir, &config);
        let span = ("2026-01-07T00:00:00Z", "2026-01-09T00:00:00Z");
        trained(dir, &config);
        walk.scores(at(span.0), at(span.1)).unwrap()
    }

    #[rstest]
    #[case::the_long(
        Side::Long,
        [
            (2, 0.0),
            (3, -1.0 / 3.0),
            (2, -0.05),
            (3, -1.0 / 3.0 - 0.05),
            (1, 1.0),
            (2, 1.0),
            (3, 1.0 / 3.0),
            (5, 0.2),
        ]
    )]
    #[case::the_short(
        Side::Short,
        [
            (2, 0.0),
            (3, 1.0 / 3.0),
            (2, -0.05),
            (3, 1.0 / 3.0 - 0.05),
            (1, -1.0),
            (2, -1.0),
            (3, -1.0 / 3.0),
            (5, -0.2),
        ]
    )]
    fn each_period_reports_what_the_models_decisions_earned_beside_every_trade(
        #[case] side: Side,
        #[case] expected: [(usize, f64); 8],
    ) {
        let dir = tempfile::tempdir().unwrap();

        let scores = one_sided_scores(dir.path(), side);

        let traded = match side {
            Side::Long => scores.long.as_ref(),
            Side::Short => scores.short.as_ref(),
        }
        .unwrap();
        let [first, second] = &traded.periods[..] else {
            panic!("{scores:?}");
        };
        let earned = [
            first.earnings.taken,
            first.earnings.every,
            first.earnings.taken_stressed,
            first.earnings.every_stressed,
            second.earnings.taken,
            second.earnings.every,
            traded.earnings.taken,
            traded.earnings.every,
        ];

        for (trades, (count, expectancy)) in earned.into_iter().zip(expected) {
            trades_are(trades, count, expectancy);
        }
        close(first.earnings.taken.win_rate, 0.5);
    }

    /// Opposed sides. The long expects the feature of its row in R, and the short 0.5R whatever
    /// the row (`opposed`).
    fn publish_opposed(
        dir: &Path,
        config: &ModelConfig,
        valid_from: Timestamp,
        meta: Option<StoredModel>,
    ) {
        let fingerprint = dataset(dir, config).fingerprint().to_string();
        let baselines = Side::BOTH.map(|side| trained_baseline(side, valid_from));
        let primary = pair_of(config, &fingerprint, baselines.into(), opposed(0.5));
        publish_model_set(dir, config, valid_from, primary, meta);
    }

    fn predict_constant(model: &mut StoredModel, expected: f64) {
        let width = model.manifest.feature_names.len();
        let set = TrainingSet::new(width, vec![0.0; width], vec![expected]).unwrap();
        model.manifest.learner = LearnerConfig::Baseline {};
        model.model = model.manifest.learner.fit(&set).unwrap().save().unwrap();
    }

    /// Long expects 0.30R and realizes -1R, and short expects 0.20R and realizes +1R. A meta
    /// predicting nought expects `0.3 + (0 - 0.6)`, -0.30R, against 0.15R, and declines the long.
    #[rstest]
    #[case::without_meta(false)]
    #[case::declined(true)]
    fn both_sides_score_and_the_long_pick_counts_even_when_declined(#[case] has_meta: bool) {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config();
        if has_meta {
            config.levels.meta = Some(level(
                48,
                NetR {
                    margin: Margin::Single(R::new(0.15)),
                },
            ));
        }
        let walk = walk_of(dir.path(), &config);
        let start = at("2026-01-07T08:00:00Z");
        let end = start + SignedDuration::from_hours(1);
        build(dir.path());
        let dataset = dataset(dir.path(), &config);
        let primary = pair_of(
            &config,
            &dataset.fingerprint().to_string(),
            (0.0, 0.0),
            opposed(0.2),
        );
        let meta = config.levels.meta.as_ref().map(|_| {
            let mut meta = meta_model(dataset.fingerprint().to_string());
            predict_constant(&mut meta, 0.0);
            meta
        });
        publish_model_set(dir.path(), &config, start, primary, meta);
        let mut deciding = DecidingModels::new(&models(dir.path(), &config)).unwrap();
        let rows = dataset.read(start, end).unwrap();
        let row = &rows[0];

        let taken = deciding
            .decide(start, &row.features, row.payoffs())
            .unwrap();
        let scores = walk.scores(start, end).unwrap();

        if has_meta {
            assert_eq!(taken, None);
            let meta = scores.meta.unwrap();
            assert_eq!(meta.score.rows, 1);
            close(meta.score.mean_error, -0.70);
            assert_eq!(meta.earnings.taken.count, 0);
        } else {
            let taken = taken.unwrap();
            assert_eq!(taken.side, Side::Long);
            close(Some(taken.expected_r.as_f64()), 0.30);
            assert_eq!(taken.meta_expected_r, None);
        }
        let (long, short) = (scores.long.unwrap(), scores.short.unwrap());
        assert_eq!((long.score.rows, short.score.rows), (1, 1));
        close(long.score.mean_error, -1.30);
        close(short.score.mean_error, 0.80);
        trades_are(long.earnings.taken, 1, -1.0);
        assert_eq!(short.earnings.taken.count, 0);
    }

    /// Each side clears its margin of nought on every row, and the side expected more is picked.
    /// The long expects its feature and the short expects 0.5.
    fn opposed_scores(dir: &Path) -> Scores {
        let walk = walk(dir);
        build(dir);
        for valid_from in [at("2026-01-07T00:00:00Z"), at("2026-01-08T00:00:00Z")] {
            publish_opposed(dir, &config(), valid_from, None);
        }
        walk.scores(at("2026-01-07T00:00:00Z"), at("2026-01-09T00:00:00Z"))
            .unwrap()
    }

    fn trades_are(trades: Trades, count: usize, expectancy: f64) {
        assert_eq!(trades.count, count, "{trades:?}");
        close(trades.expectancy, expectancy);
    }

    #[rstest]
    fn each_trade_counts_for_the_side_picked_alone_where_both_sides_clear() {
        let dir = tempfile::tempdir().unwrap();

        let scores = opposed_scores(dir.path());

        let (long, short) = (scores.long.unwrap(), scores.short.unwrap());
        trades_are(long.periods[0].earnings.taken, 2, 0.0);
        close(long.periods[0].earnings.taken.win_rate, 0.5);
        trades_are(short.periods[0].earnings.taken, 1, 1.0);
        close(short.periods[0].earnings.taken.win_rate, 1.0);
        trades_are(long.periods[1].earnings.taken, 1, 1.0);
        trades_are(short.periods[1].earnings.taken, 1, -1.0);
        trades_are(long.earnings.taken, 3, 1.0 / 3.0);
        trades_are(short.earnings.taken, 2, 0.0);
    }

    #[rstest]
    fn a_sides_stressed_earnings_count_only_the_trades_picked_for_it() {
        let dir = tempfile::tempdir().unwrap();

        let scores = opposed_scores(dir.path());

        let (long, short) = (scores.long.unwrap(), scores.short.unwrap());
        trades_are(long.periods[0].earnings.taken_stressed, 2, -0.05);
        trades_are(short.periods[0].earnings.taken_stressed, 1, 0.95);
        trades_are(long.earnings.taken_stressed, 3, 1.0 / 3.0 - 0.05);
        trades_are(short.earnings.taken_stressed, 2, -0.05);
    }

    #[rstest]
    fn each_sides_every_trade_stays_its_own_beside_the_trades_picked() {
        let dir = tempfile::tempdir().unwrap();

        let scores = opposed_scores(dir.path());

        let (long, short) = (scores.long.unwrap(), scores.short.unwrap());
        trades_are(long.periods[0].earnings.every, 3, -1.0 / 3.0);
        trades_are(short.periods[0].earnings.every, 3, 1.0 / 3.0);
        trades_are(long.periods[1].earnings.every, 2, 1.0);
        trades_are(short.periods[1].earnings.every, 2, -1.0);
        trades_are(long.earnings.every, 5, 0.2);
        trades_are(short.earnings.every, 5, -0.2);
        trades_are(long.earnings.every_stressed, 5, 0.15);
        trades_are(short.earnings.every_stressed, 5, -0.25);
    }

    #[rstest]
    fn each_sides_score_stays_on_all_its_rows_with_a_model() {
        let dir = tempfile::tempdir().unwrap();

        let scores = opposed_scores(dir.path());

        let (long, short) = (scores.long.unwrap(), scores.short.unwrap());
        let (first_long, first_short) = (long.periods[0].score, short.periods[0].score);
        assert_eq!((first_long.rows, first_short.rows), (3, 3));
        close(first_long.skill, 1.0 - 4.29 / 4.0);
        close(first_short.skill, 1.0 - 2.75 / 4.0);
        assert_eq!(first_short.slope, None);
        assert_eq!((long.score.rows, short.score.rows), (5, 5));
    }

    #[rstest]
    fn a_row_where_the_sides_tie_counts_no_trade_for_either() {
        let dir = tempfile::tempdir().unwrap();
        let walk = walk(dir.path());
        trained(dir.path(), &config());

        let scores = walk
            .scores(at("2026-01-07T00:00:00Z"), at("2026-01-09T00:00:00Z"))
            .unwrap();

        for side in [scores.long.unwrap(), scores.short.unwrap()] {
            assert_eq!(side.earnings.taken.count, 0, "{side:?}");
            assert_eq!(side.earnings.taken_stressed.count, 0, "{side:?}");
            assert_eq!(side.earnings.every.count, 5, "{side:?}");
            assert_eq!(side.score.rows, 5, "{side:?}");
        }
    }

    fn with_exits() -> ModelConfig {
        ModelConfig {
            target: TargetConfig::builder()
                .instrument_id(InstrumentId::from("AUD/USD.SIM"))
                .risk("0.5%".parse().unwrap())
                .spec(
                    Target::builder()
                        .bracket(BracketSpec {
                            take_profit: Distance::BasisPoints(Decimal::from(20)),
                            stop: Distance::BasisPoints(Decimal::from(10)),
                            atr: None,
                        })
                        .limit(SignedDuration::from_hours(1))
                        .build(),
                )
                .build(),
            ..config()
        }
    }

    fn row_of_stops(time: &str, (long, short): (f64, f64)) -> TargetRow {
        let mut row = row(time, 0.8, true);
        row.outcomes.long.unit = Money::new(long, Currency::USD());
        row.outcomes.short.unit = Money::new(short, Currency::USD());
        row.payoff = PerSide {
            long: vec![1.4, 1.1, 0.05, 0.07],
            short: vec![1.3, 1.2, 0.05, 0.08],
        };
        row
    }

    #[rstest]
    fn sides_expecting_the_same_r_tie_whatever_their_units() {
        let dir = tempfile::tempdir().unwrap();
        let config = with_exits();
        let walk = walk_of(dir.path(), &config);
        let (seventh, eighth) = (at("2026-01-07T00:00:00Z"), at("2026-01-08T00:00:00Z"));
        dataset(dir.path(), &config)
            .write(
                &[
                    row_of_stops("2026-01-07T04:00:00Z", (2.0, 4.0)),
                    row_of_stops("2026-01-07T08:00:00Z", (4.0, 2.0)),
                ],
                seventh,
                eighth + SignedDuration::from_hours(1),
            )
            .unwrap();
        publish(dir.path(), &config, seventh);

        let scores = walk.scores(seventh, eighth).unwrap();

        assert_eq!(scores.long.unwrap().earnings.taken.count, 0);
        assert_eq!(scores.short.unwrap().earnings.taken.count, 0);
    }

    /// It predicts the first feature of the row, `x`, and expects the primary's `E'` plus
    /// `x - 0.6` (`CALIBRATION`). Its baseline is 0.5.
    fn meta_model(fingerprint: String) -> StoredModel {
        let names = features()
            .level(Level::Meta)
            .meta_names(&config().target.payoff_names());
        let set = TrainingSet::new(names.len(), vec![0.5; names.len()], vec![1.0]).unwrap();
        let mut meta = model_of(&config(), ModelRole::Meta, fingerprint, 0.5);
        meta.manifest.feature_names = names;
        meta.model = LearnerConfig::Fake {}.fit(&set).unwrap().save().unwrap();
        meta
    }

    /// Opposed sides (`publish_opposed`) and a meta (`meta_model`), valid from the 7th and the 8th.
    /// The meta takes a trade from an expected 0.3R. On the rows of `x` 0.8, 0.3, 0.6, 0.9 and 0.2,
    /// the long is picked at `x` above 0.5 and the short at 0.5 below it, and the meta expects
    /// 1.0R, 0.2R, 0.6R, 1.2R and 0.1R, taking the longs alone.
    fn opposed_meta_scores(dir: &Path) -> Scores {
        opposed_meta_scores_of(dir, &with_meta(), &rows())
    }

    fn opposed_meta_scores_of(dir: &Path, config: &ModelConfig, rows: &[TargetRow]) -> Scores {
        let walk = walk_of(dir, config);
        dataset(dir, config)
            .write(rows, at("2026-01-06T00:00:00Z"), at("2026-01-09T01:00:00Z"))
            .unwrap();
        let fingerprint = dataset(dir, config).fingerprint().to_string();

        for valid_from in [at("2026-01-07T00:00:00Z"), at("2026-01-08T00:00:00Z")] {
            publish_opposed(
                dir,
                config,
                valid_from,
                Some(meta_model(fingerprint.clone())),
            );
        }
        walk.scores(at("2026-01-07T00:00:00Z"), at("2026-01-09T00:00:00Z"))
            .unwrap()
    }

    #[rstest]
    fn the_metas_margin_is_in_r_whatever_the_unit_of_the_side_picked() {
        let dir = tempfile::tempdir().unwrap();
        let config = with_meta();
        let at_two: Vec<TargetRow> = rows()
            .into_iter()
            .map(|mut row| {
                row.outcomes.long.unit = Money::from("2 USD");
                row.outcomes.short.unit = Money::from("2 USD");
                row
            })
            .collect();

        let meta = opposed_meta_scores_of(dir.path(), &config, &at_two)
            .meta
            .unwrap();

        trades_are(meta.earnings.taken, 3, 1.0 / 6.0);
        trades_are(meta.earnings.every, 5, 0.1);
    }

    #[rstest]
    fn a_metas_earnings_read_the_trades_of_the_side_picked_from_its_margin() {
        let dir = tempfile::tempdir().unwrap();

        let meta = opposed_meta_scores(dir.path()).meta.unwrap();

        trades_are(meta.periods[0].earnings.taken, 2, 0.0);
        trades_are(meta.periods[0].earnings.every, 3, 1.0 / 3.0);
        trades_are(meta.periods[1].earnings.taken, 1, 1.0);
        trades_are(meta.periods[1].earnings.every, 2, 0.0);
        trades_are(meta.earnings.taken, 3, 1.0 / 3.0);
        trades_are(meta.earnings.every, 5, 0.2);
    }

    /// The picks realize 1R, 1R, -1R, 1R and -1R against the meta's expected R
    /// (`opposed_meta_scores`), beside its baseline of 0.5R, the mean R of its picks as trained.
    #[rstest]
    fn the_metas_expected_r_is_scored_on_the_trades_of_the_side_picked() {
        let dir = tempfile::tempdir().unwrap();

        let meta = opposed_meta_scores(dir.path()).meta.unwrap();

        let score = meta.score;
        assert_eq!(score.rows, 5);
        close(score.skill, 1.0 - 4.45 / 5.25);
        close(score.mean_error, -2.1 / 5.0);
        close(score.slope, 1.08 / 0.928);
        close(score.top_decile_gap, -0.2);
    }

    #[rstest]
    fn a_sides_trades_picked_are_counted_before_any_meta() {
        let dir = tempfile::tempdir().unwrap();

        let scores = opposed_meta_scores(dir.path());

        trades_are(scores.long.unwrap().earnings.taken, 3, 1.0 / 3.0);
        trades_are(scores.short.unwrap().earnings.taken, 2, 0.0);
    }

    /// The 8th's level model has another fingerprint, which is refused as it loads.
    #[rstest]
    fn rows_of_a_model_set_failing_its_checks_are_not_scored() {
        let dir = tempfile::tempdir().unwrap();
        let walk = walk(dir.path());
        build(dir.path());
        let eighth = at("2026-01-08T00:00:00Z");
        publish(dir.path(), &config(), at("2026-01-07T00:00:00Z"));
        let fingerprint = dataset(dir.path(), &config()).fingerprint().to_string();
        let mut primary = pair_of(&config(), &fingerprint, (0.5, 0.5), TIED);
        let StoredLevel::Orthogonal { level, .. } = &mut primary else {
            panic!("{primary:?}");
        };
        level.manifest.fingerprint = "f".repeat(64);
        publish_model_set(dir.path(), &config(), eighth, primary, None);

        let scores = walk
            .scores(at("2026-01-07T00:00:00Z"), at("2026-01-09T00:00:00Z"))
            .unwrap();

        for side in [scores.long.unwrap(), scores.short.unwrap()] {
            let [first, second] = &side.periods[..] else {
                panic!("{side:?}");
            };
            assert_eq!(first.score.rows, 3, "{first:?}");
            assert!(second.models.is_empty(), "{second:?}");
            assert_eq!(second.score.rows, 0, "{second:?}");
        }
    }

    #[rstest]
    fn a_meta_is_scored_beside_its_own_model_sets_sides_alone() {
        let dir = tempfile::tempdir().unwrap();
        let config = with_meta();
        let walk = walk_of(dir.path(), &config);
        dataset(dir.path(), &config)
            .write(
                &rows(),
                at("2026-01-06T00:00:00Z"),
                at("2026-01-09T01:00:00Z"),
            )
            .unwrap();
        let fingerprint = dataset(dir.path(), &config).fingerprint().to_string();
        publish_opposed(
            dir.path(),
            &config,
            at("2026-01-07T00:00:00Z"),
            Some(meta_model(fingerprint.clone())),
        );
        publish_opposed(
            dir.path(),
            &config,
            at("2026-01-08T00:00:00Z"),
            Some(meta_model(fingerprint)),
        );

        let scores = walk
            .scores(at("2026-01-07T00:00:00Z"), at("2026-01-09T00:00:00Z"))
            .unwrap();

        let meta = scores.meta.unwrap();
        assert_eq!(meta.periods[0].score.rows, 3, "{meta:?}");
        assert_eq!(
            meta.periods[0].models,
            [at("2026-01-07T00:00:00Z")],
            "{meta:?}"
        );
        assert_eq!(meta.periods[1].score.rows, 2, "{meta:?}");
        assert_eq!(
            meta.periods[1].models,
            [at("2026-01-08T00:00:00Z")],
            "{meta:?}"
        );
        trades_are(scores.long.unwrap().periods[1].earnings.taken, 1, 1.0);
    }

    #[rstest]
    fn rows_before_any_model_have_no_score_of_a_model_nor_of_a_baseline() {
        let dir = tempfile::tempdir().unwrap();
        let walk = walk(dir.path());
        build(dir.path());
        publish(dir.path(), &config(), at("2026-01-08T00:00:00Z"));

        let scores = walk
            .scores(at("2026-01-07T00:00:00Z"), at("2026-01-09T00:00:00Z"))
            .unwrap();

        let long = scores.long.unwrap();
        let first = &long.periods[0];
        assert!(first.models.is_empty(), "{first:?}");
        assert_eq!(first.score, ExpectedScore::default());
        assert_eq!(long.score.rows, 2);
    }

    /// A model set valid from 12:00 of the 7th, its long's baseline 1/4: its level model's 1/2 and
    /// its side-call model's -1/2. The 7th's period uses the 7th's long, baseline 1/3, at 04:00
    /// and 08:00, and this one at 12:00.
    #[rstest]
    fn a_period_scores_each_row_beside_the_baseline_of_the_model_that_decided_it() {
        let dir = tempfile::tempdir().unwrap();
        let walk = walk(dir.path());
        build(dir.path());
        for at in [at("2026-01-07T00:00:00Z"), at("2026-01-08T00:00:00Z")] {
            publish(dir.path(), &config(), at);
        }
        let fingerprint = dataset(dir.path(), &config()).fingerprint().to_string();
        publish_model_set(
            dir.path(),
            &config(),
            at("2026-01-07T12:00:00Z"),
            pair_of(&config(), &fingerprint, (0.25, 0.75), TIED),
            None,
        );

        let scores = walk
            .scores(at("2026-01-07T00:00:00Z"), at("2026-01-09T00:00:00Z"))
            .unwrap();

        let first = &scores.long.unwrap().periods[0];
        assert_eq!(
            first.models,
            [at("2026-01-07T00:00:00Z"), at("2026-01-07T12:00:00Z")]
        );
        let first = first.score;
        assert_eq!(first.rows, 3);
        close(first.skill, 1.0 - 4.29 / (20.0 / 9.0 + 25.0 / 16.0));
    }

    #[rstest]
    fn scores_of_a_span_the_dataset_lacks_are_refused() {
        let dir = tempfile::tempdir().unwrap();

        let err = walk(dir.path())
            .scores(at("2026-01-07T00:00:00Z"), at("2026-01-09T00:00:00Z"))
            .unwrap_err()
            .to_string();

        assert!(
            err.contains("2026-01-07") && err.contains("2026-01-08"),
            "{err}"
        );
    }

    #[rstest]
    fn the_scores_read_as_report_sections() {
        let score = ExpectedScore {
            rows: 3,
            skill: Some(0.75),
            mean_error: Some(-0.25),
            slope: None,
            top_decile_gap: Some(0.5),
        };
        let trades = |count, expectancy| Trades {
            count,
            expectancy,
            win_rate: expectancy.map(|_| 0.5),
        };
        let earnings = Earnings {
            taken: trades(2, Some(0.5)),
            every: trades(3, Some(-0.25)),
            taken_stressed: trades(2, Some(0.45)),
            every_stressed: trades(3, Some(-0.3)),
        };
        let scores = Scores {
            long: None,
            short: Some(ModelScores {
                periods: vec![Period {
                    from: at("2026-01-07T00:00:00Z"),
                    to: at("2026-01-08T00:00:00Z"),
                    models: vec![at("2026-01-07T00:00:00Z")],
                    score,
                    earnings,
                }],
                score: ExpectedScore::default(),
                earnings: Earnings::default(),
            }),
            meta: Some(ModelScores {
                periods: vec![],
                score: ExpectedScore {
                    rows: 2,
                    skill: Some(0.25),
                    mean_error: Some(0.125),
                    slope: Some(1.5),
                    top_decile_gap: None,
                },
                earnings: Earnings::default(),
            }),
        };

        assert_eq!(
            scores.to_string(),
            "
Short model scores, out of sample, from 2026-01-07T00:00:00Z to 2026-01-08T00:00:00Z
  Model valid from: 2026-01-07T00:00:00Z
  Skill: 0.750000
  Mean R - E': -0.250000
  Calibration slope: n/a
  Top-decile gap: 0.500000
  Rows: 3
  Trades taken: 2
  Expectancy of the trades taken: 0.500000R
  Win rate of trades taken: 0.500000
  Every trade: 3
  Expectancy of every trade: -0.250000R
  Win rate, every trade: 0.500000
  Expectancy of the trades taken at 1.5x the commission: 0.450000R
  Expectancy of every trade at 1.5x the commission: -0.300000R

Short model scores, out of sample, over the span
  Skill: n/a
  Mean R - E': n/a
  Calibration slope: n/a
  Top-decile gap: n/a
  Rows: 0
  Trades taken: 0
  Expectancy of the trades taken: n/a
  Win rate of trades taken: n/a
  Every trade: 0
  Expectancy of every trade: n/a
  Win rate, every trade: n/a
  Expectancy of the trades taken at 1.5x the commission: n/a
  Expectancy of every trade at 1.5x the commission: n/a

Meta model scores, out of sample, over the span
  Skill: 0.250000
  Mean R - E': 0.125000
  Calibration slope: 1.500000
  Top-decile gap: n/a
  Rows: 2
  Trades taken: 0
  Expectancy of the trades taken: n/a
  Win rate of trades taken: n/a
  Every trade: 0
  Expectancy of every trade: n/a
  Win rate, every trade: n/a
  Expectancy of the trades taken at 1.5x the commission: n/a
  Expectancy of every trade at 1.5x the commission: n/a
"
        );
    }

    fn with_meta() -> ModelConfig {
        let mut config = config();
        config.levels.meta = Some(level(
            48,
            NetR {
                margin: Margin::Single(R::new(0.3)),
            },
        ));
        config
    }

    #[rstest]
    fn the_long_the_short_then_the_meta_models_scores_follow_in_the_report() {
        let score = ExpectedScore::default();
        let scores = ModelScores {
            periods: vec![Period {
                from: at("2026-01-07T00:00:00Z"),
                to: at("2026-01-08T00:00:00Z"),
                models: vec![],
                score,
                earnings: Earnings::default(),
            }],
            score,
            earnings: Earnings::default(),
        };
        let scores = Scores {
            long: Some(scores.clone()),
            short: Some(scores.clone()),
            meta: Some(scores),
        };

        let text = scores.to_string();

        let at = |heading: &str| {
            text.find(&format!("\n{heading} scores, out of sample, over the span"))
                .unwrap_or_else(|| panic!("no {heading}: {text}"))
        };
        assert!(at("Long model") < at("Short model"), "{text}");
        assert!(at("Short model") < at("Meta model"), "{text}");
    }

    fn never() -> ModelConfig {
        ModelConfig {
            retrain: Retrain::Never,
            ..config()
        }
    }

    fn never_with_meta() -> ModelConfig {
        ModelConfig {
            retrain: Retrain::Never,
            ..with_meta()
        }
    }

    #[derive(Debug, Clone, Copy)]
    enum Published {
        Sides(&'static str),
        WithMeta(&'static str),
    }

    fn publish_each(dir: &Path, config: &ModelConfig, published: &[Published]) {
        let fingerprint = dataset(dir, config).fingerprint().to_string();

        for &model_set in published {
            match model_set {
                Published::Sides(valid_from) => publish(dir, config, at(valid_from)),
                Published::WithMeta(valid_from) => {
                    publish_opposed(
                        dir,
                        config,
                        at(valid_from),
                        Some(meta_model(fingerprint.clone())),
                    );
                }
            }
        }
    }

    #[rstest]
    #[case::retrained_on_an_empty_store(config(), &[], "2026-01-07T00:00:00Z")]
    #[case::never_retrained_on_an_empty_store(never(), &[], "2026-01-07T12:00:00Z")]
    #[case::with_model_sets_after_its_start(
        config(),
        &[Published::Sides("2026-01-08T00:00:00Z")],
        "2026-01-07T00:00:00Z"
    )]
    #[case::with_a_meta_and_model_sets_after_its_start(
        with_meta(),
        &[Published::WithMeta("2026-01-08T00:00:00Z")],
        "2026-01-07T00:00:00Z"
    )]
    fn a_backtest_with_no_model_to_trade_on_at_its_start_is_untrained_at_its_first_train_time(
        #[case] config: ModelConfig,
        #[case] published: &[Published],
        #[case] first: &str,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let walk = walk_of(dir.path(), &config);
        publish_each(dir.path(), &config, published);

        let untrained = walk
            .untrained(at("2026-01-07T12:00:00Z"), at("2026-01-09T00:00:00Z"))
            .unwrap();

        assert_eq!(untrained, Some(at(first)));
    }

    /// The 6th's model set was published at no retrain time of the span, and it decides until the
    /// next.
    #[rstest]
    #[case::retrained(config(), &[Published::Sides("2026-01-06T00:00:00Z")])]
    #[case::never_retrained(never(), &[Published::Sides("2026-01-06T00:00:00Z")])]
    #[case::with_a_meta_model(never_with_meta(), &[Published::WithMeta("2026-01-06T00:00:00Z")])]
    #[case::retrained_with_a_meta_model_from_its_first_retrain_time(
        with_meta(),
        &[Published::WithMeta("2026-01-07T00:00:00Z")]
    )]
    fn a_backtest_with_models_to_trade_on_at_its_start_is_not_untrained(
        #[case] config: ModelConfig,
        #[case] published: &[Published],
    ) {
        let dir = tempfile::tempdir().unwrap();
        let walk = walk_of(dir.path(), &config);
        publish_each(dir.path(), &config, published);

        let untrained = walk
            .untrained(at("2026-01-07T12:00:00Z"), at("2026-01-09T00:00:00Z"))
            .unwrap();

        assert_eq!(untrained, None);
    }

    #[rstest]
    fn a_backtest_never_retrained_scores_the_span_as_one_period() {
        let dir = tempfile::tempdir().unwrap();
        let walk = walk_of(dir.path(), &never());
        build(dir.path());
        publish(dir.path(), &never(), at("2026-01-07T00:00:00Z"));
        let span = ("2026-01-07T00:00:00Z", "2026-01-09T00:00:00Z");

        let scores = walk.scores(at(span.0), at(span.1)).unwrap();

        let long = scores.long.unwrap();
        let [period] = &long.periods[..] else {
            panic!("{long:?}");
        };
        assert_eq!(
            (period.from, period.to, period.models.clone()),
            (
                at("2026-01-07T00:00:00Z"),
                at("2026-01-09T00:00:00Z"),
                vec![at("2026-01-07T00:00:00Z")]
            )
        );
        assert_eq!(period.score.rows, 5);
    }

    #[rstest]
    fn a_backtest_never_retrained_scores_a_model_beside_its_own_baseline() {
        let dir = tempfile::tempdir().unwrap();
        let walk = walk_of(dir.path(), &never());
        build(dir.path());
        publish(dir.path(), &never(), at("2026-01-07T00:00:00Z"));
        let span = ("2026-01-08T00:00:00Z", "2026-01-09T00:00:00Z");

        let scores = walk.scores(at(span.0), at(span.1)).unwrap();

        let long = scores.long.unwrap();
        let [period] = &long.periods[..] else {
            panic!("{long:?}");
        };
        let period = period.score;
        assert_eq!(period.rows, 2);
        close(period.skill, 1.0 - 0.65 * 9.0 / 8.0);
    }

    #[rstest]
    fn a_retrained_backtest_scores_an_earlier_model_in_use_beside_its_own_baseline() {
        let dir = tempfile::tempdir().unwrap();
        let walk = walk(dir.path());
        build(dir.path());
        publish(dir.path(), &config(), at("2026-01-07T00:00:00Z"));

        let scores = walk
            .scores(at("2026-01-07T00:00:00Z"), at("2026-01-09T00:00:00Z"))
            .unwrap();

        let long = scores.long.unwrap();
        let second = &long.periods[1];
        assert_eq!(second.models, [at("2026-01-07T00:00:00Z")]);
        let second = second.score;
        assert_eq!(second.rows, 2);
        close(second.skill, 1.0 - 0.65 * 9.0 / 8.0);
    }

    /// Regression for #134: when the out-of-fold primary draws a tiny positive slope while the
    /// live primary draws a normal slope, a Ridge meta (`L2` or `Huber`, two-sided or one-sided,
    /// time-only or `1R/1R` bracket) must not extrapolate `PICKED_FEATURES` by `beta_live /
    /// beta_oof` into tens or hundreds of R.
    #[rstest]
    #[case::two_sided_l2(false, false, crate::model::learner::RidgeObjective::L2, 75)]
    #[case::two_sided_huber(
        false,
        false,
        crate::model::learner::RidgeObjective::Huber { delta: 2.0 },
        75
    )]
    #[case::two_sided_bracket(false, true, crate::model::learner::RidgeObjective::L2, 59)]
    #[case::one_sided_l2(true, false, crate::model::learner::RidgeObjective::L2, 75)]
    fn a_ridge_meta_does_not_explode_when_the_oof_primary_draws_a_tiny_slope(
        #[case] one_sided: bool,
        #[case] bracket: bool,
        #[case] objective: crate::model::learner::RidgeObjective,
        #[case] seed: u64,
    ) {
        use crate::{
            model::{
                learner::{RidgeConfig, RidgeObjective},
                targets::{BracketSpec, Distance},
                train::Outcome as TrainOutcome,
            },
            strategy::{Declared, EmaArgs, IndicatorsConfig, Series},
        };
        let _: RidgeObjective = objective;
        let tables: IndicatorsConfig = toml::from_str(
            r#"
            x0 = { period = 1, price_type = "MID" }
            z = { period = 1, price_type = "MID" }
            "#,
        )
        .unwrap();
        let quotes = [Series::quotes(InstrumentId::from(GOLD))];
        let features = FeatureSet::builder()
            .feature(&quotes, Declared::<EmaArgs>::new("x0"), &tables)
            .feature(&quotes, Declared::<EmaArgs>::new("z").meta(), &tables)
            .build()
            .unwrap();
        let quarter = SignedDuration::from_mins(15);
        let spec = if bracket {
            Target::builder()
                .bracket(BracketSpec {
                    take_profit: Distance::Atr(Decimal::ONE),
                    stop: Distance::Atr(Decimal::ONE),
                    atr: None,
                })
                .limit(quarter)
                .build()
        } else {
            Target::builder()
                .limit(quarter)
                .atr(crate::model::targets::DEFAULT_ATR)
                .build()
        };
        let margins = if one_sided {
            Margins {
                long: Some(SideMargin::Any),
                short: None,
            }
        } else {
            Margins {
                long: Some(SideMargin::Any),
                short: Some(SideMargin::Any),
            }
        };
        let window_days = 10_i64;
        let total_days = 32_i64;
        let config = ModelConfig::builder()
            .decision(DecisionRule::Every(quarter))
            .target(
                TargetConfig::builder()
                    .instrument_id(InstrumentId::from(GOLD))
                    .risk("0.5%".parse().unwrap())
                    .spec(spec)
                    .build(),
            )
            .retrain(SignedDuration::from_hours(24))
            .dataset(venue())
            .levels(Levels {
                primary: LevelConfig::builder()
                    .label(Label::NetR(NetR {
                        margin: Margin::PerSide(margins),
                    }))
                    .window(SignedDuration::from_hours(24 * window_days))
                    .min_horizons(50)
                    .learner(LearnerConfig::Ridge(RidgeConfig::builder().build()))
                    .build(),
                meta: Some(
                    LevelConfig::builder()
                        .label(Label::NetR(NetR {
                            margin: Margin::Single(R::new(0.03)),
                        }))
                        .window(SignedDuration::from_hours(24 * window_days))
                        .min_horizons(50)
                        .learner(LearnerConfig::Ridge(
                            RidgeConfig::builder().objective(objective).build(),
                        ))
                        .build(),
                ),
            })
            .build();
        let bp = ModelBlueprint::new(StrategyId::from(STRATEGY), features, config, requirements())
            .unwrap();

        let start = at("2026-01-01T00:00:00Z");
        let train_at = start + SignedDuration::from_hours(24 * 20);
        let test_end = start + SignedDuration::from_hours(24 * 30);
        let data_end = start + SignedDuration::from_hours(24 * total_days);

        let mut rng = fastrand::Rng::with_seed(seed);
        let normal = |rng: &mut fastrand::Rng| {
            let (u, v) = (1.0 - rng.f64(), rng.f64());
            (-2.0 * u.ln()).sqrt() * (std::f64::consts::TAU * v).cos()
        };
        let usd = Currency::USD();
        let payoff = if bracket {
            vec![1.0, 1.0, 0.0, 0.03]
        } else {
            vec![0.0, 0.03]
        };
        let rows: Vec<TargetRow> = (0..96 * total_days)
            .map(|i| {
                let x0 = normal(&mut rng);
                let z = normal(&mut rng);
                let eps = normal(&mut rng);
                let ic = if z > 0.0 { 0.14 } else { 0.0 };
                let (rl, rs) = if bracket {
                    let p_up = (0.5 + 0.5 * ic * x0.clamp(-2.5, 2.5)).clamp(0.05, 0.95);
                    if rng.f64() < p_up {
                        (0.97, -1.03)
                    } else {
                        (-1.03, 0.97)
                    }
                } else {
                    let m = ic * x0 + (1.0 - ic * ic).sqrt() * eps;
                    (m - 0.03, -m - 0.03)
                };
                let exit_of = |r: f64| {
                    if !bracket {
                        Exit::Time
                    } else if r > 0.0 {
                        Exit::TakeProfit
                    } else {
                        Exit::Stop
                    }
                };
                let when = start + quarter * i32::try_from(i).unwrap();
                let ns = UnixNanos::from(when);
                TargetRow {
                    decision: FeatureRow {
                        strategy_id: StrategyId::from(STRATEGY),
                        features: vec![x0, z],
                        ts_event: ns,
                        ts_init: ns,
                    },
                    payoff: PerSide {
                        long: payoff.clone(),
                        short: payoff.clone(),
                    },
                    outcomes: Outcomes {
                        long: Outcome {
                            pnl: Money::new(rl * 100.0, usd),
                            commission: Money::new(3.0, usd),
                            exit: exit_of(rl),
                            unit: Money::new(100.0, usd),
                        },
                        short: Outcome {
                            pnl: Money::new(rs * 100.0, usd),
                            commission: Money::new(3.0, usd),
                            exit: exit_of(rs),
                            unit: Money::new(100.0, usd),
                        },
                    },
                    settled_at: UnixNanos::from(when + quarter),
                }
            })
            .collect();

        let dir = tempfile::tempdir().unwrap();
        let (catalog, models) = (dir.path().join("catalog"), dir.path().join("models"));
        std::fs::create_dir_all(&catalog).unwrap();
        bp.dataset(&catalog)
            .unwrap()
            .write(&rows, start, data_end)
            .unwrap();
        let trained = bp
            .training(&catalog, &models)
            .unwrap()
            .train_at(train_at, |_, _| anyhow::bail!("no replay"));
        assert!(
            matches!(trained.outcome, TrainOutcome::Published { .. }),
            "{trained:?}"
        );

        let store = bp.model_store(&models).unwrap();
        let mut deciding = DecidingModels::new(&store).unwrap();
        let test_rows = bp
            .dataset(&catalog)
            .unwrap()
            .read(train_at, test_end)
            .unwrap();
        let mut max_abs_expected = 0.0_f64;

        for row in &test_rows {
            if let Some(taken) = deciding
                .decide(Timestamp::from(row.ts_event), &row.features, row.payoffs())
                .unwrap()
                && let Some(meta_e) = taken.meta_expected_r
            {
                max_abs_expected = max_abs_expected.max(meta_e.as_f64().abs());
            }
        }
        let walk = bp.walk_forward(&catalog, &models).unwrap();
        let meta = walk.scores(train_at, test_end).unwrap().meta.unwrap();
        let mean_error = meta.score.mean_error.unwrap();
        let skill = meta.score.skill.unwrap();
        assert!(
            max_abs_expected < 1.0,
            "meta E' exploded to {max_abs_expected:.3}R"
        );
        assert!(
            mean_error.abs() < 0.2,
            "meta mean_error exploded to {mean_error:+.3}R"
        );
        assert!(skill > -0.1, "meta skill collapsed to {skill:+.3}");
    }
}
