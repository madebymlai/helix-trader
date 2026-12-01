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
//! dataset, level by level (`Scores`). The score uses the model set the strategy used at that
//! decision, swapped in as the handle swaps it (`store::Swap`). A row whose model set fails its
//! checks is decided by none.
//! - A primary side's calibrated expected R, `E'`, is scored against the realized R of its trade.
//! - A filtering meta's `E'` is scored on the rows a side is picked on, against the R of the trade
//!   of the side picked.
//! - A volatility primary's calibrated forecast `ŷ` is scored against its label `y`
//!   (`volatility::label`).
//! - A meta side's `E'` behind it is scored on the rows the primary passes, against the realized R
//!   of its trade.
//!
//! Every model is out of sample on its rows. It is trained by the valid-from of its model set, on
//! rows settled by then.
//!
//! Each model is scored on the rows it decided, beside its own baseline. The baseline is the
//! uniqueness-weighted training mean of the model's label on the rows that model was fitted on: a
//! side's is its pair's (`store::Pair::baseline`), and a one-model level's its own
//! (`store::ModelManifest::baseline`). A row decided with no model set has no score. The score
//! gives skill, mean error, calibration slope and top-decile gap (`score::ExpectedScore`), per
//! retrain period and over the span. Beside it are the earnings in R (`earnings::Earnings`), with
//! every trade of those rows, at the commission and at 1.5 times it.
//!
//! The trades a pair's side takes are those the decision itself picks for it
//! (`DecidingModels::evaluate`), before any filtering meta.
//! - A row where both sides clear counts one trade, for the side expected the most.
//! - A tie counts none.
//!
//! A filtering meta takes the trades of the side picked that its margin accepts
//! (`R::reached_by`). A volatility primary has no trade of its own: every trade of its rows is the
//! trade of the side its meta picks, and it takes those of the rows it passes. This judges the
//! decision the handle returns, on the target's trade, at the events the strategy's event filter
//! marks. What the strategy actually traded differs from it only where it filters the
//! model's answer on account or execution state, such as an open position or a loss limit.

use std::{collections::BTreeSet, fmt::Display};

use jiff::Timestamp;
use nautilus_core::UnixNanos;

use super::{
    blueprint::Stored,
    config::{Label, Level, Levels, Margin, NetR},
    dataset::{self, Dataset, DatasetRow},
    deciding::{DecidingModels, MetaVerdict, RowEvaluation},
    earnings::{Earnings, STRESS, Trade, in_r},
    schedule::Schedule,
    score::ExpectedScore,
    store::{LoadedLevel, ModelStore},
    targets::{PerSide, Side},
    volatility,
};
use crate::strategy::risk::R;

/// Checks the store before a backtest and scores the backtest after it, for one strategy.
#[derive(Debug)]
pub struct WalkForward {
    dataset: Dataset,
    schedule: Schedule,
    models: ModelStore,
}

/// The out-of-sample scores of a backtest, level by level.
pub type Scores = Levels<LevelScores>;

/// The out-of-sample scores of a level's models, by its label's rule.
#[derive(Debug, Clone, PartialEq)]
#[allow(
    clippy::large_enum_variant,
    reason = "a backtest's scores, one per level, built once"
)]
pub enum LevelScores {
    /// A per-side `margin`'s: the model of each side traded, `None` for a side not traded.
    Sides(PerSide<Option<ModelScores>>),
    /// A single `margin`'s or a `realized_vol` label's one model.
    One(ModelScores),
}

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

/// What the model sets in use said of each of a level's models, row by row, by its label's rule.
enum LevelJudged {
    Sides(PerSide<Option<Vec<Judged>>>),
    One(Vec<Judged>),
}

/// What a model said of a row and what came of it.
#[derive(Debug)]
struct Judged {
    valid_from: Timestamp,
    ts_event: UnixNanos,
    expected: f64,
    /// The label the model expected: R, or the volatility's `y`.
    actual: f64,
    baseline: f64,
    /// The trade of the row its earnings read, if any, and whether the decision took it.
    trade: Option<(bool, Trade)>,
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
    /// - A row of a volatility primary lacks its volatility columns.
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
        Ok(judged.map(|_, level| match level {
            LevelJudged::Sides(sides) => {
                LevelScores::Sides(sides.as_ref().map(|side| side.as_ref().map(scores)))
            }
            LevelJudged::One(judged) => LevelScores::One(scores(judged)),
        }))
    }

    /// Returns what the model set in use at each of `rows` says of each model's example.
    ///
    /// A primary side's example is on the side's trade. A filtering meta's example is on the trade
    /// of the side picked (`DecidingModels::evaluate`). A volatility primary's is on its label, and
    /// a meta side's behind it on its trade, on a row the primary passes.
    ///
    /// # Errors
    ///
    /// Returns an error if the store cannot be listed, a model fails to predict, or a row of a
    /// volatility primary lacks its volatility columns.
    fn judged(&self, rows: &[DatasetRow]) -> anyhow::Result<Levels<LevelJudged>> {
        let listed = self.models.model_sets()?;
        let mut model_sets = self.models.swap();
        let levels = self.models.levels();
        let mut judged = levels.map(|_, level| match level.config().label {
            Label::NetR(NetR {
                margin: Margin::PerSide(margins),
            }) => LevelJudged::Sides(PerSide {
                long: margins.long.map(|_| vec![]),
                short: margins.short.map(|_| vec![]),
            }),
            Label::NetR(NetR {
                margin: Margin::Single(_),
            })
            | Label::RealizedVol(_) => LevelJudged::One(vec![]),
        });

        for row in rows {
            let Ok(Some((valid_from, model_set))) =
                model_sets.at(Timestamp::from(row.ts_event), &listed)
            else {
                continue;
            };
            let base_vol = row.base_vol.map(R::new);
            let evaluation =
                DecidingModels::evaluate(model_set, &row.features, row.payoffs(), base_vol)?;
            let loaded = model_set.levels();
            let judging = |trade: Trade, expected, baseline, taken| Judged {
                valid_from,
                ts_event: row.ts_event,
                expected,
                actual: trade.realized(),
                baseline,
                trade: Some((taken, trade)),
            };

            match (evaluation, &loaded.primary, &loaded.meta, &mut judged) {
                (
                    RowEvaluation::Picking { expected, pick },
                    LoadedLevel::Pair { pair, .. },
                    meta,
                    Levels {
                        primary: LevelJudged::Sides(primary),
                        meta: judged_meta,
                    },
                ) => {
                    for side in Side::BOTH {
                        if let Some(judged) = side_mut(primary, side) {
                            let taken = pick.as_ref().is_some_and(|pick| pick.picked.side == side);
                            judged.push(judging(
                                row.trade(side),
                                expected.of(side),
                                pair.baseline(side),
                                taken,
                            ));
                        }
                    }

                    if let (
                        Some(pick),
                        Some(LoadedLevel::Filter { model: filter, .. }),
                        Some(LevelJudged::One(judged)),
                    ) = (pick, meta, judged_meta)
                        && let Some(verdict) = pick.meta
                    {
                        let (expected, taken) = match verdict {
                            MetaVerdict::Accepted(r) => (r.as_f64(), true),
                            MetaVerdict::Declined(r) => (r, false),
                        };
                        judged.push(judging(
                            row.trade(pick.picked.side),
                            expected,
                            filter.baseline(),
                            taken,
                        ));
                    }
                }
                (
                    RowEvaluation::Passing {
                        forecast,
                        passed,
                        sides,
                    },
                    LoadedLevel::Volatility { model, .. },
                    Some(LoadedLevel::Pair { pair, .. }),
                    Levels {
                        primary: LevelJudged::One(primary),
                        meta: Some(LevelJudged::Sides(meta)),
                    },
                ) => {
                    primary.push(Judged {
                        valid_from,
                        ts_event: row.ts_event,
                        expected: forecast.calibrated(),
                        actual: volatility::label(row.volatility()?),
                        baseline: model.baseline(),
                        trade: sides.picked.map(|picked| (passed, row.trade(picked.side))),
                    });

                    if !passed {
                        continue;
                    }

                    for side in Side::BOTH {
                        if let Some(judged) = side_mut(meta, side) {
                            let taken = sides.picked.is_some_and(|picked| picked.side == side);
                            judged.push(judging(
                                row.trade(side),
                                sides.expected.of(side),
                                pair.baseline(side),
                                taken,
                            ));
                        }
                    }
                }
                (_, primary, meta, _) => unreachable!(
                    "the pair of a primary {primary:?} and a meta {meta:?} is refused at load"
                ),
            }
        }
        Ok(judged)
    }
}

impl LevelScores {
    /// Returns the scores of the model of `side`, if the level is a pair trading it.
    #[must_use]
    pub const fn side(&self, side: Side) -> Option<&ModelScores> {
        match self {
            Self::Sides(sides) => sides.of(side).as_ref(),
            Self::One(_) => None,
        }
    }

    /// Returns the scores of the level's one model, if it has one.
    #[must_use]
    pub const fn one(&self) -> Option<&ModelScores> {
        match self {
            Self::Sides(_) => None,
            Self::One(scores) => Some(scores),
        }
    }
}

fn side_mut<T>(sides: &mut PerSide<Option<T>>, side: Side) -> Option<&mut T> {
    match side {
        Side::Long => sides.long.as_mut(),
        Side::Short => sides.short.as_mut(),
    }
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
            rows.push((judged.expected, judged.actual, judged.baseline));
            trades.extend(judged.trade);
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
        for (level, scores) in self.iter() {
            // The one model of a primary is a volatility model, scored on its label: a primary
            // labeled `net_r` is a pair (`Levels::paired`)
            let error = match (level, scores) {
                (Level::Primary, LevelScores::One(_)) => "y - ŷ",
                _ => "R - E'",
            };
            let level = match level {
                Level::Primary => "Primary",
                Level::Meta => "Meta",
            };

            match scores {
                LevelScores::Sides(sides) => {
                    for side in Side::BOTH {
                        if let Some(scores) = sides.of(side) {
                            let model = format!("{level} {} model", side.name());
                            sections(f, &model, error, scores)?;
                        }
                    }
                }
                LevelScores::One(scores) => {
                    sections(f, &format!("{level} model"), error, scores)?;
                }
            }
        }
        Ok(())
    }
}

/// Writes `model`'s sections, its mean error named `error`.
fn sections(
    f: &mut std::fmt::Formatter<'_>,
    model: &str,
    error: &str,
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
        lines(f, error, period.score)?;
        earned(f, &period.earnings)?;
    }
    writeln!(f, "\n{model} scores, out of sample, over the span")?;
    lines(f, error, scores.score)?;
    earned(f, &scores.earnings)
}

fn lines(f: &mut std::fmt::Formatter<'_>, error: &str, score: ExpectedScore) -> std::fmt::Result {
    let value = |value: Option<f64>| value.map_or_else(|| "n/a".to_string(), |v| format!("{v:.6}"));
    writeln!(f, "  Skill: {}", value(score.skill))?;
    writeln!(f, "  Mean {error}: {}", value(score.mean_error))?;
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
mod calibrated;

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
                Band, Label, Level, LevelConfig, Levels, Margin, Margins, ModelConfig, NetR,
                RealizedVolLabel, SideMargin, Traded,
            },
            dataset::DatasetVenue,
            decide::{DecisionRule, FeatureRow},
            deciding::testing::AS_PREDICTED,
            earnings::Trades,
            features::{FeatureSet, LevelFeatures, testing::last_mid},
            learner::{LearnerConfig, TrainingSet},
            schedule::Retrain,
            store::{
                ModelCalibration, ModelManifest, ModelRole, StoredLevel, StoredModel,
                StoredModelSet,
            },
            targets::{
                BracketSpec, Distance, Exit, Outcome, Outcomes, PerSide, RealizedVolColumns, Side,
                Target, TargetConfig, TargetRow,
            },
            volatility::Smearing,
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
            volatility: None,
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
            ModelRole::Volatility => (
                primary.names().to_vec(),
                Some(ModelCalibration::Smeared {
                    line: AS_PREDICTED,
                    smearing: Smearing::fit(&[(0.0, 0.0)]).unwrap(),
                }),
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

    fn long_of(scores: &Scores) -> ModelScores {
        scores.primary.side(Side::Long).cloned().unwrap()
    }

    fn short_of(scores: &Scores) -> ModelScores {
        scores.primary.side(Side::Short).cloned().unwrap()
    }

    fn meta_of(scores: &Scores) -> ModelScores {
        scores
            .meta
            .as_ref()
            .and_then(LevelScores::one)
            .cloned()
            .unwrap()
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

        let long = &long_of(&scores);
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
        let short = short_of(&scores).periods[0].score;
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

        let traded = scores.primary.side(side).unwrap();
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
            .decide(
                start,
                &row.features,
                row.payoffs(),
                row.base_vol.map(R::new),
            )
            .unwrap();
        let scores = walk.scores(start, end).unwrap();

        if has_meta {
            assert_eq!(taken, None);
            let meta = meta_of(&scores);
            assert_eq!(meta.score.rows, 1);
            close(meta.score.mean_error, -0.70);
            assert_eq!(meta.earnings.taken.count, 0);
        } else {
            let taken = taken.unwrap();
            assert_eq!(taken.side, Side::Long);
            close(Some(taken.expected_r.as_f64()), 0.30);
            assert_eq!(taken.meta_expected_r, None);
        }
        let (long, short) = (long_of(&scores), short_of(&scores));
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

        let (long, short) = (long_of(&scores), short_of(&scores));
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

        let (long, short) = (long_of(&scores), short_of(&scores));
        trades_are(long.periods[0].earnings.taken_stressed, 2, -0.05);
        trades_are(short.periods[0].earnings.taken_stressed, 1, 0.95);
        trades_are(long.earnings.taken_stressed, 3, 1.0 / 3.0 - 0.05);
        trades_are(short.earnings.taken_stressed, 2, -0.05);
    }

    #[rstest]
    fn each_sides_every_trade_stays_its_own_beside_the_trades_picked() {
        let dir = tempfile::tempdir().unwrap();

        let scores = opposed_scores(dir.path());

        let (long, short) = (long_of(&scores), short_of(&scores));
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

        let (long, short) = (long_of(&scores), short_of(&scores));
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

        for side in [long_of(&scores), short_of(&scores)] {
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

        assert_eq!(long_of(&scores).earnings.taken.count, 0);
        assert_eq!(short_of(&scores).earnings.taken.count, 0);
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

        let meta = meta_of(&opposed_meta_scores_of(dir.path(), &config, &at_two));

        trades_are(meta.earnings.taken, 3, 1.0 / 6.0);
        trades_are(meta.earnings.every, 5, 0.1);
    }

    #[rstest]
    fn a_metas_earnings_read_the_trades_of_the_side_picked_from_its_margin() {
        let dir = tempfile::tempdir().unwrap();

        let meta = meta_of(&opposed_meta_scores(dir.path()));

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

        let meta = meta_of(&opposed_meta_scores(dir.path()));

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

        trades_are(long_of(&scores).earnings.taken, 3, 1.0 / 3.0);
        trades_are(short_of(&scores).earnings.taken, 2, 0.0);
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

        for side in [long_of(&scores), short_of(&scores)] {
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

        let meta = meta_of(&scores);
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
        trades_are(long_of(&scores).periods[1].earnings.taken, 1, 1.0);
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

        let long = long_of(&scores);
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

        let first = &long_of(&scores).periods[0];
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
            primary: LevelScores::Sides(PerSide {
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
            }),
            meta: Some(LevelScores::One(ModelScores {
                periods: vec![],
                score: ExpectedScore {
                    rows: 2,
                    skill: Some(0.25),
                    mean_error: Some(0.125),
                    slope: Some(1.5),
                    top_decile_gap: None,
                },
                earnings: Earnings::default(),
            })),
        };

        assert_eq!(
            scores.to_string(),
            "
Primary short model scores, out of sample, from 2026-01-07T00:00:00Z to 2026-01-08T00:00:00Z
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

Primary short model scores, out of sample, over the span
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

    /// A primary pair's long and short, then its filtering meta, or a volatility primary, then its
    /// meta's long and short.
    #[rstest]
    #[case::a_primary_pair(true, &["Primary long model", "Primary short model", "Meta model"])]
    #[case::a_volatility_primary(false, &["Primary model", "Meta long model", "Meta short model"])]
    fn each_levels_models_scores_follow_in_the_report_named_by_their_level(
        #[case] primary_pair: bool,
        #[case] headings: &[&str],
    ) {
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
        let pair = LevelScores::Sides(PerSide {
            long: Some(scores.clone()),
            short: Some(scores.clone()),
        });
        let one = LevelScores::One(scores);
        let scores = if primary_pair {
            Scores {
                primary: pair,
                meta: Some(one),
            }
        } else {
            Scores {
                primary: one,
                meta: Some(pair),
            }
        };

        let text = scores.to_string();

        let at = |heading: &str| {
            text.find(&format!("\n{heading} scores, out of sample, over the span"))
                .unwrap_or_else(|| panic!("no {heading}: {text}"))
        };

        for pair in headings.windows(2) {
            assert!(at(pair[0]) < at(pair[1]), "{text}");
        }
        assert_eq!(text.matches("over the span").count(), 3, "{text}");
    }

    /// A volatility primary's error is its label's, `y − ŷ`, its meta's sides' that of their R.
    #[rstest]
    fn a_volatility_primarys_mean_error_reads_as_its_labels_and_its_metas_as_their_r() {
        let scores = ModelScores {
            periods: vec![],
            score: ExpectedScore {
                rows: 2,
                skill: None,
                mean_error: Some(-0.125),
                slope: None,
                top_decile_gap: None,
            },
            earnings: Earnings::default(),
        };
        let scores = Scores {
            primary: LevelScores::One(scores.clone()),
            meta: Some(LevelScores::Sides(PerSide {
                long: Some(scores.clone()),
                short: Some(scores),
            })),
        };

        let text = scores.to_string();

        let errors: Vec<_> = text
            .lines()
            .filter_map(|line| line.strip_suffix(": -0.125000"))
            .filter(|line| line.contains("Mean"))
            .collect();
        assert_eq!(
            errors,
            ["  Mean y - ŷ", "  Mean R - E'", "  Mean R - E'"],
            "{text}"
        );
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

        let long = long_of(&scores);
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

        let long = long_of(&scores);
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

        let long = long_of(&scores);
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
                    volatility: None,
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
                .decide(
                    Timestamp::from(row.ts_event),
                    &row.features,
                    row.payoffs(),
                    None,
                )
                .unwrap()
                && let Some(meta_e) = taken.meta_expected_r
            {
                max_abs_expected = max_abs_expected.max(meta_e.as_f64().abs());
            }
        }
        let walk = bp.walk_forward(&catalog, &models).unwrap();
        let scores = walk.scores(train_at, test_end).unwrap();
        let meta = scores.meta.as_ref().unwrap().one().unwrap();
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

    /// A volatility primary passing from 1R, and a meta behind it picking either side from nought.
    fn behind_volatility() -> ModelConfig {
        let mut config = config();
        config.levels.primary.label = Label::RealizedVol(RealizedVolLabel {
            band: Band {
                floor: R::new(1.0),
                ceiling: None,
            },
            sub_intervals: None,
            trailing: SignedDuration::from_hours(24),
        });
        config.levels.meta = Some(level(
            24,
            NetR {
                margin: Margin::PerSide(Margins {
                    long: Some(SideMargin::AtLeast(R::new(0.0))),
                    short: Some(SideMargin::AtLeast(R::new(0.0))),
                }),
            },
        ));
        config
    }

    /// `row` with its `base_vol` `base` and its label `y`.
    fn volatility_row(time: &str, feature: f64, wins: bool, (base, y): (f64, f64)) -> TargetRow {
        TargetRow {
            volatility: Some(RealizedVolColumns {
                realized_vol: R::new(base * f64::exp(y)),
                base_vol: R::new(base),
            }),
            ..row(time, feature, wins)
        }
    }

    /// Valid from the 7th: a primary forecasting `ŷ = mid`, so `base_vol · e^mid`, and behind it a
    /// pair of fakes under which the long expects the mid and the short 0.5R, each row then the
    /// forecast.
    fn publish_volatility(dir: &Path, config: &ModelConfig) {
        let fingerprint = dataset(dir, config).fingerprint().to_string();
        let primary = model_of(config, ModelRole::Volatility, fingerprint.clone(), 0.0);
        let names = LevelFeatures::forecast_names(
            features()
                .level(Level::Meta)
                .pair_names(&config.target.payoff_names()),
        );
        let component = |role| {
            let mut model = model_of(config, role, fingerprint.clone(), 0.0);
            let set = TrainingSet::new(names.len(), vec![0.5; names.len()], vec![1.0]).unwrap();
            model.model = LearnerConfig::Fake {}.fit(&set).unwrap().save().unwrap();
            model.manifest.feature_names = names.clone();
            Box::new(model)
        };
        models(dir, config)
            .publish(&StoredModelSet {
                valid_from: at("2026-01-07T00:00:00Z"),
                levels: Levels {
                    primary: StoredLevel::One(Box::new(primary)),
                    meta: Some(StoredLevel::Orthogonal {
                        level: component(ModelRole::Level),
                        side_call: component(ModelRole::SideCall),
                        calibration: opposed(0.5),
                    }),
                },
            })
            .unwrap();
    }

    /// Over the 7th, the primary forecasts `e^0.8 = 2.2R`, passing, `e^-1 = 0.37R`, holding, and
    /// `4 e^0.2 = 4.9R`, passing. Behind it the long is picked at 02:00, and the short at 04:00
    /// and 06:00.
    fn volatility_scores(dir: &Path) -> Scores {
        let config = behind_volatility();
        let walk = walk_of(dir, &config);
        dataset(dir, &config)
            .write(
                &[
                    volatility_row("2026-01-07T02:00:00Z", 0.8, true, (1.0, 1.0)),
                    volatility_row("2026-01-07T04:00:00Z", -1.0, false, (1.0, -1.0)),
                    volatility_row("2026-01-07T06:00:00Z", 0.2, true, (4.0, 0.0)),
                ],
                at("2026-01-07T00:00:00Z"),
                at("2026-01-08T01:00:00Z"),
            )
            .unwrap();
        publish_volatility(dir, &config);
        walk.scores(at("2026-01-07T00:00:00Z"), at("2026-01-08T00:00:00Z"))
            .unwrap()
    }

    /// `ŷ` against `y` on each row: (0.8, 1), (-1, -1) and (0.2, 0), beside a baseline of nought.
    #[rstest]
    fn a_volatility_primary_is_scored_on_its_label_on_every_row() {
        let dir = tempfile::tempdir().unwrap();

        let scores = volatility_scores(dir.path());

        let primary = scores.primary.one().unwrap();
        assert_eq!(primary.score.rows, 3);
        close(primary.score.mean_error, 0.0);
        close(primary.score.skill, 1.0 - 0.08 / 2.0);
    }

    /// Every trade is the meta's pick, +1R at 02:00, +1R at 04:00 and -1R at 06:00, and the primary
    /// takes those of 02:00 and 06:00.
    #[rstest]
    fn a_volatility_primarys_earnings_are_its_metas_picks_taken_where_it_passes() {
        let dir = tempfile::tempdir().unwrap();

        let scores = volatility_scores(dir.path());

        let earnings = scores.primary.one().unwrap().earnings;
        trades_are(earnings.every, 3, 1.0 / 3.0);
        trades_are(earnings.taken, 2, 0.0);
    }

    #[rstest]
    fn a_metas_sides_behind_a_volatility_primary_are_scored_on_the_rows_it_passes() {
        let dir = tempfile::tempdir().unwrap();

        let scores = volatility_scores(dir.path());

        let meta = scores.meta.as_ref().unwrap();
        let (long, short) = (
            meta.side(Side::Long).unwrap(),
            meta.side(Side::Short).unwrap(),
        );
        assert_eq!((long.score.rows, short.score.rows), (2, 2));
        close(long.score.mean_error, (0.2 + 0.8) / 2.0);
        close(short.score.mean_error, -1.5);
        trades_are(long.earnings.taken, 1, 1.0);
        trades_are(short.earnings.taken, 1, -1.0);
    }
}
