//! Training at a time: turns a strategy's dataset into published models, or keeps the current ones.
//!
//! The binary's `train` uses it at one time, or at each retrain time of a span
//! (`Training::retrain_times`). Live retrains use it too. A backtest trains nothing (`walk`).
//!
//! A strategy's levels (`config::Levels`) are a primary and, if it has one, a meta
//! (`model::meta`). Each level's models follow its label's rule, and the train branches on the pair
//! of rules in one place (`Training::model_set`). The primary's per-side `margin` gives it a model
//! for each side it trades. A side's model regresses that side's realized net R
//! (`earnings::Example::realized`) on a row's values of the primary's features
//! (`features::LevelFeatures`), then the side's payoff features
//! (`dataset::DatasetRow::side`). It uses the names its model store checks
//! (`store::ModelLevel::feature_names`). The sides share rows, window and calibration. The meta's
//! single `margin` gives it one model.
//!
//! A train publishes the models as one model set (`store::StoredModelSet`) valid from its time, or
//! publishes nothing. A decision uses the primary and meta of one train together.
//!
//! The schedule's plan (`schedule::Schedule::plan`) decides what a train at `t` does:
//! - If the store holds a model set valid exactly from `t`, the train keeps it and replays nothing.
//! - Otherwise it trains a model set. The primary is fitted as of `t`. The meta is fitted at `t` on
//!   the picks of an out-of-fold pair, which is fitted as of `t` less the meta's window.
//!
//! The train reads nothing else from the store.
//!
//! A model fitted as of `t'` takes the rows of the window that ends at `t'`
//! (`LevelConfig::window`). It drops the rows not settled at `t'`, so no row's target reaches past
//! `t'`. The purge is the target's limit, by construction. One replay builds the dataset's missing
//! days (`Dataset::settled`).
//!
//! The last `C` of the window is the calibration slice (`LevelConfig::calibration`). The rest
//! before it is the fit slice. Both slices are purged the same way (`split`).
//! - Each side is fitted on the rows of `[t' - W, t' - C)` settled by `t' - C`, each weighted by
//!   its uniqueness among them (`spans::uniqueness`), so rows whose trades overlap share their
//!   weight.
//! - The pair is calibrated together (`calibration::Ksplit`) on both sides' predictions and R, on
//!   the rows of `[t' - C, t')` settled by `t'`.
//!
//! There is no holdout and no gate. Out-of-sample evidence comes from a backtest
//! (`walk::WalkForward::scores`). A train fails, and publishes nothing, when:
//! - A slice holds fewer independent horizons than its level's minimum (`LevelConfig::min_rows`):
//!   the sum of its rows' uniqueness among them (`spans::Horizons`), its row count when no trades
//!   overlap.
//! - A model's prediction on a calibration row, or a calibration, is no finite number.
//! - A model reloaded from what it saved does not predict its probes as fitted. A reader makes this
//!   check before use (`store::StoredModel`).
//!
//! Otherwise the model set publishes whole (`store::ModelStore::publish`). It holds:
//! - The primary's sides, with the pair's calibration.
//! - Each model's baseline: the uniqueness-weighted training mean of R on the rows it was fitted
//!   and calibrated on.
//! - A manifest that probes each model on rows of the calibration slice.
//!
//! The manifest is written last, and it makes the set visible.
//!
//! A meta's rows are the picks of an out-of-fold pair. The train fits the pair in the same train on
//! the same replay as of `t - Wm`, where `Wm` is the meta's window (`LevelConfig::window`). The
//! pair is held to the primary's minimum, so a short slice fails the train, naming the pair.
//!
//! The pair decides every row of `[t - Wm, t)` settled by `t` through the decision path, and its
//! picks come before any meta (`deciding::DecidingModels::pick_among`). It does so whatever the
//! store holds. These rows are out of sample for the pair (`meta::examples`).
//!
//! The meta regresses the realized net R of the picked side's trade, each pick weighted by its
//! uniqueness among the picks of its fit slice. It has its own calibration slice
//! (`LevelConfig::calibration`) and is calibrated by its level line alone. It is held to its
//! own minimum (`LevelConfig::min_rows`) and checked as a side is. Its manifest records the pair's
//! time (`store::ModelManifest::out_of_fold`). The pair is not published: the model set ships the
//! primary fitted as of `t`. Every model set of a strategy with a meta holds a meta.
//!
//! A train never errors. A failure is an outcome with its reason (`Failure`). It publishes nothing,
//! and the current model set keeps deciding. `Reached` holds the figures the train reached, whether
//! it failed or not: the days read, and the rows and horizons of each slice beside their minimum
//! (`model::report`).

use std::{fmt::Display, path::PathBuf};

use anyhow::Context;
use jiff::{SignedDuration, Timestamp};
use nautilus_core::UnixNanos;

use super::{
    blueprint::Stored,
    calibration::{self, Ksplit},
    config::{Label, Levels, Margin, Margins, NetR},
    dataset::{Dataset, DatasetRow, DaysRead, SchemaMismatch},
    deciding::DecidingModels,
    earnings::Example,
    features::LevelFeatures,
    learner::{LearnerConfig, SavedModel, TrainingSet},
    meta,
    schedule::{Fit, Fits, Plan, Schedule},
    spans::{self, Horizons, Span},
    store::{
        Baselined, ModelLevel, ModelManifest, ModelStore, Pair, Probe, SideModel, StoredLevel,
        StoredModel, StoredModelSet,
    },
    targets::{Side, TargetConfig, TargetRow},
};

const PROBES: usize = 16;

/// The training of one strategy's models: its primary, and its meta if it has one.
#[derive(Debug)]
pub struct Training {
    target: TargetConfig,
    dataset: Dataset,
    schedule: Schedule,
    models: ModelStore,
    levels: Levels<Fitting>,
}

/// How a level's models are fitted.
#[derive(Debug)]
struct Fitting {
    label: Label,
    /// The features the level reads.
    features: LevelFeatures,
    feature_names: Vec<String>,
    calibration: SignedDuration,
    min_rows: usize,
    learner: LearnerConfig,
}

#[derive(Debug)]
struct Fitted {
    saved: SavedModel,
    side: Option<Side>,
    calibration: Option<calibration::Line>,
    out_of_fold: Option<Timestamp>,
    baseline: f64,
    probes: Vec<Probe>,
}

#[derive(Debug)]
struct SideFit {
    side: Side,
    model: SideModel,
    saved: SavedModel,
}

struct PairFit {
    pair: Pair,
    sides: Vec<Fitted>,
}

/// What a train did, and the figures it reached doing it.
#[derive(Debug, Clone, PartialEq)]
pub struct Trained {
    pub outcome: Outcome,
    pub reached: Reached,
}

/// What a train did to the strategy's model sets.
#[derive(Debug, Clone, PartialEq)]
pub enum Outcome {
    /// A model set was published, valid from the train's time, in the directory `model_set`.
    Published { model_set: PathBuf },
    /// The model set valid from the train's time was already published (`schedule::Plan::Keep`).
    AlreadyPublished,
    /// The train failed and published nothing: the current model set, if any, stays.
    Failed(Failure),
}

/// The figures a train reached. A train whose model set is already published reached none.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Reached {
    /// The days of the dataset it read.
    pub days: Option<DaysRead>,
    /// The slices of the primary fitted as of its time.
    pub primary: Option<Slices>,
    /// The slices of the out-of-fold pair, if the strategy has a meta.
    pub out_of_fold: Option<Slices>,
    /// The slices of the meta.
    pub meta: Option<Slices>,
}

/// A fit's two slices, and the fewest independent horizons each must hold.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Slices {
    pub fit: Slice,
    pub calibration: Slice,
    pub min_rows: usize,
}

/// A slice's rows, and the independent horizons they hold (`spans::Horizons`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Slice {
    pub rows: usize,
    pub horizons: Horizons,
}

/// A slice's rows, each with its uniqueness among them (`spans::uniqueness`).
struct Weighted<T> {
    rows: Vec<T>,
    weights: Vec<f64>,
}

/// Why a train failed.
#[derive(Debug, Clone, PartialEq)]
pub enum Failure {
    /// The replay, the dataset, a fit, a check or the store failed, or a slice held fewer horizons
    /// than the minimum. Holds the error.
    Error(String),
    /// The dataset holds rows that do not match the strategy's features. Holds the mismatch.
    SchemaMismatch(String),
}

impl Training {
    pub(super) fn new(model: Stored<'_>) -> Self {
        let Stored {
            blueprint,
            dataset,
            models,
            schedule,
        } = model;
        let config = blueprint.config();
        let levels = models.levels().map(|_, level| Fitting::of(level));
        Self {
            dataset,
            schedule,
            models,
            levels,
            target: config.target.clone(),
        }
    }

    /// Returns a train's retrain times over `[from, to)`, in time order
    /// (`Schedule::retrain_times`).
    ///
    /// # Errors
    ///
    /// Returns an error if the span is empty, or if the strategy is never retrained and so trains
    /// at one time alone.
    pub fn retrain_times(&self, from: Timestamp, to: Timestamp) -> anyhow::Result<Vec<Timestamp>> {
        self.schedule.retrain_times(from, to)
    }

    /// Trains at `at` as the schedule plans it (`Schedule::plan`).
    ///
    /// Keeps the model set valid from `at` if it is published. Otherwise trains and publishes one.
    /// A failure is the outcome, beside the figures reached.
    ///
    /// `replay` runs the strategy once, from where the plan's fits start, over the days the dataset
    /// lacks. It returns the rows it settled (see `Dataset::settled`). It is not called if the plan
    /// keeps a model set.
    pub fn train_at(
        &self,
        at: Timestamp,
        replay: impl FnOnce(Timestamp, Timestamp) -> anyhow::Result<Vec<TargetRow>>,
    ) -> Trained {
        let mut reached = Reached::default();
        let outcome = match self.models.model_sets() {
            Err(e) => failed(&e),
            Ok(model_sets) => match self.schedule.plan(at, &model_sets) {
                Plan::Keep => Outcome::AlreadyPublished,
                Plan::Train(fits) => self
                    .model_set(&fits, replay, &mut reached)
                    .map_or_else(|e| failed(&e), |model_set| Outcome::Published { model_set }),
            },
        };
        Trained { outcome, reached }
    }

    /// Trains the model set of `fits` and publishes it.
    ///
    /// # Errors
    ///
    /// Returns an error if the replay, a fit, a check or the store fails, or a slice holds fewer
    /// horizons than its level's minimum. An error for the out-of-fold pair or the meta names it.
    ///
    /// # Panics
    ///
    /// Panics if the pair of levels is one the config refuses at load (`config::Levels`).
    fn model_set(
        &self,
        fits: &Fits,
        replay: impl FnOnce(Timestamp, Timestamp) -> anyhow::Result<Vec<TargetRow>>,
        reached: &mut Reached,
    ) -> anyhow::Result<PathBuf> {
        let at = fits.at;
        let (rows, days) = self.dataset.settled(fits.replay_from(), at, replay)?;
        reached.days = Some(days);
        let Label::NetR(NetR {
            margin: Margin::PerSide(margins),
        }) = self.levels.primary.label
        else {
            unreachable!("a primary with a single `margin` is refused at load")
        };
        let meta = match (&self.levels.meta, fits.out_of_fold) {
            (Some(level), Some(out_of_fold))
                if matches!(
                    level.label,
                    Label::NetR(NetR {
                        margin: Margin::Single(_)
                    })
                ) =>
            {
                let meta = self.meta(level, margins, out_of_fold, at, &rows, reached)?;
                Some(StoredLevel::One(Box::new(meta)))
            }
            (Some(_), _) => unreachable!(
                "a meta behind a primary has a single `margin`, or is refused at load, and its \
                 train fits out of fold (`Schedule::plan`)"
            ),
            _ => None,
        };
        let primary = self.pair(margins, fits.primary, &rows, &mut reached.primary)?;
        let calibration = primary.pair.calibration();
        let sides = primary
            .sides
            .into_iter()
            .map(|fitted| self.stored(&self.levels.primary, fitted))
            .collect::<anyhow::Result<_>>()?;
        self.models.publish(&StoredModelSet {
            valid_from: at,
            levels: Levels {
                primary: StoredLevel::Pair { sides, calibration },
                meta,
            },
        })
    }

    /// Learns the meta model of `level` at `at` from the picks on `rows` of the out-of-fold pair,
    /// whose sides trade from `margins`.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The out-of-fold pair's fit fails, naming it.
    /// - A model fails to predict.
    /// - The meta's fit or check fails, naming the meta.
    fn meta(
        &self,
        level: &Fitting,
        margins: Margins,
        out_of_fold: Fit,
        at: Timestamp,
        rows: &[DatasetRow],
        reached: &mut Reached,
    ) -> anyhow::Result<StoredModel> {
        let pair = self
            .pair(margins, out_of_fold, rows, &mut reached.out_of_fold)
            .with_context(|| format!("fitting the out-of-fold pair as of {}", out_of_fold.at))?
            .pair;
        let window = in_fit(
            rows,
            Fit {
                from: out_of_fold.at,
                at,
            },
        );
        let primary = &self.levels.primary.features;
        let examples = meta::examples(&window, &level.features, |row| {
            let sides = primary.side_rows(&row.features, row.payoffs());
            DecidingModels::pick_among(&pair, margins, &sides)
        })
        .context("making the meta model's rows")?;
        let fitted = level
            .fit(at, out_of_fold.at, examples, &mut reached.meta)
            .context("fitting the meta model")?;
        self.stored(level, fitted)
            .context("checking the meta model")
    }

    /// Fits the primary's pair of the sides `margins` trade on `rows` as `fit` says, each row of
    /// the fit slice weighted by its uniqueness, and calibrates them together (`Ksplit::fit`).
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - A slice holds fewer horizons than the minimum.
    /// - A side's fit fails, naming the side.
    /// - A model fails to predict or predicts no finite number.
    /// - The calibration is no finite line.
    fn pair(
        &self,
        margins: Margins,
        fit: Fit,
        rows: &[DatasetRow],
        slices: &mut Option<Slices>,
    ) -> anyhow::Result<PairFit> {
        let at = fit.at;
        let level = &self.levels.primary;
        let cut = at - level.calibration;
        let span = |row: &&DatasetRow| Span {
            start: row.ts_event,
            end: row.settled_at,
        };
        let (fitted, calibrating) = split(in_fit(rows, fit), cut, span);
        level.ensure_rows((cut, at), &fitted, &calibrating, slices)?;
        let fits = margins
            .sides()
            .map(|(side, _)| {
                fit_side(side, level, &fitted, &calibrating.rows)
                    .with_context(|| format!("fitting the {} model", side.name()))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        let calibrating = calibrating.rows;
        let predicted = calibrating
            .iter()
            .map(|row| {
                fits.iter()
                    .map(|fit| {
                        let example = Example::of_side(row, fit.side, &level.features);
                        let prediction = finite_prediction(
                            fit.model.predict(&example.features)?,
                            fit.side.name(),
                            row.ts_event,
                        )?;
                        Ok((prediction, example.realized()))
                    })
                    .collect()
            })
            .collect::<anyhow::Result<Vec<Vec<(f64, f64)>>>>()?;
        let calibration =
            Ksplit::fit(&predicted).context("calibrating the pair on the calibration slice")?;
        anyhow::ensure!(
            [
                calibration.level.alpha,
                calibration.level.beta,
                calibration.side_call.unwrap_or(0.0)
            ]
            .iter()
            .all(|value| value.is_finite()),
            "the pair's calibration {calibration:?} is not finite"
        );
        let mut models = vec![];
        let mut sides = vec![];

        for (i, fit) in fits.into_iter().enumerate() {
            let probes = spread(calibrating.len())
                .map(|row| Probe {
                    row: calibrating[row].side(fit.side, &level.features).features,
                    prediction: predicted[row][i].0,
                })
                .collect();
            let fitted = Fitted {
                side: Some(fit.side),
                calibration: None,
                out_of_fold: None,
                baseline: fit.model.baseline(),
                saved: fit.saved,
                probes,
            };
            sides.push(fitted);
            models.push((fit.side, fit.model));
        }
        Ok(PairFit {
            pair: Pair::new(models, calibration)?,
            sides,
        })
    }

    /// Checks the model `fitted` of `level` as a reader does (`StoredModel::checked`).
    ///
    /// # Errors
    ///
    /// Returns an error if the model fails its check.
    fn stored(&self, level: &Fitting, fitted: Fitted) -> anyhow::Result<StoredModel> {
        let fingerprint = self.dataset.fingerprint().to_string();
        let stored = StoredModel {
            manifest: ModelManifest {
                fingerprint: fingerprint.clone(),
                feature_names: level.feature_names.clone(),
                target: self.target.clone(),
                side: fitted.side,
                learner: level.learner.clone(),
                calibration: fitted.calibration,
                baseline: fitted.baseline,
                out_of_fold: fitted.out_of_fold,
                probes: fitted.probes,
            },
            model: fitted.saved,
        };
        stored
            .checked(&level.feature_names, &fingerprint)
            .context("checking the model fitted")?;
        Ok(stored)
    }
}

impl Fitting {
    fn of(level: &ModelLevel) -> Self {
        let config = level.config();
        Self {
            label: config.label,
            features: level.features().clone(),
            feature_names: level.feature_names().to_vec(),
            calibration: config.calibration,
            min_rows: config.min_rows,
            learner: config.learner.clone(),
        }
    }

    /// Refuses a slice holding fewer independent horizons than the level's minimum, naming the
    /// slice, its rows, its horizons and the minimum.
    ///
    /// Both slices' figures go in `slices` first, refused or not.
    ///
    /// # Errors
    ///
    /// Returns an error if a slice holds fewer horizons than the minimum.
    fn ensure_rows<T>(
        &self,
        (cut, at): (Timestamp, Timestamp),
        fitted: &Weighted<T>,
        calibrating: &Weighted<T>,
        slices: &mut Option<Slices>,
    ) -> anyhow::Result<()> {
        let min_rows = self.min_rows;
        let (fit, calibration) = (fitted.slice(), calibrating.slice());
        *slices = Some(Slices {
            fit,
            calibration,
            min_rows,
        });
        anyhow::ensure!(
            fit.horizons.reach(min_rows),
            "{} rows in the fit slice before {cut} hold {} horizons, fewer than min_rows \
             {min_rows}",
            fit.rows,
            fit.horizons
        );
        anyhow::ensure!(
            calibration.horizons.reach(min_rows),
            "{} rows in the calibration slice from {cut} to {at} hold {} horizons, fewer than \
             min_rows {min_rows}",
            calibration.rows,
            calibration.horizons
        );
        Ok(())
    }

    /// Fits the meta model as of `at` on `examples`, in time order, each example of the fit slice
    /// weighted by its uniqueness.
    ///
    /// The meta is calibrated by its level line alone.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - A slice holds fewer horizons than the minimum.
    /// - A label is no finite number.
    /// - The learner fails.
    /// - A prediction on the calibration slice is no finite number, or the line is not finite.
    fn fit(
        &self,
        at: Timestamp,
        out_of_fold: Timestamp,
        examples: Vec<Example>,
        slices: &mut Option<Slices>,
    ) -> anyhow::Result<Fitted> {
        let cut = at - self.calibration;
        let (fitted, calibrating) = split(examples, cut, |row| Span {
            start: row.ts_event,
            end: row.settled_at,
        });
        self.ensure_rows((cut, at), &fitted, &calibrating, slices)?;
        let (
            Weighted {
                rows: fitted,
                weights,
            },
            calibrating,
        ) = (fitted, calibrating.rows);
        let fitting = TrainingSet::weighted(
            self.feature_names.len(),
            fitted.iter().flat_map(|row| row.features.clone()).collect(),
            fitted.iter().map(Example::realized).collect(),
            weights,
        )
        .context("fitting on the fit slice")?;
        let model = self.learner.fit(&fitting)?;
        let predictions = calibrating
            .iter()
            .map(|row| finite_prediction(model.predict(&row.features)?, "meta", row.ts_event))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let line = Ksplit::fit(
            &predictions
                .iter()
                .zip(&calibrating)
                .map(|(&prediction, row)| vec![(prediction, row.realized())])
                .collect::<Vec<_>>(),
        )
        .context("calibrating on the calibration slice")?
        .level;
        anyhow::ensure!(
            line.alpha.is_finite() && line.beta.is_finite(),
            "the meta's calibration {line:?} is not finite"
        );
        let trained: Vec<&Example> = fitted.iter().chain(&calibrating).collect();
        let baseline = baseline_of(self.feature_names.len(), &trained)?;
        let probes = spread(calibrating.len())
            .map(|i| Probe {
                row: calibrating[i].features.clone(),
                prediction: predictions[i],
            })
            .collect();
        Ok(Fitted {
            saved: model.save()?,
            side: None,
            calibration: Some(line),
            out_of_fold: Some(out_of_fold),
            baseline,
            probes,
        })
    }
}

impl Trained {
    /// Returns whether the train succeeded.
    ///
    /// A train succeeds if it published its model set or found it already published.
    #[must_use]
    pub const fn succeeded(&self) -> bool {
        !matches!(self.outcome, Outcome::Failed(_))
    }
}

impl From<Outcome> for Trained {
    fn from(outcome: Outcome) -> Self {
        Self {
            outcome,
            reached: Reached::default(),
        }
    }
}

fn failed(e: &anyhow::Error) -> Outcome {
    Outcome::Failed(match e.downcast_ref::<SchemaMismatch>() {
        Some(mismatch) => Failure::SchemaMismatch(mismatch.to_string()),
        None => Failure::Error(format!("{e:#}")),
    })
}

/// Returns `prediction` if it is finite.
///
/// `prediction` is the `model`'s on the calibration row of `ts_event`.
///
/// # Errors
///
/// Returns an error if `prediction` is not finite.
fn finite_prediction(prediction: f64, model: &str, ts_event: UnixNanos) -> anyhow::Result<f64> {
    anyhow::ensure!(
        prediction.is_finite(),
        "the {model} model predicts {prediction} on the calibration row of {}",
        ts_event.to_rfc3339()
    );
    Ok(prediction)
}

/// Fits the `side` model of `level` on the fit slice, each row weighted by its uniqueness.
///
/// The model is not calibrated yet.
///
/// # Errors
///
/// Returns an error if a label is no finite number, or the learner fails.
fn fit_side(
    side: Side,
    level: &Fitting,
    fitted: &Weighted<&DatasetRow>,
    calibrating: &[&DatasetRow],
) -> anyhow::Result<SideFit> {
    let width = level.feature_names.len();
    let fitting: Vec<Example> = fitted
        .rows
        .iter()
        .map(|row| Example::of_side(row, side, &level.features))
        .collect();
    let model = level.learner.fit(
        &TrainingSet::weighted(
            width,
            fitting
                .iter()
                .flat_map(|row| row.features.clone())
                .collect(),
            fitting.iter().map(Example::realized).collect(),
            fitted.weights.clone(),
        )
        .context("fitting on the fit slice")?,
    )?;
    let trained: Vec<Example> = fitting
        .into_iter()
        .chain(
            calibrating
                .iter()
                .map(|row| Example::of_side(row, side, &level.features)),
        )
        .collect();
    let trained_refs: Vec<&Example> = trained.iter().collect();
    let baseline = baseline_of(width, &trained_refs)?;
    Ok(SideFit {
        side,
        saved: model.save()?,
        model: SideModel::new(model, baseline),
    })
}

fn in_fit(rows: &[DatasetRow], Fit { from, at }: Fit) -> Vec<&DatasetRow> {
    let (start, end) = (UnixNanos::from(from), UnixNanos::from(at));
    rows.iter()
        .filter(|row| start <= row.ts_event && row.ts_event < end && row.settled_at <= end)
        .collect()
}

/// Splits settled `items` at `cut`, the start of the calibration slice.
///
/// Returns two slices, each item weighted by its uniqueness among its slice's:
/// - The fit slice: the items before `cut` that settled by `cut`.
/// - The calibration slice: the items from `cut` on.
///
/// An item before `cut` that settles after it is in neither. `span` reads an item's decision time
/// and settlement.
fn split<T>(
    items: Vec<T>,
    cut: Timestamp,
    span: impl Fn(&T) -> Span,
) -> (Weighted<T>, Weighted<T>) {
    let cut = UnixNanos::from(cut);
    let (mut fitted, mut calibrating) = (vec![], vec![]);

    for item in items {
        let Span { start, end } = span(&item);
        if start >= cut {
            calibrating.push(item);
        } else if end <= cut {
            fitted.push(item);
        }
    }
    let weighted = |rows: Vec<T>| Weighted {
        weights: spans::uniqueness(&rows.iter().map(&span).collect::<Vec<_>>()),
        rows,
    };
    (weighted(fitted), weighted(calibrating))
}

impl<T> Weighted<T> {
    fn slice(&self) -> Slice {
        Slice {
            rows: self.rows.len(),
            horizons: Horizons::of(&self.weights),
        }
    }
}

/// Returns the uniqueness-weighted training mean of the labels of `rows`.
///
/// The baseline learner predicts this mean on any row, `rows[0]` say.
///
/// # Errors
///
/// Returns an error if the training set is invalid or the learner fails.
fn baseline_of(width: usize, rows: &[&Example]) -> anyhow::Result<f64> {
    let spans: Vec<Span> = rows
        .iter()
        .map(|row| Span {
            start: row.ts_event,
            end: row.settled_at,
        })
        .collect();
    let set = TrainingSet::weighted(
        width,
        rows.iter().flat_map(|row| row.features.clone()).collect(),
        rows.iter().map(|row| row.realized()).collect(),
        spans::uniqueness(&spans),
    )?;
    LearnerConfig::Baseline {}
        .fit(&set)?
        .predict(&rows[0].features)
}

fn spread(len: usize) -> impl Iterator<Item = usize> {
    let count = len.min(PROBES);
    (0..count).map(move |i| i * len / count)
}

impl Display for Outcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Published { model_set } => {
                write!(f, "published the model set {}", model_set.display())
            }
            Self::AlreadyPublished => write!(f, "already published"),
            Self::Failed(failure) => write!(f, "{failure}"),
        }
    }
}

impl Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Error(why) => write!(f, "failed: {why}"),
            Self::SchemaMismatch(why) => write!(f, "schema mismatch: {why}"),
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
        types::Money,
    };
    use rstest::rstest;
    use rust_decimal::Decimal;

    use super::*;
    use crate::{
        backtest::Commission,
        model::{
            blueprint::ModelBlueprint,
            calibration::Line,
            config::{Level, LevelConfig, Margins, ModelConfig},
            dataset::DatasetVenue,
            decide::{DecisionRule, FeatureRow},
            deciding::testing::unchanged,
            features::FeatureSet,
            learner::LearnerConfig,
            schedule::Retrain,
            store::ModelStore,
            targets::{
                BracketSpec, Distance, Exit, Outcome as TargetOutcome, Outcomes, PerSide, Target,
                TargetRow,
            },
        },
        strategy::{
            Declared, EmaArgs, IndicatorsConfig, Series, requirements::DataRequirements, risk::R,
        },
    };

    const AUD: &str = "AUD/USD.SIM";
    const STRATEGY: &str = "TRAIN-001";

    const MID: Declared<EmaArgs> = Declared::new("mid_0");
    const MID_1: Declared<EmaArgs> = Declared::new("mid_1");

    fn tables() -> IndicatorsConfig {
        toml::from_str(
            r#"
            mid_0 = { period = 1, price_type = "MID" }
            mid_1 = { period = 2, price_type = "MID" }
            "#,
        )
        .unwrap()
    }

    fn features() -> Rc<FeatureSet> {
        FeatureSet::builder()
            .feature(&[Series::quotes(InstrumentId::from(AUD))], MID, &tables())
            .build()
            .unwrap()
    }

    /// Hourly decisions and a bracket closed after 2 hours. The long trades from 1R and the short
    /// from 0.5R. The fake expects the same of both sides, so they tie where both clear their
    /// margins, and between 0.5R and 1R one side clears alone.
    fn config() -> ModelConfig {
        ModelConfig::builder()
            .decision(DecisionRule::Every(SignedDuration::from_hours(1)))
            .target(
                TargetConfig::builder()
                    .instrument_id(InstrumentId::from(AUD))
                    .risk("0.5%".parse().unwrap())
                    .spec(
                        Target::builder()
                            .bracket(BracketSpec {
                                take_profit: Distance::BasisPoints(Decimal::new(75, 1)),
                                stop: Distance::BasisPoints(Decimal::from(5)),
                                atr: None,
                            })
                            .limit(SignedDuration::from_hours(2))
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
                            long: Some(R::new(1.0)),
                            short: Some(R::new(0.5)),
                        }),
                    },
                ),
                meta: None,
            })
            .build()
    }

    /// A level labeled with the net R `rule`, its window `window` hours, the last 12 its
    /// calibration.
    fn level(window: i64, rule: NetR) -> LevelConfig {
        LevelConfig::builder()
            .label(Label::NetR(rule))
            .window(SignedDuration::from_hours(window))
            .calibration(SignedDuration::from_hours(12))
            .min_rows(1)
            .learner(LearnerConfig::Fake {})
            .build()
    }

    fn with_margins(config: ModelConfig, margins: Margins) -> ModelConfig {
        let mut config = config;
        config.levels.primary.label = Label::NetR(NetR {
            margin: Margin::PerSide(margins),
        });
        config
    }

    fn requirements() -> DataRequirements {
        DataRequirements {
            bar_types: vec![],
            ticks: vec![crate::strategy::requirements::TickSeries {
                data: NautilusDataType::QuoteTick,
                instrument_id: InstrumentId::from(AUD),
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

    fn blueprint(config: ModelConfig) -> ModelBlueprint {
        blueprint_on(features(), config)
    }

    fn blueprint_on(features: Rc<FeatureSet>, config: ModelConfig) -> ModelBlueprint {
        ModelBlueprint::new(StrategyId::from(STRATEGY), features, config, requirements()).unwrap()
    }

    /// The catalog holds no instrument because none is read.
    fn training(dir: &Path, config: ModelConfig) -> Training {
        training_on(dir, features(), config)
    }

    fn training_on(dir: &Path, features: Rc<FeatureSet>, config: ModelConfig) -> Training {
        let catalog = dir.join("catalog");
        std::fs::create_dir_all(&catalog).unwrap();
        blueprint_on(features, config)
            .training(&catalog, &dir.join("models"))
            .unwrap()
    }

    fn models(dir: &Path, config: &ModelConfig) -> ModelStore {
        models_on(dir, features(), config)
    }

    fn models_on(dir: &Path, features: Rc<FeatureSet>, config: &ModelConfig) -> ModelStore {
        blueprint_on(features, config.clone())
            .model_store(&dir.join("models"))
            .unwrap()
    }

    fn published(dir: &Path, config: &ModelConfig, valid_from: Timestamp) -> Outcome {
        Outcome::Published {
            model_set: models(dir, config).directory().join(valid_from.to_string()),
        }
    }

    /// The slices of `fit` and `calibration` rows, none overlapping another.
    fn slices(fit: usize, calibration: usize, min_rows: usize) -> Slices {
        let alone = |rows| Slice {
            rows,
            horizons: Horizons::of(&vec![1.0; rows]),
        };
        Slices {
            fit: alone(fit),
            calibration: alone(calibration),
            min_rows,
        }
    }

    fn days(built: usize, cached: usize) -> DaysRead {
        DaysRead { built, cached }
    }

    fn model_sets(dir: &Path, config: &ModelConfig) -> Vec<Timestamp> {
        models(dir, config).model_sets().unwrap()
    }

    fn model_set(dir: &Path, config: &ModelConfig, valid_from: Timestamp) -> StoredModelSet {
        models(dir, config).read(valid_from).unwrap()
    }

    fn side_of(model_set: &StoredModelSet, side: Side) -> &StoredModel {
        primary_of(model_set)
            .0
            .iter()
            .find(|model| model.manifest.side == Some(side))
            .unwrap()
    }

    /// The primary's side models and calibration.
    fn primary_of(model_set: &StoredModelSet) -> (&[StoredModel], Ksplit) {
        let StoredLevel::Pair { sides, calibration } = &model_set.levels.primary else {
            panic!("{model_set:?}");
        };
        (sides, *calibration)
    }

    fn at(time: &str) -> Timestamp {
        time.parse().unwrap()
    }

    fn row_of(
        time: &str,
        features: Vec<f64>,
        (long_wins, short_wins): (bool, bool),
        after: SignedDuration,
    ) -> TargetRow {
        let ns = UnixNanos::from(at(time));
        let outcome = |wins| {
            let (pnl, exit) = if wins {
                ("3 USD", Exit::TakeProfit)
            } else {
                ("-2 USD", Exit::Stop)
            };
            TargetOutcome {
                pnl: Money::from(pnl),
                commission: Money::from("0.2 USD"),
                exit,
                unit: Money::from("2 USD"),
            }
        };
        TargetRow {
            decision: FeatureRow {
                strategy_id: StrategyId::from(STRATEGY),
                features,
                ts_event: ns,
                ts_init: ns,
            },
            payoff: bracket_payoff(),
            outcomes: Outcomes {
                long: outcome(long_wins),
                short: outcome(short_wins),
            },
            settled_at: UnixNanos::from(at(time) + after),
        }
    }

    fn bracket_payoff() -> PerSide<Vec<f64>> {
        PerSide {
            long: vec![1.4, 1.1, 0.05, 0.07],
            short: vec![1.3, 1.2, 0.05, 0.08],
        }
    }

    fn hour() -> SignedDuration {
        SignedDuration::from_hours(1)
    }

    /// The decisions of the 6th. The wins at 0.1 lie outside the fit and calibration slices, and
    /// would change them if taken.
    fn rows() -> Vec<TargetRow> {
        let both = |time, p, wins, after| row_of(time, vec![p], (wins, wins), after);
        let mut rows = vec![
            both("2026-01-05T23:00:00Z", 0.1, true, hour()),
            both("2026-01-06T08:00:00Z", 0.9, true, hour()),
            both("2026-01-06T10:00:00Z", 0.9, false, hour()),
            both(
                "2026-01-06T11:30:00Z",
                0.1,
                true,
                SignedDuration::from_mins(60),
            ),
            both("2026-01-06T13:00:00Z", 0.25, false, hour()),
            both("2026-01-06T15:00:00Z", 0.75, true, hour()),
            both("2026-01-06T23:30:00Z", 0.1, true, hour()),
        ];
        let outcomes = &mut rows[4].outcomes;
        for outcome in [&mut outcomes.long, &mut outcomes.short] {
            outcome.unit = Money::from("4 USD");
        }
        rows
    }

    fn close(actual: f64, expected: f64) {
        assert!((actual - expected).abs() < 1e-4, "{actual} != {expected}");
    }

    /// The pair's calibration on `rows`: a side call of nought and the level line.
    const LINES: Ksplit = Ksplit {
        level: Line {
            alpha: -0.25,
            beta: 1.5,
        },
        side_call: Some(0.0),
    };

    #[rstest]
    fn a_train_fits_on_rows_settled_by_the_calibrations_start_and_calibrates_on_the_rest_settled_by_its_time()
     {
        let dir = tempfile::tempdir().unwrap();
        let training = training(dir.path(), config());
        let t = at("2026-01-07T00:00:00Z");

        let trained = training.train_at(t, |_, _| Ok(rows()));

        assert_eq!(
            trained,
            Trained {
                outcome: published(dir.path(), &config(), t),
                reached: Reached {
                    days: Some(days(1, 0)),
                    primary: Some(slices(2, 2, 1)),
                    ..Reached::default()
                },
            }
        );
        let model_set = model_set(dir.path(), &config(), t);
        assert_eq!(primary_of(&model_set).1, LINES);
        for side in Side::BOTH {
            let stored = side_of(&model_set, side);
            assert_eq!(stored.manifest.calibration, None, "{side:?}");
            let fake = LearnerConfig::Fake {}.load(&stored.model).unwrap();

            let payoff = bracket_payoff().of(side).clone();
            let row = |feature| [&[feature][..], &payoff].concat();
            assert_eq!(fake.predict(&row(f64::NAN)).unwrap(), 0.25, "{side:?}");
            let probes: Vec<(Vec<f64>, f64)> = stored
                .manifest
                .probes
                .iter()
                .map(|probe| (probe.row.clone(), probe.prediction))
                .collect();
            assert_eq!(probes, [(row(0.25), 0.25), (row(0.75), 0.75)], "{side:?}");
        }
    }

    #[rstest]
    fn a_prediction_on_the_calibration_slice_that_is_no_finite_number_fails_the_train() {
        let dir = tempfile::tempdir().unwrap();
        let mut rows = rows();
        rows[5].decision.features = vec![f64::INFINITY];

        let trained =
            training(dir.path(), config()).train_at(at("2026-01-07T00:00:00Z"), |_, _| Ok(rows));

        let Outcome::Failed(Failure::Error(why)) = &trained.outcome else {
            panic!("{trained:?}");
        };
        assert!(
            why.contains("long") && why.contains("inf") && why.contains("2026-01-06T15:00:00"),
            "{why}"
        );
        assert_eq!(model_sets(dir.path(), &config()), []);
    }

    #[rstest]
    fn a_calibration_that_is_no_finite_line_fails_the_train() {
        let dir = tempfile::tempdir().unwrap();
        let mut rows = rows();
        rows[4].decision.features = vec![-f64::MAX];
        rows[5].decision.features = vec![f64::MAX];

        let trained =
            training(dir.path(), config()).train_at(at("2026-01-07T00:00:00Z"), |_, _| Ok(rows));

        let Outcome::Failed(Failure::Error(why)) = &trained.outcome else {
            panic!("{trained:?}");
        };
        assert!(
            why.contains("calibration") && why.contains("not finite"),
            "{why}"
        );
        assert_eq!(model_sets(dir.path(), &config()), []);
    }

    #[rstest]
    fn a_side_whose_fit_fails_publishes_no_model_set() {
        let dir = tempfile::tempdir().unwrap();
        let sixth = "2026-01-06T00:00:00Z";
        publish_model_set(dir.path(), &config(), sixth, (0.0, 0.0));
        let mut rows = rows();
        rows[1].outcomes.short.unit = Money::from("0 USD");

        let trained =
            training(dir.path(), config()).train_at(at("2026-01-07T00:00:00Z"), |_, _| Ok(rows));

        let Outcome::Failed(Failure::Error(why)) = &trained.outcome else {
            panic!("{trained:?}");
        };
        assert!(why.contains("short") && why.contains("finite"), "{why}");
        assert_eq!(model_sets(dir.path(), &config()), [at(sixth)]);
    }

    #[rstest]
    fn a_publish_failing_publishes_no_model_set() {
        let dir = tempfile::tempdir().unwrap();
        let training = training(dir.path(), config());
        let models = models(dir.path(), &config());
        models.break_publishing();

        let trained = training.train_at(at("2026-01-07T00:00:00Z"), |_, _| Ok(rows()));

        let Outcome::Failed(Failure::Error(why)) = &trained.outcome else {
            panic!("{trained:?}");
        };
        assert!(
            why.contains(&models.directory().display().to_string()),
            "{why}"
        );
        assert_eq!(models.model_sets().unwrap(), []);
    }

    /// The short's win at 15:00 is made a loss, which the long's line never reads.
    #[rstest]
    fn a_one_sided_strategy_calibrates_its_level_line_alone_on_its_sides_r() {
        let long_only = with_margins(
            config(),
            Margins {
                long: Some(R::new(0.5)),
                short: None,
            },
        );
        let dir = tempfile::tempdir().unwrap();
        let t = at("2026-01-07T00:00:00Z");
        let mut rows = rows();
        rows[5].outcomes.short.pnl = Money::from("-2 USD");

        let trained = training(dir.path(), long_only.clone()).train_at(t, |_, _| Ok(rows));

        assert!(
            matches!(trained.outcome, Outcome::Published { .. }),
            "{trained:?}"
        );
        assert_eq!(
            primary_of(&model_set(dir.path(), &long_only, t)).1,
            Ksplit {
                side_call: None,
                ..LINES
            }
        );
    }

    #[rstest]
    fn a_train_replays_from_the_first_day_of_the_window_to_its_end() {
        let dir = tempfile::tempdir().unwrap();
        let mut replays = vec![];

        training(dir.path(), config()).train_at(at("2026-01-07T00:00:00Z"), |from, to| {
            replays.push((from, to));
            Ok(rows())
        });

        assert_eq!(
            replays,
            [(at("2026-01-06T00:00:00Z"), at("2026-01-07T00:00:00Z"))]
        );
    }

    #[rstest]
    fn a_model_set_at_the_trains_time_without_its_manifest_is_trained_again() {
        let dir = tempfile::tempdir().unwrap();
        let training = training(dir.path(), config());
        let t = at("2026-01-07T00:00:00Z");
        publish_model_set(dir.path(), &config(), "2026-01-07T00:00:00Z", (0.8, 0.8));
        models(dir.path(), &config()).drop_manifest(t);

        let trained = training.train_at(t, |_, _| Ok(rows()));

        assert!(
            trained.outcome == published(dir.path(), &config(), t),
            "{trained:?}"
        );
        let model_set = model_set(dir.path(), &config(), t);
        assert_eq!(
            side_of(&model_set, Side::Long).manifest.learner,
            LearnerConfig::Fake {}
        );
    }

    #[rstest]
    fn a_train_with_every_model_in_use_replays_nothing_and_reports_each() {
        let dir = tempfile::tempdir().unwrap();
        let training = training(dir.path(), config());
        let t = at("2026-01-07T00:00:00Z");
        publish_model_set(dir.path(), &config(), "2026-01-07T00:00:00Z", (0.5, 0.5));
        let mut replays = vec![];

        let trained = training.train_at(t, |from, to| {
            replays.push((from, to));
            Ok(rows())
        });

        assert_eq!(replays, []);
        assert_eq!(trained, Trained::from(Outcome::AlreadyPublished));
    }

    fn never() -> ModelConfig {
        ModelConfig {
            retrain: Retrain::Never,
            ..config()
        }
    }

    #[rstest]
    fn never_retrained_a_model_set_valid_before_the_train_does_not_stop_it() {
        let dir = tempfile::tempdir().unwrap();
        let training = training(dir.path(), never());
        let (sixth, seventh) = (at("2026-01-06T00:00:00Z"), at("2026-01-07T00:00:00Z"));
        publish_model_set(dir.path(), &never(), "2026-01-06T00:00:00Z", (0.5, 0.5));
        let mut replays = vec![];

        let trained = training.train_at(seventh, |from, to| {
            replays.push((from, to));
            Ok(rows())
        });

        assert_eq!(trained.outcome, published(dir.path(), &never(), seventh));
        assert_eq!(replays, [(sixth, seventh)]);
        assert_eq!(model_sets(dir.path(), &never()), [sixth, seventh]);
    }

    #[rstest]
    fn a_published_model_carries_its_schema_target_and_learner() {
        let dir = tempfile::tempdir().unwrap();
        let training = training(dir.path(), config());
        let t = at("2026-01-07T00:00:00Z");

        training.train_at(t, |_, _| Ok(rows()));

        assert_eq!(model_sets(dir.path(), &config()), [t]);
        let manifest = side_of(&model_set(dir.path(), &config(), t), Side::Long)
            .manifest
            .clone();

        assert_eq!(
            manifest.feature_names,
            [
                "mid_0",
                "take_profit_r",
                "stop_loss_r",
                "spread_r",
                "commission_r"
            ]
        );
        assert_eq!(
            manifest.fingerprint,
            blueprint(config()).fingerprint().unwrap().to_string()
        );
        assert_eq!(manifest.target, config().target);
        assert_eq!(manifest.learner, LearnerConfig::Fake {});
    }

    #[rstest]
    fn a_published_sides_baseline_is_the_training_mean_of_the_rows_it_was_fitted_and_calibrated_on()
    {
        let dir = tempfile::tempdir().unwrap();
        let t = at("2026-01-07T00:00:00Z");

        let trained = training(dir.path(), config()).train_at(t, |_, _| Ok(rows()));

        assert!(
            matches!(trained.outcome, Outcome::Published { .. }),
            "{trained:?}"
        );
        let model_set = model_set(dir.path(), &config(), t);

        for side in Side::BOTH {
            assert_eq!(
                side_of(&model_set, side).manifest.baseline,
                0.375,
                "{side:?}"
            );
        }
    }

    #[rstest]
    fn a_long_only_model_trains_no_short() {
        let dir = tempfile::tempdir().unwrap();
        let long_only = with_margins(
            config(),
            Margins {
                long: Some(R::new(0.5)),
                short: None,
            },
        );
        let training = training(dir.path(), long_only.clone());

        let trained = training.train_at(at("2026-01-07T00:00:00Z"), |_, _| Ok(rows()));

        assert!(
            matches!(trained.outcome, Outcome::Published { .. }),
            "{trained:?}"
        );
        let model_set = model_set(dir.path(), &long_only, at("2026-01-07T00:00:00Z"));
        let sides: Vec<Option<Side>> = primary_of(&model_set)
            .0
            .iter()
            .map(|model| model.manifest.side)
            .collect();
        assert_eq!(sides, [Some(Side::Long)]);
    }

    #[rstest]
    fn a_failed_replay_keeps_the_current_models() {
        let dir = tempfile::tempdir().unwrap();
        let training = training(dir.path(), config());

        let trained = training.train_at(at("2026-01-07T00:00:00Z"), |_, _| {
            anyhow::bail!("the catalog does not cover the window")
        });

        let Outcome::Failed(Failure::Error(why)) = &trained.outcome else {
            panic!("{trained:?}");
        };
        assert!(why.contains("does not cover"), "{why}");
        assert_eq!(model_sets(dir.path(), &config()), []);
    }

    #[rstest]
    fn a_calibration_slice_of_fewer_rows_than_the_minimum_fails() {
        let dir = tempfile::tempdir().unwrap();
        let training = training(dir.path(), config());
        let mut rows = rows();
        rows.drain(4..6);

        let trained = training.train_at(at("2026-01-07T00:00:00Z"), |_, _| Ok(rows));

        let Outcome::Failed(Failure::Error(why)) = &trained.outcome else {
            panic!("{trained:?}");
        };

        for fact in ["calibration slice", "0 rows", "min_rows 1"] {
            assert!(why.contains(fact), "{fact}: {why}");
        }
        assert_eq!(
            trained.reached,
            Reached {
                days: Some(days(1, 0)),
                primary: Some(slices(2, 0, 1)),
                ..Reached::default()
            }
        );
        assert_eq!(model_sets(dir.path(), &config()), []);
    }

    /// Four decisions a quarter apart from 08:00 on the 6th, each settled an hour later, the first
    /// and the last won, then the calibration slice of `rows`. The four spans cover 08:00 to 09:45
    /// once, twice, three, four, three, twice and once a quarter each, so the first and the last
    /// hold `(1 + 1/2 + 1/3 + 1/4) / 4 = 25/48` of a horizon, the middle two `17/48`, and the four
    /// `84/48 = 1.75`.
    fn overlapping() -> Vec<TargetRow> {
        let quarters = [
            ("2026-01-06T08:00:00Z", true),
            ("2026-01-06T08:15:00Z", false),
            ("2026-01-06T08:30:00Z", false),
            ("2026-01-06T08:45:00Z", true),
        ]
        .map(|(time, wins)| row_of(time, vec![f64::NAN], (wins, wins), hour()));
        quarters.into_iter().chain(rows().drain(4..6)).collect()
    }

    #[rstest]
    fn a_fit_slice_of_enough_rows_holding_too_few_horizons_fails_naming_both() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config();
        config.levels.primary.min_rows = 2;

        let trained = training(dir.path(), config.clone())
            .train_at(at("2026-01-07T00:00:00Z"), |_, _| Ok(overlapping()));

        let Outcome::Failed(Failure::Error(why)) = &trained.outcome else {
            panic!("{trained:?}");
        };

        for fact in ["fit slice", "4 rows", "1.75 horizons", "min_rows 2"] {
            assert!(why.contains(fact), "{fact}: {why}");
        }
        let Some(Slices {
            fit, calibration, ..
        }) = trained.reached.primary
        else {
            panic!("{trained:?}");
        };
        assert_eq!((fit.rows, calibration.rows), (4, 2));
        assert!((fit.horizons.as_f64() - 1.75).abs() < 1e-12, "{fit:?}");
        assert_eq!(calibration.horizons.as_f64(), 2.0);
        assert_eq!(model_sets(dir.path(), &config), []);
    }

    /// A win is 3 USD on a unit of 2, 1.5R, and a loss -1R. Unweighted, the four rows' mean is
    /// 0.25R; weighted, `(2 * 25/48 * 1.5 - 2 * 17/48) / (84/48) = 41/84`.
    #[rstest]
    fn a_side_is_fitted_on_its_fit_slice_weighted_by_each_rows_uniqueness() {
        let dir = tempfile::tempdir().unwrap();
        let t = at("2026-01-07T00:00:00Z");

        let trained = training(dir.path(), config()).train_at(t, |_, _| Ok(overlapping()));

        assert!(trained.succeeded(), "{trained:?}");
        let model_set = model_set(dir.path(), &config(), t);

        for side in Side::BOTH {
            let fake = LearnerConfig::Fake {}
                .load(&side_of(&model_set, side).model)
                .unwrap();
            let row = [&[f64::NAN][..], bracket_payoff().of(side)].concat();
            close(fake.predict(&row).unwrap(), 41.0 / 84.0);
        }
    }

    /// On `overlapping`, the four fit rows hold `84/48` horizons with weighted sum `41/48`, and
    /// the two disjoint calibration rows (`-0.5R` and `1.5R`) hold 2 horizons with sum `1`. The
    /// uniqueness-weighted baseline over both slices is `(41/48 + 48/48) / (84/48 + 96/48) =
    /// 89/180` (whereas unweighted it would be `2/6 = 1/3`).
    #[rstest]
    fn a_published_sides_baseline_is_weighted_by_uniqueness_over_its_fit_and_calibration_rows() {
        let dir = tempfile::tempdir().unwrap();
        let t = at("2026-01-07T00:00:00Z");

        let trained = training(dir.path(), config()).train_at(t, |_, _| Ok(overlapping()));

        assert!(trained.succeeded(), "{trained:?}");
        let model_set = model_set(dir.path(), &config(), t);

        for side in Side::BOTH {
            let baseline = side_of(&model_set, side).manifest.baseline;
            assert!(
                (baseline - 89.0 / 180.0).abs() < 1e-12,
                "{side:?}: {baseline}"
            );
        }
    }

    #[rstest]
    fn rows_of_other_features_are_a_schema_mismatch() {
        let dir = tempfile::tempdir().unwrap();
        let training = training(dir.path(), config());
        let wide: Vec<TargetRow> = rows()
            .into_iter()
            .map(|mut row| {
                row.decision.features.push(1.0);
                row
            })
            .collect();

        let trained = training.train_at(at("2026-01-07T02:00:00Z"), |_, _| Ok(wide));

        assert!(
            matches!(trained.outcome, Outcome::Failed(Failure::SchemaMismatch(_))),
            "{trained:?}"
        );
        assert_eq!(model_sets(dir.path(), &config()), []);
    }

    fn with_meta(window: i64) -> ModelConfig {
        let mut config = config();
        config.levels.meta = Some(level(
            window,
            NetR {
                margin: Margin::Single(R::new(0.5)),
            },
        ));
        config
    }

    /// Each side is a baseline predicting its R of `(long, short)`, left as it is by `unchanged`.
    /// If the config has a meta, a meta baseline predicting nought is published too.
    fn publish_model_set(
        dir: &Path,
        config: &ModelConfig,
        valid_from: &str,
        (long, short): (f64, f64),
    ) {
        let fingerprint = blueprint(config.clone()).fingerprint().unwrap().to_string();
        let baseline = |names: Vec<String>, side: Option<Side>, r| {
            let set = TrainingSet::new(names.len(), vec![0.5; names.len()], vec![r]).unwrap();
            let model = LearnerConfig::Baseline {}.fit(&set).unwrap();
            StoredModel {
                manifest: ModelManifest {
                    fingerprint: fingerprint.clone(),
                    feature_names: names,
                    calibration: side.is_none().then_some(Line {
                        alpha: 0.0,
                        beta: 1.0,
                    }),
                    target: config.target.clone(),
                    side,
                    learner: LearnerConfig::Baseline {},
                    baseline: r,
                    out_of_fold: None,
                    probes: vec![],
                },
                model: model.save().unwrap(),
            }
        };
        let names = features()
            .level(Level::Primary)
            .side_names(&config.target.payoff_names());
        let Label::NetR(NetR {
            margin: Margin::PerSide(margins),
        }) = config.levels.primary.label
        else {
            panic!("{config:?}");
        };
        let sides = margins
            .sides()
            .map(|(traded, _)| {
                let r = match traded {
                    Side::Long => long,
                    Side::Short => short,
                };
                baseline(names.clone(), Some(traded), r)
            })
            .collect();
        let meta = config.levels.meta.as_ref().map(|_| {
            StoredLevel::One(Box::new(baseline(
                features()
                    .level(Level::Meta)
                    .meta_names(&config.target.payoff_names()),
                None,
                0.0,
            )))
        });
        models(dir, config)
            .publish(&StoredModelSet {
                valid_from: at(valid_from),
                levels: Levels {
                    primary: StoredLevel::Pair {
                        sides,
                        calibration: unchanged(config),
                    },
                    meta,
                },
            })
            .unwrap();
    }

    fn day_meta() -> ModelConfig {
        with_meta(24)
    }

    fn never_day_meta() -> ModelConfig {
        ModelConfig {
            retrain: Retrain::Never,
            ..day_meta()
        }
    }

    /// The decisions of the 7th, for the sides as `rows` fit them (`LINES`). Below 1R the short,
    /// from 0.5R, is picked alone.
    fn decisions_of_the_seventh() -> Vec<TargetRow> {
        let short = |time, p, wins| row_of(time, vec![p], (wins, wins), hour());
        vec![
            short("2026-01-07T08:00:00Z", 0.6, true),
            short("2026-01-07T10:00:00Z", 0.6, false),
            short("2026-01-07T13:00:00Z", 0.55, false),
            short("2026-01-07T15:00:00Z", 0.65, true),
        ]
    }

    fn two_days() -> Vec<TargetRow> {
        rows()
            .into_iter()
            .chain(decisions_of_the_seventh())
            .collect()
    }

    fn at_the_eighth(
        dir: &Path,
        config: ModelConfig,
        rows: Vec<TargetRow>,
    ) -> (ModelStore, Trained, Vec<(Timestamp, Timestamp)>) {
        let models = models(dir, &config);
        let training = training(dir, config);
        let mut replays = vec![];
        let trained = training.train_at(at("2026-01-08T00:00:00Z"), |from, to| {
            replays.push((from, to));
            Ok(rows)
        });
        (models, trained, replays)
    }

    fn meta_of_the_eighth(models: &ModelStore) -> StoredModel {
        let Some(StoredLevel::One(meta)) =
            models.read(at("2026-01-08T00:00:00Z")).unwrap().levels.meta
        else {
            panic!("no meta");
        };
        *meta
    }

    /// The meta's level line, calibrated on its slice of the 7th's shorts.
    const META_LINE: Line = Line {
        alpha: -0.65,
        beta: 1.5,
    };

    #[rstest]
    #[case::retrained(day_meta())]
    #[case::never_retrained(never_day_meta())]
    fn a_train_with_a_meta_fits_its_meta_on_the_picks_of_an_out_of_fold_pair_fitted_a_meta_window_before_it(
        #[case] config: ModelConfig,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let eighth = at("2026-01-08T00:00:00Z");

        let (models, trained, _) = at_the_eighth(dir.path(), config, two_days());

        assert_eq!(
            trained.outcome,
            Outcome::Published {
                model_set: models.directory().join(eighth.to_string())
            },
            "{trained:?}"
        );
        assert_eq!(
            trained.reached,
            Reached {
                days: Some(days(2, 0)),
                primary: Some(slices(2, 2, 1)),
                out_of_fold: Some(slices(2, 2, 1)),
                meta: Some(slices(2, 2, 1)),
            }
        );
        assert_eq!(models.model_sets().unwrap(), [eighth]);
        let meta = meta_of_the_eighth(&models);
        assert_eq!(
            meta.manifest.feature_names,
            [
                &["mid_0"][..],
                &PAYOFF,
                &["picked_side", "expected_r", "signed_side_call", "level"]
            ]
            .concat()
        );
        assert_eq!(meta.manifest.side, None);
        let line = meta.manifest.calibration.unwrap();
        close(line.alpha, META_LINE.alpha);
        close(line.beta, META_LINE.beta);
        let probes: Vec<(&Vec<f64>, f64)> = meta
            .manifest
            .probes
            .iter()
            .map(|p| (&p.row, p.prediction))
            .collect();
        let [(first, at_first), (second, at_second)] = probes[..] else {
            panic!("{probes:?}");
        };
        let short_payoff = [1.3, 1.2, 0.05, 0.08];
        assert_eq!(
            (first[0], &first[1..5], first[5], first[7], at_first),
            (0.55, &short_payoff[..], -1.0, 0.0, 0.55)
        );
        close(first[6], 0.575);
        close(first[8], 0.575);
        assert_eq!(
            (second[0], &second[1..5], second[5], second[7], at_second),
            (0.65, &short_payoff[..], -1.0, 0.0, 0.65)
        );
        close(second[6], 0.725);
        close(second[8], 0.725);
        let model = LearnerConfig::Fake {}.load(&meta.model).unwrap();
        assert_eq!(
            model
                .predict(&[f64::NAN, 1.3, 1.2, 0.05, 0.08, -1.0, 0.6, 0.0, 0.6])
                .unwrap(),
            0.25
        );
    }

    /// `mid_0`, which both levels read, then `mid_1` as `declared`.
    fn with_mid_1(declared: Declared<EmaArgs>) -> Rc<FeatureSet> {
        let (tables, quotes) = (tables(), [Series::quotes(InstrumentId::from(AUD))]);
        FeatureSet::builder()
            .feature(&quotes, MID, &tables)
            .feature(&quotes, declared, &tables)
            .build()
            .unwrap()
    }

    /// `two_days` with `mid_1` at 9.
    fn two_days_with_mid_1() -> Vec<TargetRow> {
        two_days()
            .into_iter()
            .map(|mut row| {
                row.decision.features.push(9.0);
                row
            })
            .collect()
    }

    /// Trains `day_meta` at the eighth on `features`, `mid_1` declared as `declared`, returning
    /// the primary's models and the meta's.
    fn levels_trained_with(declared: Declared<EmaArgs>) -> (Vec<StoredModel>, StoredModel) {
        let dir = tempfile::tempdir().unwrap();
        let features = with_mid_1(declared);
        let models = models_on(dir.path(), Rc::clone(&features), &day_meta());
        let trained = training_on(dir.path(), features, day_meta())
            .train_at(at("2026-01-08T00:00:00Z"), |_, _| Ok(two_days_with_mid_1()));
        assert!(trained.succeeded(), "{trained:?}");
        let model_set = models.read(at("2026-01-08T00:00:00Z")).unwrap();
        (
            primary_of(&model_set).0.to_vec(),
            meta_of_the_eighth(&models),
        )
    }

    const PAYOFF: [&str; 4] = ["take_profit_r", "stop_loss_r", "spread_r", "commission_r"];

    /// The rows of each of the primary's sides: `mid_0` at a probe of the calibration slice, then
    /// `with`, then the side's payoff features.
    fn side_probes(side: Side, with: &[f64]) -> Vec<Vec<f64>> {
        [0.55, 0.65]
            .map(|mid| [&[mid][..], with, bracket_payoff().of(side)].concat())
            .to_vec()
    }

    fn probe_rows(model: &StoredModel) -> Vec<Vec<f64>> {
        model
            .manifest
            .probes
            .iter()
            .map(|p| p.row.clone())
            .collect()
    }

    /// The fake reads `mid_0` first at both levels, so the picks and fits are those without
    /// `mid_1`.
    #[rstest]
    fn a_feature_of_the_meta_alone_reaches_the_metas_manifest_and_rows_alone() {
        let (primary, meta) = levels_trained_with(MID_1.meta());

        for side in &primary {
            let traded = side.manifest.side.unwrap();
            assert_eq!(
                side.manifest.feature_names,
                [&["mid_0"][..], &PAYOFF].concat()
            );
            assert_eq!(probe_rows(side), side_probes(traded, &[]), "{traded:?}");
        }
        assert_eq!(
            meta.manifest.feature_names,
            [
                &["mid_0", "mid_1"][..],
                &PAYOFF,
                &["picked_side", "expected_r", "signed_side_call", "level"]
            ]
            .concat()
        );
        let probes: Vec<[f64; 3]> = probe_rows(&meta)
            .iter()
            .map(|row| [row[0], row[1], row[6]])
            .collect();
        assert_eq!(probes, [[0.55, 9.0, -1.0], [0.65, 9.0, -1.0]]);
        assert!(probe_rows(&meta).iter().all(|row| row.len() == 10));
    }

    #[rstest]
    fn a_feature_of_the_primary_alone_reaches_the_primarys_manifests_and_rows_alone() {
        let (primary, meta) = levels_trained_with(MID_1.primary());

        for side in &primary {
            let traded = side.manifest.side.unwrap();
            assert_eq!(
                side.manifest.feature_names,
                [&["mid_0", "mid_1"][..], &PAYOFF].concat()
            );
            assert_eq!(probe_rows(side), side_probes(traded, &[9.0]), "{traded:?}");
        }
        assert_eq!(
            meta.manifest.feature_names,
            [
                &["mid_0"][..],
                &PAYOFF,
                &["picked_side", "expected_r", "signed_side_call", "level"]
            ]
            .concat()
        );
        let probes: Vec<[f64; 2]> = probe_rows(&meta)
            .iter()
            .map(|row| [row[0], row[5]])
            .collect();
        assert_eq!(probes, [[0.55, -1.0], [0.65, -1.0]]);
        assert!(probe_rows(&meta).iter().all(|row| row.len() == 9));
    }

    #[rstest]
    fn a_metas_rows_are_its_out_of_fold_pairs_picks_over_its_window_alone() {
        let dir = tempfile::tempdir().unwrap();

        let (models, _, _) = at_the_eighth(dir.path(), day_meta(), two_days());

        assert_eq!(meta_of_the_eighth(&models).manifest.baseline, 0.25);
    }

    #[rstest]
    fn a_model_set_with_a_meta_ships_sides_fitted_at_its_time_and_its_meta_records_its_out_of_fold_pairs()
     {
        let dir = tempfile::tempdir().unwrap();
        let (models, _, _) = at_the_eighth(dir.path(), day_meta(), two_days());

        let model_set = models.read(at("2026-01-08T00:00:00Z")).unwrap();

        let calibration = primary_of(&model_set).1;
        close(calibration.level.alpha, -0.65);
        close(calibration.level.beta, 1.5);
        assert_eq!(calibration.side_call, Some(0.0));

        for side in Side::BOTH {
            let stored = side_of(&model_set, side);
            let probes: Vec<f64> = stored.manifest.probes.iter().map(|p| p.row[0]).collect();
            assert_eq!(probes, [0.55, 0.65], "{side:?}");
            assert_eq!(stored.manifest.out_of_fold, None, "{side:?}");
        }
        assert_eq!(
            meta_of_the_eighth(&models).manifest.out_of_fold,
            Some(at("2026-01-07T00:00:00Z"))
        );
    }

    /// The files under the one publish directory of the model set `valid_from`, relative to it.
    fn published_files(models: &ModelStore, valid_from: Timestamp) -> Vec<String> {
        let model_set = models.directory().join(valid_from.to_string());
        let publish = std::fs::read_dir(&model_set)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.is_dir())
            .unwrap();
        let mut files = vec![];

        for level in std::fs::read_dir(&publish).unwrap() {
            for file in std::fs::read_dir(level.unwrap().path()).unwrap() {
                let file = file.unwrap().path();
                files.push(file.strip_prefix(&publish).unwrap().display().to_string());
            }
        }
        files.sort();
        files
    }

    #[rstest]
    fn a_train_with_a_meta_publishes_a_directory_per_level_that_loads_with_its_probes() {
        let dir = tempfile::tempdir().unwrap();
        let eighth = at("2026-01-08T00:00:00Z");

        let (models, _, _) = at_the_eighth(dir.path(), day_meta(), two_days());

        assert_eq!(
            published_files(&models, eighth),
            ["meta/model.json", "primary/long.json", "primary/short.json"]
        );
        let loaded = models.swap().at(eighth, &[eighth]).map(|set| set.is_some());
        assert!(matches!(loaded, Ok(true)), "{loaded:?}");
    }

    #[rstest]
    fn a_trains_model_set_does_not_depend_on_the_model_sets_stored_before_it() {
        let (empty, stored) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        for (valid_from, rs) in [
            ("2026-01-06T00:00:00Z", (1.2, 0.0)),
            ("2026-01-07T00:00:00Z", (0.0, 0.9)),
        ] {
            publish_model_set(stored.path(), &day_meta(), valid_from, rs);
        }
        let eighth = at("2026-01-08T00:00:00Z");

        let (on_empty, _, _) = at_the_eighth(empty.path(), day_meta(), two_days());
        let (on_stored, _, _) = at_the_eighth(stored.path(), day_meta(), two_days());

        assert_eq!(
            on_stored.read(eighth).unwrap(),
            on_empty.read(eighth).unwrap()
        );
    }

    #[rstest]
    fn a_train_with_a_meta_replays_once_from_its_out_of_fold_pairs_window_to_its_time() {
        let dir = tempfile::tempdir().unwrap();

        let (_, _, replays) = at_the_eighth(dir.path(), day_meta(), two_days());

        assert_eq!(
            replays,
            [(at("2026-01-06T00:00:00Z"), at("2026-01-08T00:00:00Z"))]
        );
    }

    #[rstest]
    fn an_out_of_fold_pairs_slice_of_fewer_rows_than_the_sides_minimum_fails_the_train_naming_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut three = day_meta();
        three.levels.primary.min_rows = 3;
        let short = |time, wins| row_of(time, vec![0.6], (wins, wins), hour());
        let mut rows = two_days();
        rows.extend([
            short("2026-01-07T09:00:00Z", true),
            short("2026-01-07T14:00:00Z", false),
        ]);

        let (models, trained, _) = at_the_eighth(dir.path(), three, rows);

        let Outcome::Failed(Failure::Error(why)) = &trained.outcome else {
            panic!("{trained:?}");
        };

        for fact in [
            "out-of-fold pair",
            "2026-01-07T00:00:00Z",
            "fit slice",
            "2 rows",
            "min_rows 3",
        ] {
            assert!(why.contains(fact), "{fact}: {why}");
        }
        assert_eq!(
            trained.reached,
            Reached {
                days: Some(days(2, 0)),
                out_of_fold: Some(slices(2, 2, 3)),
                ..Reached::default()
            }
        );
        assert_eq!(models.model_sets().unwrap(), []);
    }

    /// `rows` as a time-only target has them.
    fn at_their_time(rows: Vec<TargetRow>) -> Vec<TargetRow> {
        let at_its_time = |outcome| TargetOutcome {
            exit: Exit::Time,
            unit: Money::from("1 USD"),
            ..outcome
        };
        rows.into_iter()
            .map(|row| TargetRow {
                payoff: PerSide {
                    long: vec![0.05, 0.07],
                    short: vec![0.05, 0.08],
                },
                outcomes: Outcomes {
                    long: at_its_time(row.outcomes.long),
                    short: at_its_time(row.outcomes.short),
                },
                ..row
            })
            .collect()
    }

    #[rstest]
    fn a_meta_model_on_a_time_only_target_learns_from_its_out_of_fold_pairs_trades() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = day_meta();
        config.target.spec = Target::builder()
            .limit(SignedDuration::from_hours(1))
            .atr(crate::model::targets::DEFAULT_ATR)
            .build();

        let (models, trained, _) = at_the_eighth(dir.path(), config, at_their_time(two_days()));

        assert!(
            matches!(trained.outcome, Outcome::Published { .. }),
            "{trained:?}"
        );
        let manifest = meta_of_the_eighth(&models).manifest;
        assert_eq!(manifest.baseline, 0.5);
        assert_eq!(manifest.target.spec.bracket, None);
    }

    #[rstest]
    fn a_long_only_strategy_gives_its_meta_model_buys_alone() {
        let dir = tempfile::tempdir().unwrap();
        let long_only = with_margins(
            day_meta(),
            Margins {
                long: Some(R::new(0.0)),
                short: None,
            },
        );

        let (models, _, _) = at_the_eighth(dir.path(), long_only, two_days());

        let meta = meta_of_the_eighth(&models);
        let probes: Vec<&Vec<f64>> = meta.manifest.probes.iter().map(|p| &p.row).collect();
        let [first, second] = probes[..] else {
            panic!("{probes:?}");
        };
        let long_payoff = [1.4, 1.1, 0.05, 0.07];
        assert_eq!(
            (first[0], &first[1..5], first[5], first[7]),
            (0.55, &long_payoff[..], 1.0, 0.0)
        );
        close(first[6], 0.575);
        close(first[8], 0.575);
        assert_eq!(
            (second[0], &second[1..5], second[5], second[7]),
            (0.65, &long_payoff[..], 1.0, 0.0)
        );
        close(second[6], 0.725);
        close(second[8], 0.725);
    }

    fn meta_fitting() -> Fitting {
        Fitting {
            label: Label::NetR(NetR {
                margin: Margin::Single(R::new(0.5)),
            }),
            features: features().level(Level::Meta),
            feature_names: features()
                .level(Level::Meta)
                .meta_names(&config().target.payoff_names()),
            calibration: SignedDuration::from_hours(12),
            min_rows: 1,
            learner: LearnerConfig::Fake {},
        }
    }

    /// The short's examples of `overlapping`'s decisions on the 7th: 1.5R won, -1R lost.
    #[rstest]
    fn a_meta_is_fitted_on_its_fit_slice_weighted_by_each_examples_uniqueness() {
        let example = |time, wins| {
            Example::on(
                &DatasetRow::of(&row_of(time, vec![f64::NAN], (wins, wins), hour())),
                Side::Short,
                vec![f64::NAN, 1.3, 1.2, 0.05, 0.08, -1.0, 0.65, 0.0, 0.65],
            )
        };
        let examples = vec![
            example("2026-01-07T08:00:00Z", true),
            example("2026-01-07T08:15:00Z", false),
            example("2026-01-07T08:30:00Z", false),
            example("2026-01-07T08:45:00Z", true),
            example("2026-01-07T13:00:00Z", true),
        ];

        let fitted = meta_fitting()
            .fit(
                at("2026-01-08T00:00:00Z"),
                at("2026-01-07T00:00:00Z"),
                examples,
                &mut None,
            )
            .unwrap();

        let fake = LearnerConfig::Fake {}.load(&fitted.saved).unwrap();
        close(
            fake.predict(&[f64::NAN, 1.3, 1.2, 0.05, 0.08, -1.0, 0.65, 0.0, 0.65])
                .unwrap(),
            41.0 / 84.0,
        );
    }

    /// Four overlapping fit examples (`84/48` horizons, weighted sum `41/48`) and one disjoint
    /// calibration win (`1` horizon, `1.5R = 72/48`): uniqueness-weighted baseline is
    /// `(41/48 + 72/48) / (84/48 + 48/48) = 113/132` (unweighted: `0.5`).
    #[rstest]
    fn a_metas_baseline_is_weighted_by_uniqueness_over_its_fit_and_calibration_rows() {
        let example = |time, wins| {
            Example::on(
                &DatasetRow::of(&row_of(time, vec![f64::NAN], (wins, wins), hour())),
                Side::Short,
                vec![f64::NAN, 1.3, 1.2, 0.05, 0.08, -1.0, 0.65, 0.0, 0.65],
            )
        };
        let examples = vec![
            example("2026-01-07T08:00:00Z", true),
            example("2026-01-07T08:15:00Z", false),
            example("2026-01-07T08:30:00Z", false),
            example("2026-01-07T08:45:00Z", true),
            example("2026-01-07T13:00:00Z", true),
        ];

        let fitted = meta_fitting()
            .fit(
                at("2026-01-08T00:00:00Z"),
                at("2026-01-07T00:00:00Z"),
                examples,
                &mut None,
            )
            .unwrap();

        assert!(
            (fitted.baseline - 113.0 / 132.0).abs() < 1e-12,
            "{}",
            fitted.baseline
        );
    }

    #[rstest]
    fn a_meta_prediction_on_its_calibration_slice_that_is_no_finite_number_fails_its_fit() {
        let level = meta_fitting();
        let example = |time, p| {
            Example::on(
                &DatasetRow::of(&row_of(time, vec![p], (true, true), hour())),
                Side::Short,
                vec![p, 1.3, 1.2, 0.05, 0.08, -1.0, 0.65, 0.0, 0.65],
            )
        };
        let examples = vec![
            example("2026-01-07T08:00:00Z", 0.6),
            example("2026-01-07T13:00:00Z", 0.55),
            example("2026-01-07T15:00:00Z", f64::INFINITY),
        ];

        let err = level
            .fit(
                at("2026-01-08T00:00:00Z"),
                at("2026-01-07T00:00:00Z"),
                examples,
                &mut None,
            )
            .unwrap_err();

        let why = format!("{err:#}");
        assert!(
            why.contains("meta") && why.contains("inf") && why.contains("2026-01-07T15:00:00"),
            "{why}"
        );
    }

    #[rstest]
    fn a_train_succeeds_unless_it_failed() {
        let t = at("2026-01-07T00:00:00Z");
        let published = Outcome::Published {
            model_set: PathBuf::from("models").join(t.to_string()),
        };
        let already = Outcome::AlreadyPublished;
        let failed = Outcome::Failed(Failure::Error("no short row".to_string()));

        assert!(Trained::from(published).succeeded());
        assert!(Trained::from(already).succeeded());
        assert!(!Trained::from(failed).succeeded());
    }

    #[rstest]
    #[case::published(
        Outcome::Published { model_set: PathBuf::from("models/2026-01-07T00:00:00Z") },
        &["published the model set models/2026-01-07T00:00:00Z"]
    )]
    #[case::failed(
        Outcome::Failed(Failure::Error("no short row".to_string())),
        &["failed: no short row"]
    )]
    #[case::already_published(Outcome::AlreadyPublished, &["already published"])]
    fn an_outcome_reads_as_the_model_set_published_already_published_or_the_failure(
        #[case] outcome: Outcome,
        #[case] facts: &[&str],
    ) {
        let text = outcome.to_string();

        for fact in facts {
            assert!(text.contains(fact), "{fact}: {text}");
        }
    }
}
