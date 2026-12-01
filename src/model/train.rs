//! Training at a time: turns a strategy's dataset into published models, or keeps the current ones.
//!
//! The binary's `train` uses it at one time, or at each retrain time of a span
//! (`Training::retrain_times`). Live retrains use it too. A backtest trains nothing (`walk`).
//!
//! A strategy's levels (`config::Levels`) are a primary and, if it has one, a meta
//! (`model::meta`). Each level's models follow its label's rule, and the train branches on the pair
//! of rules in one place (`Training::model_set`). The primary's per-side `margin` decides its
//! models from the sides it trades (`config::Margins::traded`), each side's realized net R
//! `Y_s = pnl_s / unit_s` taken first (`earnings::Trade::realized`), so that sides of other units
//! combine in R:
//! - Both sides: a level model regresses their mean `(Y_L + Y_S) / 2`, and a side-call model the
//!   long's less the short's, `Y_L - Y_S`. Both read one row of each decision: the primary's
//!   features (`features::LevelFeatures`), then the mean of the sides' payoff features, then the
//!   long's less the short's (`features::LevelFeatures::pair_row`). They share rows, window,
//!   folds and calibration (`calibration::Ksplit`).
//! - One side: its model regresses its `Y_s` on the primary's features, then the side's payoff
//!   features (`features::LevelFeatures::side_row`), calibrated by its level line alone.
//!
//! Each uses the names its model store checks (`store::ModelLevel::feature_names`). The meta's
//! single `margin` gives it one model.
//!
//! A `realized_vol` primary gives it one model, which regresses `y = ln(max(realized_vol /
//! base_vol, 0.1))` (`volatility::label`) on the primary's features, calibrated by its level line
//! and read with the smearing factors of the residuals of its calibrated out-of-fold predictions
//! (`volatility::Smearing`). The meta behind it picks the side with its per-side `margin`, a pair as
//! a `net_r` primary's, each row then holding the primary's forecast too
//! (`features::LevelFeatures::forecast_row`).
//!
//! A train publishes the models as one model set (`store::StoredModelSet`) valid from its time, or
//! publishes nothing. A decision uses the primary and meta of one train together.
//!
//! The schedule's plan (`schedule::Schedule::plan`) decides what a train at `t` does:
//! - If the store holds a model set valid exactly from `t`, the train keeps it and replays nothing.
//! - Otherwise it trains a model set. The primary is fitted as of `t`. The meta is fitted at `t` on
//!   the picks or passes of an out-of-fold primary, which is fitted as of `t` less the meta's
//!   window.
//!
//! The train reads nothing else from the store.
//!
//! A model fitted as of `t'` takes the rows of the window that ends at `t'`
//! (`LevelConfig::window`). It drops the rows not settled at `t'`, so no row's target reaches past
//! `t'`. The purge is the target's limit, by construction. One replay builds the dataset's missing
//! days (`Dataset::settled`).
//!
//! A level is calibrated out of fold over its whole window (`Fitting::cross_fit`):
//! - The window's rows, in time order, split into `CALIBRATION_FOLDS` contiguous folds of as many
//!   rows as can be (`folds`).
//! - The models published are fitted on the whole window, each row weighted by its uniqueness among
//!   the window's spans (`spans::Spans::uniqueness`), so they are as fresh as the train and
//!   clusters of overlapping trades do not outweigh isolated horizons.
//! - Each fold's models are fitted on the window's other rows whose trades share no time with any
//!   of the fold's, from its first decision to its last settlement, weighted by their uniqueness
//!   within that fold's training set, and predict the fold's rows. Each fold's predictions are
//!   re-based from that fold model's unweighted mean prediction over the whole window to the
//!   full-window model's unweighted mean prediction over the whole window (reading features alone,
//!   never the fold's labels), removing leave-one-fold-out base-score anti-correlation under
//!   drifting labels and aligning the calibration's center and intercept with the published models.
//! - The re-based predictions of all folds, one for each row of the window, calibrate the level
//!   unweighted, over the spans of the rows' trades (`spans::Spans`), whose Gram kernel accounts
//!   for overlap in the HC2 slope variance. A two-sided pair's level line is fitted on its level
//!   model's predictions and the sides' mean R, and its side call on its side-call model's
//!   predictions and the long's R less the short's (`calibration::Ksplit`). A one-sided pair's
//!   model is calibrated by its level line on its predictions and its label (`calibration::Line`),
//!   and a meta's by a slope centered on its mean prediction, with no intercept, on its predictions
//!   and its label (`calibration::CenteredSlope`). A volatility primary's model is calibrated by
//!   its level line, and its smearing factors are fitted on the residuals of the calibrated
//!   predictions against its label, unweighted (`volatility::Smearing`).
//!
//! There is no holdout and no gate. Out-of-sample evidence comes from a backtest
//! (`walk::WalkForward::scores`). A train fails, and publishes nothing, when:
//! - A fold's training set holds fewer independent horizons (`spans::Horizons`) than the level's
//!   minimum (`LevelConfig::min_horizons`).
//! - A level's learner refuses a training set, as Ridge refuses a window holding an infinite
//!   feature (`learner::LearnerConfig::fit`).
//! - A model predicts no finite number on a row of its window, or a calibration or a smearing
//!   factor is no finite number.
//! - A row of a `realized_vol` label lacks its columns.
//! - A model reloaded from what it saved does not predict its probes as fitted. A reader makes this
//!   check before use (`store::StoredModel`).
//!
//! Otherwise the model set publishes whole (`store::ModelStore::publish`). It holds:
//! - The primary's models: a two-sided pair's level and side-call models with their calibration,
//!   a one-sided pair's model with its level line, or a volatility model with its level line and
//!   smearing factors.
//! - Each model's baseline: the uniqueness-weighted training mean of its label on the rows of its
//!   window, and the meta's that of the R of its picks.
//! - A manifest that probes each model on rows spread across its window.
//!
//! The manifest is written last, and it makes the set visible.
//!
//! A meta's rows are the picks of an out-of-fold pair. The train fits the pair in the same train on
//! the same replay as of `t - Wm`, where `Wm` is the meta's window (`LevelConfig::window`), as a
//! train at `t - Wm` fits its primary, folds and calibration included. The pair is held to the
//! primary's minimum, so a short fold fails the train, naming the pair.
//!
//! The pair decides every row of `[t - Wm, t)` settled by `t` through the decision path, and its
//! picks come before any meta (`deciding::DecidingModels::pick_among`). It does so whatever the
//! store holds. These rows are out of sample for the pair (`meta::examples`), so the meta's own
//! folds leak nothing of the primary's fits.
//!
//! The meta regresses the residual of the realized net R of the picked side's trade over the pair's
//! `E'` of it (`earnings::Example::residual`). It is calibrated out of fold over its picks as a
//! level is, by its centered slope alone, so a decision expects the pick's `E'` plus it. Its
//! baseline is the weighted mean R of its picks, which its scores are read beside, not that of
//! their residual (`Fitting::cross_fit_meta`). It is held to its own minimum
//! (`LevelConfig::min_horizons`) and checked as the primary's models are. Its manifest records the
//! pair's time (`store::ModelManifest::out_of_fold`). The pair is not published: the model set
//! ships the primary fitted as of `t`. Every model set of a strategy with a meta holds a meta.
//!
//! Behind a volatility primary, the train fits an out-of-fold volatility primary as of `t - Wm` in
//! the same way, held to the primary's minimum and named if it fails. The decisions of `[t - Wm, t)`
//! settled by `t` that it passes (`deciding::DecidingModels::passes`, `meta::passes`) are the meta's
//! rows. The meta's pair is fitted and calibrated out of fold on them as a `net_r` primary's pair
//! is, under the meta's window and minimum, each row then the out-of-fold primary's forecast, and
//! its manifests record that primary's time. It regresses R itself, as a primary pair does: a
//! volatility primary expects no R for it to take the residual over.
//!
//! A train never errors. A failure is an outcome with its reason (`Failure`). It publishes nothing,
//! and the current model set keeps deciding. `Reached` holds the figures the train reached, whether
//! it failed or not: the days read, the rows of each window and of its smallest fold's training
//! beside the minimum, and once a level is calibrated, the rows of its window its rule picks on
//! its calibrated out-of-fold predictions, by the decision's rules (`model::report`).

use std::{fmt::Display, ops::Range, path::PathBuf};

use anyhow::Context;
use jiff::Timestamp;
use nautilus_core::UnixNanos;

use super::{
    blueprint::Stored,
    calibration::{CenteredSlope, Expected, Ksplit, Line},
    config::{Band, Label, Levels, Margin, Margins, NetR, Traded},
    dataset::{Dataset, DatasetRow, DaysRead, SchemaMismatch},
    deciding::{DecidingModels, MetaVerdict, Picked},
    earnings::Example,
    features::LevelFeatures,
    learner::{LearnerConfig, Model, TrainingSet},
    meta,
    schedule::{Fit, Fits, Plan, Schedule},
    spans::{Horizons, Span, Spans},
    store::{
        ComponentModel, LoadedModel, ModelCalibration, ModelLevel, ModelManifest, ModelRole,
        ModelStore, Pair, Probe, StoredLevel, StoredModel, StoredModelSet,
    },
    targets::{Side, TargetConfig, TargetRow},
    volatility::{self, Smearing, VolatilityForecast, VolatilityModel},
};
use crate::strategy::risk::R;

/// The number of folds a level's window is calibrated in.
pub const CALIBRATION_FOLDS: usize = 5;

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
    min_horizons: usize,
    learner: LearnerConfig,
}

/// A primary's pair fitted on its window: as a decision uses it, and as it is published.
struct PairFit {
    pair: Pair,
    stored: StoredLevel,
}

/// The decisions a meta's pair behind a volatility primary is fitted on: the forecast of each, in
/// the window's order, by the out-of-fold primary fitted as of `out_of_fold`.
#[derive(Clone, Copy)]
struct Behind<'a> {
    forecasts: &'a [VolatilityForecast],
    out_of_fold: Timestamp,
}

/// A volatility primary fitted on its window: as a decision uses it, and as it is published.
struct VolatilityFit {
    model: VolatilityModel,
    stored: StoredModel,
}

/// A fold of a window's rows: the rows it holds, and the rows its models are fitted on.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Fold {
    /// Its place among the `CALIBRATION_FOLDS`, from nought.
    index: usize,
    /// The fold's rows, a contiguous range of the window's.
    held: Range<usize>,
    /// The time from the fold's first decision to its last settlement. No row its models are
    /// fitted on has a trade open within it.
    spanned: Span,
    /// The window's rows that its models are fitted on, in time order.
    training: Vec<usize>,
}

/// A target a model of a level is fitted to over the level's window: the model's name, then its row
/// and its label on each of the window's rows, in the window's order.
#[derive(Clone, Copy)]
struct Labeled<'a> {
    name: &'a str,
    rows: &'a [Vec<f64>],
    labels: &'a [f64],
}

/// A model fitted on its whole window, with its baseline, its probes and its out-of-fold
/// predictions.
struct Refit {
    model: Model,
    baseline: f64,
    probes: Vec<Probe>,
    /// The prediction of each row of the window by its fold's model, re-based
    /// (`Fitting::cross_fit`).
    out_of_fold: Vec<f64>,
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
    /// The rows of the primary fitted as of its time.
    pub primary: Option<Rows>,
    /// The rows of the out-of-fold primary, if the strategy has a meta.
    pub out_of_fold: Option<Rows>,
    /// The rows of the meta.
    pub meta: Option<Rows>,
}

/// A slice's rows, and the independent horizons they hold (`spans::Horizons`).
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Slice {
    pub rows: usize,
    pub horizons: Horizons,
}

/// The rows and horizons of a level's window, the smallest fold's training set (by horizons), the
/// fewest horizons each fold must reach, and the window's rows the level's rule picks.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Rows {
    pub window: Slice,
    pub fold_training: Slice,
    pub min_horizons: usize,
    /// The rows of the window whose out-of-fold predictions, calibrated, the level's rule picks:
    /// a pair's when it picks a side (`Picked::among`), a meta's when it takes the trade
    /// (`MetaVerdict::of`), a volatility primary's when its band passes the forecast
    /// (`config::Band::passes`). `None` until the level's calibration is fitted and finite.
    pub picked: Option<usize>,
}

/// Why a train failed.
#[derive(Debug, Clone, PartialEq)]
pub enum Failure {
    /// The replay, the dataset, a fit, a check or the store failed, or a fold's models would be
    /// fitted on fewer rows than the minimum. Holds the error.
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
    /// Returns an error if the replay, a fit, a check or the store fails, or a fold's models would
    /// be fitted on fewer rows than their level's minimum. An error for the out-of-fold pair or the
    /// meta names it.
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
        let primary = &self.levels.primary;
        let levels = match (
            primary.label,
            self.levels.meta.as_ref().map(|meta| (meta, meta.label)),
            fits.out_of_fold,
        ) {
            (
                Label::NetR(NetR {
                    margin: Margin::PerSide(margins),
                }),
                None,
                _,
            ) => Levels {
                primary: self
                    .pair(
                        primary,
                        margins,
                        &in_fit(&rows, fits.primary),
                        None,
                        &mut reached.primary,
                    )?
                    .stored,
                meta: None,
            },
            (
                Label::NetR(NetR {
                    margin: Margin::PerSide(margins),
                }),
                Some((
                    meta,
                    Label::NetR(NetR {
                        margin: Margin::Single(margin),
                    }),
                )),
                Some(out_of_fold),
            ) => {
                let meta = self.meta(meta, margin, margins, out_of_fold, at, &rows, reached)?;
                Levels {
                    primary: self
                        .pair(
                            primary,
                            margins,
                            &in_fit(&rows, fits.primary),
                            None,
                            &mut reached.primary,
                        )?
                        .stored,
                    meta: Some(StoredLevel::One(Box::new(meta))),
                }
            }
            (
                Label::RealizedVol(label),
                Some((
                    meta,
                    Label::NetR(NetR {
                        margin: Margin::PerSide(margins),
                    }),
                )),
                Some(out_of_fold),
            ) => {
                let meta = self.picking_meta(
                    label.band,
                    (meta, margins),
                    out_of_fold,
                    at,
                    &rows,
                    reached,
                )?;
                Levels {
                    primary: StoredLevel::One(Box::new(
                        self.volatility(label.band, fits.primary, &rows, &mut reached.primary)?
                            .stored,
                    )),
                    meta: Some(meta),
                }
            }
            (primary, meta, _) => unreachable!(
                "a primary labeled {primary:?} and a meta {meta:?} are refused at load, and a \
                 train with a meta fits out of fold (`Schedule::plan`)"
            ),
        };
        self.models.publish(&StoredModelSet {
            valid_from: at,
            levels,
        })
    }

    /// Learns the meta model of `level`, which takes a trade from `margin`, at `at` from the picks
    /// on `rows` of the out-of-fold pair, whose sides trade from `margins`.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The out-of-fold pair's fit fails, naming it.
    /// - A model fails to predict.
    /// - The meta's fit or check fails, naming the meta.
    #[expect(
        clippy::too_many_arguments,
        reason = "the meta's level and rule, its pair's, and its figures"
    )]
    fn meta(
        &self,
        level: &Fitting,
        margin: R,
        margins: Margins,
        out_of_fold: Fit,
        at: Timestamp,
        rows: &[DatasetRow],
        reached: &mut Reached,
    ) -> anyhow::Result<StoredModel> {
        let primary = &self.levels.primary;
        let pair = self
            .pair(
                primary,
                margins,
                &in_fit(rows, out_of_fold),
                None,
                &mut reached.out_of_fold,
            )
            .with_context(|| format!("fitting the out-of-fold pair as of {}", out_of_fold.at))?
            .pair;
        let window = in_fit(
            rows,
            Fit {
                from: out_of_fold.at,
                at,
            },
        );
        let examples = meta::examples(&window, &level.features, |row| {
            DecidingModels::pick_among(
                &pair,
                margins,
                &primary.features,
                &row.features,
                row.payoffs(),
                None,
            )
        })
        .context("making the meta model's rows")?;
        let spans: Vec<Span> = examples
            .iter()
            .map(|example| Span {
                start: example.ts_event,
                end: example.settled_at,
            })
            .collect();
        let realized: Vec<f64> = examples.iter().map(Example::realized).collect();
        let residuals: Vec<f64> = examples.iter().map(Example::residual).collect();
        let expected: Vec<R> = examples.iter().map(|example| example.expected_r).collect();
        let rows: Vec<Vec<f64>> = examples
            .into_iter()
            .map(|example| example.features)
            .collect();
        let labeled = Labeled {
            name: ModelRole::Meta.name(),
            rows: &rows,
            labels: &residuals,
        };
        let (refit, slope) = level
            .cross_fit_meta(&spans, labeled, &realized, &mut reached.meta)
            .context("fitting the meta model")?;
        record_picks(
            &mut reached.meta,
            refit
                .out_of_fold
                .iter()
                .zip(&expected)
                .filter(|&(&prediction, &expected_r)| {
                    MetaVerdict::of(expected_r, slope.apply(prediction), margin).accepted()
                })
                .count(),
        );
        self.stored(
            level,
            &refit,
            ModelRole::Meta,
            Some(ModelCalibration::Centered(slope)),
            Some(out_of_fold.at),
        )
        .context("checking the meta model")
    }

    /// Learns the meta pair of `level`, trading the sides of `margins`, at `at` from the decisions
    /// on `rows` that the out-of-fold volatility primary passes by `band`.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The out-of-fold primary's fit fails, naming it.
    /// - A row lacks its volatility columns, or a model fails to predict.
    /// - The meta pair's fit, calibration or a model's check fails, naming the meta.
    fn picking_meta(
        &self,
        band: Band,
        (level, margins): (&Fitting, Margins),
        out_of_fold: Fit,
        at: Timestamp,
        rows: &[DatasetRow],
        reached: &mut Reached,
    ) -> anyhow::Result<StoredLevel> {
        let primary = self
            .volatility(band, out_of_fold, rows, &mut reached.out_of_fold)
            .with_context(|| format!("fitting the out-of-fold primary as of {}", out_of_fold.at))?
            .model;
        let window = in_fit(
            rows,
            Fit {
                from: out_of_fold.at,
                at,
            },
        );
        let reads = &self.levels.primary.features;
        let (passed, forecasts): (Vec<&DatasetRow>, Vec<VolatilityForecast>) =
            meta::passes(&window, |row| {
                let base_vol = row.volatility()?.base_vol;
                let (forecast, passed) =
                    DecidingModels::passes(&primary, band, &reads.row(&row.features), base_vol)?;
                Ok(passed.then_some(forecast))
            })
            .context("making the meta's rows")?
            .into_iter()
            .unzip();
        Ok(self
            .pair(
                level,
                margins,
                &passed,
                Some(Behind {
                    forecasts: &forecasts,
                    out_of_fold: out_of_fold.at,
                }),
                &mut reached.meta,
            )
            .context("fitting the meta's pair")?
            .stored)
    }

    /// Fits the primary's volatility model on the window of `fit` in `rows`, calibrates it out of
    /// fold by its level line (`Fitting::cross_fit_one`), and fits its smearing factors on the
    /// residuals of its calibrated out-of-fold predictions. Its picks are the rows of the window
    /// whose out-of-fold forecast `band` passes.
    ///
    /// # Errors
    ///
    /// Returns an error if a row lacks its volatility columns, the fit or its calibration fails, a
    /// smearing factor is no finite number, or the model fails its check.
    fn volatility(
        &self,
        band: Band,
        fit: Fit,
        rows: &[DatasetRow],
        reached: &mut Option<Rows>,
    ) -> anyhow::Result<VolatilityFit> {
        let level = &self.levels.primary;
        let window = in_fit(rows, fit);
        let columns = window
            .iter()
            .map(|row| row.volatility())
            .collect::<anyhow::Result<Vec<_>>>()?;
        let labels: Vec<f64> = columns
            .iter()
            .map(|&columns| volatility::label(columns))
            .collect();
        let rows: Vec<Vec<f64>> = window
            .iter()
            .map(|row| level.features.row(&row.features))
            .collect();
        let role = ModelRole::Volatility;
        let (refit, line) = level.cross_fit_one(
            &spans_of(&window),
            Labeled {
                name: role.name(),
                rows: &rows,
                labels: &labels,
            },
            reached,
        )?;
        let calibrated: Vec<f64> = refit
            .out_of_fold
            .iter()
            .map(|&prediction| line.apply(prediction))
            .collect();
        let smearing = Smearing::fit(
            &calibrated
                .iter()
                .copied()
                .zip(labels.iter().copied())
                .collect::<Vec<_>>(),
        )
        .context("fitting the smearing factors on the out-of-fold residuals")?;
        record_picks(
            reached,
            calibrated
                .iter()
                .zip(&columns)
                .filter(|&(&calibrated, columns)| {
                    band.passes(&VolatilityForecast::new(
                        calibrated,
                        columns.base_vol.as_f64(),
                        smearing,
                    ))
                })
                .count(),
        );
        let stored = self.stored(
            level,
            &refit,
            role,
            Some(ModelCalibration::Smeared { line, smearing }),
            None,
        )?;
        Ok(VolatilityFit {
            model: VolatilityModel::new(
                LoadedModel::new(refit.model, line, refit.baseline),
                smearing,
            ),
            stored,
        })
    }

    /// Fits the pair of `level` of the sides `margins` trade on `window`, in time order, and
    /// calibrates it out of fold (`Fitting::cross_fit_orthogonal`, `Fitting::cross_fit_one`).
    ///
    /// A meta's pair behind a volatility primary is fitted on the decisions it passes, each row then
    /// its forecast (`Behind`), and its manifests record the out-of-fold primary's time.
    ///
    /// # Errors
    ///
    /// Returns an error if the fit, its calibration or a model's check fails.
    fn pair(
        &self,
        level: &Fitting,
        margins: Margins,
        window: &[&DatasetRow],
        behind: Option<Behind>,
        reached: &mut Option<Rows>,
    ) -> anyhow::Result<PairFit> {
        let spans = spans_of(window);
        let with_forecast = |i: usize, row: Vec<f64>| match behind {
            Some(Behind { forecasts, .. }) => LevelFeatures::forecast_row(row, &forecasts[i]),
            None => row,
        };
        let out_of_fold = behind.map(|behind| behind.out_of_fold);

        match margins.traded() {
            Traded::Both => {
                let rows: Vec<Vec<f64>> = window
                    .iter()
                    .enumerate()
                    .map(|(i, row)| {
                        with_forecast(i, level.features.pair_row(&row.features, row.payoffs()))
                    })
                    .collect();
                let (means, differences): (Vec<f64>, Vec<f64>) = window
                    .iter()
                    .map(|row| {
                        let long = row.trade(Side::Long).realized();
                        let short = row.trade(Side::Short).realized();
                        (0.5 * (long + short), long - short)
                    })
                    .unzip();
                let (level_fit, side_call_fit, calibration) = level.cross_fit_orthogonal(
                    &spans,
                    Labeled {
                        name: ModelRole::Level.name(),
                        rows: &rows,
                        labels: &means,
                    },
                    Labeled {
                        name: ModelRole::SideCall.name(),
                        rows: &rows,
                        labels: &differences,
                    },
                    reached,
                )?;
                record_picks(
                    reached,
                    pair_picks(
                        level_fit
                            .out_of_fold
                            .iter()
                            .zip(&side_call_fit.out_of_fold)
                            .map(|(&level_prediction, &side_call_prediction)| {
                                calibration.apply(level_prediction, side_call_prediction)
                            }),
                        margins,
                    ),
                );
                let stored = StoredLevel::Orthogonal {
                    level: Box::new(self.stored(
                        level,
                        &level_fit,
                        ModelRole::Level,
                        None,
                        out_of_fold,
                    )?),
                    side_call: Box::new(self.stored(
                        level,
                        &side_call_fit,
                        ModelRole::SideCall,
                        None,
                        out_of_fold,
                    )?),
                    calibration,
                };
                Ok(PairFit {
                    pair: Pair::Orthogonal {
                        level: ComponentModel::new(level_fit.model, level_fit.baseline),
                        side_call: ComponentModel::new(side_call_fit.model, side_call_fit.baseline),
                        calibration,
                    },
                    stored,
                })
            }
            Traded::One(side) => {
                let rows: Vec<Vec<f64>> = window
                    .iter()
                    .enumerate()
                    .map(|(i, row)| {
                        with_forecast(
                            i,
                            level
                                .features
                                .side_row(&row.features, row.payoffs().of(side)),
                        )
                    })
                    .collect();
                let labels: Vec<f64> = window
                    .iter()
                    .map(|row| row.trade(side).realized())
                    .collect();
                let role = ModelRole::of(side);
                let (refit, line) = level.cross_fit_one(
                    &spans,
                    Labeled {
                        name: role.name(),
                        rows: &rows,
                        labels: &labels,
                    },
                    reached,
                )?;
                record_picks(
                    reached,
                    pair_picks(
                        refit.out_of_fold.iter().map(|&prediction| Expected {
                            level: line.apply(prediction),
                            side_call: 0.0,
                            level_z: line.z(prediction),
                            side_call_z: 0.0,
                        }),
                        margins,
                    ),
                );
                let stored = StoredLevel::One(Box::new(self.stored(
                    level,
                    &refit,
                    role,
                    Some(ModelCalibration::Line(line)),
                    out_of_fold,
                )?));
                Ok(PairFit {
                    pair: Pair::OneSide {
                        side,
                        model: LoadedModel::new(refit.model, line, refit.baseline),
                    },
                    stored,
                })
            }
        }
    }

    /// Returns `refit`, the model of `role` of `level`, as published with its own `calibration`,
    /// if it has one, and the time of the out-of-fold primary it learned from, if a meta's, checked
    /// as a reader checks it (`StoredModel::checked`).
    ///
    /// # Errors
    ///
    /// Returns an error if the model cannot be saved or fails its check.
    fn stored(
        &self,
        level: &Fitting,
        refit: &Refit,
        role: ModelRole,
        calibration: Option<ModelCalibration>,
        out_of_fold: Option<Timestamp>,
    ) -> anyhow::Result<StoredModel> {
        let fingerprint = self.dataset.fingerprint().to_string();
        let stored = StoredModel {
            manifest: ModelManifest {
                fingerprint: fingerprint.clone(),
                feature_names: level.feature_names.clone(),
                target: self.target.clone(),
                role,
                learner: level.learner.clone(),
                calibration,
                baseline: refit.baseline,
                out_of_fold,
                probes: refit.probes.clone(),
            },
            model: refit.model.save()?,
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
            min_horizons: config.min_horizons,
            learner: config.learner.clone(),
        }
    }

    /// Fits the model of `labeled` on its window, as `cross_fit` does, and its level line on its
    /// out-of-fold predictions and its labels (`Line::fit`).
    ///
    /// # Errors
    ///
    /// Returns an error if `cross_fit` fails, or the line cannot be fitted or is not finite.
    fn cross_fit_one(
        &self,
        spans: &[Span],
        labeled: Labeled,
        reached: &mut Option<Rows>,
    ) -> anyhow::Result<(Refit, Line)> {
        let ([refit], window) = self.cross_fit(spans, [labeled], reached)?;
        let line = Line::fit(&refit.out_of_fold, labeled.labels, &window)
            .context("calibrating on the out-of-fold predictions")?;
        finite(line, &[line.alpha, line.beta, line.center, line.scale])?;
        Ok((refit, line))
    }

    /// Fits the meta model of `labeled`, each pick's residual over the out-of-fold pair's `E'`, on
    /// its window, as `cross_fit` does, and its slope on its out-of-fold predictions and its
    /// labels, centered on its mean prediction with no intercept (`CenteredSlope::fit`). Its
    /// baseline is the uniqueness-weighted mean of `realized`, its picks' R, which its scores are
    /// read beside, not that of their residual.
    ///
    /// # Errors
    ///
    /// Returns an error if `cross_fit` fails, or the slope cannot be fitted or is not finite.
    fn cross_fit_meta(
        &self,
        spans: &[Span],
        labeled: Labeled,
        realized: &[f64],
        reached: &mut Option<Rows>,
    ) -> anyhow::Result<(Refit, CenteredSlope)> {
        let ([mut refit], window) = self.cross_fit(spans, [labeled], reached)?;
        let slope = CenteredSlope::fit(&refit.out_of_fold, labeled.labels, &window)
            .context("calibrating on the out-of-fold predictions")?;
        finite(slope, &[slope.center, slope.beta, slope.scale])?;
        let rows: Vec<usize> = (0..spans.len()).collect();
        refit.baseline = self.baseline(
            &Labeled {
                labels: realized,
                ..labeled
            },
            &rows,
            &window.uniqueness(),
        )?;
        Ok((refit, slope))
    }

    /// Fits a two-sided pair's models of `level`, the sides' mean R, and `side_call`, the long's
    /// R less the short's, on their window, as `cross_fit` does, and calibrates them on their
    /// out-of-fold predictions and labels: the level by a line (`Line::fit`), the side call by a
    /// slope centered on its mean prediction (`CenteredSlope::fit`).
    ///
    /// # Errors
    ///
    /// Returns an error if `cross_fit` fails, or the calibration cannot be fitted or is not finite.
    fn cross_fit_orthogonal(
        &self,
        spans: &[Span],
        level: Labeled,
        side_call: Labeled,
        reached: &mut Option<Rows>,
    ) -> anyhow::Result<(Refit, Refit, Ksplit)> {
        let ([level_fit, side_call_fit], window) =
            self.cross_fit(spans, [level, side_call], reached)?;
        let calibration = Line::fit(&level_fit.out_of_fold, level.labels, &window)
            .and_then(|level| {
                let side_call =
                    CenteredSlope::fit(&side_call_fit.out_of_fold, side_call.labels, &window)?;
                Ok(Ksplit { level, side_call })
            })
            .context("calibrating on the out-of-fold predictions")?;
        let Ksplit { level, side_call } = calibration;
        finite(
            calibration,
            &[
                level.alpha,
                level.beta,
                level.center,
                level.scale,
                side_call.center,
                side_call.beta,
                side_call.scale,
            ],
        )?;
        Ok((level_fit, side_call_fit, calibration))
    }

    /// Fits the level's models on their window and predicts each row out of fold.
    ///
    /// The window's rows are in time order, row `i` spanning `spans[i]`, and `series` holds a model
    /// for each target, with its row and its label on each of them. Each model is fitted on the
    /// whole window first, weighted by the window's span uniqueness (`Spans::uniqueness`), giving
    /// its published fit, its weighted baseline, its probes spread across the window, and its
    /// unweighted mean prediction over the window (`full_mean`). For each fold (`folds`), each
    /// model is fitted on the fold's training rows weighted by uniqueness within that fold's
    /// training spans, and evaluated on every row of the window (reading features alone) to obtain
    /// its unweighted window mean (`fold_mean`); each held row's prediction is re-based by
    /// `pred - fold_mean + full_mean` so leave-one-fold-out drift shifts do not anti-correlate
    /// with held labels. Those re-based predictions, one for each row, are each model's out of
    /// fold, which its caller calibrates unweighted over the window's spans, returned beside the
    /// models.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - A fold's training set holds fewer independent horizons than the minimum (`ensure_rows`).
    /// - A label is no finite number, or the learner fails, naming the model and the fold.
    /// - A model predicts no finite number on a row of its window.
    fn cross_fit<const N: usize>(
        &self,
        spans: &[Span],
        series: [Labeled; N],
        reached: &mut Option<Rows>,
    ) -> anyhow::Result<([Refit; N], Spans)> {
        debug_assert!(
            series
                .iter()
                .all(|labeled| labeled.rows.len() == spans.len()
                    && labeled.labels.len() == spans.len()),
            "a row and a label of each series for each span"
        );
        let window_spans = Spans::new(spans.iter().copied());
        let window_weights = window_spans.uniqueness();
        let folds = folds(spans);
        let fold_weights: Vec<Vec<f64>> = folds
            .iter()
            .map(|fold| Spans::new(fold.training.iter().map(|&j| spans[j])).uniqueness())
            .collect();
        self.ensure_rows(&window_weights, &folds, &fold_weights, reached)?;
        let window: Vec<usize> = (0..spans.len()).collect();
        let mut models = Vec::with_capacity(N);
        let mut full_means = Vec::with_capacity(N);

        for labeled in &series {
            let name = labeled.name;
            let fitted = self
                .fit_model(labeled, &window, &window_weights)
                .with_context(|| format!("fitting the {name} model on its window"))?;
            let predictions = window_predictions(&fitted, labeled, spans)?;
            full_means.push(mean_prediction(&predictions));
            let probes = spread(labeled.rows.len())
                .map(|i| Probe {
                    row: labeled.rows[i].clone(),
                    prediction: predictions[i],
                })
                .collect();
            models.push(Refit {
                baseline: self.baseline(labeled, &window, &window_weights)?,
                model: fitted,
                probes,
                out_of_fold: vec![0.0; spans.len()],
            });
        }

        for (fold, weights) in folds.iter().zip(&fold_weights) {
            for ((labeled, &full_mean), refit) in series.iter().zip(&full_means).zip(&mut models) {
                let fitted = self
                    .fit_model(labeled, &fold.training, weights)
                    .with_context(|| {
                        format!(
                            "fitting the {} model of fold {} of {CALIBRATION_FOLDS}",
                            labeled.name,
                            fold.index + 1
                        )
                    })?;
                let predictions = window_predictions(&fitted, labeled, spans)?;
                let fold_mean = mean_prediction(&predictions);

                for i in fold.held.clone() {
                    refit.out_of_fold[i] = if fold_mean == full_mean {
                        predictions[i]
                    } else {
                        (predictions[i] - fold_mean) + full_mean
                    };
                }
            }
        }
        let Ok(models) = <[Refit; N]>::try_from(models) else {
            unreachable!("a model fitted for each of the {N} series")
        };
        Ok((models, window_spans))
    }

    /// Refuses folds whose training sets hold fewer independent horizons than the level's minimum,
    /// naming the fold, its rows, its horizons, the purged span and the minimum. A window of no row
    /// is refused as one fitting none.
    ///
    /// The window's rows and horizons, and those of the fold holding the fewest horizons, go in
    /// `reached` first, refused or not.
    ///
    /// # Errors
    ///
    /// Returns an error if a fold's training set holds fewer horizons than the minimum.
    fn ensure_rows(
        &self,
        window_weights: &[f64],
        folds: &[Fold],
        fold_weights: &[Vec<f64>],
        reached: &mut Option<Rows>,
    ) -> anyhow::Result<()> {
        let min_horizons = self.min_horizons;
        let window = Slice {
            rows: window_weights.len(),
            horizons: Horizons::of(window_weights),
        };
        let fold_slices: Vec<Slice> = fold_weights
            .iter()
            .map(|weights| Slice {
                rows: weights.len(),
                horizons: Horizons::of(weights),
            })
            .collect();
        let fold_training = fold_slices
            .iter()
            .copied()
            .min_by(|a, b| {
                a.horizons
                    .as_f64()
                    .total_cmp(&b.horizons.as_f64())
                    .then_with(|| a.rows.cmp(&b.rows))
            })
            .unwrap_or_default();
        *reached = Some(Rows {
            window,
            fold_training,
            min_horizons,
            picked: None,
        });
        anyhow::ensure!(
            !folds.is_empty(),
            "no row in the window, fewer than min_horizons {min_horizons}"
        );

        for (fold, slice) in folds.iter().zip(&fold_slices) {
            anyhow::ensure!(
                slice.horizons.reach(min_horizons),
                "{} rows to fit fold {} of {CALIBRATION_FOLDS} on, those of the window \
                 settled by {} or decided from {}, hold {} horizons, fewer than min_horizons \
                 {min_horizons}",
                slice.rows,
                fold.index + 1,
                fold.spanned.start.to_rfc3339(),
                fold.spanned.end.to_rfc3339(),
                slice.horizons
            );
        }
        Ok(())
    }

    /// Fits the level's learner on the rows `training` of `labeled`, in that order, weighted by
    /// `weights`, as every model of the level is fitted.
    ///
    /// # Errors
    ///
    /// Returns an error if a label is no finite number, or the learner fails.
    fn fit_model(
        &self,
        labeled: &Labeled,
        training: &[usize],
        weights: &[f64],
    ) -> anyhow::Result<Model> {
        self.learner
            .fit(&self.training_set(labeled, training, weights)?)
    }

    /// Returns the uniqueness-weighted mean label of the rows `training` of `labeled`, which the
    /// baseline learner predicts on any row.
    ///
    /// # Errors
    ///
    /// Returns an error if a label is no finite number, or the learner fails.
    fn baseline(
        &self,
        labeled: &Labeled,
        training: &[usize],
        weights: &[f64],
    ) -> anyhow::Result<f64> {
        LearnerConfig::Baseline {}
            .fit(&self.training_set(labeled, training, weights)?)?
            .predict(&labeled.rows[training[0]])
    }

    fn training_set(
        &self,
        labeled: &Labeled,
        training: &[usize],
        weights: &[f64],
    ) -> anyhow::Result<TrainingSet> {
        TrainingSet::weighted(
            self.feature_names.len(),
            training
                .iter()
                .flat_map(|&i| labeled.rows[i].iter().copied())
                .collect(),
            training.iter().map(|&i| labeled.labels[i]).collect(),
            weights.to_vec(),
        )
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

/// Returns how many of the rows of `expected`, a pair's calibrated expectations, pick a side
/// that `margins` trades (`Picked::among`).
fn pair_picks(expected: impl Iterator<Item = Expected>, margins: Margins) -> usize {
    expected
        .filter(|&expected| Picked::among(expected, margins).is_some())
        .count()
}

/// Records `picked` in `reached`, the rows of a level that `Fitting::ensure_rows` recorded before
/// the level's calibration.
fn record_picks(reached: &mut Option<Rows>, picked: usize) {
    let Some(rows) = reached else {
        unreachable!("a level's rows are recorded before it is calibrated")
    };
    rows.picked = Some(picked);
}

/// Evaluates `fitted` on every row of `labeled`, row `i` spanning `spans[i]`, checking that each
/// prediction is finite.
fn window_predictions(
    fitted: &Model,
    labeled: &Labeled,
    spans: &[Span],
) -> anyhow::Result<Vec<f64>> {
    labeled
        .rows
        .iter()
        .zip(spans)
        .map(|(row, span)| finite_prediction(fitted.predict(row)?, labeled.name, span.start))
        .collect()
}

/// The unweighted mean of `predictions`, exact when every prediction is identical to the bit so
/// constant models re-base to zero deviation without summation rounding.
fn mean_prediction(predictions: &[f64]) -> f64 {
    let first = predictions[0];
    if predictions.iter().all(|&prediction| prediction == first) {
        return first;
    }
    #[allow(clippy::cast_precision_loss, reason = "a count of rows")]
    let count = predictions.len() as f64;
    predictions.iter().sum::<f64>() / count
}

/// Returns `prediction` if it is finite.
///
/// `prediction` is the `model`'s on the row of `ts_event`.
///
/// # Errors
///
/// Returns an error if `prediction` is not finite.
fn finite_prediction(prediction: f64, model: &str, ts_event: UnixNanos) -> anyhow::Result<f64> {
    anyhow::ensure!(
        prediction.is_finite(),
        "the {model} model predicts {prediction} on the row of {}",
        ts_event.to_rfc3339()
    );
    Ok(prediction)
}

/// Returns `calibration` if each of its `values` is finite.
///
/// # Errors
///
/// Returns an error if a value is not finite, naming `calibration`.
fn finite<T: std::fmt::Debug>(calibration: T, values: &[f64]) -> anyhow::Result<T> {
    anyhow::ensure!(
        values.iter().all(|value| value.is_finite()),
        "the calibration {calibration:?} is not finite"
    );
    Ok(calibration)
}

/// The span of each of `window`'s rows, from its decision to its settlement.
fn spans_of(window: &[&DatasetRow]) -> Vec<Span> {
    window
        .iter()
        .map(|row| Span {
            start: row.ts_event,
            end: row.settled_at,
        })
        .collect()
}

fn in_fit(rows: &[DatasetRow], Fit { from, at }: Fit) -> Vec<&DatasetRow> {
    let (start, end) = (UnixNanos::from(from), UnixNanos::from(at));
    rows.iter()
        .filter(|row| start <= row.ts_event && row.ts_event < end && row.settled_at <= end)
        .collect()
}

/// Splits a window's rows, each `Span` of `spans` in time order, into `CALIBRATION_FOLDS`
/// contiguous folds, fold `k` holding the rows from `k n / K` up to `(k + 1) n / K`, rounded down.
/// A fold of no row, of a window of fewer rows than folds, is left out.
///
/// A fold's models are fitted on the rows outside it settled by its first decision or decided from
/// its last settlement on, so that no row they are fitted on shares time with a row they predict.
fn folds(spans: &[Span]) -> Vec<Fold> {
    let n = spans.len();
    (0..CALIBRATION_FOLDS)
        .map(|index| {
            (
                index,
                index * n / CALIBRATION_FOLDS..(index + 1) * n / CALIBRATION_FOLDS,
            )
        })
        .filter(|(_, held)| !held.is_empty())
        .map(|(index, held)| {
            let first = held
                .clone()
                .map(|i| spans[i].start)
                .min()
                .unwrap_or_default();
            let last = held.clone().map(|i| spans[i].end).max().unwrap_or_default();
            let training = (0..n)
                .filter(|j| !held.contains(j))
                .filter(|&j| {
                    let Span { start, end } = spans[j];
                    if start == end {
                        end < first || start > last
                    } else {
                        end <= first || start >= last
                    }
                })
                .collect();
            Fold {
                index,
                held,
                spanned: Span {
                    start: first,
                    end: last,
                },
                training,
            }
        })
        .collect()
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
        types::{Currency, Money},
    };
    use rstest::rstest;
    use rust_decimal::Decimal;

    use super::*;
    use crate::{
        backtest::Commission,
        model::{
            blueprint::ModelBlueprint,
            config::{Level, LevelConfig, Margins, ModelConfig, RealizedVolLabel, SideMargin},
            dataset::DatasetVenue,
            decide::{DecisionRule, FeatureRow},
            deciding::testing::UNCHANGED,
            features::{FeatureSet, LevelFeatures},
            learner::{
                LearnerConfig, LightGbmConfig, LightGbmObjective, PerpetualConfig,
                PerpetualObjective, RidgeConfig,
            },
            schedule::Retrain,
            store::{LoadedLevel, ModelStore},
            targets::{
                BracketSpec, Distance, Exit, Outcome as TargetOutcome, Outcomes, PerSide,
                RealizedVolColumns, Target, TargetRow,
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
    /// from 0.5R. On rows whose sides realize alike the fake's side call is nought, so the sides
    /// tie where both clear their margins, and between 0.5R and 1R one side clears alone.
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
                            long: Some(SideMargin::AtLeast(R::new(1.0))),
                            short: Some(SideMargin::AtLeast(R::new(0.5))),
                        }),
                    },
                ),
                meta: None,
            })
            .build()
    }

    /// A level labeled with the net R `rule`, its window `window` hours.
    fn level(window: i64, rule: NetR) -> LevelConfig {
        LevelConfig::builder()
            .label(Label::NetR(rule))
            .window(SignedDuration::from_hours(window))
            .min_horizons(1)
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

    /// A level's rows of disjoint spans, and the window's rows `picked`, if it was calibrated.
    fn counted(
        window: usize,
        fold_training: usize,
        min_horizons: usize,
        picked: Option<usize>,
    ) -> Rows {
        let disjoint = |rows| Slice {
            rows,
            horizons: Horizons::of(&vec![1.0; rows]),
        };
        Rows {
            window: disjoint(window),
            fold_training: disjoint(fold_training),
            min_horizons,
            picked,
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

    /// The two-sided primary's level and side-call models and their calibration.
    fn pair_of(model_set: &StoredModelSet) -> (&StoredModel, &StoredModel, Ksplit) {
        let StoredLevel::Orthogonal {
            level,
            side_call,
            calibration,
        } = &model_set.levels.primary
        else {
            panic!("{model_set:?}");
        };
        (level, side_call, *calibration)
    }

    /// The one-sided primary's model.
    fn one_of(model_set: &StoredModelSet) -> &StoredModel {
        let StoredLevel::One(model) = &model_set.levels.primary else {
            panic!("{model_set:?}");
        };
        model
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
            volatility: None,
        }
    }

    fn bracket_payoff() -> PerSide<Vec<f64>> {
        PerSide {
            long: vec![1.4, 1.1, 0.05, 0.07],
            short: vec![1.3, 1.2, 0.05, 0.08],
        }
    }

    /// A two-sided primary's payoff features of `bracket_payoff`, as doubles: the sides' means,
    /// `(long + short) / 2`, then the long's less the short's.
    const PAIR_PAYOFF: [f64; 8] = [
        1.35,
        1.15,
        0.05,
        0.075_000_000_000_000_01,
        0.099_999_999_999_999_87,
        -0.099_999_999_999_999_87,
        0.0,
        -0.009_999_999_999_999_995,
    ];

    /// A two-sided primary's row of `mid_0`, then `with`, then `PAIR_PAYOFF`.
    fn pair_row(mid: f64, with: &[f64]) -> Vec<f64> {
        [&[mid][..], with, &PAIR_PAYOFF].concat()
    }

    fn hour() -> SignedDuration {
        SignedDuration::from_hours(1)
    }

    /// The decisions of the 6th. In the window of a train at the 7th, each side's R is
    /// `5 mid_0 - 1.5` to the rounding: 1.5 at 0.6, -1 at 0.1 and, its unit twice the others',
    /// -0.5 at 0.2. Its mean R is 0.6 and its mean `mid_0` 0.42. The wins at 0.1, the first
    /// decided before the window and the last settled after it, would break that line if taken.
    fn rows() -> Vec<TargetRow> {
        let both = |time, p, wins| row_of(time, vec![p], (wins, wins), hour());
        let mut rows = vec![
            both("2026-01-05T23:00:00Z", 0.1, true),
            both("2026-01-06T08:00:00Z", 0.6, true),
            both("2026-01-06T10:00:00Z", 0.1, false),
            both("2026-01-06T11:30:00Z", 0.6, true),
            both("2026-01-06T13:00:00Z", 0.2, false),
            both("2026-01-06T15:00:00Z", 0.6, true),
            both("2026-01-06T23:30:00Z", 0.1, true),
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

    /// The level line on the window of `rows`, which the fake predicts out of fold as it does in:
    /// the line `R = 5 C - 1.5`, which a fit with no noise keeps whole.
    fn assert_lines(line: Line) {
        close(line.alpha, -1.5);
        close(line.beta, 5.0);
    }

    /// A side call of nought, on sides realizing alike on every row: the fake's `D` is the row's
    /// `mid_0`, centered on its mean over the window, `center`.
    fn assert_no_side_call(slope: CenteredSlope, center: f64) {
        assert_eq!(slope.beta, 0.0, "{slope:?}");
        close(slope.center, center);
    }

    /// The fake predicts the mean label of the rows it was fitted on where `mid_0` is missing: the
    /// level model 0.6, the whole window's mean R, and the side-call model nought, each row's sides
    /// realizing alike. With no side call the sides tie at every row, so the pair picks none.
    #[rstest]
    fn a_train_calibrates_on_its_windows_rows_out_of_fold_and_publishes_models_fitted_on_all_of_them()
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
                    primary: Some(counted(5, 4, 1, Some(0))),
                    ..Reached::default()
                },
            }
        );
        let model_set = model_set(dir.path(), &config(), t);
        let (level, side_call, calibration) = pair_of(&model_set);
        assert_lines(calibration.level);
        assert_no_side_call(calibration.side_call, 0.42);
        for (stored, mean) in [(level, 0.6), (side_call, 0.0)] {
            assert_eq!(
                stored.manifest.calibration, None,
                "{:?}",
                stored.manifest.role
            );
            let fake = LearnerConfig::Fake {}.load(&stored.model).unwrap();

            close(fake.predict(&pair_row(f64::NAN, &[])).unwrap(), mean);
        }
    }

    /// A baseline learner on 37 drifting rows (unequal folds and non-exact decimal means) re-bases
    /// every fold's constant prediction to the full-window baseline, fitting no slope: the level is
    /// the window's mean R, and the side call is centered on the window's mean difference.
    #[rstest]
    fn a_baseline_learner_on_drifting_labels_fits_no_slope_and_centers_on_its_window_difference() {
        let dir = tempfile::tempdir().unwrap();
        let mut baseline_config = config();
        baseline_config.levels.primary.learner = LearnerConfig::Baseline {};
        baseline_config.levels.primary.window = SignedDuration::from_hours(48);
        let start = at("2026-01-06T00:00:00Z");
        let end = at("2026-01-08T00:00:00Z");
        let usd = Currency::USD();
        let outcome = |r: f64| TargetOutcome {
            pnl: Money::new(r * 100.0, usd),
            commission: Money::new(0.0, usd),
            exit: Exit::Time,
            unit: Money::new(100.0, usd),
        };
        let count = 37_usize;
        let rows: Vec<TargetRow> = (0..count)
            .map(|i| {
                let t = start + SignedDuration::from_hours(i64::try_from(i).unwrap());
                let ns = UnixNanos::from(t);
                let (long_r, short_r) = if i < 20 { (0.6, -0.4) } else { (-0.3, 0.5) };
                TargetRow {
                    decision: FeatureRow {
                        strategy_id: StrategyId::from(STRATEGY),
                        features: vec![0.1],
                        ts_event: ns,
                        ts_init: ns,
                    },
                    payoff: bracket_payoff(),
                    outcomes: Outcomes {
                        long: outcome(long_r),
                        short: outcome(short_r),
                    },
                    settled_at: UnixNanos::from(t + SignedDuration::from_mins(30)),
                    volatility: None,
                }
            })
            .collect();
        let expected_long = (20.0 * 0.6 + 17.0 * -0.3) / 37.0;
        let expected_short = (20.0 * -0.4 + 17.0 * 0.5) / 37.0;
        let expected_mean_r = f64::midpoint(expected_long, expected_short);

        let trained = training(dir.path(), baseline_config.clone()).train_at(end, |_, _| Ok(rows));

        assert!(trained.succeeded(), "{trained:?}");
        let model_set = model_set(dir.path(), &baseline_config, end);
        let calibration = pair_of(&model_set).2;
        assert_eq!(calibration.level.beta, 0.0);
        assert!(
            (calibration.level.alpha - expected_mean_r).abs() < 1e-12,
            "{} != {expected_mean_r}",
            calibration.level.alpha
        );
        let side_call = calibration.side_call;
        assert_eq!(side_call.beta, 0.0);
        assert!(
            (side_call.center - (expected_long - expected_short)).abs() < 1e-12,
            "{} != {}",
            side_call.center,
            expected_long - expected_short
        );
    }

    /// A reversing drift over the window (`+0.5` in the first half, `-0.5` in the second) with a
    /// genuine signal (`ic = 0.14`) would inject negative leave-one-fold-out covariance into `D`
    /// without fold re-basing and zero out `beta_D`. Re-basing each fold's predictions to the
    /// full-window model's mean preserves a positive side-call slope.
    #[rstest]
    fn a_reversing_drift_over_the_window_preserves_the_side_calls_positive_slope() {
        let dir = tempfile::tempdir().unwrap();
        let mut lgbm_config = config();
        lgbm_config.levels.primary.learner =
            LearnerConfig::LightGbm(LightGbmConfig::builder().build());
        lgbm_config.levels.primary.window = SignedDuration::from_hours(24 * 12);
        let start = at("2026-01-01T00:00:00Z");
        let end = at("2026-01-13T00:00:00Z");
        let mut rng = fastrand::Rng::with_seed(42);
        let mut normal = || {
            let (u, v) = (1.0 - rng.f64(), rng.f64());
            (-2.0 * u.ln()).sqrt() * (std::f64::consts::TAU * v).cos()
        };
        let usd = Currency::USD();
        let outcome = |r: f64| TargetOutcome {
            pnl: Money::new(r * 100.0, usd),
            commission: Money::new(0.0, usd),
            exit: Exit::Time,
            unit: Money::new(100.0, usd),
        };
        let count = 1000_usize;
        let ic = 0.14_f64;
        let rows: Vec<TargetRow> = (0..count)
            .map(|i| {
                let t = start + SignedDuration::from_mins(15 * i64::try_from(i).unwrap());
                let ns = UnixNanos::from(t);
                let x = normal();
                let noise = normal();
                let drift = if i < count / 2 { 0.5 } else { -0.5 };
                let m = ic.mul_add(x, (1.0 - ic * ic).sqrt() * noise) + drift;
                TargetRow {
                    decision: FeatureRow {
                        strategy_id: StrategyId::from(STRATEGY),
                        features: vec![x],
                        ts_event: ns,
                        ts_init: ns,
                    },
                    payoff: bracket_payoff(),
                    outcomes: Outcomes {
                        long: outcome(m - 0.05),
                        short: outcome(-m - 0.05),
                    },
                    settled_at: UnixNanos::from(t + SignedDuration::from_mins(15)),
                    volatility: None,
                }
            })
            .collect();

        let trained = training(dir.path(), lgbm_config.clone()).train_at(end, |_, _| Ok(rows));

        assert!(trained.succeeded(), "{trained:?}");
        let model_set = model_set(dir.path(), &lgbm_config, end);
        let side_call = pair_of(&model_set).2.side_call;
        assert!(side_call.beta > 0.3, "{side_call:?}");
    }

    /// The window's 5 rows are fewer than the probes, so each is one.
    #[rstest]
    fn a_published_models_probes_are_rows_across_its_window_predicted_by_it() {
        let dir = tempfile::tempdir().unwrap();
        let t = at("2026-01-07T00:00:00Z");

        training(dir.path(), config()).train_at(t, |_, _| Ok(rows()));

        let model_set = model_set(dir.path(), &config(), t);
        let (level, side_call, _) = pair_of(&model_set);

        for stored in [level, side_call] {
            let probes: Vec<(Vec<f64>, f64)> = stored
                .manifest
                .probes
                .iter()
                .map(|probe| (probe.row.clone(), probe.prediction))
                .collect();
            let expected: Vec<(Vec<f64>, f64)> = [0.6, 0.1, 0.6, 0.2, 0.6]
                .into_iter()
                .map(|mid| (pair_row(mid, &[]), mid))
                .collect();
            assert_eq!(probes, expected, "{:?}", stored.manifest.role);
        }
    }

    #[rstest]
    fn an_out_of_fold_prediction_that_is_no_finite_number_fails_the_train() {
        let dir = tempfile::tempdir().unwrap();
        let mut rows = rows();
        rows[5].decision.features = vec![f64::INFINITY];

        let trained =
            training(dir.path(), config()).train_at(at("2026-01-07T00:00:00Z"), |_, _| Ok(rows));

        let Outcome::Failed(Failure::Error(why)) = &trained.outcome else {
            panic!("{trained:?}");
        };
        assert!(
            why.contains("level") && why.contains("inf") && why.contains("2026-01-06T15:00:00"),
            "{why}"
        );
        assert_eq!(model_sets(dir.path(), &config()), []);
    }

    /// The mean of two predictions of `f64::MAX` overflows.
    #[rstest]
    fn a_calibration_that_is_no_finite_line_fails_the_train() {
        let dir = tempfile::tempdir().unwrap();
        let mut rows = rows();
        rows[4].decision.features = vec![f64::MAX];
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

    /// A short of no unit realizes no finite R, so neither does the sides' mean.
    #[rstest]
    fn a_model_whose_fit_fails_publishes_no_model_set() {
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
        assert!(why.contains("level") && why.contains("finite"), "{why}");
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
                long: Some(SideMargin::AtLeast(R::new(0.5))),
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
        let model_set = model_set(dir.path(), &long_only, t);
        let long = one_of(&model_set);
        assert_eq!(long.manifest.role, ModelRole::Long);
        let Some(ModelCalibration::Line(line)) = long.manifest.calibration else {
            panic!("{:?}", long.manifest.calibration);
        };
        assert_lines(line);
    }

    /// Of the window of `rows`, its five rows' calibrated expected R, out of fold, picks a side:
    /// a baseline's of every row is the window's mean R, 0.6, of either side and so of both, its
    /// side call nought; the fake's is each side's line, 1.5 at 0.6, -1 at 0.1 and -0.5 at 0.2
    /// (`assert_lines`).
    #[rstest]
    #[case::sides_tying_where_both_clear(
        LearnerConfig::Baseline {},
        Margins {
            long: Some(SideMargin::AtLeast(R::new(0.5))),
            short: Some(SideMargin::AtLeast(R::new(0.5))),
        },
        0
    )]
    #[case::the_side_clearing_alone(
        LearnerConfig::Baseline {},
        Margins {
            long: Some(SideMargin::AtLeast(R::new(1.0))),
            short: Some(SideMargin::AtLeast(R::new(0.5))),
        },
        5
    )]
    #[case::one_side_whose_mean_clears(
        LearnerConfig::Baseline {},
        Margins {
            long: Some(SideMargin::AtLeast(R::new(0.5))),
            short: None,
        },
        5
    )]
    #[case::one_side_whose_mean_falls_short(
        LearnerConfig::Baseline {},
        Margins {
            long: Some(SideMargin::AtLeast(R::new(1.0))),
            short: None,
        },
        0
    )]
    #[case::one_side_on_its_line(
        LearnerConfig::Fake {},
        Margins {
            long: Some(SideMargin::AtLeast(R::new(0.5))),
            short: None,
        },
        3
    )]
    #[case::one_side_of_any(
        LearnerConfig::Fake {},
        Margins {
            long: Some(SideMargin::Any),
            short: None,
        },
        5
    )]
    fn a_primarys_picks_are_its_windows_rows_whose_out_of_fold_expectation_its_margins_pick(
        #[case] learner: LearnerConfig,
        #[case] margins: Margins,
        #[case] picked: usize,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let mut config = with_margins(config(), margins);
        config.levels.primary.learner = learner;

        let trained =
            training(dir.path(), config).train_at(at("2026-01-07T00:00:00Z"), |_, _| Ok(rows()));

        assert!(trained.succeeded(), "{trained:?}");
        assert_eq!(
            trained.reached.primary,
            Some(counted(5, 4, 1, Some(picked)))
        );
    }

    /// Five disjoint rows whose sides realize opposite R (mean 0.25R, diff +2.5R at 0.8 and -2.5R
    /// at 0.2): the level line is flat at `C' = 0.25R` and the centered side call is noiseless
    /// (`center = 0.56`, `beta = 25/3`), giving `D' = +2R` at 0.8 (`E'_long = 1.25R`,
    /// `E'_short = -0.75R`) and `D' = -3R` at 0.2 (`E'_long = -1.25R`, `E'_short = 1.75R`). Equal
    /// margins of 1R pick all five rows (three longs and two shorts) and of 1.5R pick the two
    /// shorts alone; without `D'`, `C' = 0.25R` picks none.
    #[rstest]
    #[case::both_sides_picked(1.0, 5)]
    #[case::higher_side_picked_alone(1.5, 2)]
    fn a_two_sided_primary_picks_from_its_calibrated_level_and_side_call(
        #[case] margin: f64,
        #[case] picked: usize,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let config = with_margins(
            config(),
            Margins {
                long: Some(SideMargin::AtLeast(R::new(margin))),
                short: Some(SideMargin::AtLeast(R::new(margin))),
            },
        );
        let side_rows = vec![
            row_of("2026-01-06T06:00:00Z", vec![0.8], (true, false), hour()),
            row_of("2026-01-06T09:00:00Z", vec![0.2], (false, true), hour()),
            row_of("2026-01-06T12:00:00Z", vec![0.8], (true, false), hour()),
            row_of("2026-01-06T15:00:00Z", vec![0.2], (false, true), hour()),
            row_of("2026-01-06T18:00:00Z", vec![0.8], (true, false), hour()),
        ];

        let trained =
            training(dir.path(), config).train_at(at("2026-01-07T00:00:00Z"), |_, _| Ok(side_rows));

        assert!(trained.succeeded(), "{trained:?}");
        assert_eq!(
            trained.reached.primary,
            Some(counted(5, 4, 1, Some(picked)))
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
            pair_of(&model_set).0.manifest.learner,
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
        let model_set = model_set(dir.path(), &config(), t);
        let (level, side_call, _) = pair_of(&model_set);

        for (stored, role) in [(level, ModelRole::Level), (side_call, ModelRole::SideCall)] {
            let manifest = &stored.manifest;
            assert_eq!(manifest.role, role);
            assert_eq!(
                manifest.feature_names,
                [&["mid_0"][..], &PAIR_NAMES].concat()
            );
            assert_eq!(
                manifest.fingerprint,
                blueprint(config()).fingerprint().unwrap().to_string()
            );
            assert_eq!(manifest.target, config().target);
            assert_eq!(manifest.learner, LearnerConfig::Fake {});
        }
    }

    /// Each row's sides realize alike: the mean R is the window's 0.6, and the difference nought.
    #[rstest]
    fn a_published_pairs_baselines_are_the_training_means_of_their_labels() {
        let dir = tempfile::tempdir().unwrap();
        let t = at("2026-01-07T00:00:00Z");

        let trained = training(dir.path(), config()).train_at(t, |_, _| Ok(rows()));

        assert!(
            matches!(trained.outcome, Outcome::Published { .. }),
            "{trained:?}"
        );
        let model_set = model_set(dir.path(), &config(), t);
        let (level, side_call, _) = pair_of(&model_set);

        close(level.manifest.baseline, 0.6);
        close(side_call.manifest.baseline, 0.0);
    }

    /// Three identical overlapping trades at 10:00 weigh 1/3 each, one horizon total beside the two
    /// isolated ones at 08:00 and 13:00. The long's unit is 2 USD and the short's 4: the long
    /// realizes 1.5R on a win of 3 USD and -1R on a loss of 2, the short 0.75R and -0.5R. The long
    /// wins at 08:00 and 13:00 and loses at 10:00, and the short the reverse, so the weighted mean
    /// R is `(1.5 - 1 + 1.5) / 3 = 2/3` for the long and `(-0.5 + 0.75 - 0.5) / 3 = -1/12` for
    /// the short. The level model learns their mean, 7/24, and the side-call model their
    /// difference, 3/4, which the pair reads back as each side's.
    #[rstest]
    fn overlapping_window_rows_weight_the_published_models_and_their_baselines_in_each_sides_r() {
        let dir = tempfile::tempdir().unwrap();
        let mut baseline_config = config();
        baseline_config.levels.primary.learner = LearnerConfig::Baseline {};
        let t = at("2026-01-07T00:00:00Z");
        let row = |time, long_wins| {
            let mut row = row_of(time, vec![0.5], (long_wins, !long_wins), hour());
            row.outcomes.short.unit = Money::from("4 USD");
            row
        };
        let overlapping = vec![
            row("2026-01-06T08:00:00Z", true),
            row("2026-01-06T10:00:00Z", false),
            row("2026-01-06T10:00:00Z", false),
            row("2026-01-06T10:00:00Z", false),
            row("2026-01-06T13:00:00Z", true),
        ];

        let trained =
            training(dir.path(), baseline_config.clone()).train_at(t, |_, _| Ok(overlapping));

        assert!(trained.succeeded(), "{trained:?}");
        let model_set = model_set(dir.path(), &baseline_config, t);
        let (level, side_call, _) = pair_of(&model_set);

        for (stored, expected) in [(level, 7.0 / 24.0), (side_call, 0.75)] {
            let role = stored.manifest.role;
            let baseline = stored.manifest.baseline;
            assert!(
                (baseline - expected).abs() < 1e-12,
                "{role:?}: {baseline} != {expected}"
            );
            let model = LearnerConfig::Baseline {}.load(&stored.model).unwrap();
            let prediction = model.predict(&pair_row(0.5, &[])).unwrap();
            assert!(
                (prediction - expected).abs() < 1e-12,
                "{role:?}: {prediction} != {expected}"
            );
        }
        let mut model_sets = models(dir.path(), &baseline_config).swap();
        let (_, loaded) = model_sets.at(t, &[t]).unwrap().unwrap();
        let LoadedLevel::Pair { pair, .. } = &loaded.levels().primary else {
            panic!("{loaded:?}");
        };

        for (side, expected) in [(Side::Long, 2.0 / 3.0), (Side::Short, -1.0 / 12.0)] {
            let baseline = pair.baseline(side);
            assert!(
                (baseline - expected).abs() < 1e-12,
                "{side:?}: {baseline} != {expected}"
            );
        }
    }

    /// Every row's long realizes `m - 0.25` and its short `-m - 0.25`, `m` a quarter of `mid_0`,
    /// so their mean is -0.25 to the bit: each learner fits it with no slope, under each of its
    /// losses, Huber's included, as every residual is nought.
    #[rstest]
    #[case::lightgbm(LearnerConfig::LightGbm(LightGbmConfig::builder().build()))]
    #[case::lightgbm_huber(LearnerConfig::LightGbm(
        LightGbmConfig::builder()
            .objective(LightGbmObjective::Huber { alpha: 2.0 })
            .build()
    ))]
    #[case::perpetual(LearnerConfig::Perpetual(
        PerpetualConfig::builder().memory_limit(1.0).build()
    ))]
    #[case::perpetual_huber_loss(LearnerConfig::Perpetual(
        PerpetualConfig::builder()
            .memory_limit(1.0)
            .objective(PerpetualObjective::HuberLoss { delta: 2.0 })
            .build()
    ))]
    #[case::ridge(LearnerConfig::Ridge(RidgeConfig::builder().build()))]
    #[case::baseline(LearnerConfig::Baseline {})]
    fn a_constant_mean_r_trains_each_learners_level_model_to_it_with_no_slope(
        #[case] learner: LearnerConfig,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config();
        config.levels.primary.learner = learner;
        config.levels.primary.window = SignedDuration::from_hours(96);
        config.target.spec = Target::builder()
            .limit(SignedDuration::from_mins(15))
            .atr(crate::model::targets::DEFAULT_ATR)
            .build();
        let start = at("2026-01-03T00:00:00Z");
        let end = start + SignedDuration::from_hours(96);
        let outcome = |r: f64| TargetOutcome {
            pnl: Money::new(r, Currency::USD()),
            commission: Money::new(0.0, Currency::USD()),
            exit: Exit::Time,
            unit: Money::from("1 USD"),
        };
        let rows: Vec<TargetRow> = (0..384_i32)
            .map(|i| {
                let t = start + SignedDuration::from_mins(15 * i64::from(i));
                let ns = UnixNanos::from(t);
                let mid = f64::from(i % 9 - 4);
                let m = mid / 4.0;
                TargetRow {
                    decision: FeatureRow {
                        strategy_id: StrategyId::from(STRATEGY),
                        features: vec![mid],
                        ts_event: ns,
                        ts_init: ns,
                    },
                    payoff: PerSide {
                        long: vec![0.05, 0.07],
                        short: vec![0.05, 0.08],
                    },
                    outcomes: Outcomes {
                        long: outcome(m - 0.25),
                        short: outcome(-m - 0.25),
                    },
                    settled_at: UnixNanos::from(t + SignedDuration::from_mins(15)),
                    volatility: None,
                }
            })
            .collect();

        let trained = training(dir.path(), config.clone()).train_at(end, |_, _| Ok(rows));

        assert!(trained.succeeded(), "{trained:?}");
        let model_set = model_set(dir.path(), &config, end);
        let (level, _, calibration) = pair_of(&model_set);
        assert_eq!(calibration.level.beta, 0.0, "{calibration:?}");
        close(calibration.level.alpha, -0.25);
        close(level.manifest.baseline, -0.25);
        for probe in &level.manifest.probes {
            close(probe.prediction, -0.25);
        }
    }

    #[rstest]
    fn a_long_only_model_trains_no_short() {
        let dir = tempfile::tempdir().unwrap();
        let long_only = with_margins(
            config(),
            Margins {
                long: Some(SideMargin::AtLeast(R::new(0.5))),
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
        assert_eq!(one_of(&model_set).manifest.role, ModelRole::Long);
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

    /// The 11:30 decision settles at 15:30, overlapping both 13:00 and 15:00: folds 1 and 2 hold
    /// 3.0625 horizons (>= 3), while fold 3 purges both later rows and keeps only 2 rows (2.00
    /// horizons).
    #[rstest]
    fn a_fold_fitted_on_fewer_rows_than_the_minimum_once_purged_fails_naming_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut three = config();
        three.levels.primary.min_horizons = 3;
        let mut rows = rows();
        rows[3].settled_at = UnixNanos::from(at("2026-01-06T15:30:00Z"));
        let window_horizons = Spans::new(rows[1..6].iter().map(|row| Span {
            start: row.decision.ts_event,
            end: row.settled_at,
        }))
        .horizons();

        let trained = training(dir.path(), three.clone())
            .train_at(at("2026-01-07T00:00:00Z"), |_, _| Ok(rows));

        let Outcome::Failed(Failure::Error(why)) = &trained.outcome else {
            panic!("{trained:?}");
        };

        for fact in [
            "2 rows",
            "fold 3 of 5",
            "2026-01-06T11:30:00",
            "2026-01-06T15:30:00",
            "2.00 horizons",
            "min_horizons 3",
        ] {
            assert!(why.contains(fact), "{fact}: {why}");
        }
        assert_eq!(
            trained.reached,
            Reached {
                days: Some(days(1, 0)),
                primary: Some(Rows {
                    window: Slice {
                        rows: 5,
                        horizons: window_horizons,
                    },
                    fold_training: Slice {
                        rows: 2,
                        horizons: Horizons::of(&[1.0; 2]),
                    },
                    min_horizons: 3,
                    picked: None,
                }),
                ..Reached::default()
            }
        );
        assert_eq!(model_sets(dir.path(), &three), []);
    }

    /// Six rows with three identical overlapping spans at 10:00: fold 1 has 5 raw rows (>= 4) but
    /// only 3.00 horizons (< 4), and fold 5 holds the fewest horizons (4 rows, 2.00 horizons) even
    /// though fold 2 has fewer raw rows (3 rows, 3.00 horizons).
    #[rstest]
    fn a_fold_holding_fewer_horizons_than_the_minimum_fails_naming_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut four = config();
        four.levels.primary.min_horizons = 4;
        let both = |time, wins| row_of(time, vec![0.5], (wins, wins), hour());
        let overlapping = vec![
            both("2026-01-06T08:00:00Z", true),
            both("2026-01-06T10:00:00Z", false),
            both("2026-01-06T10:00:00Z", false),
            both("2026-01-06T10:00:00Z", false),
            both("2026-01-06T13:00:00Z", true),
            both("2026-01-06T15:00:00Z", true),
        ];

        let trained = training(dir.path(), four.clone())
            .train_at(at("2026-01-07T00:00:00Z"), |_, _| Ok(overlapping));

        let Outcome::Failed(Failure::Error(why)) = &trained.outcome else {
            panic!("{trained:?}");
        };

        for fact in [
            "5 rows",
            "fold 1 of 5",
            "2026-01-06T08:00:00",
            "2026-01-06T09:00:00",
            "3.00 horizons",
            "min_horizons 4",
        ] {
            assert!(why.contains(fact), "{fact}: {why}");
        }
        let primary = trained.reached.primary.unwrap();
        assert_eq!(primary.window.rows, 6);
        close(primary.window.horizons.as_f64(), 4.0);
        assert_eq!(primary.fold_training.rows, 4);
        close(primary.fold_training.horizons.as_f64(), 2.0);
        assert_eq!(primary.min_horizons, 4);
        assert_eq!(model_sets(dir.path(), &four), []);
    }

    #[rstest]
    fn a_window_of_no_row_fails() {
        let dir = tempfile::tempdir().unwrap();
        let mut rows = rows();
        rows.drain(1..6);

        let trained =
            training(dir.path(), config()).train_at(at("2026-01-07T00:00:00Z"), |_, _| Ok(rows));

        let Outcome::Failed(Failure::Error(why)) = &trained.outcome else {
            panic!("{trained:?}");
        };
        assert!(
            why.contains("no row") && why.contains("min_horizons 1"),
            "{why}"
        );
        assert_eq!(trained.reached.primary, Some(counted(0, 0, 1, None)));
    }

    /// Spans in hours, worked by hand. Of 7 rows the folds hold 1, 1, 2, 1 and 2.
    #[rstest]
    fn each_fold_is_fitted_on_the_rows_outside_it_sharing_no_time_with_it() {
        let hours = |h: f64| UnixNanos::from((h * 3.6e12) as u64);
        let spans: Vec<Span> = [
            (0.0, 2.0),
            (1.0, 3.0),
            (3.0, 4.0),
            (4.0, 7.0),
            (5.0, 6.0),
            (8.0, 9.0),
            (8.5, 10.0),
        ]
        .into_iter()
        .map(|(from, to)| Span {
            start: hours(from),
            end: hours(to),
        })
        .collect();

        let folds = folds(&spans);

        let shape: Vec<(Range<usize>, Vec<usize>)> = folds
            .iter()
            .map(|fold| (fold.held.clone(), fold.training.clone()))
            .collect();
        assert_eq!(
            shape,
            [
                (0..1, vec![2, 3, 4, 5, 6]),
                (1..2, vec![2, 3, 4, 5, 6]),
                (2..4, vec![0, 1, 5, 6]),
                (4..5, vec![0, 1, 2, 5, 6]),
                (5..7, vec![0, 1, 2, 3, 4]),
            ]
        );
        assert_eq!(
            folds[2].spanned,
            Span {
                start: hours(3.0),
                end: hours(7.0),
            }
        );
    }

    /// Of 2 rows, the 3rd fold holds the first and the 5th the second, `k 2 / 5` rounded down.
    #[rstest]
    fn a_window_of_fewer_rows_than_folds_leaves_out_its_empty_folds_and_keeps_the_others_places() {
        let hour = 3_600_000_000_000_u64;
        let spans = [
            Span {
                start: UnixNanos::from(0),
                end: UnixNanos::from(hour),
            },
            Span {
                start: UnixNanos::from(2 * hour),
                end: UnixNanos::from(3 * hour),
            },
        ];

        let folds = folds(&spans);

        let shape: Vec<(usize, Range<usize>, Vec<usize>)> = folds
            .into_iter()
            .map(|fold| (fold.index, fold.held, fold.training))
            .collect();
        assert_eq!(shape, [(2, 0..1, vec![1]), (4, 1..2, vec![0])]);
    }

    /// Two spans of no length at the same time share it, so neither fits the other's fold.
    #[rstest]
    fn zero_duration_spans_at_the_same_time_are_purged_from_each_others_folds() {
        let spans: Vec<Span> = [(10, 10), (10, 10), (20, 30), (40, 50), (60, 70)]
            .into_iter()
            .map(|(from, to)| Span {
                start: UnixNanos::from(from),
                end: UnixNanos::from(to),
            })
            .collect();

        let folds = folds(&spans);

        let shape: Vec<(Range<usize>, Vec<usize>)> = folds
            .into_iter()
            .map(|fold| (fold.held, fold.training))
            .collect();
        assert_eq!(
            shape,
            [
                (0..1, vec![2, 3, 4]),
                (1..2, vec![2, 3, 4]),
                (2..3, vec![0, 1, 3, 4]),
                (3..4, vec![0, 1, 2, 4]),
                (4..5, vec![0, 1, 2, 3]),
            ]
        );
    }

    /// Drawn windows of rows on a quarter-hour grid, some of no length, in time order.
    #[rstest]
    fn no_row_a_fold_is_fitted_on_shares_time_with_a_row_it_holds_and_none_sharing_none_is_left_out()
     {
        for seed in 0..50 {
            let mut rng = fastrand::Rng::with_seed(seed);
            let quarter = 900_000_000_000_u64;
            let count = rng.usize(5..60);
            let mut spans: Vec<Span> = (0..count)
                .map(|_| {
                    let from = rng.u64(0..400) * quarter;
                    let to = from + rng.u64(0..24) * quarter;
                    Span {
                        start: UnixNanos::from(from),
                        end: UnixNanos::from(to),
                    }
                })
                .collect();
            spans.sort_by_key(|span| (span.start, span.end));

            let folds = folds(&spans);

            assert_eq!(folds.len(), CALIBRATION_FOLDS, "seed {seed}");
            let held: Vec<usize> = folds.iter().flat_map(|fold| fold.held.clone()).collect();
            assert_eq!(held, (0..count).collect::<Vec<_>>(), "seed {seed}");

            for fold in &folds {
                let shares = |j: usize| {
                    fold.held
                        .clone()
                        .any(|i| spans[j].start < spans[i].end && spans[i].start < spans[j].end)
                        || fold.held.clone().any(|i| spans[i] == spans[j])
                };

                for (j, &Span { start, end }) in spans.iter().enumerate() {
                    let outside = !fold.held.contains(&j);
                    let clear = if start == end {
                        end < fold.spanned.start || start > fold.spanned.end
                    } else {
                        end <= fold.spanned.start || start >= fold.spanned.end
                    };
                    assert_eq!(
                        fold.training.contains(&j),
                        outside && clear,
                        "seed {seed}, fold {fold:?}, row {j}"
                    );

                    if fold.training.contains(&j) {
                        assert!(!shares(j), "seed {seed}, fold {fold:?}, row {j}");
                    }
                }
            }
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

    /// A two-sided primary of baselines, its level model predicting `level` and its side-call
    /// model `side_call`, left as they are by `UNCHANGED`. If the config has a meta, a meta
    /// baseline predicting nought is published too.
    fn publish_model_set(
        dir: &Path,
        config: &ModelConfig,
        valid_from: &str,
        (level, side_call): (f64, f64),
    ) {
        let fingerprint = blueprint(config.clone()).fingerprint().unwrap().to_string();
        let baseline = |names: Vec<String>, role, calibration, r| {
            let set = TrainingSet::new(names.len(), vec![0.5; names.len()], vec![r]).unwrap();
            let model = LearnerConfig::Baseline {}.fit(&set).unwrap();
            StoredModel {
                manifest: ModelManifest {
                    fingerprint: fingerprint.clone(),
                    feature_names: names,
                    calibration,
                    target: config.target.clone(),
                    role,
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
            .pair_names(&config.target.payoff_names());
        let meta = config.levels.meta.as_ref().map(|_| {
            StoredLevel::One(Box::new(baseline(
                features()
                    .level(Level::Meta)
                    .meta_names(&config.target.payoff_names()),
                ModelRole::Meta,
                Some(ModelCalibration::Centered(UNCHANGED.side_call)),
                0.0,
            )))
        });
        models(dir, config)
            .publish(&StoredModelSet {
                valid_from: at(valid_from),
                levels: Levels {
                    primary: StoredLevel::Orthogonal {
                        level: Box::new(baseline(names.clone(), ModelRole::Level, None, level)),
                        side_call: Box::new(baseline(names, ModelRole::SideCall, None, side_call)),
                        calibration: UNCHANGED,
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

    /// The decisions of the 7th, for the sides as `rows` calibrate them (`assert_lines`,
    /// `assert_no_side_call`): each expects 0.7R at 0.44 and 0.95R at 0.49, so the short, from
    /// 0.5R, is picked alone. Each side's R is 1.5 at 0.49 and -1 at 0.44, the line
    /// `R = 50 mid_0 - 23`, its mean 0.25.
    fn decisions_of_the_seventh() -> Vec<TargetRow> {
        let short = |time, p, wins| row_of(time, vec![p], (wins, wins), hour());
        vec![
            short("2026-01-07T08:00:00Z", 0.49, true),
            short("2026-01-07T10:00:00Z", 0.44, false),
            short("2026-01-07T13:00:00Z", 0.44, false),
            short("2026-01-07T15:00:00Z", 0.49, true),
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

    /// The out-of-fold pair's level line, calibrated on the 6th, and that of the primary fitted at
    /// the 8th, calibrated on the 7th's shorts: their line `R = 50 mid_0 - 23`, which a fit with no
    /// noise keeps whole.
    const META_LINE: Line = Line {
        alpha: -23.0,
        beta: 50.0,
        center: 0.465,
        scale: 0.025,
    };

    /// The meta's centered slope, on the 7th's shorts: their R, `50 mid_0 - 23`, less the
    /// out-of-fold pair's `E'` of them, `5 mid_0 - 1.5`, is `45 mid_0 - 21.5`, which a fit with no
    /// noise keeps whole, centered on the mean `mid_0`, 0.465. That residual is 0.55 at 0.49 and
    /// -1.7 at 0.44, of mean -0.575.
    const META_SLOPE: CenteredSlope = CenteredSlope {
        center: 0.465,
        scale: 0.025,
        beta: 45.0,
    };

    /// The pairs' sides tie at every row of their windows, so each picks none. The meta expects the
    /// out-of-fold pair's `E'` plus its residual out of fold (`META_SLOPE`), 0.95R + 1.125R at 0.49
    /// and 0.7R - 1.125R at 0.44, so its margin of 0.5R takes two of its four rows.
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
                primary: Some(counted(4, 3, 1, Some(0))),
                out_of_fold: Some(counted(5, 4, 1, Some(0))),
                meta: Some(counted(4, 3, 1, Some(2))),
            }
        );
        assert_eq!(models.model_sets().unwrap(), [eighth]);
        let meta = meta_of_the_eighth(&models);
        assert_eq!(
            meta.manifest.feature_names,
            [
                &["mid_0"][..],
                &PAYOFF,
                &["picked_side", "signed_side_call_z", "level_z"]
            ]
            .concat()
        );
        assert_eq!(meta.manifest.role, ModelRole::Meta);
        let Some(ModelCalibration::Centered(slope)) = meta.manifest.calibration else {
            panic!("{:?}", meta.manifest.calibration);
        };
        close(slope.center, META_SLOPE.center);
        close(slope.scale, META_SLOPE.scale);
        close(slope.beta, META_SLOPE.beta);
        let probes: Vec<(&Vec<f64>, f64)> = meta
            .manifest
            .probes
            .iter()
            .map(|p| (&p.row, p.prediction))
            .collect();
        let short_payoff = [1.3, 1.2, 0.05, 0.08];
        let oof_scale = 0.0496_f64.sqrt();
        assert_eq!(probes.len(), 4, "{probes:?}");
        for ((row, prediction), mid) in probes.into_iter().zip([0.49, 0.44, 0.44, 0.49]) {
            assert_eq!(
                (row[0], &row[1..5], row[5], row[6], prediction),
                (mid, &short_payoff[..], -1.0, 0.0, mid)
            );
            close(row[7], (mid - 0.42) / oof_scale);
        }
        let model = LearnerConfig::Fake {}.load(&meta.model).unwrap();
        close(
            model
                .predict(&[f64::NAN, 1.3, 1.2, 0.05, 0.08, -1.0, 0.0, 0.6])
                .unwrap(),
            -0.575,
        );
    }

    /// A baseline meta predicts the residuals' mean on every row, so its slope is nought, centered
    /// on that mean, and it expects the primary's `E'` (`META_SLOPE`).
    #[rstest]
    fn a_baseline_meta_fits_a_slope_of_nought() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = day_meta();
        config.levels.meta.as_mut().unwrap().learner = LearnerConfig::Baseline {};

        let (models, trained, _) = at_the_eighth(dir.path(), config, two_days());

        assert!(trained.succeeded(), "{trained:?}");
        let Some(ModelCalibration::Centered(slope)) =
            meta_of_the_eighth(&models).manifest.calibration
        else {
            panic!("no centered slope");
        };
        assert_eq!(slope.beta, 0.0);
        close(slope.center, -0.575);
    }

    /// On the 7th's four picks (`E'_primary` of 0.95R at 0.49 and 0.7R at 0.44): a baseline meta
    /// has slope nought, so its calibrated residual is 0 and it expects `E'_primary` alone (4 picks
    /// at 0.5R, 2 at 0.8R); the fake meta adds `META_SLOPE` (+1.125R at 0.49 and -1.125R at 0.44),
    /// expecting 2.075R and -0.425R (2 picks at 1.5R, 0 at 2.5R).
    #[rstest]
    #[case::baseline_all_primary_picks_clear(LearnerConfig::Baseline {}, 0.5, 4)]
    #[case::baseline_filters_primary_picks_by_e(LearnerConfig::Baseline {}, 0.8, 2)]
    #[case::residual_adds_to_primary_e(LearnerConfig::Fake {}, 1.5, 2)]
    #[case::above_every_residual_adjusted_e(LearnerConfig::Fake {}, 2.5, 0)]
    fn a_metas_picks_add_its_calibrated_residual_to_the_out_of_fold_pairs_e(
        #[case] learner: LearnerConfig,
        #[case] margin: f64,
        #[case] picked: usize,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let mut config = day_meta();
        let meta = config.levels.meta.as_mut().unwrap();
        meta.learner = learner;
        meta.label = Label::NetR(NetR {
            margin: Margin::Single(R::new(margin)),
        });

        let (_, trained, _) = at_the_eighth(dir.path(), config, two_days());

        assert!(trained.succeeded(), "{trained:?}");
        assert_eq!(trained.reached.meta, Some(counted(4, 3, 1, Some(picked))));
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
    /// the primary's level and side-call models and the meta's.
    fn levels_trained_with(declared: Declared<EmaArgs>) -> ([StoredModel; 2], StoredModel) {
        let dir = tempfile::tempdir().unwrap();
        let features = with_mid_1(declared);
        let models = models_on(dir.path(), Rc::clone(&features), &day_meta());
        let trained = training_on(dir.path(), features, day_meta())
            .train_at(at("2026-01-08T00:00:00Z"), |_, _| Ok(two_days_with_mid_1()));
        assert!(trained.succeeded(), "{trained:?}");
        let model_set = models.read(at("2026-01-08T00:00:00Z")).unwrap();
        let (level, side_call, _) = pair_of(&model_set);
        (
            [level.clone(), side_call.clone()],
            meta_of_the_eighth(&models),
        )
    }

    const PAYOFF: [&str; 4] = ["take_profit_r", "stop_loss_r", "spread_r", "commission_r"];

    /// The names of a two-sided primary's payoff features of `PAYOFF`.
    const PAIR_NAMES: [&str; 8] = [
        "mean_take_profit_r",
        "mean_stop_loss_r",
        "mean_spread_r",
        "mean_commission_r",
        "diff_take_profit_r",
        "diff_stop_loss_r",
        "diff_spread_r",
        "diff_commission_r",
    ];

    /// The rows of the primary's models: `mid_0` of each row of its window, then `with`, then the
    /// pair's payoff features.
    fn pair_probes(with: &[f64]) -> Vec<Vec<f64>> {
        [0.49, 0.44, 0.44, 0.49]
            .map(|mid| pair_row(mid, with))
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

        for model in &primary {
            let role = model.manifest.role;
            assert_eq!(
                model.manifest.feature_names,
                [&["mid_0"][..], &PAIR_NAMES].concat()
            );
            assert_eq!(probe_rows(model), pair_probes(&[]), "{role:?}");
        }
        assert_eq!(
            meta.manifest.feature_names,
            [
                &["mid_0", "mid_1"][..],
                &PAYOFF,
                &["picked_side", "signed_side_call_z", "level_z"]
            ]
            .concat()
        );
        let probes: Vec<[f64; 3]> = probe_rows(&meta)
            .iter()
            .map(|row| [row[0], row[1], row[6]])
            .collect();
        assert_eq!(
            probes,
            [
                [0.49, 9.0, -1.0],
                [0.44, 9.0, -1.0],
                [0.44, 9.0, -1.0],
                [0.49, 9.0, -1.0]
            ]
        );
        assert!(probe_rows(&meta).iter().all(|row| row.len() == 9));
    }

    #[rstest]
    fn a_feature_of_the_primary_alone_reaches_the_primarys_manifests_and_rows_alone() {
        let (primary, meta) = levels_trained_with(MID_1.primary());

        for model in &primary {
            let role = model.manifest.role;
            assert_eq!(
                model.manifest.feature_names,
                [&["mid_0", "mid_1"][..], &PAIR_NAMES].concat()
            );
            assert_eq!(probe_rows(model), pair_probes(&[9.0]), "{role:?}");
        }
        assert_eq!(
            meta.manifest.feature_names,
            [
                &["mid_0"][..],
                &PAYOFF,
                &["picked_side", "signed_side_call_z", "level_z"]
            ]
            .concat()
        );
        let probes: Vec<[f64; 2]> = probe_rows(&meta)
            .iter()
            .map(|row| [row[0], row[5]])
            .collect();
        assert_eq!(
            probes,
            [[0.49, -1.0], [0.44, -1.0], [0.44, -1.0], [0.49, -1.0]]
        );
        assert!(probe_rows(&meta).iter().all(|row| row.len() == 8));
    }

    /// The baseline is the mean R of the 7th's shorts, 0.25, not the mean of their residual over
    /// the out-of-fold pair's `E'`, -0.575 (`META_SLOPE`).
    #[rstest]
    fn a_metas_baseline_is_the_mean_r_of_its_out_of_fold_pairs_picks_over_its_window_alone() {
        let dir = tempfile::tempdir().unwrap();

        let (models, _, _) = at_the_eighth(dir.path(), day_meta(), two_days());

        assert_eq!(meta_of_the_eighth(&models).manifest.baseline, 0.25);
    }

    #[rstest]
    fn a_model_set_with_a_meta_ships_a_primary_fitted_at_its_time_and_its_meta_records_its_out_of_fold_pairs()
     {
        let dir = tempfile::tempdir().unwrap();
        let (models, _, _) = at_the_eighth(dir.path(), day_meta(), two_days());

        let model_set = models.read(at("2026-01-08T00:00:00Z")).unwrap();

        let (level, side_call, calibration) = pair_of(&model_set);
        close(calibration.level.alpha, META_LINE.alpha);
        close(calibration.level.beta, META_LINE.beta);
        assert_no_side_call(calibration.side_call, 0.465);

        for stored in [level, side_call] {
            let role = stored.manifest.role;
            let probes: Vec<f64> = stored.manifest.probes.iter().map(|p| p.row[0]).collect();
            assert_eq!(probes, [0.49, 0.44, 0.44, 0.49], "{role:?}");
            assert_eq!(stored.manifest.out_of_fold, None, "{role:?}");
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
            [
                "meta/model.json",
                "primary/level.json",
                "primary/side_call.json"
            ]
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

    /// The primary as of the 8th holds 6 rows, 5 fitting each fold; the out-of-fold pair as of
    /// the 7th holds 5, 4 fitting each fold.
    #[rstest]
    fn an_out_of_fold_pairs_fold_of_fewer_rows_than_the_sides_minimum_fails_the_train_naming_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut five = day_meta();
        five.levels.primary.min_horizons = 5;
        let short = |time, wins| row_of(time, vec![0.6], (wins, wins), hour());
        let mut rows = two_days();
        rows.extend([
            short("2026-01-07T09:00:00Z", true),
            short("2026-01-07T14:00:00Z", false),
        ]);

        let (models, trained, _) = at_the_eighth(dir.path(), five, rows);

        let Outcome::Failed(Failure::Error(why)) = &trained.outcome else {
            panic!("{trained:?}");
        };

        for fact in [
            "out-of-fold pair",
            "2026-01-07T00:00:00Z",
            "fold 1 of 5",
            "4 rows",
            "min_horizons 5",
        ] {
            assert!(why.contains(fact), "{fact}: {why}");
        }
        assert_eq!(
            trained.reached,
            Reached {
                days: Some(days(2, 0)),
                out_of_fold: Some(counted(5, 4, 5, None)),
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

    /// At a unit of 1 a side's R on the 6th is 3 or -2, of mean 1 over `mid_0` of mean 0.42, its
    /// least-squares slope on `mid_0` `2.7 / 0.248`, about 10.89, shrunk to between a third of it
    /// and all of it: each side expects 1.07R to 1.22R at 0.44 and 1.25R to 1.76R at 0.49 on the
    /// 7th, the short picked alone from 1R.
    #[rstest]
    fn a_meta_model_on_a_time_only_target_learns_from_its_out_of_fold_pairs_trades() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = with_margins(
            day_meta(),
            Margins {
                long: Some(SideMargin::AtLeast(R::new(2.0))),
                short: Some(SideMargin::AtLeast(R::new(1.0))),
            },
        );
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
                long: Some(SideMargin::AtLeast(R::new(0.0))),
                short: None,
            },
        );

        let (models, _, _) = at_the_eighth(dir.path(), long_only, two_days());

        let meta = meta_of_the_eighth(&models);
        let probes: Vec<&Vec<f64>> = meta.manifest.probes.iter().map(|p| &p.row).collect();
        let long_payoff = [1.4, 1.1, 0.05, 0.07];
        let oof_scale = 0.0496_f64.sqrt();
        assert_eq!(probes.len(), 4, "{probes:?}");
        for (row, mid) in probes.into_iter().zip([0.49, 0.44, 0.44, 0.49]) {
            assert_eq!(
                (row[0], &row[1..5], row[5], row[6]),
                (mid, &long_payoff[..], 1.0, 0.0)
            );
            close(row[7], (mid - 0.42) / oof_scale);
        }
    }

    #[rstest]
    fn a_metas_out_of_fold_prediction_that_is_no_finite_number_fails_its_fit() {
        let level = Fitting {
            label: Label::NetR(NetR {
                margin: Margin::Single(R::new(0.5)),
            }),
            features: features().level(Level::Meta),
            feature_names: features()
                .level(Level::Meta)
                .meta_names(&config().target.payoff_names()),
            min_horizons: 1,
            learner: LearnerConfig::Fake {},
        };
        let window: Vec<(DatasetRow, Vec<f64>)> = [
            ("2026-01-07T08:00:00Z", 0.6),
            ("2026-01-07T13:00:00Z", 0.55),
            ("2026-01-07T15:00:00Z", f64::INFINITY),
        ]
        .into_iter()
        .map(|(time, p)| {
            (
                DatasetRow::of(&row_of(time, vec![p], (true, true), hour())),
                vec![p, 1.3, 1.2, 0.05, 0.08, -1.0, 0.0, 0.65],
            )
        })
        .collect();
        let spans: Vec<Span> = window
            .iter()
            .map(|(row, _)| Span {
                start: row.ts_event,
                end: row.settled_at,
            })
            .collect();
        let rows: Vec<Vec<f64>> = window
            .iter()
            .map(|(_, meta_row)| meta_row.clone())
            .collect();
        let realized: Vec<f64> = window
            .iter()
            .map(|(row, _)| row.trade(Side::Short).realized())
            .collect();
        let labeled = Labeled {
            name: "meta",
            rows: &rows,
            labels: &realized,
        };

        let err = level
            .cross_fit_meta(&spans, labeled, &realized, &mut None)
            .err()
            .unwrap();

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

    /// A volatility primary passing from 1.5R, up to `ceiling` if set, and a meta of a day behind
    /// it picking either side from nought.
    fn volatility_meta(ceiling: Option<R>) -> ModelConfig {
        let mut config = day_meta();
        config.levels.primary.label = Label::RealizedVol(RealizedVolLabel {
            band: Band {
                floor: R::new(1.5),
                ceiling,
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

    /// The decision at `time` on a mid of `mid`, its `base_vol` `base` R and its label `y`, settled
    /// at the end of its horizon of 2 hours. The long wins if `long_wins`, and the short loses.
    fn volatility_row(time: &str, mid: f64, base: f64, y: f64, long_wins: bool) -> TargetRow {
        let mut row = row_of(
            time,
            vec![mid],
            (long_wins, false),
            SignedDuration::from_hours(2),
        );
        row.volatility = Some(RealizedVolColumns {
            realized_vol: R::new(base * y.exp()),
            base_vol: R::new(base),
        });
        row
    }

    /// The 7th's decisions, as `(mid, base_vol, y)`.
    const SEVENTH: [(&str, f64, f64, f64); 6] = [
        ("2026-01-07T01:00:00Z", 1.0, 1.0, 0.0),
        ("2026-01-07T03:00:00Z", 0.0, 1.0, 0.0),
        ("2026-01-07T05:00:00Z", 0.0, 2.0, 0.0),
        ("2026-01-07T13:00:00Z", 0.0, 1.0, 0.0),
        ("2026-01-07T15:00:00Z", 0.5, 4.0, 1.0),
        ("2026-01-07T17:00:00Z", 1.0, 1.0, 0.5),
    ];

    /// The fake predicts the mid whatever it is fitted on, so its out-of-fold predictions are the
    /// mids themselves. The 6th's labels are `0.25 + 0.5 mid` with no noise, which its level line
    /// keeps whole, so the out-of-fold primary, fitted as of the 7th, forecasts
    /// `base_vol · e^(0.25 + 0.5 mid)` over the 7th: 2.12R, 1.28R, 2.57R, 1.28R, 6.59R and 2.12R.
    /// Each held row's long loses, and each passed row's long wins but at 15:00.
    fn volatility_days() -> Vec<TargetRow> {
        let wins = [true, false, true, false, false, true];
        [
            volatility_row("2026-01-06T02:00:00Z", 0.0, 1.0, 0.25, true),
            volatility_row("2026-01-06T13:00:00Z", 0.0, 1.0, 0.25, true),
            volatility_row("2026-01-06T15:00:00Z", 0.5, 1.0, 0.5, true),
            volatility_row("2026-01-06T17:00:00Z", 1.0, 1.0, 0.75, true),
        ]
        .into_iter()
        .chain(
            SEVENTH
                .iter()
                .zip(wins)
                .map(|(&(time, mid, base, y), wins)| volatility_row(time, mid, base, y, wins)),
        )
        .collect()
    }

    fn primary_model_of(model_set: &StoredModelSet) -> &StoredModel {
        let StoredLevel::One(primary) = &model_set.levels.primary else {
            panic!("{model_set:?}");
        };
        primary
    }

    /// The meta's level and side-call models.
    fn meta_models_of(model_set: &StoredModelSet) -> [&StoredModel; 2] {
        let Some(StoredLevel::Orthogonal {
            level, side_call, ..
        }) = &model_set.levels.meta
        else {
            panic!("{model_set:?}");
        };
        [level, side_call]
    }

    /// The primary's line, fitted on the 7th's out-of-fold predictions, the mids, and its labels,
    /// smears its residuals there.
    #[rstest]
    fn a_train_of_a_volatility_primary_publishes_its_line_and_smearing_factors_with_probes_that_reload()
     {
        let dir = tempfile::tempdir().unwrap();
        let eighth = at("2026-01-08T00:00:00Z");

        let (models, trained, _) =
            at_the_eighth(dir.path(), volatility_meta(None), volatility_days());

        assert_eq!(
            trained.outcome,
            Outcome::Published {
                model_set: models.directory().join(eighth.to_string())
            },
            "{trained:?}"
        );
        assert_eq!(
            published_files(&models, eighth),
            [
                "meta/level.json",
                "meta/side_call.json",
                "primary/volatility.json"
            ]
        );
        let model_set = models.read(eighth).unwrap();
        let manifest = &primary_model_of(&model_set).manifest;
        assert_eq!(
            (manifest.feature_names.as_slice(), manifest.role),
            (&["mid_0".to_string()][..], ModelRole::Volatility)
        );
        let Some(ModelCalibration::Smeared { line, smearing }) = manifest.calibration else {
            panic!("{manifest:?}");
        };
        let residuals: Vec<f64> = SEVENTH
            .iter()
            .map(|&(_, mid, _, y)| y - line.apply(mid))
            .collect();
        let mean = |values: Vec<f64>| values.iter().sum::<f64>() / 6.0;
        let unit = VolatilityForecast::new(0.0, 1.0, smearing);
        close(
            unit.root_mean_square().powi(2),
            mean(residuals.iter().map(|e| (2.0 * e).exp()).collect()),
        );
        close(
            unit.inverse_mean(),
            mean(residuals.iter().map(|e| (-e).exp()).collect()),
        );
        assert!(
            manifest
                .probes
                .iter()
                .all(|probe| probe.prediction == probe.row[0]),
            "{:?}",
            manifest.probes
        );
        let loaded = models.swap().at(eighth, &[eighth]).map(|set| set.is_some());
        assert!(matches!(loaded, Ok(true)), "{loaded:?}");
    }

    #[rstest]
    fn a_meta_behind_a_volatility_primary_names_the_forecast_after_its_pairs_features() {
        let dir = tempfile::tempdir().unwrap();
        let config = volatility_meta(None);
        let names = LevelFeatures::forecast_names(
            features()
                .level(Level::Meta)
                .pair_names(&config.target.payoff_names()),
        );

        let (models, _, _) = at_the_eighth(dir.path(), config, volatility_days());

        let model_set = models.read(at("2026-01-08T00:00:00Z")).unwrap();
        for model in meta_models_of(&model_set) {
            assert_eq!(
                model.manifest.feature_names, names,
                "{:?}",
                model.manifest.role
            );
            assert_eq!(
                model.manifest.out_of_fold,
                Some(at("2026-01-07T00:00:00Z")),
                "{:?}",
                model.manifest.role
            );
        }
    }

    /// The passes of the 7th are those from 1.5R: 01:00, 05:00, 15:00 and 17:00, and under a
    /// ceiling of 3R, 15:00 is held too. The out-of-fold primary passes 2 of the 6th's 4 rows, those
    /// at 1.65R and 2.12R.
    #[rstest]
    #[case::from_the_floor_alone(None, 4)]
    #[case::up_to_a_ceiling(Some(R::new(3.0)), 3)]
    fn a_metas_rows_behind_a_volatility_primary_are_the_passes_of_its_out_of_fold_primary(
        #[case] ceiling: Option<R>,
        #[case] passes: usize,
    ) {
        let dir = tempfile::tempdir().unwrap();

        let (_, trained, _) =
            at_the_eighth(dir.path(), volatility_meta(ceiling), volatility_days());

        assert!(trained.succeeded(), "{trained:?}");
        let rows = |rows: Option<Rows>| rows.map(|rows| (rows.window.rows, rows.picked));
        assert_eq!(rows(trained.reached.out_of_fold), Some((4, Some(2))));
        assert_eq!(
            rows(trained.reached.meta).map(|(rows, _)| rows),
            Some(passes)
        );
        assert_eq!(rows(trained.reached.primary).map(|(rows, _)| rows), Some(6));
    }

    /// The 7th's 03:00 sees no movement over its horizon, so its label is `ln 0.1`, and the
    /// primary's baseline, the mean label of its disjoint rows, holds it.
    #[rstest]
    fn a_horizon_without_movement_is_labeled_at_a_tenth_of_its_base_vol() {
        let dir = tempfile::tempdir().unwrap();
        let mut rows = volatility_days();
        let closed = &mut rows[5];
        closed.volatility = closed.volatility.map(|columns| RealizedVolColumns {
            realized_vol: R::new(0.0),
            ..columns
        });

        let (models, trained, _) = at_the_eighth(dir.path(), volatility_meta(None), rows);

        assert!(trained.succeeded(), "{trained:?}");
        let model_set = models.read(at("2026-01-08T00:00:00Z")).unwrap();
        close(
            primary_model_of(&model_set).manifest.baseline,
            (0.1f64.ln() + 1.5) / 6.0,
        );
    }

    #[rstest]
    fn a_row_without_its_volatility_columns_fails_the_train_naming_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut rows = volatility_days();
        rows[7].volatility = None;

        let (models, trained, _) = at_the_eighth(dir.path(), volatility_meta(None), rows);

        let Outcome::Failed(Failure::Error(why)) = &trained.outcome else {
            panic!("{trained:?}");
        };
        assert!(
            why.contains("realized_vol") && why.contains("2026-01-07T13:00:00"),
            "{why}"
        );
        assert_eq!(models.model_sets().unwrap(), []);
    }
}
