//! Makes a strategy's decision in one place.
//!
//! `DecidingModels` lists the model sets in the strategy's model store, swaps them in, picks a side
//! and applies the meta's margin. It sees no strategy, cache or clock, so the handle and the
//! meta's examples decide through the same code.
//!
//! The caller resolves what a decision reads:
//! - The time.
//! - The decision's features, a value for each of the set's.
//! - Each side's payoff features, in R at the reference stake.
//!
//! The handle takes the payoff features from the target it sets (`targets::TargetSetter`). The
//! meta's examples, a train and the walk forward take them from each dataset row
//! (`dataset::DatasetRow::payoffs`). Each level reads its own row of them
//! (`features::LevelFeatures`), which the model set's level holds. The primary's pair builds its
//! rows (`store::Pair::expect`): a two-sided pair one row of both sides' payoffs for both its
//! models, a one-sided pair its side's.
//!
//! `new` lists the model sets once and fails on a read error. `list` lists them again, and the
//! caller decides what a failure means. The handle logs it. The meta's examples fail. A failed
//! listing keeps the previous list.
//!
//! A model set is swapped in only inside a decision, before it predicts (`store::Swap`). So no
//! decision mixes sets: its primary and its meta come from one train. If a model set fails its
//! checks, the decision fails with an error naming the model set and the check. The model set is
//! read again at the next decision.
//!
//! `evaluate` decides on the model set's levels by their rules (`store::LoadedLevel`), in one
//! match. The pairs that load are a primary pair, alone or with a filtering meta (`config`).
//! - The primary's pair picks among the sides with the evaluation in `pick_among`. A train's meta
//!   also learns from that evaluation, and its out-of-fold primary is in no store. Each side's `E'`
//!   (`store::Pair::expect`) is held to its margin (`config::SideMargin`). `payoff::pick` picks
//!   among the sides by `E'` (`Picked::among`).
//! - The side picked is taken if the filtering meta expects a net R of at least its margin
//!   (`MetaVerdict::of`, `R::reached_by`). The meta model reads its features with that side's
//!   payoff, that side, its `E'`, the side call signed by it and the decision's `C'`
//!   (`features::LevelFeatures::meta_row`). It expects the pick's `E'` plus its calibrated residual
//!   over it (`store::LoadedMeta::predict_delta`), so a meta of slope nought expects that `E'` to
//!   the bit.
//! - A train counts each level's picks by the same two rules (`train::Rows::picked`).
//! - A model set of a strategy with a meta holds a meta model (`store::ModelStore::load`).
//! - An expected R that is not finite clears no margin, `any` included.

use jiff::Timestamp;

use super::{
    calibration::Expected,
    config::Margins,
    features::LevelFeatures,
    payoff,
    store::{LoadedLevel, ModelSet, ModelStore, Pair, Swap},
    targets::{PerSide, Side},
};
use crate::strategy::risk::R;

/// The strategy's model sets as last listed, and the one swapped in so far.
#[derive(Debug)]
pub struct DecidingModels {
    models: ModelStore,
    /// The time each model set is valid from.
    listed: Vec<Timestamp>,
    model_sets: Swap<ModelSet>,
}

/// The side a decision picks, before any meta.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Picked {
    pub side: Side,
    /// The net R the pair expects from the trade (its `E'`).
    pub expected_r: R,
    pub expected: Expected,
}

#[derive(Debug)]
struct SideEvaluation {
    expected: Expected,
    picked: Option<Picked>,
}

#[derive(Debug)]
pub(super) struct RowEvaluation {
    pub expected: Expected,
    pub pick: Option<EvaluatedPick>,
}

#[derive(Debug)]
pub(super) struct EvaluatedPick {
    pub picked: Picked,
    pub meta: Option<MetaVerdict>,
}

/// Keeps a declined estimate too, which may be nonfinite, for scoring.
#[derive(Debug, Clone, Copy)]
pub(super) enum MetaVerdict {
    Accepted(R),
    Declined(f64),
}

impl Picked {
    /// Returns the side of the greatest finite `E'` of `expected` that clears its margin in
    /// `margins`, or `None` if no side clears or two tie (`payoff::pick`).
    #[must_use]
    pub fn among(expected: Expected, margins: Margins) -> Option<Self> {
        payoff::pick(margins.sides().filter_map(|(side, margin)| {
            let expected_r = R::finite(expected.of(side))?;
            let picked = Self {
                side,
                expected_r,
                expected,
            };
            Some((picked, expected_r, margin))
        }))
    }
}

impl MetaVerdict {
    /// The meta's verdict on a pick expecting `expected_r`, adjusted by its calibrated residual
    /// `delta`: accepted if `expected_r + delta` is finite and reaches `margin` (`R::reached_by`).
    pub(super) fn of(expected_r: R, delta: f64, margin: R) -> Self {
        let estimate = expected_r.as_f64() + delta;
        match R::finite(estimate).filter(|r| margin.reached_by(r.as_f64())) {
            Some(r) => Self::Accepted(r),
            None => Self::Declined(estimate),
        }
    }

    /// Returns whether the meta takes the trade.
    pub(super) const fn accepted(self) -> bool {
        matches!(self, Self::Accepted(_))
    }
}

impl EvaluatedPick {
    fn taken(self) -> Option<Taken> {
        let meta_expected_r = match self.meta {
            Some(MetaVerdict::Declined(_)) => return None,
            Some(MetaVerdict::Accepted(expected)) => Some(expected),
            None => None,
        };
        Some(Taken {
            side: self.picked.side,
            expected_r: self.picked.expected_r,
            expected: self.picked.expected,
            meta_expected_r,
        })
    }
}

/// A decision to trade the side picked. The meta takes it, if there is one.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Taken {
    pub side: Side,
    /// The pair's `E'`.
    pub expected_r: R,
    pub expected: Expected,
    /// The meta model's expected R, if one took the trade.
    pub meta_expected_r: Option<R>,
}

impl DecidingModels {
    /// Lists the model sets in `models`.
    ///
    /// # Errors
    ///
    /// Returns an error if the model sets cannot be listed.
    pub fn new(models: &ModelStore) -> anyhow::Result<Self> {
        Ok(Self {
            listed: models.model_sets()?,
            model_sets: models.swap(),
            models: models.clone(),
        })
    }

    /// Lists the model sets again. A failure keeps the previous list.
    ///
    /// # Errors
    ///
    /// Returns an error if the model sets cannot be listed.
    pub fn list(&mut self) -> anyhow::Result<()> {
        self.listed = self.models.model_sets()?;
        Ok(())
    }

    /// Decides the trade at `now` with the latest model set valid then.
    ///
    /// Returns `None` if:
    /// - No model set is valid yet.
    /// - No side is picked.
    /// - The meta's margin is not met.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The latest model set valid then fails its checks (`Swap::at`).
    /// - A model set with a meta holds no meta model.
    /// - A model fails to predict.
    pub fn decide(
        &mut self,
        now: Timestamp,
        features: &[f64],
        payoffs: PerSide<&[f64]>,
    ) -> anyhow::Result<Option<Taken>> {
        let Some((_, model_set)) = self.model_sets.at(now, &self.listed)? else {
            return Ok(None);
        };
        let row = Self::evaluate(model_set, features, payoffs)?;
        Ok(row.pick.and_then(EvaluatedPick::taken))
    }

    /// Evaluates the decision of `model_set` on `features` and each side's `payoffs`.
    ///
    /// # Errors
    ///
    /// Returns an error if a model fails to predict.
    ///
    /// # Panics
    ///
    /// Panics if the pair of levels is one the config refuses at load (`config::Levels`).
    pub(super) fn evaluate(
        model_set: &ModelSet,
        features: &[f64],
        payoffs: PerSide<&[f64]>,
    ) -> anyhow::Result<RowEvaluation> {
        let levels = model_set.levels();
        let (pair, margins, reads) = match &levels.primary {
            LoadedLevel::Pair {
                pair,
                margins,
                features,
            } => (pair, *margins, features),
            LoadedLevel::Filter { .. } => {
                unreachable!("a primary with a single `margin` is refused at load")
            }
        };
        let SideEvaluation { expected, picked } =
            Self::evaluate_sides(pair, margins, reads, features, payoffs)?;
        let Some(picked) = picked else {
            return Ok(RowEvaluation {
                expected,
                pick: None,
            });
        };
        let meta = match &levels.meta {
            None => None,
            Some(LoadedLevel::Filter {
                model,
                margin,
                features: reads,
            }) => {
                let delta = model.predict_delta(&reads.meta_row(features, payoffs, picked))?;
                Some(MetaVerdict::of(picked.expected_r, delta, *margin))
            }
            Some(LoadedLevel::Pair { .. }) => {
                unreachable!("a meta with a per-side `margin` behind a primary is refused at load")
            }
        };
        Ok(RowEvaluation {
            expected,
            pick: Some(EvaluatedPick { picked, meta }),
        })
    }

    /// Picks the side with the greatest finite `E'` that clears its margin in `margins`, of the
    /// decision of `features` and each side's `payoffs`, read as `reads` (`Pair::expect`).
    ///
    /// Returns `None` if no side clears its margin or two tie (`payoff::pick`).
    ///
    /// # Errors
    ///
    /// Returns an error if a model fails to predict.
    pub fn pick_among(
        pair: &Pair,
        margins: Margins,
        reads: &LevelFeatures,
        features: &[f64],
        payoffs: PerSide<&[f64]>,
    ) -> anyhow::Result<Option<Picked>> {
        Ok(Self::evaluate_sides(pair, margins, reads, features, payoffs)?.picked)
    }

    fn evaluate_sides(
        pair: &Pair,
        margins: Margins,
        reads: &LevelFeatures,
        features: &[f64],
        payoffs: PerSide<&[f64]>,
    ) -> anyhow::Result<SideEvaluation> {
        let expected = pair.expect(reads, features, payoffs)?;
        Ok(SideEvaluation {
            expected,
            picked: Picked::among(expected, margins),
        })
    }
}

#[cfg(test)]
pub(crate) mod testing;

#[cfg(test)]
mod tests;
