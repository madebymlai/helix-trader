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
mod tests {
    //! Tests decisions on stores under a temp dir, with no strategy.

    use std::{path::Path, rc::Rc};

    use nautilus_model::{identifiers::InstrumentId, types::Money};
    use rstest::rstest;

    use super::{
        testing::{
            AUD, Predicting, at, baseline, blueprint_of, both_sides, config, features, meta,
            meta_baseline, model_set_of, model_store, r, requirements, store, venue, with_meta,
        },
        *,
    };
    use crate::{
        backtest::Commission,
        model::{
            calibration::{CenteredSlope, Ksplit, Line},
            config::{Label, Level, LevelConfig, Margin, Margins, ModelConfig, NetR, SideMargin},
            dataset::DatasetVenue,
            features::{FeatureSet, testing::MID},
            learner::{LearnerConfig, LightGbmConfig, Model, TrainingSet},
            store::{
                ComponentModel, LoadedModel, ModelCalibration, ModelRole, StoredLevel, StoredModel,
                StoredModelSet,
            },
        },
        strategy::{Declared, EmaArgs, IndicatorsConfig, Series},
    };

    const MIDNIGHT: &str = "2026-10-22T00:00:00Z";
    const NOON: &str = "2026-10-22T12:00:00Z";

    /// The mid, which a baseline does not read.
    const ROW: [f64; 1] = [0.7];

    /// Each side's payoff features, its spread and its commission, the same.
    fn payoffs_of_one() -> PerSide<&'static [f64]> {
        PerSide {
            long: &[0.03, 0.23],
            short: &[0.03, 0.23],
        }
    }

    fn listed(models: &Path, config: &ModelConfig) -> DecidingModels {
        DecidingModels::new(&model_store(models, &features(), config)).unwrap()
    }

    fn listed_with(models: &Path, config: &ModelConfig, primary: Predicting) -> DecidingModels {
        let features = features();
        model_store(models, &features, config)
            .publish(&model_set_of(&features, config, MIDNIGHT, primary, None))
            .unwrap();
        listed(models, config)
    }

    fn decided(models: &mut DecidingModels, time: &str) -> Option<Taken> {
        models.decide(at(time), &ROW, payoffs_of_one()).unwrap()
    }

    fn expected(models: &mut DecidingModels, time: &str) -> Option<f64> {
        decided(models, time).map(|taken| taken.expected_r.as_f64())
    }

    /// Equal, up to rounding in a pair's calibration.
    fn near(actual: Option<f64>, expected: Option<f64>) {
        let near = match (actual, expected) {
            (Some(actual), Some(expected)) => (actual - expected).abs() < 1e-12,
            (actual, expected) => actual == expected,
        };
        assert!(near, "{actual:?} != {expected:?}");
    }

    fn side_taken(models: &mut DecidingModels) -> Option<Side> {
        decided(models, NOON).map(|taken| taken.side)
    }

    #[rstest]
    fn no_model_in_the_store_gives_no_trade() {
        let models = tempfile::tempdir().unwrap();

        assert_eq!(decided(&mut listed(models.path(), &config()), NOON), None);
    }

    /// A model learns targets net of its dataset commission, so another commission gives no trade.
    #[rstest]
    fn a_model_of_another_commission_gives_no_trade() {
        let models = tempfile::tempdir().unwrap();
        store(models.path())
            .publish(&baseline(MIDNIGHT, 8))
            .unwrap();
        let other_costs = ModelConfig {
            dataset: DatasetVenue {
                commission: Commission::PerOrder(Money::from("3 USD")),
                ..venue()
            },
            ..config()
        };
        let other_costs = blueprint_of(&features(), &other_costs, requirements())
            .model_store(models.path())
            .unwrap();

        assert_eq!(
            decided(&mut DecidingModels::new(&other_costs).unwrap(), NOON),
            None
        );
        assert_eq!(
            expected(&mut listed(models.path(), &config()), NOON),
            Some(r(8))
        );
    }

    #[rstest]
    fn no_model_valid_yet_gives_no_trade() {
        let models = tempfile::tempdir().unwrap();
        store(models.path())
            .publish(&baseline("2026-10-22T13:00:00Z", 8))
            .unwrap();

        assert_eq!(decided(&mut listed(models.path(), &config()), NOON), None);
    }

    #[rstest]
    fn a_decision_uses_the_latest_model_set_valid_at_or_before_it() {
        let models = tempfile::tempdir().unwrap();
        let store = store(models.path());
        for (valid_from, tenths) in [
            ("2026-10-22T10:00:00Z", 7),
            ("2026-10-22T12:00:00Z", 8),
            ("2026-10-22T13:00:00Z", 9),
        ] {
            store.publish(&baseline(valid_from, tenths)).unwrap();
        }
        let mut models = listed(models.path(), &config());

        let expectations = [
            "2026-10-22T11:00:00Z",
            "2026-10-22T12:00:00Z",
            "2026-10-22T12:59:59Z",
        ]
        .map(|time| expected(&mut models, time));

        assert_eq!(expectations, [Some(r(7)), Some(r(8)), Some(r(8))]);
    }

    #[rstest]
    fn a_model_set_published_after_a_decision_is_used_from_the_next() {
        let root = tempfile::tempdir().unwrap();
        let store = store(root.path());
        store.publish(&baseline("2026-10-22T10:00:00Z", 7)).unwrap();
        let mut models = listed(root.path(), &config());
        let before = expected(&mut models, NOON);

        // Live, a retrain at 12:00 publishes once its child finishes
        store.publish(&baseline(NOON, 9)).unwrap();
        models.list().unwrap();

        assert_eq!(before, Some(r(7)));
        assert_eq!(expected(&mut models, "2026-10-22T13:00:00Z"), Some(r(9)));
    }

    #[rstest]
    fn a_model_set_published_after_the_listing_is_not_used_until_listed_again() {
        let root = tempfile::tempdir().unwrap();
        let store = store(root.path());
        store.publish(&baseline("2026-10-22T10:00:00Z", 7)).unwrap();
        let mut models = listed(root.path(), &config());

        store.publish(&baseline(NOON, 9)).unwrap();

        assert_eq!(expected(&mut models, "2026-10-22T13:00:00Z"), Some(r(7)));
    }

    #[rstest]
    fn an_unreadable_store_fails_the_models_when_built() {
        let root = tempfile::tempdir().unwrap();
        store(root.path()).break_listing();

        let built = DecidingModels::new(&model_store(root.path(), &features(), &config()));

        let err = format!("{:#}", built.unwrap_err());
        assert!(err.contains(&root.path().display().to_string()), "{err}");
    }

    #[rstest]
    fn a_failed_listing_keeps_the_previous_list() {
        let root = tempfile::tempdir().unwrap();
        let store = store(root.path());
        store.publish(&baseline("2026-10-22T10:00:00Z", 7)).unwrap();
        let mut models = listed(root.path(), &config());

        store.publish(&baseline("2026-10-22T10:30:00Z", 9)).unwrap();
        store.break_listing();
        let listing = models.list();

        assert!(listing.is_err());
        assert_eq!(expected(&mut models, NOON), Some(r(7)));
    }

    #[rstest]
    fn a_store_listing_again_is_listed_again() {
        let root = tempfile::tempdir().unwrap();
        let store = store(root.path());
        store.publish(&baseline("2026-10-22T10:00:00Z", 7)).unwrap();
        let mut models = listed(root.path(), &config());

        store.publish(&baseline("2026-10-22T10:30:00Z", 9)).unwrap();
        store.break_listing();
        models.list().unwrap_err();
        store.mend_listing();
        models.list().unwrap();

        assert_eq!(expected(&mut models, NOON), Some(r(9)));
    }

    fn with_both_and_meta() -> ModelConfig {
        let mut config = both_sides();
        config.levels.meta = Some(meta());
        config
    }

    /// The side-call model predicts 1, so the long expects `level` plus 0.5R and the short, `level`
    /// less 0.5R, is never picked. The meta predicts 0.3, so it expects the long's `E'` plus
    /// `0.5 (0.3 - 0.1)`, which clears its margin of 0.15R.
    fn model_set(valid_from: &str, level: f64) -> StoredModelSet {
        let (features, config) = (features(), with_both_and_meta());
        let meta = meta_baseline(&features, &config, 8);
        model_set_of(
            &features,
            &config,
            valid_from,
            Predicting::Both {
                level,
                side_call: 1.0,
            },
            Some(meta),
        )
    }

    fn model_of(model_set: &mut StoredModelSet, role: ModelRole) -> &mut StoredModel {
        let levels = &mut model_set.levels;
        match (role, &mut levels.primary, levels.meta.as_mut()) {
            (ModelRole::Level, StoredLevel::Orthogonal { level, .. }, _) => level,
            (ModelRole::SideCall, StoredLevel::Orthogonal { side_call, .. }, _) => side_call,
            (ModelRole::Meta, _, Some(StoredLevel::One(meta))) => meta,
            _ => panic!("no {role:?} model"),
        }
    }

    type Refuse = fn(&mut StoredModelSet);

    fn level_of_other_feature_names(model_set: &mut StoredModelSet) {
        model_of(model_set, ModelRole::Level).manifest.feature_names = vec!["spread".to_string()];
    }

    fn level_of_another_fingerprint(model_set: &mut StoredModelSet) {
        model_of(model_set, ModelRole::Level).manifest.fingerprint = "f".repeat(64);
    }

    /// Makes the level model six wide, though a pair's rows are five wide: the mid, the mean spread and
    /// commission, and their differences.
    fn level_of_another_width(model_set: &mut StoredModelSet) {
        let set = TrainingSet::new(6, vec![0.5; 12], vec![0.5; 2]).unwrap();
        let level = model_of(model_set, ModelRole::Level);
        level.model = LearnerConfig::Baseline {}
            .fit(&set)
            .unwrap()
            .save()
            .unwrap();
        level.manifest.probes.clear();
    }

    fn level_not_predicting_its_probes(model_set: &mut StoredModelSet) {
        model_of(model_set, ModelRole::Level).manifest.probes[0].prediction = 0.25 + f64::EPSILON;
    }

    /// Gives the level model a level line of its own, which a one-sided primary's model has.
    fn level_with_a_level_line(model_set: &mut StoredModelSet) {
        model_of(model_set, ModelRole::Level).manifest.calibration =
            Some(ModelCalibration::Line(super::testing::AS_PREDICTED));
    }

    fn side_call_of_another_fingerprint(model_set: &mut StoredModelSet) {
        model_of(model_set, ModelRole::SideCall)
            .manifest
            .fingerprint = "f".repeat(64);
    }

    fn meta_of_another_fingerprint(model_set: &mut StoredModelSet) {
        model_of(model_set, ModelRole::Meta).manifest.fingerprint = "f".repeat(64);
    }

    fn meta_without_its_centered_slope(model_set: &mut StoredModelSet) {
        model_of(model_set, ModelRole::Meta).manifest.calibration = None;
    }

    /// Gives the meta a level line, which a one-sided primary's model has.
    fn meta_with_a_level_line(model_set: &mut StoredModelSet) {
        model_of(model_set, ModelRole::Meta).manifest.calibration =
            Some(ModelCalibration::Line(super::testing::AS_PREDICTED));
    }

    /// The 10:00 set has its long `0.125 + 0.5`, the noon set `0.25 + 0.5` mutated by `refuse`. Each
    /// decision from noon fails with an error naming the model set and `check`, and enters no trade on
    /// either set. Published again whole, the noon set is read again and used.
    #[rstest]
    #[case::of_the_levels_feature_names(level_of_other_feature_names as Refuse, "the primary's level model: its features")]
    #[case::of_the_levels_fingerprint(
        level_of_another_fingerprint,
        "the primary's level model: its fingerprint"
    )]
    #[case::of_the_levels_width(
        level_of_another_width,
        "the primary's level model: it takes 6 features"
    )]
    #[case::of_the_levels_probes(
        level_not_predicting_its_probes,
        "the primary's level model: it predicts"
    )]
    #[case::of_a_level_with_a_level_line(
        level_with_a_level_line,
        "the primary's level model: its manifest holds a level line"
    )]
    #[case::of_the_side_calls_fingerprint(
        side_call_of_another_fingerprint,
        "the primary's side_call model: its fingerprint"
    )]
    #[case::of_the_metas_fingerprint(
        meta_of_another_fingerprint,
        "the meta model: its fingerprint"
    )]
    #[case::of_a_meta_without_its_centered_slope(
        meta_without_its_centered_slope,
        "the meta model: its manifest holds no calibration"
    )]
    #[case::of_a_meta_with_a_level_line(
        meta_with_a_level_line,
        "the meta model: its manifest holds a level line"
    )]
    fn a_model_set_failing_a_check_stops_new_entries_naming_it_and_is_used_once_it_loads(
        #[case] refuse: Refuse,
        #[case] check: &str,
    ) {
        let root = tempfile::tempdir().unwrap();
        let config = with_both_and_meta();
        let set = model_store(root.path(), &features(), &config);
        set.publish(&model_set("2026-10-22T10:00:00Z", 0.125))
            .unwrap();
        let mut refused = model_set(NOON, 0.25);
        refuse(&mut refused);
        set.publish(&refused).unwrap();
        let mut models = DecidingModels::new(&set).unwrap();
        let mut decide = |time: &str| models.decide(at(time), &ROW, payoffs_of_one());

        let before = decide("2026-10-22T11:00:00Z").unwrap();
        let errors = ["2026-10-22T12:00:00Z", "2026-10-22T13:00:00Z"]
            .map(|time| format!("{:#}", decide(time).unwrap_err()));
        set.publish(&model_set(NOON, 0.25)).unwrap();
        let mended = decide("2026-10-22T14:00:00Z").unwrap();

        assert_eq!(before.map(|taken| taken.expected_r), Some(R::new(0.625)));

        for error in errors {
            assert!(error.contains("valid from 2026-10-22T12:00:00Z"), "{error}");
            assert!(error.contains(check), "{error}");
        }
        assert_eq!(mended.map(|taken| taken.expected_r), Some(R::new(0.75)));
    }

    #[rstest]
    fn a_side_expected_to_clear_its_margin_is_taken_with_its_expected_r_level_and_side_call() {
        let root = tempfile::tempdir().unwrap();
        let mut models = listed_with(root.path(), &config(), Predicting::One(Side::Long, 6));

        assert_eq!(
            decided(&mut models, NOON),
            Some(Taken {
                side: Side::Long,
                expected_r: R::new(0.1),
                expected: Expected {
                    level: 0.1,
                    side_call: 0.0,
                    level_z: 0.1,
                    side_call_z: 0.0,
                },
                meta_expected_r: None,
            })
        );
    }

    /// The long expects the level plus half the side call, the short the level less half: 0 and 0.5,
    /// 0.375 and 0.125, and 0.25 each.
    #[rstest]
    #[case::the_short_expected_the_more(both_sides(), (0.25, -0.5), Some((Side::Short, 0.5)))]
    #[case::the_long_expected_the_more(both_sides(), (0.25, 0.25), Some((Side::Long, 0.375)))]
    #[case::two_expected_alike(both_sides(), (0.25, 0.0), None)]
    #[case::neither_clearing_its_margin(
    {
        let mut config = config();
        config.levels.primary.label = Label::NetR(NetR { margin: Margin::PerSide(Margins {
            long: Some(SideMargin::AtLeast(R::new(0.5))),
            short: Some(SideMargin::AtLeast(R::new(0.5))),
        }) });
        config
    },
    (0.25, 0.25),
    None
)]
    fn of_two_sides_clearing_their_margins_the_one_expected_the_more_trades(
        #[case] config: ModelConfig,
        #[case] (level, side_call): (f64, f64),
        #[case] traded: Option<(Side, f64)>,
    ) {
        let root = tempfile::tempdir().unwrap();
        let mut models = listed_with(root.path(), &config, Predicting::Both { level, side_call });

        let taken = decided(&mut models, NOON);

        assert_eq!(
            taken.map(|taken| (taken.side, taken.expected_r.as_f64())),
            traded
        );
    }

    /// A long-only model never reads a pair whose short expects 0.25R, which a model of both sides
    /// would sell on.
    #[rstest]
    fn a_long_only_model_never_sells() {
        let root = tempfile::tempdir().unwrap();
        let mut both = listed_with(
            root.path(),
            &both_sides(),
            Predicting::Both {
                level: 0.0,
                side_call: -0.5,
            },
        );
        let mut long = listed(root.path(), &config());

        assert_eq!(side_taken(&mut both), Some(Side::Short));
        assert_eq!(side_taken(&mut long), None);
    }

    /// A baseline of `width` features, predicting `prediction` whatever the row.
    fn predicting(width: usize, prediction: f64) -> Model {
        let set = TrainingSet::new(width, vec![0.5; width], vec![prediction]).unwrap();
        LearnerConfig::Baseline {}.fit(&set).unwrap()
    }

    /// A pair's model in no store, reading the five values of a pair's row.
    fn in_hand(prediction: f64) -> ComponentModel {
        ComponentModel::new(predicting(5, prediction), prediction)
    }

    /// A pair in no store, its level model predicting 0.25 and its side-call model -0.1, which its
    /// calibration takes to `C' = 0.1 + 0.5 * 0.25 = 0.225` and `D' = 1.5 * -0.1 = -0.15`: the long
    /// expects 0.15R and the short 0.3R.
    fn pair_in_hand() -> Pair {
        Pair::Orthogonal {
            level: in_hand(0.25),
            side_call: in_hand(-0.1),
            calibration: Ksplit {
                level: Line {
                    alpha: 0.1,
                    beta: 0.5,
                    center: 0.0,
                    scale: 1.0,
                },
                side_call: CenteredSlope {
                    center: 0.0,
                    scale: 1.0,
                    beta: 1.5,
                },
            },
        }
    }

    fn picked_in_hand(pair: &Pair, margins: Margins) -> Option<Picked> {
        DecidingModels::pick_among(
            pair,
            margins,
            &features().level(Level::Primary),
            &ROW,
            payoffs_of_one(),
        )
        .unwrap()
    }

    #[rstest]
    fn a_pair_in_hand_is_picked_among_on_its_calibrated_expectation() {
        let picked = picked_in_hand(
            &pair_in_hand(),
            Margins {
                long: Some(SideMargin::AtLeast(R::new(0.0))),
                short: Some(SideMargin::AtLeast(R::new(0.0))),
            },
        )
        .unwrap();

        assert_eq!(picked.side, Side::Short);

        for (actual, expected) in [
            (picked.expected_r.as_f64(), 0.3),
            (picked.expected.level, 0.225),
            (picked.expected.side_call, -0.15),
        ] {
            assert!((actual - expected).abs() < 1e-12, "{picked:?}");
        }
    }

    #[rstest]
    fn a_side_of_a_pair_in_hand_is_held_to_its_own_margin() {
        let picked = picked_in_hand(
            &pair_in_hand(),
            Margins {
                long: Some(SideMargin::AtLeast(R::new(0.0))),
                short: Some(SideMargin::AtLeast(R::new(0.35))),
            },
        );

        assert_eq!(picked.map(|picked| picked.side), Some(Side::Long));
    }

    /// A pair in no store whose calibration takes its level model's 0.25 to `C' = alpha` and its
    /// side-call model's -0.1 to `D' = -0.1 beta`.
    fn pair_calibrated_to(alpha: f64, beta: f64) -> Pair {
        Pair::Orthogonal {
            level: in_hand(0.25),
            side_call: in_hand(-0.1),
            calibration: Ksplit {
                level: Line {
                    alpha,
                    beta: 0.0,
                    center: 0.0,
                    scale: 1.0,
                },
                side_call: CenteredSlope {
                    center: 0.0,
                    scale: 1.0,
                    beta,
                },
            },
        }
    }

    const ANY: Margins = Margins {
        long: Some(SideMargin::Any),
        short: Some(SideMargin::Any),
    };

    /// The long expects `-1000 - 0.05` R and the short `-1000 + 0.05` R.
    #[rstest]
    fn of_two_sides_of_any_margin_the_one_expected_the_more_trades_however_far_below_nought() {
        let picked = picked_in_hand(&pair_calibrated_to(-1000.0, 1.0), ANY);

        assert_eq!(picked.map(|picked| picked.side), Some(Side::Short));
    }

    /// A side call of slope nought expects the long and the short alike.
    #[rstest]
    fn two_sides_of_any_margin_expected_alike_trade_neither() {
        assert_eq!(picked_in_hand(&pair_calibrated_to(-0.5, 0.0), ANY), None);
    }

    #[rstest]
    #[case::nan(f64::NAN)]
    #[case::minus_infinity(f64::NEG_INFINITY)]
    #[case::infinity(f64::INFINITY)]
    fn an_expected_r_not_finite_clears_no_margin_of_any(#[case] level: f64) {
        assert_eq!(picked_in_hand(&pair_calibrated_to(level, 1.0), ANY), None);
    }

    /// The short's model reads the mid and the short's spread and commission, and predicts 0.5, which
    /// its level line takes to `0.25 + 0.5 * 0.5`.
    #[rstest]
    fn a_one_sided_pair_in_hand_expects_its_level_line_and_no_side_call() {
        let pair = Pair::OneSide {
            side: Side::Short,
            model: LoadedModel::new(
                predicting(3, 0.5),
                Line {
                    alpha: 0.25,
                    beta: 0.5,
                    center: 0.0,
                    scale: 1.0,
                },
                0.5,
            ),
        };

        let picked = picked_in_hand(
            &pair,
            Margins {
                long: None,
                short: Some(SideMargin::AtLeast(R::new(0.0))),
            },
        );

        assert_eq!(
            picked,
            Some(Picked {
                side: Side::Short,
                expected_r: R::new(0.5),
                expected: Expected {
                    level: 0.5,
                    side_call: 0.0,
                    level_z: 0.5,
                    side_call_z: 0.0,
                },
            })
        );
    }

    /// Each side's baseline is the level model's plus or less half the side-call model's, its weighted
    /// mean R: `0.25 + 0.5 / 2` and `0.25 - 0.5 / 2`. One side's is its model's.
    #[rstest]
    #[case::the_long_of_a_pair(Side::Long, 0.5)]
    #[case::the_short_of_a_pair(Side::Short, 0.0)]
    fn a_pairs_baseline_of_a_side_is_its_levels_plus_or_less_half_its_side_calls(
        #[case] side: Side,
        #[case] baseline: f64,
    ) {
        let pair = Pair::Orthogonal {
            level: in_hand(0.25),
            side_call: in_hand(0.5),
            calibration: super::testing::UNCHANGED,
        };

        assert_eq!(pair.baseline(side), baseline);
    }

    #[rstest]
    fn a_one_sided_pairs_baseline_is_its_models() {
        let pair = Pair::OneSide {
            side: Side::Short,
            model: LoadedModel::new(predicting(3, 0.5), super::testing::AS_PREDICTED, -0.125),
        };

        assert_eq!(pair.baseline(Side::Short), -0.125);
    }

    fn with_meta_of(models: &Path, config: &ModelConfig, tenths: Option<usize>) -> DecidingModels {
        let features = features();
        let meta = tenths.map(|tenths| meta_baseline(&features, config, tenths));
        published_with(models, config, Predicting::One(Side::Long, 6), meta)
    }

    fn published_with(
        models: &Path,
        config: &ModelConfig,
        primary: Predicting,
        meta: Option<StoredModel>,
    ) -> DecidingModels {
        let features = features();
        let set = model_store(models, &features, config);
        set.publish(&model_set_of(&features, config, MIDNIGHT, primary, meta))
            .unwrap();
        DecidingModels::new(&set).unwrap()
    }

    /// The long expects 0.1R, and the meta predicts 0.3: it expects `0.1 + 0.5 (0.3 - 0.1)`, 0.2R,
    /// clearing its margin of 0.15R.
    #[rstest]
    fn a_meta_model_from_its_margin_takes_the_side_picked_at_the_primarys_expected_r_plus_its_residual()
     {
        let root = tempfile::tempdir().unwrap();
        let mut models = with_meta_of(root.path(), &with_meta(meta()), Some(8));

        let taken = decided(&mut models, NOON).unwrap();

        assert_eq!(
            (taken.side, taken.expected_r, taken.expected),
            (
                Side::Long,
                R::new(0.1),
                Expected {
                    level: 0.1,
                    side_call: 0.0,
                    level_z: 0.1,
                    side_call_z: 0.0,
                }
            )
        );
        near(taken.meta_expected_r.map(R::as_f64), Some(0.2));
    }

    /// The long expects 0.1R, and the meta predicts nought: it expects `0.1 + 0.5 (0 - 0.1)`, 0.05R,
    /// below its margin of 0.15R.
    #[rstest]
    fn a_meta_model_below_its_margin_takes_no_trade() {
        let root = tempfile::tempdir().unwrap();
        let mut models = with_meta_of(root.path(), &with_meta(meta()), Some(5));

        assert_eq!(decided(&mut models, NOON), None);
    }

    /// A meta of slope nought, a baseline's or a learner's, expects the primary's `E'` to the bit on
    /// whatever row: a long of 0.3R, a long of `0.25 + 0.6 / 2` and a short of `0.25 + 0.6 / 2`,
    /// wherever its prediction sits from its center.
    #[rstest]
    #[case::a_baseline_behind_one_side(Predicting::One(Side::Long, 8), false)]
    #[case::a_baseline_behind_two(Predicting::Both { level: 0.25, side_call: 0.6 }, false)]
    #[case::a_learner_behind_a_buy(Predicting::Both { level: 0.25, side_call: 0.6 }, true)]
    #[case::a_learner_behind_a_sell(Predicting::Both { level: 0.25, side_call: -0.6 }, true)]
    fn a_meta_of_slope_nought_expects_the_primarys_expected_r(
        #[case] primary: Predicting,
        #[case] learned: bool,
    ) {
        let root = tempfile::tempdir().unwrap();
        let mut config = match primary {
            Predicting::One(..) => config(),
            Predicting::Both { .. } => both_sides(),
        };
        config.levels.meta = Some(lightgbm_meta());
        let mut meta = if learned {
            learned_meta(&config)
        } else {
            meta_baseline(&features(), &config, 9)
        };
        meta.manifest.calibration = Some(ModelCalibration::Centered(CenteredSlope {
            center: 0.3,
            scale: 1.0,
            beta: 0.0,
        }));
        let mut models = published_with(root.path(), &config, primary, Some(meta));

        let taken = decided(&mut models, NOON).unwrap();

        assert_eq!(taken.meta_expected_r, Some(taken.expected_r));
    }

    /// The set of 10:00 has a meta that takes its long. The set of 11:00 has a long of 0.4R and a meta
    /// predicting -0.5, which expects `0.4 + 0.5 (-0.5 - 0.1)`, 0.1R, below its margin, so at noon the
    /// latest set takes no trade, and does not pair its long with the 10:00 meta.
    #[rstest]
    fn a_meta_never_decides_beside_the_sides_of_another_model_set() {
        let root = tempfile::tempdir().unwrap();
        let (features, config) = (features(), with_meta(meta()));
        let set = model_store(root.path(), &features, &config);
        for (valid_from, tenths, meta) in [
            ("2026-10-22T10:00:00Z", 6, 8),
            ("2026-10-22T11:00:00Z", 9, 0),
        ] {
            set.publish(&model_set_of(
                &features,
                &config,
                valid_from,
                Predicting::One(Side::Long, tenths),
                Some(meta_baseline(&features, &config, meta)),
            ))
            .unwrap();
        }
        let mut models = DecidingModels::new(&set).unwrap();

        let taken = decided(&mut models, "2026-10-22T10:30:00Z");
        let at_noon = decided(&mut models, NOON);

        assert_eq!(taken.map(|taken| taken.expected_r), Some(R::new(0.1)));
        near(
            taken.and_then(|taken| taken.meta_expected_r).map(R::as_f64),
            Some(0.2),
        );
        assert_eq!(at_noon, None);
    }

    fn lightgbm_meta() -> LevelConfig {
        LevelConfig {
            learner: LearnerConfig::LightGbm(LightGbmConfig::builder().build()),
            ..meta()
        }
    }

    /// Fits a meta with at least 300 rows on each side of a split, where LightGBM's leaves need 200
    /// horizons by default. Its rows are the mid, the payoff, the side picked, a signed side-call
    /// z-score from 0.2 to 0.8 and a level z-score of nought: it learns that a buy whose signed
    /// side-call z-score is 0.5 or more wins, and every other pick loses.
    fn learned_meta(config: &ModelConfig) -> StoredModel {
        let (mut rows, mut labels) = (vec![], vec![]);

        for side in [1.0, -1.0] {
            for hundredths in 20..80 {
                for _ in 0..10 {
                    rows.extend([0.7, 0.03, 0.23, side, f64::from(hundredths) / 100.0, 0.0]);
                    labels.push(if side > 0.0 && hundredths >= 50 {
                        1.0
                    } else {
                        -1.0
                    });
                }
            }
        }
        let learner = &config.levels.meta.as_ref().unwrap().learner;
        let fitted = learner
            .fit(&TrainingSet::new(6, rows, labels).unwrap())
            .unwrap();
        let mut meta = meta_baseline(&features(), config, 5);
        meta.manifest.learner = learner.clone();
        meta.model = fitted.save().unwrap();
        meta
    }

    fn learned_meta_decision(side_call: f64) -> Option<Taken> {
        let root = tempfile::tempdir().unwrap();
        let mut config = both_sides();
        config.levels.meta = Some(lightgbm_meta());
        let meta = learned_meta(&config);
        let primary = Predicting::Both {
            level: 0.0,
            side_call,
        };
        let mut models = published_with(root.path(), &config, primary, Some(meta));
        decided(&mut models, NOON)
    }

    /// The meta reads the side picked and the side call signed by it from their places in the row:
    /// the long picked on a side call of 0.6 and the short on one of -0.6 have the same signed side
    /// call, 0.6, and the buy alone wins.
    #[rstest]
    #[case::a_buy_above(0.6, Some(Side::Long))]
    #[case::a_buy_below(0.4, None)]
    #[case::a_sell(-0.6, None)]
    fn a_meta_model_decides_on_the_side_call_of_the_decision(
        #[case] side_call: f64,
        #[case] taken: Option<Side>,
    ) {
        let decided = learned_meta_decision(side_call);

        assert_eq!(decided.map(|taken| taken.side), taken);
    }

    /// Makes `meta`, learned by LightGBM, predict NaN on any row, with every leaf NaN. LightGBM finds
    /// its trees by their sizes, if its text gives them, and those are no longer theirs.
    fn predicting_nan(mut meta: StoredModel) -> StoredModel {
        let text = meta
            .model
            .as_str()
            .lines()
            .filter(|line| !line.starts_with("tree_sizes="))
            .map(|line| {
                if line.starts_with("leaf_value=") {
                    let leaves = line.split_whitespace().count();
                    format!("leaf_value={}", vec!["nan"; leaves].join(" "))
                } else {
                    line.to_string()
                }
            })
            .collect::<Vec<_>>()
            .join("\n");
        meta.model = text.into();
        let row = features().level(Level::Meta).meta_row(
            &ROW,
            payoffs_of_one(),
            Picked {
                side: Side::Long,
                expected_r: R::new(0.3),
                expected: Expected {
                    level: 0.0,
                    side_call: 0.6,
                    level_z: 0.0,
                    side_call_z: 0.6,
                },
            },
        );
        let loaded = meta
            .load_meta(&meta.manifest.feature_names, &meta.manifest.fingerprint)
            .unwrap();
        assert!(loaded.predict_delta(&row).unwrap().is_nan());
        meta
    }

    #[rstest]
    fn a_nan_meta_expectation_takes_no_trade() {
        let root = tempfile::tempdir().unwrap();
        let config = with_meta(lightgbm_meta());
        let meta = predicting_nan(learned_meta(&config));
        let mut models = published_with(
            root.path(),
            &config,
            Predicting::One(Side::Long, 8),
            Some(meta),
        );

        assert_eq!(decided(&mut models, NOON), None);
    }

    const ONLY_META: Declared<EmaArgs> = Declared::new("only_meta");
    const ONLY_PRIMARY: Declared<EmaArgs> = Declared::new("only_primary");

    /// The last mid of AUD/USD three times: for the meta alone, for both levels, for the primary
    /// alone.
    fn by_level() -> Rc<FeatureSet> {
        let tables: IndicatorsConfig = toml::from_str(
            r#"
        only_meta = { period = 1, price_type = "MID" }
        mid = { period = 1, price_type = "MID" }
        only_primary = { period = 1, price_type = "MID" }
        "#,
        )
        .unwrap();
        let quotes = [Series::quotes(InstrumentId::from(AUD))];
        FeatureSet::builder()
            .feature(&quotes, ONLY_META.meta(), &tables)
            .feature(&quotes, MID, &tables)
            .feature(&quotes, ONLY_PRIMARY.primary(), &tables)
            .build()
            .unwrap()
    }

    /// `model` as a fake of its width, which predicts its row's first value, probed on no row.
    fn fake(mut model: StoredModel) -> StoredModel {
        let width = model.manifest.feature_names.len();
        let set = TrainingSet::new(width, vec![0.5; width], vec![0.0]).unwrap();
        model.manifest.learner = LearnerConfig::Fake {};
        model.manifest.probes.clear();
        model.model = LearnerConfig::Fake {}.fit(&set).unwrap().save().unwrap();
        model
    }

    /// The primary's row starts at the mid, 0.7, and the meta's at its own feature, 3, which its
    /// centered slope takes to `0.5 (3 - 0.1)` over the long's 0.7R.
    #[rstest]
    fn each_level_decides_on_its_own_row_of_the_decisions_features() {
        let root = tempfile::tempdir().unwrap();
        let (features, config) = (by_level(), with_meta(meta()));
        let mut model_set = model_set_of(
            &features,
            &config,
            MIDNIGHT,
            Predicting::One(Side::Long, 5),
            Some(fake(meta_baseline(&features, &config, 5))),
        );
        let StoredLevel::One(long) = &mut model_set.levels.primary else {
            panic!("{model_set:?}");
        };
        **long = fake((**long).clone());
        let store = model_store(root.path(), &features, &config);
        store.publish(&model_set).unwrap();
        let mut models = DecidingModels::new(&store).unwrap();

        let taken = models
            .decide(at(NOON), &[3.0, 0.7, 5.0], payoffs_of_one())
            .unwrap()
            .unwrap();

        near(Some(taken.expected_r.as_f64()), Some(0.7));
        near(taken.meta_expected_r.map(R::as_f64), Some(2.15));
    }

    /// The last mid of AUD/USD, for the primary alone, so the meta's row starts at its payoff.
    fn for_the_primary_alone() -> Rc<FeatureSet> {
        let tables: IndicatorsConfig =
            toml::from_str(r#"only_primary = { period = 1, price_type = "MID" }"#).unwrap();
        FeatureSet::builder()
            .feature(
                &[Series::quotes(InstrumentId::from(AUD))],
                ONLY_PRIMARY.primary(),
                &tables,
            )
            .build()
            .unwrap()
    }

    /// The long's spread is 0.4 and the short's 0.9. The meta predicts the first value of its row, the
    /// picked side's spread, which its centered slope takes to `0.5 (0.4 - 0.1)` for the long and
    /// `0.5 (0.9 - 0.1)` for the short. A side call of 0.25 picks the long, and of -0.25 the short,
    /// each expecting `0.25 + 0.25 / 2`.
    #[rstest]
    #[case::the_long(0.25, Side::Long, 0.525)]
    #[case::the_short(-0.25, Side::Short, 0.775)]
    fn a_meta_reads_the_payoff_of_the_side_picked(
        #[case] side_call: f64,
        #[case] side: Side,
        #[case] meta_expected_r: f64,
    ) {
        let root = tempfile::tempdir().unwrap();
        let features = for_the_primary_alone();
        let mut config = both_sides();
        config.levels.meta = Some(meta());
        let store = model_store(root.path(), &features, &config);
        store
            .publish(&model_set_of(
                &features,
                &config,
                MIDNIGHT,
                Predicting::Both {
                    level: 0.25,
                    side_call,
                },
                Some(fake(meta_baseline(&features, &config, 5))),
            ))
            .unwrap();
        let mut models = DecidingModels::new(&store).unwrap();
        let payoffs = PerSide {
            long: &[0.4, 0.23][..],
            short: &[0.9, 0.23][..],
        };

        let taken = models.decide(at(NOON), &[0.7], payoffs).unwrap().unwrap();

        assert_eq!(taken.side, side);
        near(taken.meta_expected_r.map(R::as_f64), Some(meta_expected_r));
    }
}
