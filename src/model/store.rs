//! Stores the model sets that a strategy's trains publish, each valid from its retrain time.
//!
//! A model set (`StoredModelSet`) holds the models of one train, level by level
//! (`config::Levels`): the primary, and the meta if the strategy has one. Every model set then
//! holds one. A level holds the models of its label's rule (`config::Label`):
//! - A per-side `margin` trading both sides: a level model and a side-call model, with the
//!   calibration of their pair (`Pair::Orthogonal`).
//! - A per-side `margin` trading one side: that side's model, with its level line
//!   (`Pair::OneSide`).
//! - A single `margin`: one model, with its centered slope (`LoadedMeta`).
//! - A `realized_vol` label: one model, with its level line and its smearing factors
//!   (`volatility::VolatilityModel`).
//!
//! A model set is self-contained. Its train alone fixes it as of its retrain time, and it derives
//! nothing from another model set. Its meta is learned from an out-of-fold primary that the train
//! does not publish (`train`). A decision uses the latest model set valid at or before it, all its
//! levels together.
//!
//! A strategy's model sets are in one directory, named by:
//! - The strategy id.
//! - The dataset's fingerprint (`dataset::fingerprint`).
//! - The model set key.
//!
//! The key covers the store `VERSION`, the retrain interval, and each level's training settings, or
//! none for a strategy without a meta: its label with its rule and settings (the primary's margins
//! decide the meta's rows), learner, window and fewest rows.
//!
//! Backtest and live read the same list.
//!
//! Only a model's blueprint (`blueprint::ModelBlueprint`) builds a `ModelStore`. The blueprint
//! computes the fingerprint once. The store holds the features each level reads
//! (`features::LevelFeatures`) and the feature names of its models, those features then its rule's
//! extras. A meta with a per-side `margin` behind a volatility primary reads the primary's forecast
//! too (`features::VOLATILITY_FORECAST`). A train publishes its models with them, and each model
//! is checked against them. A loaded level holds its features, from which a decision builds the
//! level's rows.
//!
//! `Swap` uses the latest valid model set at each decision, loaded and checked as a whole. If a
//! model set fails a check, `Swap` refuses it with an error naming the model set and the check. No
//! decision is made on it or on the one before it. It is read again at the next decision.
//!
//! A model set is a directory `<valid from>/` (RFC 3339). It holds:
//! - Its manifest `model_set.json` (`ModelSetManifest`). It holds the calibration of each level
//!   trading both sides.
//! - The directory of the publish that wrote it, with a directory per level, `primary/` and
//!   `meta/`. Each model's file is named after its role (`ModelRole`): a level trading both sides
//!   holds `level.json` and `side_call.json`, one trading one side `long.json` or `short.json`,
//!   a level with a single `margin` `model.json`, and a `realized_vol` label `volatility.json`.
//!
//! A publish works in this order:
//! 1. It writes and syncs the models in a directory named by the process and the publish.
//! 2. It writes the manifest, naming that directory, to a temporary file beside the manifest path.
//! 3. It syncs that file and renames it onto the manifest path.
//!
//! The manifest is the commit marker. A model set without one is not listed, so:
//! - A crash leaves no listed model set with cut-short files.
//! - Concurrent publishers never write each other's files, and the last manifest names the models
//!   of one publish.
//!
//! The reader reads and loads each level by its label's rule in the config, never by what the
//! manifests hold.
//!
//! A model's file holds its manifest (`ModelManifest`) and the model as its adapter saved it. A
//! level model predicts the sides' mean R and a side-call model the long's R less the short's, and
//! their pair calibrates both at once (`Pair::expect`). A one-sided primary's model predicts its
//! side's R, calibrated by its own level line (`LoadedModel`). A meta's predicts the residual of
//! the R of the trade of the side picked over the primary's `E'` of it, calibrated by its own
//! centered slope (`LoadedMeta`). A volatility primary's predicts the label `y`, calibrated by its
//! level line and read with its smearing factors (`volatility::VolatilityModel`). Loading refuses a model whose manifest names another role than
//! its file's, or holds another calibration than its role's (`ModelCalibration`). A reloaded model
//! is checked by predicting its probes, never by its bytes. JSON has no NaN, so a probe row and
//! prediction write NaN and the infinities as strings.

use std::{
    collections::BTreeMap,
    fmt::Debug,
    fs,
    io::Write,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

use anyhow::Context;
use jiff::Timestamp;
use nautilus_model::identifiers::StrategyId;
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use super::{
    blueprint::ModelBlueprint,
    calibration::{CenteredSlope, Expected, Ksplit, Line},
    config::{
        Band, Label, Level, LevelConfig, Levels, Margin, Margins, ModelConfig, NetR,
        RealizedVolLabel, SideMargin, Traded,
    },
    features::{Fingerprint, LevelFeatures},
    learner::{LearnerConfig, Model, SavedModel},
    schedule::Retrain,
    targets::{PerSide, Side, TargetConfig},
    volatility::{Smearing, VolatilityForecast, VolatilityModel},
};
use crate::strategy::risk::R;

const MANIFEST: &str = "model_set.json";

/// The calibrations a model's manifest holds, by name (`ModelCalibration::held`).
const LINE: &str = "a level line";
const CENTERED: &str = "a centered slope";
const SMEARED: &str = "a level line and smearing factors";
const NONE: &str = "no calibration of its own";

/// The name of the file of a meta's model. Every other model's file is named after its role
/// (`ModelRole::name`).
const MODEL: &str = "model";

const EXTENSION: &str = "json";

/// The publishes of this process so far, which tell its directories and temporary files apart.
static PUBLISHES: AtomicU64 = AtomicU64::new(0);

/// The version of the manifests, layout and reading of a published model set.
///
/// It is keyed with the model set key (`model_set_directory`). Bump it by hand when they change,
/// which keys every store anew and trains every model again.
const VERSION: u32 = 20;

/// A strategy's published model sets, keyed by its dataset's fingerprint and its model set key.
#[derive(Debug, Clone)]
pub struct ModelStore {
    directory: PathBuf,
    /// The fingerprint each model is checked against.
    fingerprint: String,
    levels: Levels<ModelLevel>,
}

/// A level of a model store, with its config, the features it reads and the feature names of its
/// models.
#[derive(Debug, Clone)]
pub struct ModelLevel {
    config: LevelConfig,
    features: LevelFeatures,
    feature_names: Vec<String>,
}

/// One train's models as published and read back, a level for each of the strategy's.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredModelSet {
    pub valid_from: Timestamp,
    pub levels: Levels<StoredLevel>,
}

/// The models of a level as published and read back, by its label's rule.
#[derive(Debug, Clone, PartialEq)]
pub enum StoredLevel {
    /// A per-side `margin` trading both sides: the level and side-call models, and the calibration
    /// of their pair.
    Orthogonal {
        level: Box<StoredModel>,
        side_call: Box<StoredModel>,
        calibration: Ksplit,
    },
    /// A per-side `margin` trading one side, or a single `margin`: one model, with its own
    /// calibration in its manifest (`ModelCalibration`).
    One(Box<StoredModel>),
}

/// A model set's manifest, written last as its commit marker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct ModelSetManifest {
    /// The directory of the publish that holds the model files.
    publish: String,
    /// The calibration of the pair of each level trading both sides.
    calibrations: BTreeMap<Level, Ksplit>,
}

/// A model set loaded and checked, as a decision uses it.
#[derive(Debug)]
pub struct ModelSet {
    levels: Levels<LoadedLevel>,
}

/// A level of a model set, loaded and checked by its label's rule, with the rule's settings and
/// the features the level reads.
#[derive(Debug)]
pub enum LoadedLevel {
    /// A per-side `margin`: picks the side.
    Pair {
        pair: Pair,
        margins: Margins,
        features: LevelFeatures,
    },
    /// A single `margin`: takes or leaves the side picked, at or above the margin.
    Filter {
        model: LoadedMeta,
        margin: R,
        features: LevelFeatures,
    },
    /// A `realized_vol` label: passes or holds the decision by its forecast.
    Volatility {
        model: VolatilityModel,
        band: Band,
        features: LevelFeatures,
    },
}

/// The models of a per-side `margin`'s level of one model set, loaded and checked together, by
/// the sides it trades.
#[derive(Debug)]
pub enum Pair {
    /// One side: its model of the side's R, with its level line.
    OneSide { side: Side, model: LoadedModel },
    /// Both sides: the level model of their mean R and the side-call model of the long's R less
    /// the short's, both reading one row, with their calibration.
    Orthogonal {
        level: ComponentModel,
        side_call: ComponentModel,
        calibration: Ksplit,
    },
}

/// A published model and its manifest.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredModel {
    pub manifest: ModelManifest,
    pub model: SavedModel,
}

/// What a published model learns, which names its file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelRole {
    /// A one-sided primary's model of the long's net R, `Y_L`.
    Long,
    /// A one-sided primary's model of the short's net R, `Y_S`.
    Short,
    /// A two-sided primary's model of the sides' mean net R, `(Y_L + Y_S) / 2`.
    Level,
    /// A two-sided primary's model of the long's net R less the short's, `Y_L - Y_S`.
    SideCall,
    /// A filtering meta's model of the residual of the net R of the trade of the side picked over
    /// the primary's `E'` of it.
    Meta,
    /// A volatility primary's model of the label `y` (`volatility::label`).
    Volatility,
}

/// A model's own calibration, which its manifest holds by its role (`ModelRole`). A two-sided
/// primary's level and side-call models hold none: their pair's is the model set's.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelCalibration {
    /// A one-sided primary's level line of its side's R.
    Line(Line),
    /// A meta's slope of the residual over the primary's `E'`, centered on its mean prediction,
    /// with no intercept (`LoadedMeta`).
    Centered(CenteredSlope),
    /// A volatility primary's level line of `y`, and the smearing factors of its residuals
    /// (`volatility::VolatilityModel`).
    Smeared { line: Line, smearing: Smearing },
}

/// What a published model is, enough to check it before use.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ModelManifest {
    /// The fingerprint of its dataset.
    pub fingerprint: String,
    /// The feature names, in the order of a row's values.
    pub feature_names: Vec<String>,
    pub target: TargetConfig,
    pub role: ModelRole,
    pub learner: LearnerConfig,
    /// The model's own calibration: a one-sided primary's level line, a meta's centered slope, a
    /// volatility primary's level line and smearing factors. None
    /// for a two-sided primary's level and side-call models, which their pair calibrates
    /// (`ModelSetManifest::calibrations`).
    pub calibration: Option<ModelCalibration>,
    /// The time that the out-of-fold primary was fitted as of. A meta learned from its picks, or
    /// from its passes behind a volatility primary. None for a primary's model.
    pub out_of_fold: Option<Timestamp>,
    /// The constant model that its scores are read beside. It is the uniqueness-weighted training
    /// mean of its label on the rows of the model's window, which it was fitted on, and a filtering
    /// meta's that of the R of its picks, not of their residual.
    pub baseline: f64,
    /// Rows spread across the model's window, with the predictions it made on them before any
    /// calibration.
    pub probes: Vec<Probe>,
}

/// A row and the prediction a model made on it when fitted.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Probe {
    #[serde(with = "values")]
    pub row: Vec<f64>,
    #[serde(with = "values::one")]
    pub prediction: f64,
}

impl ModelRole {
    /// The model of `side` of a one-sided primary.
    #[must_use]
    pub const fn of(side: Side) -> Self {
        match side {
            Side::Long => Self::Long,
            Side::Short => Self::Short,
        }
    }

    /// Its name, as its manifest writes it.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Long => "long",
            Self::Short => "short",
            Self::Level => "level",
            Self::SideCall => "side_call",
            Self::Meta => "meta",
            Self::Volatility => "volatility",
        }
    }

    /// The calibration its model's manifest holds, as `ModelCalibration::held` names it: a level
    /// line for a one-sided primary's, a centered slope for a meta's, a level line and smearing
    /// factors for a volatility primary's, and none for a two-sided primary's level and side-call
    /// models, which their pair calibrates.
    const fn calibration(self) -> &'static str {
        match self {
            Self::Long | Self::Short => LINE,
            Self::Meta => CENTERED,
            Self::Volatility => SMEARED,
            Self::Level | Self::SideCall => NONE,
        }
    }

    /// The name of its model's file: its name, or `MODEL` for a meta.
    fn file(self) -> String {
        let stem = match self {
            Self::Meta => MODEL,
            role => role.name(),
        };
        format!("{stem}.{EXTENSION}")
    }
}

impl StoredModel {
    /// Returns the one-sided primary's model of `role`, loaded with its level line and checked as
    /// `checked` does.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - Its manifest names another role.
    /// - The model cannot be loaded or fails a check.
    /// - `role` is calibrated otherwise than by a level line.
    pub fn load(
        &self,
        role: ModelRole,
        feature_names: &[String],
        fingerprint: &str,
    ) -> anyhow::Result<LoadedModel> {
        self.ensure_role(role)?;
        let model = self.checked(feature_names, fingerprint)?;
        let Some(ModelCalibration::Line(calibration)) = self.manifest.calibration else {
            anyhow::bail!(
                "a {} model holds {}, not {LINE}",
                role.name(),
                role.calibration()
            );
        };
        Ok(LoadedModel::new(model, calibration, self.manifest.baseline))
    }

    /// Returns the meta's model, loaded with its centered slope and checked as `checked` does.
    ///
    /// # Errors
    ///
    /// Returns an error if its manifest names another role, or the model cannot be loaded or fails
    /// a check.
    pub fn load_meta(
        &self,
        feature_names: &[String],
        fingerprint: &str,
    ) -> anyhow::Result<LoadedMeta> {
        self.ensure_role(ModelRole::Meta)?;
        let model = self.checked(feature_names, fingerprint)?;
        let Some(ModelCalibration::Centered(calibration)) = self.manifest.calibration else {
            unreachable!("`checked` refuses a meta's manifest holding another calibration")
        };
        Ok(LoadedMeta {
            model,
            calibration,
            baseline: self.manifest.baseline,
        })
    }

    /// Returns the volatility primary's model, loaded with its level line and smearing factors and
    /// checked as `checked` does.
    ///
    /// # Errors
    ///
    /// Returns an error if its manifest names another role, or the model cannot be loaded or fails
    /// a check.
    fn load_volatility(
        &self,
        feature_names: &[String],
        fingerprint: &str,
    ) -> anyhow::Result<VolatilityModel> {
        self.ensure_role(ModelRole::Volatility)?;
        let model = self.checked(feature_names, fingerprint)?;
        let Some(ModelCalibration::Smeared { line, smearing }) = self.manifest.calibration else {
            unreachable!(
                "`checked` refuses a volatility model's manifest holding another calibration"
            )
        };
        Ok(VolatilityModel::new(
            LoadedModel::new(model, line, self.manifest.baseline),
            smearing,
        ))
    }

    /// Returns the model of `role` of a two-sided primary, loaded and checked as `checked` does.
    ///
    /// # Errors
    ///
    /// Returns an error if its manifest names another role, the model cannot be loaded or fails a
    /// check, or `role` is calibrated alone, not by a pair.
    fn load_component(
        &self,
        role: ModelRole,
        feature_names: &[String],
        fingerprint: &str,
    ) -> anyhow::Result<ComponentModel> {
        self.ensure_role(role)?;
        let model = self.checked(feature_names, fingerprint)?;
        anyhow::ensure!(
            self.manifest.calibration.is_none(),
            "a {} model is calibrated alone, by {}, not by a pair",
            role.name(),
            role.calibration()
        );
        Ok(ComponentModel::new(model, self.manifest.baseline))
    }

    /// Refuses a model whose manifest names another role than `role`, the one its file holds.
    ///
    /// # Errors
    ///
    /// Returns an error if the roles differ, naming both.
    fn ensure_role(&self, role: ModelRole) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.manifest.role == role,
            "its manifest names the role {}, where the {} model belongs",
            self.manifest.role.name(),
            role.name()
        );
        Ok(())
    }

    /// Loads the model and checks it against the strategy's `feature_names` and `fingerprint`.
    ///
    /// The checks are:
    /// - The manifest holds its role's calibration (`ModelCalibration`).
    /// - The manifest's names and fingerprint match.
    /// - The model takes as many features as the manifest names.
    /// - The model predicts each probe to the bit, as when fitted.
    ///
    /// # Errors
    ///
    /// Returns an error if the model cannot be loaded or fails a check.
    pub(super) fn checked(
        &self,
        feature_names: &[String],
        fingerprint: &str,
    ) -> anyhow::Result<Model> {
        let manifest = &self.manifest;
        let role = manifest.role;
        anyhow::ensure!(
            matches!(
                (role, &manifest.calibration),
                (
                    ModelRole::Long | ModelRole::Short,
                    Some(ModelCalibration::Line(_))
                ) | (ModelRole::Meta, Some(ModelCalibration::Centered(_)))
                    | (
                        ModelRole::Volatility,
                        Some(ModelCalibration::Smeared { .. })
                    )
                    | (ModelRole::Level | ModelRole::SideCall, None)
            ),
            "its manifest holds {}, where a {} model holds {}",
            ModelCalibration::held(manifest.calibration.as_ref()),
            role.name(),
            role.calibration()
        );
        anyhow::ensure!(
            manifest.feature_names == feature_names,
            "its features {:?} are not the strategy's {feature_names:?}",
            manifest.feature_names
        );
        anyhow::ensure!(
            manifest.fingerprint == fingerprint,
            "its fingerprint {} is not the strategy's {fingerprint}",
            manifest.fingerprint
        );
        let model = manifest.learner.load(&self.model)?;
        let width = model.width();
        anyhow::ensure!(
            width == manifest.feature_names.len(),
            "it takes {width} features, its manifest names {}",
            manifest.feature_names.len()
        );

        for probe in &manifest.probes {
            let prediction = model.predict(&probe.row)?;
            anyhow::ensure!(
                prediction.to_bits() == probe.prediction.to_bits(),
                "it predicts {prediction} on the probe {:?}, not {} as when fitted",
                probe.row,
                probe.prediction
            );
        }
        Ok(model)
    }
}

impl ModelCalibration {
    /// Names the calibration a manifest holds, `held`, as `ModelRole::calibration` does.
    const fn held(held: Option<&Self>) -> &'static str {
        match held {
            Some(Self::Line(_)) => LINE,
            Some(Self::Centered(_)) => CENTERED,
            Some(Self::Smeared { .. }) => SMEARED,
            None => NONE,
        }
    }
}

/// A loaded one-sided primary's model, calibrated alone by its level line.
///
/// It returns its calibrated value, the R of its side's trade.
#[derive(Debug)]
pub struct LoadedModel {
    model: Model,
    calibration: Line,
    baseline: f64,
}

impl LoadedModel {
    /// Returns the model of the fitted `model`, calibrated by `calibration`, with its baseline
    /// `baseline`.
    #[must_use]
    pub const fn new(model: Model, calibration: Line, baseline: f64) -> Self {
        Self {
            model,
            calibration,
            baseline,
        }
    }

    /// Returns the calibrated value of `row`: the expected R of its trade, or a volatility
    /// primary's `ŷ`.
    ///
    /// # Errors
    ///
    /// Returns an error if `Model::predict` fails.
    pub fn predict(&self, row: &[f64]) -> anyhow::Result<f64> {
        Ok(self.calibration.apply(self.model.predict(row)?))
    }

    /// Returns the calibrated expectation of `row`, beside its standardized raw signal.
    ///
    /// # Errors
    ///
    /// Returns an error if `Model::predict` fails.
    pub fn expect(&self, row: &[f64]) -> anyhow::Result<Expected> {
        let raw = self.model.predict(row)?;
        Ok(Expected {
            level: self.calibration.apply(raw),
            side_call: 0.0,
            level_z: self.calibration.z(raw),
            side_call_z: 0.0,
        })
    }

    /// Returns its baseline (`ModelManifest::baseline`).
    #[must_use]
    pub(super) const fn baseline(&self) -> f64 {
        self.baseline
    }
}

/// A loaded meta model, calibrated alone by its centered slope.
///
/// It returns `beta_m (f - center)` of its model's prediction `f`, its calibrated residual of the R
/// of the trade of the side picked over the primary's `E'` of it: the meta expects `E'` plus it
/// (`deciding::DecidingModels::evaluate`). A meta with no signal has its slope shrunk toward
/// nought, so it returns little; a meta of slope nought returns nought and expects the primary's
/// `E'` to the bit.
#[derive(Debug)]
pub struct LoadedMeta {
    model: Model,
    calibration: CenteredSlope,
    baseline: f64,
}

impl LoadedMeta {
    /// Returns its calibrated residual over the primary's `E'` of the trade of `row`.
    ///
    /// # Errors
    ///
    /// Returns an error if `Model::predict` fails.
    pub fn predict_delta(&self, row: &[f64]) -> anyhow::Result<f64> {
        Ok(self.calibration.apply(self.model.predict(row)?))
    }

    /// Returns its baseline, the weighted mean R of its picks (`ModelManifest::baseline`).
    #[must_use]
    pub(super) const fn baseline(&self) -> f64 {
        self.baseline
    }
}

/// A loaded level model or side-call model of a two-sided primary.
///
/// It predicts its label, which its pair calibrates (`Pair::expect`).
#[derive(Debug)]
pub struct ComponentModel {
    model: Model,
    baseline: f64,
}

impl ComponentModel {
    /// Returns the model of the fitted `model`, with its baseline `baseline`.
    #[must_use]
    pub const fn new(model: Model, baseline: f64) -> Self {
        Self { model, baseline }
    }
}

impl ModelStore {
    /// Returns the store of `blueprint` under `root`.
    ///
    /// The store is in the directory of `fingerprint` (`ModelBlueprint::fingerprint`) and the model
    /// set key (`model_set_directory`).
    ///
    /// # Errors
    ///
    /// Returns an error if a learner cannot be written as JSON.
    pub(super) fn new(
        root: &Path,
        blueprint: &ModelBlueprint,
        fingerprint: Fingerprint,
    ) -> anyhow::Result<Self> {
        let (features, config) = (blueprint.features(), blueprint.config());
        let directory =
            model_set_directory(root, blueprint.strategy_id(), fingerprint, config, VERSION)?;
        let behind_volatility = matches!(config.levels.primary.label, Label::RealizedVol(_));
        let payoff = config.target.payoff_names();
        let levels = config.levels.map(|of, level| {
            let features = features.level(of);
            ModelLevel {
                feature_names: match level.label {
                    Label::NetR(NetR {
                        margin: Margin::PerSide(margins),
                    }) => {
                        let names = match margins.traded() {
                            Traded::Both => features.pair_names(&payoff),
                            Traded::One(_) => features.side_names(&payoff),
                        };

                        if behind_volatility {
                            LevelFeatures::forecast_names(names)
                        } else {
                            names
                        }
                    }
                    Label::NetR(NetR {
                        margin: Margin::Single(_),
                    }) => features.meta_names(&payoff),
                    Label::RealizedVol(_) => features.names().to_vec(),
                },
                features,
                config: level.clone(),
            }
        });
        Ok(Self {
            directory,
            fingerprint: fingerprint.to_string(),
            levels,
        })
    }

    /// Returns the directory of its model set key.
    #[must_use]
    pub fn directory(&self) -> &Path {
        &self.directory
    }

    /// Returns whether a model set is valid by `now` (`Swap::at`).
    ///
    /// Its models may still fail their checks.
    ///
    /// # Errors
    ///
    /// Returns an error if the model sets cannot be listed.
    pub fn trades_by(&self, now: Timestamp) -> anyhow::Result<bool> {
        Ok(self.model_sets()?.iter().any(|&time| time <= now))
    }

    /// Returns its levels.
    #[must_use]
    pub const fn levels(&self) -> &Levels<ModelLevel> {
        &self.levels
    }

    /// Returns the times its model sets are valid from, in order.
    ///
    /// Only model sets whose manifest is written are listed.
    ///
    /// # Errors
    ///
    /// Returns an error if its directory cannot be read, or a model set with a manifest is named
    /// by no time.
    pub fn model_sets(&self) -> anyhow::Result<Vec<Timestamp>> {
        let entries = match fs::read_dir(&self.directory) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(vec![]),
            entries => entries
                .with_context(|| format!("reading the model store {}", self.directory.display()))?,
        };
        let mut times = vec![];

        for entry in entries {
            let path = entry?.path();
            let manifest = path.join(MANIFEST);
            if !manifest
                .try_exists()
                .with_context(|| format!("reading the model set {}", path.display()))?
            {
                continue;
            }
            let time = path
                .file_name()
                .and_then(|name| name.to_str())
                .and_then(|name| name.parse().ok())
                .with_context(|| format!("naming the model set {}", path.display()))?;
            times.push(time);
        }
        times.sort();
        Ok(times)
    }

    /// Publishes `model_set` and returns its directory.
    ///
    /// It replaces the model set valid from the same time, if any. The manifest is written last
    /// (see the module docs).
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The model set holds a meta level and the strategy has no meta, or the reverse.
    /// - A level holds other models than its label's rule has.
    /// - A model's manifest names another role than the one its level holds there.
    /// - A file or a directory cannot be written or synced.
    pub fn publish(&self, model_set: &StoredModelSet) -> anyhow::Result<PathBuf> {
        let stored = &model_set.levels;
        anyhow::ensure!(
            stored.meta.is_some() == self.levels.meta.is_some(),
            "publishing a model set {} a meta model for a strategy {} a meta",
            if stored.meta.is_some() {
                "holding"
            } else {
                "without"
            },
            if self.levels.meta.is_some() {
                "with"
            } else {
                "without"
            }
        );
        let directory = self.model_set(model_set.valid_from);
        let publish = format!(
            "{}-{}",
            std::process::id(),
            PUBLISHES.fetch_add(1, Ordering::Relaxed)
        );
        let models = directory.join(&publish);
        let mut calibrations = BTreeMap::new();

        for ((level, config), (_, stored)) in self.levels.iter().zip(stored.iter()) {
            let level_models = models.join(level.name());
            fs::create_dir_all(&level_models)
                .with_context(|| format!("creating the model set {}", directory.display()))?;

            match (one_role(config.config.label), stored) {
                (
                    None,
                    StoredLevel::Orthogonal {
                        level: level_model,
                        side_call,
                        calibration,
                    },
                ) => {
                    write_model(&level_models, ModelRole::Level, level_model)?;
                    write_model(&level_models, ModelRole::SideCall, side_call)?;
                    calibrations.insert(level, *calibration);
                }
                (Some(role), StoredLevel::One(model)) => {
                    write_model(&level_models, role, model)?;
                }
                _ => anyhow::bail!(
                    "publishing a model set whose {} level holds other models than its label \
                     {:?} has",
                    level.name(),
                    config.config.label
                ),
            }
            sync_directory(&level_models)
                .with_context(|| format!("syncing the model set {}", directory.display()))?;
        }

        // The models' files are named on disk before the manifest listing them is written
        sync_directory(&models)
            .and_then(|()| sync_directory(&directory))
            .with_context(|| format!("syncing the model set {}", directory.display()))?;
        let manifest = directory.join(MANIFEST);
        let written = manifest.with_extension(format!("{EXTENSION}.{publish}.tmp"));
        let text = serde_json::to_string_pretty(&ModelSetManifest {
            publish,
            calibrations,
        })?;
        synced(&written, text.as_bytes())
            .and_then(|()| fs::rename(&written, &manifest))
            .and_then(|()| sync_directory(&directory))
            .with_context(|| format!("writing the model set {}", manifest.display()))?;
        Ok(directory)
    }

    /// Returns the model set valid from `valid_from`, as published.
    ///
    /// Each level is read by its label's rule.
    ///
    /// # Errors
    ///
    /// Returns an error if there is none, one of its files cannot be read, or its manifest lacks
    /// the calibration of a level trading both sides or holds one of another level.
    pub fn read(&self, valid_from: Timestamp) -> anyhow::Result<StoredModelSet> {
        let manifest = self.manifest(valid_from)?;
        let models = self.model_set(valid_from).join(&manifest.publish);
        let levels = self.levels.try_map(|level, config| -> anyhow::Result<_> {
            let level_models = models.join(level.name());
            let calibration = manifest.calibrations.get(&level);

            match one_role(config.config.label) {
                None => Ok(StoredLevel::Orthogonal {
                    level: Box::new(read(&level_models.join(ModelRole::Level.file()))?),
                    side_call: Box::new(read(&level_models.join(ModelRole::SideCall.file()))?),
                    calibration: *calibration.with_context(|| {
                        format!(
                            "the model set's manifest holds no calibration of the {}'s pair",
                            level.name()
                        )
                    })?,
                }),
                Some(role) => {
                    anyhow::ensure!(
                        calibration.is_none(),
                        "the model set's manifest holds a calibration of the {}'s pair, and its \
                         {} model is calibrated alone",
                        level.name(),
                        role.name()
                    );
                    Ok(StoredLevel::One(Box::new(read(
                        &level_models.join(role.file()),
                    )?)))
                }
            }
        })?;
        Ok(StoredModelSet { valid_from, levels })
    }

    /// Returns the model sets as a strategy swaps them in.
    ///
    /// Each is loaded and checked as `load` does.
    #[must_use]
    pub fn swap(&self) -> Swap<ModelSet> {
        let models = self.clone();
        Swap::new(move |valid_from| {
            models.load(valid_from).with_context(|| {
                format!("the model set {}", models.model_set(valid_from).display())
            })
        })
    }

    /// Loads the model set valid from `valid_from`.
    ///
    /// Each level is loaded by its label's rule, each model checked against its level's feature
    /// names and the fingerprint.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The model set cannot be read.
    /// - A model fails its checks, naming its level and role.
    fn load(&self, valid_from: Timestamp) -> anyhow::Result<ModelSet> {
        let stored = self.read(valid_from)?;
        let levels = self.levels.try_map(|level, config| {
            let stored =
                match level {
                    Level::Primary => &stored.levels.primary,
                    Level::Meta => stored.levels.meta.as_ref().context(
                        "the model set holds no meta model, and the strategy has a meta",
                    )?,
                };
            self.loaded(level, config, stored)
        })?;
        Ok(ModelSet { levels })
    }

    /// Loads the `stored` models of `level`, configured as `config`, by its label's rule.
    ///
    /// # Errors
    ///
    /// Returns an error if a model fails its checks, naming its level and role, or `stored` holds
    /// other models than the rule has.
    fn loaded(
        &self,
        level: Level,
        config: &ModelLevel,
        stored: &StoredLevel,
    ) -> anyhow::Result<LoadedLevel> {
        let names = &config.feature_names;
        let fingerprint = &self.fingerprint;
        let context = |role: ModelRole| format!("the {}'s {} model", level.name(), role.name());

        match (config.config.label, stored) {
            (
                Label::NetR(NetR {
                    margin: Margin::PerSide(margins),
                }),
                stored,
            ) => {
                let pair = match (margins.traded(), stored) {
                    (
                        Traded::Both,
                        StoredLevel::Orthogonal {
                            level: level_model,
                            side_call,
                            calibration,
                        },
                    ) => Pair::Orthogonal {
                        level: level_model
                            .load_component(ModelRole::Level, names, fingerprint)
                            .with_context(|| context(ModelRole::Level))?,
                        side_call: side_call
                            .load_component(ModelRole::SideCall, names, fingerprint)
                            .with_context(|| context(ModelRole::SideCall))?,
                        calibration: *calibration,
                    },
                    (Traded::One(side), StoredLevel::One(model)) => {
                        let role = ModelRole::of(side);
                        Pair::OneSide {
                            side,
                            model: model
                                .load(role, names, fingerprint)
                                .with_context(|| context(role))?,
                        }
                    }
                    (traded, _) => anyhow::bail!(
                        "the {} level trades {traded:?} and holds other models",
                        level.name()
                    ),
                };
                Ok(LoadedLevel::Pair {
                    pair,
                    margins,
                    features: config.features.clone(),
                })
            }
            (
                Label::NetR(NetR {
                    margin: Margin::Single(margin),
                }),
                StoredLevel::One(model),
            ) => Ok(LoadedLevel::Filter {
                model: model
                    .load_meta(names, fingerprint)
                    .with_context(|| format!("the {} model", level.name()))?,
                margin,
                features: config.features.clone(),
            }),
            (Label::RealizedVol(label), StoredLevel::One(model)) => Ok(LoadedLevel::Volatility {
                model: model
                    .load_volatility(names, &self.fingerprint)
                    .with_context(|| format!("the {} model", level.name()))?,
                band: label.band,
                features: config.features.clone(),
            }),
            (label, _) => anyhow::bail!(
                "the {} level holds other models than its label {label:?} has",
                level.name()
            ),
        }
    }

    /// Returns the manifest of the model set valid from `valid_from`.
    ///
    /// # Errors
    ///
    /// Returns an error if there is none, or it cannot be read.
    fn manifest(&self, valid_from: Timestamp) -> anyhow::Result<ModelSetManifest> {
        read(&self.model_set(valid_from).join(MANIFEST))
    }

    fn model_set(&self, valid_from: Timestamp) -> PathBuf {
        self.directory.join(valid_from.to_string())
    }

    /// A path that names a model set by no time.
    ///
    /// Listing fails on it while the model sets still read.
    #[cfg(test)]
    fn unlistable(&self) -> PathBuf {
        self.directory.join("no time")
    }

    /// Makes `model_sets` fail until `mend_listing`.
    #[cfg(test)]
    pub(super) fn break_listing(&self) {
        fs::create_dir_all(self.unlistable()).unwrap();
        fs::write(self.unlistable().join(MANIFEST), "").unwrap();
    }

    /// Undoes `break_listing`.
    #[cfg(test)]
    pub(super) fn mend_listing(&self) {
        fs::remove_dir_all(self.unlistable()).unwrap();
    }

    /// Removes a model set's manifest, as a publish that stopped before writing it would leave
    /// it.
    #[cfg(test)]
    pub(super) fn drop_manifest(&self, valid_from: Timestamp) {
        fs::remove_file(self.model_set(valid_from).join(MANIFEST)).unwrap();
    }

    /// Makes `publish` fail while listing still finds no model sets.
    ///
    /// The directory becomes a link to nowhere.
    #[cfg(test)]
    pub(super) fn break_publishing(&self) {
        fs::create_dir_all(self.directory.parent().unwrap()).unwrap();
        std::os::unix::fs::symlink(self.directory.with_extension("nowhere"), &self.directory)
            .unwrap();
    }
}

impl ModelLevel {
    #[must_use]
    pub const fn config(&self) -> &LevelConfig {
        &self.config
    }

    /// Returns the features the level reads.
    #[must_use]
    pub const fn features(&self) -> &LevelFeatures {
        &self.features
    }

    /// Returns the feature names of the level's models, in the order of their rows: for a per-side
    /// `margin`, `LevelFeatures::pair_names` trading both sides and `LevelFeatures::side_names`
    /// trading one, each then `features::VOLATILITY_FORECAST` behind a volatility primary
    /// (`LevelFeatures::forecast_names`); for a single `margin`, `LevelFeatures::meta_names`; for
    /// a `realized_vol` label, the level's own.
    #[must_use]
    pub fn feature_names(&self) -> &[String] {
        &self.feature_names
    }

    /// Iterates over each side that a per-side `margin` trades, the long first. A single `margin`
    /// and a `realized_vol` label trade none of their own.
    pub fn sides(&self) -> impl Iterator<Item = Side> {
        let margins = match self.config.label {
            Label::NetR(NetR {
                margin: Margin::PerSide(margins),
            }) => Some(margins),
            Label::NetR(NetR {
                margin: Margin::Single(_),
            })
            | Label::RealizedVol(_) => None,
        };
        margins
            .into_iter()
            .flat_map(|margins| margins.sides())
            .map(|(side, _)| side)
    }
}

impl ModelSet {
    /// Returns its levels.
    #[must_use]
    pub const fn levels(&self) -> &Levels<LoadedLevel> {
        &self.levels
    }
}

impl Pair {
    /// Returns the calibrated expectation of the decision of `features`, a value for each of the
    /// set's, and each side's `payoffs`, read as the level reading `reads` reads them: one row of
    /// its side's payoffs for one side (`LevelFeatures::side_row`), one row of both sides' for both
    /// (`LevelFeatures::pair_row`), each then the volatility primary's `forecast` for a meta behind
    /// one (`LevelFeatures::forecast_row`). One side's expectation has no side call.
    ///
    /// # Errors
    ///
    /// Returns an error if a model fails to predict.
    pub fn expect(
        &self,
        reads: &LevelFeatures,
        features: &[f64],
        payoffs: PerSide<&[f64]>,
        forecast: Option<&VolatilityForecast>,
    ) -> anyhow::Result<Expected> {
        let row = |row: Vec<f64>| match forecast {
            Some(forecast) => LevelFeatures::forecast_row(row, forecast),
            None => row,
        };

        match self {
            Self::OneSide { side, model } => {
                model.expect(&row(reads.side_row(features, payoffs.of(*side))))
            }
            Self::Orthogonal {
                level,
                side_call,
                calibration,
            } => {
                let row = row(reads.pair_row(features, payoffs));
                Ok(calibration.apply(level.model.predict(&row)?, side_call.model.predict(&row)?))
            }
        }
    }

    /// Returns the baseline of `side`, the uniqueness-weighted training mean of its R: its model's
    /// for one side, and for both the level model's plus half the side-call model's for the long,
    /// less half for the short.
    ///
    /// # Panics
    ///
    /// Panics if the pair trades one side and not `side`.
    #[must_use]
    pub fn baseline(&self, side: Side) -> f64 {
        match self {
            Self::OneSide {
                side: traded,
                model,
            } => {
                assert_eq!(*traded, side, "the pair holds no {} model", side.name());
                model.baseline
            }
            Self::Orthogonal {
                level, side_call, ..
            } => Expected {
                level: level.baseline,
                side_call: side_call.baseline,
                level_z: 0.0,
                side_call_z: 0.0,
            }
            .of(side),
        }
    }
}

/// Returns the role of the one model of a level labeled `label`, or none for a level trading both
/// sides, which holds a level model and a side-call model.
fn one_role(label: Label) -> Option<ModelRole> {
    match label {
        Label::NetR(NetR {
            margin: Margin::PerSide(margins),
        }) => match margins.traded() {
            Traded::Both => None,
            Traded::One(side) => Some(ModelRole::of(side)),
        },
        Label::NetR(NetR {
            margin: Margin::Single(_),
        }) => Some(ModelRole::Meta),
        Label::RealizedVol(_) => Some(ModelRole::Volatility),
    }
}

/// Writes `model`, of `role`, to its file in `directory` (`write`).
///
/// # Errors
///
/// Returns an error if its manifest names another role, or the file cannot be written.
fn write_model(directory: &Path, role: ModelRole, model: &StoredModel) -> anyhow::Result<()> {
    model.ensure_role(role).context("publishing a model")?;
    write(&directory.join(role.file()), model)
}

/// Writes `value` as JSON to `path` (`synced`).
///
/// # Errors
///
/// Returns an error if the file cannot be written.
fn write(path: &Path, value: &impl Serialize) -> anyhow::Result<()> {
    synced(path, serde_json::to_string_pretty(value)?.as_bytes())
        .with_context(|| format!("writing the model {}", path.display()))
}

/// Writes `contents` to `path` and syncs it, so that a crash afterwards leaves it whole.
///
/// # Errors
///
/// Returns an error if the file cannot be written or synced.
fn synced(path: &Path, contents: &[u8]) -> std::io::Result<()> {
    let mut file = fs::File::create(path)?;
    file.write_all(contents)?;
    file.sync_all()
}

/// Syncs the entries of the directory `path`.
///
/// A file created or renamed in it then survives a crash.
///
/// # Errors
///
/// Returns an error if the directory cannot be opened or synced.
#[cfg(unix)]
fn sync_directory(path: &Path) -> std::io::Result<()> {
    fs::File::open(path)?.sync_all()
}

/// Off Unix a directory cannot be opened to sync it.
#[cfg(not(unix))]
fn sync_directory(_path: &Path) -> std::io::Result<()> {
    Ok(())
}

/// Returns the JSON of the file `path`.
///
/// # Errors
///
/// Returns an error if the file is missing, cannot be read, or holds no `T`. The error names the
/// file.
fn read<T: DeserializeOwned>(path: &Path) -> anyhow::Result<T> {
    let json = fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    serde_json::from_str(&json).with_context(|| format!("reading {}", path.display()))
}

fn dataset_directory(root: &Path, strategy_id: StrategyId, fingerprint: Fingerprint) -> PathBuf {
    root.join(strategy_id.as_str())
        .join(fingerprint.to_string())
}

/// Returns the directory under `root` for the model sets of `strategy_id`, `fingerprint`, `config`
/// and store `version` (`VERSION`).
///
/// It is the dataset's directory, then the model set key.
///
/// # Errors
///
/// Returns an error if a learner cannot be written as JSON.
fn model_set_directory(
    root: &Path,
    strategy_id: StrategyId,
    fingerprint: Fingerprint,
    config: &ModelConfig,
    version: u32,
) -> anyhow::Result<PathBuf> {
    let levels = &config.levels;
    let key = Fingerprint::default()
        .with(retrain_setting(config.retrain).as_bytes())
        .with(level_settings(Level::Primary, Some(&levels.primary))?.as_bytes())
        .with(level_settings(Level::Meta, levels.meta.as_ref())?.as_bytes())
        .with(format!("store version {version}").as_bytes());
    Ok(dataset_directory(root, strategy_id, fingerprint).join(key.to_string()))
}

/// Returns the retrain as the model set key holds it.
///
/// Another interval, or never, is another store.
fn retrain_setting(retrain: Retrain) -> String {
    match retrain {
        Retrain::Every(every) => format!("retrain every {}", every.as_nanos()),
        Retrain::Never => "retrain never".to_string(),
    }
}

/// Returns the label as the model set key holds it, with its rule and settings, each margin in R or
/// `any`, as in `net_r margins long 0.5R short none`.
///
/// Margins in another unit are another store.
fn label_text(label: Label) -> String {
    let margin = |margin: Option<SideMargin>| {
        margin.map_or_else(|| "none".to_string(), |margin| margin.to_string())
    };

    match label {
        Label::NetR(NetR {
            margin: Margin::PerSide(margins),
        }) => format!(
            "net_r margins long {} short {}",
            margin(margins.long),
            margin(margins.short)
        ),
        Label::NetR(NetR {
            margin: Margin::Single(r),
        }) => format!("net_r margin {r}"),
        Label::RealizedVol(RealizedVolLabel {
            band: Band { floor, ceiling },
            sub_intervals,
            trailing,
        }) => format!(
            "realized_vol band floor {floor} ceiling {} sub_intervals {} trailing {} ns",
            ceiling.map_or_else(|| "none".to_string(), |ceiling| ceiling.to_string()),
            sub_intervals.map_or_else(|| "none".to_string(), |count| count.to_string()),
            trailing.as_nanos()
        ),
    }
}

/// Returns the training settings of `level` as the model set key holds them, or `no <level>` for
/// none.
///
/// # Errors
///
/// Returns an error if the level's learner cannot be written as JSON.
fn level_settings(level: Level, config: Option<&LevelConfig>) -> anyhow::Result<String> {
    let Some(config) = config else {
        return Ok(format!("no {}", level.name()));
    };
    Ok(format!(
        "{} label {} learner {} window {} min_horizons {}",
        level.name(),
        label_text(config.label),
        serde_json::to_string(&config.learner)?,
        config.window.as_nanos(),
        config.min_horizons
    ))
}

/// The model sets of a model store as a strategy swaps them in, decision by decision in time order
/// (`ModelStore::swap`).
///
/// A model set that fails a check is refused, and none is in use until it loads. It is read again
/// at the next decision.
pub struct Swap<M> {
    read_at: Box<dyn Fn(Timestamp) -> anyhow::Result<M>>,
    current: Option<(Timestamp, M)>,
}

impl<M> Swap<M> {
    fn new(read_at: impl Fn(Timestamp) -> anyhow::Result<M> + 'static) -> Self {
        Self {
            read_at: Box::new(read_at),
            current: None,
        }
    }

    /// Returns the model set in use at `now`, and its valid-from.
    ///
    /// It is the latest model set valid then among `valid_froms`, in order. It is swapped in if not
    /// in use yet.
    ///
    /// # Errors
    ///
    /// Returns an error if the latest model set fails its checks. The error names it and the
    /// check.
    pub fn at(
        &mut self,
        now: Timestamp,
        valid_froms: &[Timestamp],
    ) -> anyhow::Result<Option<(Timestamp, &M)>> {
        let Some(latest) = valid_froms.iter().rfind(|&&time| time <= now).copied() else {
            return Ok(None);
        };

        if self
            .current
            .as_ref()
            .is_none_or(|(valid_from, _)| *valid_from != latest)
        {
            self.current = None;

            // Nautilus logs an error a strategy's handler returns by its message alone, so the
            // message carries the whole chain.
            let model_set = (self.read_at)(latest).map_err(|e| {
                anyhow::anyhow!("no new entry until the model set valid from {latest} loads: {e:#}")
            })?;
            log::info!("the model set valid from {latest} in use from {now}");
            self.current = Some((latest, model_set));
        }
        Ok(self
            .current
            .as_ref()
            .map(|(valid_from, model_set)| (*valid_from, model_set)))
    }
}

impl<M: Debug> Debug for Swap<M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(Swap))
            .field("current", &self.current)
            .finish_non_exhaustive()
    }
}

/// A row of values as JSON.
///
/// NaN and the infinities are `"NaN"`, `"inf"` and `"-inf"`. `one` is for a single value.
mod values {
    use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

    #[derive(Serialize, Deserialize)]
    #[serde(untagged)]
    enum Value {
        Number(f64),
        Name(String),
    }

    impl From<f64> for Value {
        fn from(value: f64) -> Self {
            match value {
                v if v.is_finite() => Self::Number(v),
                v if v.is_nan() => Self::Name("NaN".to_string()),
                v if v > 0.0 => Self::Name("inf".to_string()),
                _ => Self::Name("-inf".to_string()),
            }
        }
    }

    impl Value {
        fn read<E: de::Error>(self) -> Result<f64, E> {
            match self {
                Self::Number(v) => Ok(v),
                Self::Name(name) => match name.as_str() {
                    "NaN" => Ok(f64::NAN),
                    "inf" => Ok(f64::INFINITY),
                    "-inf" => Ok(f64::NEG_INFINITY),
                    _ => Err(E::custom(format!("{name} is not a value"))),
                },
            }
        }
    }

    pub(super) fn serialize<S: Serializer>(row: &[f64], serializer: S) -> Result<S::Ok, S::Error> {
        row.iter()
            .map(|&value| Value::from(value))
            .collect::<Vec<_>>()
            .serialize(serializer)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<f64>, D::Error> {
        Vec::<Value>::deserialize(deserializer)?
            .into_iter()
            .map(Value::read)
            .collect()
    }

    /// One value as JSON, as a row's are.
    pub(super) mod one {
        use serde::{Deserialize, Deserializer, Serialize, Serializer};

        use super::Value;

        pub(crate) fn serialize<S: Serializer>(
            value: &f64,
            serializer: S,
        ) -> Result<S::Ok, S::Error> {
            Value::from(*value).serialize(serializer)
        }

        pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
            deserializer: D,
        ) -> Result<f64, D::Error> {
            Value::deserialize(deserializer)?.read()
        }
    }
}

#[cfg(test)]
mod tests {
    use jiff::SignedDuration;
    use nautilus_model::{data::NautilusDataType, identifiers::InstrumentId, types::Money};
    use rstest::rstest;
    use rust_decimal::Decimal;

    use super::*;
    use crate::{
        backtest::Commission,
        model::{
            calibration::CenteredSlope,
            dataset::DatasetVenue,
            decide::DecisionRule,
            features::{FeatureSet, testing::last_mid},
            learner::{
                LearnerConfig, LightGbmConfig, LightGbmObjective, PerpetualConfig,
                PerpetualObjective, TrainingSet,
            },
            targets::Target,
        },
        strategy::requirements::DataRequirements,
    };

    const GOLD: &str = "XAUUSD.ICMARKETS";
    const STRATEGY: &str = "STORE-001";
    const MIDNIGHT: &str = "2026-10-22T00:00:00Z";

    fn features() -> std::rc::Rc<FeatureSet> {
        last_mid(InstrumentId::from(GOLD)).build().unwrap()
    }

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
                primary: LevelConfig::builder()
                    .label(Label::NetR(NetR {
                        margin: Margin::PerSide(Margins {
                            long: Some(SideMargin::AtLeast(R::new(0.5))),
                            short: Some(SideMargin::AtLeast(R::new(0.5))),
                        }),
                    }))
                    .window(SignedDuration::from_hours(48))
                    .min_horizons(30)
                    .learner(LearnerConfig::Fake {})
                    .build(),
                meta: None,
            })
            .build()
    }

    fn meta_config() -> LevelConfig {
        LevelConfig::builder()
            .label(Label::NetR(NetR {
                margin: Margin::Single(R::new(0.55)),
            }))
            .window(SignedDuration::from_hours(48))
            .min_horizons(20)
            .learner(LearnerConfig::Fake {})
            .build()
    }

    fn with_meta() -> ModelConfig {
        let mut config = config();
        config.levels.meta = Some(meta_config());
        config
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

    fn models(root: &Path, config: &ModelConfig) -> ModelStore {
        blueprint(config).model_store(root).unwrap()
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

    fn at(time: &str) -> Timestamp {
        time.parse().unwrap()
    }

    const PAIR: Ksplit = Ksplit {
        level: Line {
            alpha: 0.1,
            beta: 0.5,
            center: 0.0,
            scale: 1.0,
        },
        side_call: CenteredSlope {
            center: 0.1,
            beta: 1.5,
            scale: 1.0,
        },
    };

    /// The centered slope of a meta, `0.5 (x - 0.1)`.
    const META: CenteredSlope = CenteredSlope {
        center: 0.1,
        beta: 0.5,
        scale: 1.0,
    };

    /// The calibration a model of `role` holds: a one-sided primary's level line, a meta's
    /// centered slope, or none.
    fn calibration_of(role: ModelRole) -> Option<ModelCalibration> {
        match role {
            ModelRole::Long | ModelRole::Short => Some(ModelCalibration::Line(PAIR.level)),
            ModelRole::Meta => Some(ModelCalibration::Centered(META)),
            ModelRole::Volatility => Some(ModelCalibration::Smeared {
                line: PAIR.level,
                smearing: Smearing::fit(&[(0.0, 0.0)]).unwrap(),
            }),
            ModelRole::Level | ModelRole::SideCall => None,
        }
    }

    /// A fake model of `role`, probed on `rows`, holding its role's calibration.
    fn model(role: ModelRole, rows: &[Vec<f64>]) -> StoredModel {
        let set = TrainingSet::new(1, vec![0.2, 0.7], vec![0.0, 1.0]).unwrap();
        let fitted = LearnerConfig::Fake {}.fit(&set).unwrap();
        StoredModel {
            manifest: ModelManifest {
                fingerprint: "f".repeat(64),
                feature_names: vec!["mid".to_string()],
                target: config().target,
                role,
                learner: LearnerConfig::Fake {},
                calibration: calibration_of(role),
                baseline: 0.5,
                out_of_fold: None,
                probes: rows
                    .iter()
                    .map(|row| Probe {
                        row: row.clone(),
                        prediction: fitted.predict(row).unwrap(),
                    })
                    .collect(),
            },
            model: fitted.save().unwrap(),
        }
    }

    fn model_set(valid_from: &str, rows: &[Vec<f64>], meta: bool) -> StoredModelSet {
        StoredModelSet {
            valid_from: at(valid_from),
            levels: Levels {
                primary: StoredLevel::Orthogonal {
                    level: Box::new(model(ModelRole::Level, rows)),
                    side_call: Box::new(model(ModelRole::SideCall, rows)),
                    calibration: PAIR,
                },
                meta: meta.then(|| StoredLevel::One(Box::new(model(ModelRole::Meta, rows)))),
            },
        }
    }

    fn pair_of(model_set: &mut StoredModelSet) -> (&mut StoredModel, &mut StoredModel) {
        let StoredLevel::Orthogonal {
            level, side_call, ..
        } = &mut model_set.levels.primary
        else {
            panic!("no pair");
        };
        (level, side_call)
    }

    #[rstest]
    fn a_published_model_set_reads_back_whole() {
        let dir = tempfile::tempdir().unwrap();
        let models = models(dir.path(), &with_meta());
        let published = model_set(MIDNIGHT, &[vec![0.3], vec![0.1 + 0.2]], true);

        models.publish(&published).unwrap();

        assert_eq!(models.read(at(MIDNIGHT)).unwrap(), published);
    }

    #[rstest]
    #[case::without_a_meta_for_a_strategy_with_one(with_meta(), false)]
    #[case::with_a_meta_for_a_strategy_without_one(config(), true)]
    fn a_model_set_whose_meta_is_not_the_strategys_is_refused(
        #[case] config: ModelConfig,
        #[case] meta: bool,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let models = models(dir.path(), &config);

        let err = models
            .publish(&model_set(MIDNIGHT, &[vec![0.3]], meta))
            .unwrap_err();

        assert!(err.to_string().contains("meta"), "{err}");
        assert_eq!(models.model_sets().unwrap(), []);
    }

    /// The files of a publish, relative to its directory, in order.
    fn files_of(models: &ModelStore, valid_from: Timestamp) -> Vec<String> {
        let publish = models
            .model_set(valid_from)
            .join(models.manifest(valid_from).unwrap().publish);
        let mut files = vec![];

        for level in fs::read_dir(&publish).unwrap() {
            let level = level.unwrap().path();
            for file in fs::read_dir(&level).unwrap() {
                let file = file.unwrap().path();
                files.push(file.strip_prefix(&publish).unwrap().display().to_string());
            }
        }
        files.sort();
        files
    }

    #[rstest]
    fn a_published_model_set_holds_a_directory_per_level_with_the_files_of_its_rule() {
        let dir = tempfile::tempdir().unwrap();
        let models = models(dir.path(), &with_meta());

        models
            .publish(&model_set(MIDNIGHT, &[vec![0.5]], true))
            .unwrap();

        assert_eq!(
            files_of(&models, at(MIDNIGHT)),
            [
                "meta/model.json",
                "primary/level.json",
                "primary/side_call.json"
            ]
        );
        assert_eq!(
            models.manifest(at(MIDNIGHT)).unwrap().calibrations,
            BTreeMap::from([(Level::Primary, PAIR)])
        );
    }

    #[rstest]
    fn a_model_set_whose_level_holds_other_models_than_its_rule_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let models = models(dir.path(), &with_meta());
        let mut published = model_set(MIDNIGHT, &[vec![0.5]], true);
        published.levels.meta = Some(published.levels.primary.clone());

        let err = models.publish(&published).unwrap_err().to_string();

        assert!(err.contains("meta"), "{err}");
        assert_eq!(models.model_sets().unwrap(), []);
    }

    #[rstest]
    fn a_long_only_level_reads_its_long_alone() {
        let dir = tempfile::tempdir().unwrap();
        let mut long_only = config();
        long_only.levels.primary.label = Label::NetR(NetR {
            margin: Margin::PerSide(Margins {
                long: Some(SideMargin::AtLeast(R::new(0.5))),
                short: None,
            }),
        });
        let models = models(dir.path(), &long_only);
        let mut published = model_set(MIDNIGHT, &[vec![0.5]], false);
        published.levels.primary = StoredLevel::One(Box::new(model(ModelRole::Long, &[vec![0.5]])));

        models.publish(&published).unwrap();

        assert_eq!(files_of(&models, at(MIDNIGHT)), ["primary/long.json"]);
        assert_eq!(
            models.manifest(at(MIDNIGHT)).unwrap().calibrations,
            BTreeMap::new()
        );
        assert_eq!(models.read(at(MIDNIGHT)).unwrap(), published);
    }

    #[rstest]
    fn missing_and_infinite_probe_values_read_back() {
        let dir = tempfile::tempdir().unwrap();
        let models = models(dir.path(), &config());
        let rows = [
            vec![f64::NAN],
            vec![f64::INFINITY],
            vec![f64::NEG_INFINITY],
            vec![-0.0],
        ];
        models.publish(&model_set(MIDNIGHT, &rows, false)).unwrap();

        let read = models.read(at(MIDNIGHT)).unwrap();

        let bits = |values: &[f64]| -> Vec<u64> { values.iter().map(|v| v.to_bits()).collect() };
        let mut read = read;
        let (rows_read, predictions): (Vec<f64>, Vec<f64>) = pair_of(&mut read)
            .0
            .manifest
            .probes
            .iter()
            .map(|probe| (probe.row[0], probe.prediction))
            .unzip();
        assert_eq!(bits(&rows_read), bits(&rows.concat()));

        assert_eq!(
            bits(&predictions),
            bits(&[0.5, f64::INFINITY, f64::NEG_INFINITY, -0.0])
        );
    }

    #[rstest]
    fn a_store_lists_the_times_its_model_sets_are_valid_from_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let models = models(dir.path(), &config());
        assert!(models.model_sets().unwrap().is_empty());

        for time in ["2026-10-23T00:00:00Z", "2026-10-21T12:00:00Z"] {
            models
                .publish(&model_set(time, &[vec![0.5]], false))
                .unwrap();
        }

        assert_eq!(
            models.model_sets().unwrap(),
            [at("2026-10-21T12:00:00Z"), at("2026-10-23T00:00:00Z")]
        );
    }

    #[rstest]
    fn a_model_set_whose_manifest_is_missing_is_not_listed() {
        let dir = tempfile::tempdir().unwrap();
        let models = models(dir.path(), &config());
        models
            .publish(&model_set(MIDNIGHT, &[vec![0.5]], false))
            .unwrap();
        let noon = "2026-10-22T12:00:00Z";
        models
            .publish(&model_set(noon, &[vec![0.5]], false))
            .unwrap();

        models.drop_manifest(at(noon));

        assert_eq!(models.model_sets().unwrap(), [at(MIDNIGHT)]);
        assert!(!models.trades_by(at("2026-10-21T23:00:00Z")).unwrap());
        assert!(models.trades_by(at(noon)).unwrap());
    }

    #[rstest]
    fn a_publish_stopped_before_its_last_model_lists_no_model_set() {
        let dir = tempfile::tempdir().unwrap();
        let models = models(dir.path(), &config());
        let rows = [vec![0.5]];
        let mut stopped = model_set(MIDNIGHT, &rows, false);
        *pair_of(&mut stopped).1 = model(ModelRole::Meta, &rows);

        let err = format!("{:#}", models.publish(&stopped).unwrap_err());

        assert!(err.contains("role meta"), "{err}");
        assert!(err.contains("side_call model"), "{err}");
        assert_eq!(models.model_sets().unwrap(), []);
    }

    #[rstest]
    fn a_model_set_valid_from_a_fraction_of_a_second_lists_and_reads_back() {
        let dir = tempfile::tempdir().unwrap();
        let models = models(dir.path(), &config());
        let published = model_set("2026-10-22T04:00:00.01Z", &[vec![0.5]], false);

        models.publish(&published).unwrap();

        assert_eq!(
            models.model_sets().unwrap(),
            [at("2026-10-22T04:00:00.01Z")]
        );
        assert_eq!(
            models.read(at("2026-10-22T04:00:00.01Z")).unwrap(),
            published
        );
    }

    #[rstest]
    fn publishers_at_the_same_time_at_once_each_publish_a_whole_model_set() {
        let dir = tempfile::tempdir().unwrap();
        let models = models(dir.path(), &with_meta());
        let published = model_set(MIDNIGHT, &[vec![0.5]], true);

        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    for _ in 0..20 {
                        models.publish(&published).unwrap();
                    }
                });
            }
        });

        assert_eq!(models.read(at(MIDNIGHT)).unwrap(), published);
    }

    #[rstest]
    fn publishing_at_the_same_time_replaces_the_model_set() {
        let dir = tempfile::tempdir().unwrap();
        let models = models(dir.path(), &with_meta());
        models
            .publish(&model_set(MIDNIGHT, &[vec![0.5]], true))
            .unwrap();
        let second = model_set(MIDNIGHT, &[vec![0.9]], true);

        models.publish(&second).unwrap();

        assert_eq!(models.model_sets().unwrap(), [at(MIDNIGHT)]);
        assert_eq!(models.read(at(MIDNIGHT)).unwrap(), second);
    }

    fn changed(config: ModelConfig, change: fn(&mut ModelConfig)) -> ModelConfig {
        let mut config = config;
        change(&mut config);
        config
    }

    fn meta_changed(change: fn(&mut LevelConfig)) -> ModelConfig {
        let mut config = with_meta();
        change(config.levels.meta.as_mut().unwrap());
        config
    }

    fn primary_changed(change: fn(&mut LevelConfig)) -> ModelConfig {
        let mut config = with_meta();
        change(&mut config.levels.primary);
        config
    }

    fn margins_changed(change: fn(&mut Margins)) -> ModelConfig {
        let mut config = with_meta();
        let Label::NetR(NetR {
            margin: Margin::PerSide(margins),
        }) = &mut config.levels.primary.label
        else {
            panic!("no margins");
        };
        change(margins);
        config
    }

    /// The reference stake is the config's risk applied to the dataset balance.
    #[rstest]
    #[case::another_learner(primary_changed(|primary| primary.learner = LearnerConfig::Baseline {}))]
    #[case::retrained_weekly(changed(with_meta(), |config| {
        config.retrain = Retrain::Every(SignedDuration::from_hours(168));
    }))]
    #[case::never_retrained(changed(with_meta(), |config| config.retrain = Retrain::Never))]
    #[case::another_window(primary_changed(|primary| primary.window = SignedDuration::from_hours(72)))]
    #[case::another_target(changed(with_meta(), |config| {
        config.target.spec.limit = SignedDuration::from_mins(30);
    }))]
    #[case::more_horizons(primary_changed(|primary| primary.min_horizons = 50))]
    #[case::another_long_margin(margins_changed(|margins| margins.long = Some(SideMargin::AtLeast(R::new(0.75)))))]
    #[case::another_short_margin(margins_changed(|margins| margins.short = Some(SideMargin::AtLeast(R::new(0.75)))))]
    #[case::no_short(margins_changed(|margins| margins.short = None))]
    #[case::another_risk(changed(with_meta(), |config| config.target.risk = "1%".parse().unwrap()))]
    #[case::another_dataset_balance(changed(with_meta(), |config| {
        config.dataset.balance = Money::from("20000000 USD");
    }))]
    #[case::no_meta(config())]
    #[case::another_meta_learner(meta_changed(|meta| meta.learner = LearnerConfig::Baseline {}))]
    #[case::another_meta_window(meta_changed(|meta| meta.window = SignedDuration::from_hours(72)))]
    #[case::another_meta_margin(meta_changed(|meta| meta.label = Label::NetR(NetR { margin: Margin::Single(R::new(0.6)) })))]
    #[case::more_meta_horizons(meta_changed(|meta| meta.min_horizons = 30))]
    fn any_other_setting_of_a_level_lists_none_of_the_model_sets(#[case] other: ModelConfig) {
        let dir = tempfile::tempdir().unwrap();
        models(dir.path(), &with_meta())
            .publish(&model_set(MIDNIGHT, &[vec![0.5]], true))
            .unwrap();

        let listed = |config: &ModelConfig| models(dir.path(), config).model_sets().unwrap();

        assert_eq!(listed(&with_meta()), [at(MIDNIGHT)]);
        assert!(listed(&other).is_empty());
    }

    /// A side's margin of `any` keys a store of its own, apart from the side left out and from
    /// any margin in R.
    #[rstest]
    #[case::the_short_left_out(margins_changed(|margins| margins.short = None))]
    #[case::the_short_at_half_an_r(with_meta())]
    #[case::the_short_at_nought(margins_changed(|margins| {
        margins.short = Some(SideMargin::AtLeast(R::new(0.0)));
    }))]
    fn a_sides_margin_of_any_lists_none_of_the_model_sets_of_another_margin(
        #[case] other: ModelConfig,
    ) {
        let any_short = margins_changed(|margins| margins.short = Some(SideMargin::Any));
        let dir = tempfile::tempdir().unwrap();
        models(dir.path(), &any_short)
            .publish(&model_set(MIDNIGHT, &[vec![0.5]], true))
            .unwrap();

        let listed = |config: &ModelConfig| models(dir.path(), config).model_sets().unwrap();

        assert_eq!(listed(&any_short), [at(MIDNIGHT)]);
        assert!(listed(&other).is_empty());
    }

    #[rstest]
    fn bumping_the_store_version_keys_another_store() {
        let config = with_meta();
        let fingerprint = blueprint(&config).fingerprint().unwrap();
        let at = |version| {
            model_set_directory(
                Path::new("models"),
                StrategyId::from(STRATEGY),
                fingerprint,
                &config,
                version,
            )
            .unwrap()
        };

        assert_ne!(at(VERSION), at(VERSION + 1));
    }

    /// The directory as a literal: id, dataset fingerprint, then model set key.
    ///
    /// A change that rekeys every store, leaving the model sets behind, fails here. A deliberate
    /// rekey updates the literals and also the pinned dataset identifier
    /// (`dataset::tests::a_fixed_strategys_dataset_keeps_its_identifier`).
    #[rstest]
    #[case::without_a_meta(
        config(),
        "fdd2edc094fa143959a1f582ff3feae5d84afd044cd1b9ff4b146ad1a2bf3ebb"
    )]
    #[case::with_a_meta(
        with_meta(),
        "31dd348188c19e3d42a7bbb6bec6d051ed75ca048b3ff8f81cf29cb7bd74471e"
    )]
    fn a_fixed_strategys_model_sets_keep_their_directory(
        #[case] config: ModelConfig,
        #[case] key: &str,
    ) {
        assert_eq!(
            models(Path::new("models"), &config).directory(),
            Path::new(
                "models/STORE-001/\
                 551d2504b382aa8bc38ad2501402384688dd9cc43f53a9692e2eed0c55d23364"
            )
            .join(key)
        );
    }

    fn learned_by(learner: LearnerConfig) -> ModelConfig {
        let mut config = config();
        config.levels.primary.learner = learner;
        config
    }

    /// The key of a learner whose settings are all at their defaults, as a literal pinned before
    /// LightGBM's regularization and the learners' objectives could be set: a config setting none
    /// of them keeps its model sets.
    #[rstest]
    #[case::lightgbm(
        LearnerConfig::LightGbm(LightGbmConfig::builder().build()),
        "e9ee490f0581e6808b498d55898b18acd7f000d0744cc8fc58399cb9cc129474"
    )]
    #[case::lightgbm_at_a_negative_nought(
        LearnerConfig::LightGbm(
            LightGbmConfig::builder()
                .lambda_l2(-0.0)
                .min_gain_to_split(-0.0)
                .build()
        ),
        "e9ee490f0581e6808b498d55898b18acd7f000d0744cc8fc58399cb9cc129474"
    )]
    #[case::perpetual(
        LearnerConfig::Perpetual(PerpetualConfig::builder().memory_limit(1.0).build()),
        "296b0fd21b2c70376a0cd40583a23f2e11676b2a6df58de221dc33c6f6a0d9f3"
    )]
    fn a_learner_at_its_defaults_keeps_its_model_set_key(
        #[case] learner: LearnerConfig,
        #[case] key: &str,
    ) {
        assert_eq!(
            models(Path::new("models"), &learned_by(learner)).directory(),
            Path::new(
                "models/STORE-001/\
                 551d2504b382aa8bc38ad2501402384688dd9cc43f53a9692e2eed0c55d23364"
            )
            .join(key)
        );
    }

    fn lightgbm(builder: fn(LightGbmConfig) -> LightGbmConfig) -> LearnerConfig {
        LearnerConfig::LightGbm(builder(LightGbmConfig::builder().build()))
    }

    fn perpetual(objective: PerpetualObjective) -> LearnerConfig {
        LearnerConfig::Perpetual(
            PerpetualConfig::builder()
                .memory_limit(1.0)
                .objective(objective)
                .build(),
        )
    }

    /// Setting any of them keys a store of its own.
    #[rstest]
    #[case::lambda_l2(LearnerConfig::LightGbm(LightGbmConfig::builder().build()), lightgbm(|c| LightGbmConfig { lambda_l2: 200.0, ..c }))]
    #[case::bagging(
        LearnerConfig::LightGbm(LightGbmConfig::builder().build()),
        lightgbm(|c| LightGbmConfig { bagging_fraction: 0.8, bagging_freq: 1, ..c })
    )]
    #[case::bagging_freq_alone(
        LearnerConfig::LightGbm(LightGbmConfig::builder().build()),
        lightgbm(|c| LightGbmConfig { bagging_freq: 1, ..c })
    )]
    #[case::extra_trees(
        LearnerConfig::LightGbm(LightGbmConfig::builder().build()),
        lightgbm(|c| LightGbmConfig { extra_trees: true, ..c })
    )]
    #[case::min_gain_to_split(
        LearnerConfig::LightGbm(LightGbmConfig::builder().build()),
        lightgbm(|c| LightGbmConfig { min_gain_to_split: 0.5, ..c })
    )]
    #[case::max_depth(
        LearnerConfig::LightGbm(LightGbmConfig::builder().build()),
        lightgbm(|c| LightGbmConfig { max_depth: Some(3), ..c })
    )]
    #[case::huber(
        LearnerConfig::LightGbm(LightGbmConfig::builder().build()),
        lightgbm(|c| LightGbmConfig { objective: LightGbmObjective::Huber { alpha: 2.0 }, ..c })
    )]
    #[case::huber_of_another_alpha(
        lightgbm(|c| LightGbmConfig { objective: LightGbmObjective::Huber { alpha: 2.0 }, ..c }),
        lightgbm(|c| LightGbmConfig { objective: LightGbmObjective::Huber { alpha: 4.0 }, ..c })
    )]
    #[case::perpetual_huber_loss(
        perpetual(PerpetualObjective::SquaredLoss),
        perpetual(PerpetualObjective::HuberLoss { delta: 2.0 })
    )]
    fn a_learner_setting_its_regularization_or_objective_keys_another_store(
        #[case] learner: LearnerConfig,
        #[case] other: LearnerConfig,
    ) {
        let directory = |learner| {
            models(Path::new("models"), &learned_by(learner))
                .directory()
                .to_path_buf()
        };

        assert_ne!(directory(learner), directory(other));
    }

    #[rstest]
    #[case::without_a_meta(config(), false)]
    #[case::with_a_meta(with_meta(), true)]
    fn a_model_store_trades_on_a_model_set_valid_by_then(
        #[case] config: ModelConfig,
        #[case] meta: bool,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let before = "2026-10-21T23:59:59Z";
        let trades = |now: &str| models(dir.path(), &config).trades_by(at(now)).unwrap();

        assert!(!trades(MIDNIGHT));
        models(dir.path(), &config)
            .publish(&model_set(MIDNIGHT, &[vec![0.5]], meta))
            .unwrap();
        assert!(trades(MIDNIGHT));
        assert!(!trades(before));
    }

    /// The fake predicts its row's first value, 0.25, which the meta's centered slope takes to
    /// `0.5 (0.25 - 0.1)`.
    #[rstest]
    fn a_loaded_meta_model_predicts_its_residual_through_its_centered_slope() {
        let stored = model(ModelRole::Meta, &[vec![0.75]]);

        let loaded = stored
            .load_meta(&stored.manifest.feature_names, &stored.manifest.fingerprint)
            .unwrap();

        assert_eq!(stored.manifest.probes[0].prediction, 0.75);
        let delta = loaded.predict_delta(&[0.25]).unwrap();
        assert!((delta - 0.075).abs() < 1e-12, "{delta}");
    }

    /// How a model is loaded: a one-sided primary's alone, a meta's as a meta, a two-sided
    /// primary's as a component of its pair.
    #[derive(Debug, Clone, Copy)]
    enum Load {
        Side,
        Meta,
        Component,
    }

    /// Loads `stored` as `role`, by `load`.
    fn loaded_as(stored: &StoredModel, load: Load, role: ModelRole) -> anyhow::Result<()> {
        let (names, fingerprint) = (&stored.manifest.feature_names, &stored.manifest.fingerprint);
        match load {
            Load::Side => stored.load(role, names, fingerprint).map(drop),
            Load::Meta => stored.load_meta(names, fingerprint).map(drop),
            Load::Component => stored.load_component(role, names, fingerprint).map(drop),
        }
    }

    /// A model is loaded as the role its file holds, which its manifest names, and only through
    /// the load of that role. Each refusal names the roles.
    #[rstest]
    #[case::a_level_model_as_a_side(
        ModelRole::Level,
        Load::Side,
        ModelRole::Level,
        &["level", "level line"]
    )]
    #[case::a_side_call_model_as_a_meta(
        ModelRole::SideCall,
        Load::Meta,
        ModelRole::Meta,
        &["role side_call", "meta model"]
    )]
    #[case::a_long_model_in_a_pair(
        ModelRole::Long,
        Load::Component,
        ModelRole::Long,
        &["long", "by a pair"]
    )]
    #[case::a_long_model_as_the_short(
        ModelRole::Long,
        Load::Side,
        ModelRole::Short,
        &["role long", "short model"]
    )]
    #[case::a_side_call_model_as_the_level(
        ModelRole::SideCall,
        Load::Component,
        ModelRole::Level,
        &["role side_call", "level model"]
    )]
    #[case::a_meta_model_as_the_long(
        ModelRole::Meta,
        Load::Side,
        ModelRole::Long,
        &["role meta", "long model"]
    )]
    #[case::a_long_model_as_a_meta(
        ModelRole::Long,
        Load::Meta,
        ModelRole::Meta,
        &["role long", "meta model"]
    )]
    fn a_model_is_refused_at_another_roles_load(
        #[case] stored: ModelRole,
        #[case] load: Load,
        #[case] role: ModelRole,
        #[case] facts: &[&str],
    ) {
        let stored = model(stored, &[]);

        let why = loaded_as(&stored, load, role).unwrap_err().to_string();

        for fact in facts {
            assert!(why.contains(fact), "{why} names no {fact}");
        }
    }

    /// A one-sided primary's model holds a level line, a meta's a centered slope and a two-sided
    /// primary's none, its pair calibrating it: a manifest holding another is refused, naming the
    /// role and both calibrations.
    #[rstest]
    #[case::a_long_model_without_a_level_line(
        ModelRole::Long,
        Load::Side,
        None,
        &["long", "no calibration", "a level line"]
    )]
    #[case::a_short_model_with_a_centered_slope(
        ModelRole::Short,
        Load::Side,
        Some(ModelCalibration::Centered(META)),
        &["short", "a centered slope", "a level line"]
    )]
    #[case::a_meta_model_with_a_level_line(
        ModelRole::Meta,
        Load::Meta,
        Some(ModelCalibration::Line(PAIR.level)),
        &["meta", "a level line", "a centered slope"]
    )]
    #[case::a_meta_model_without_its_centered_slope(
        ModelRole::Meta,
        Load::Meta,
        None,
        &["meta", "no calibration", "a centered slope"]
    )]
    #[case::a_level_model_with_a_level_line(
        ModelRole::Level,
        Load::Component,
        Some(ModelCalibration::Line(PAIR.level)),
        &["level", "a level line", "no calibration"]
    )]
    #[case::a_side_call_model_with_a_centered_slope(
        ModelRole::SideCall,
        Load::Component,
        Some(ModelCalibration::Centered(META)),
        &["side_call", "a centered slope", "no calibration"]
    )]
    fn a_model_holding_another_calibration_than_its_roles_is_refused_at_load(
        #[case] role: ModelRole,
        #[case] load: Load,
        #[case] calibration: Option<ModelCalibration>,
        #[case] facts: &[&str],
    ) {
        let mut stored = model(role, &[]);
        stored.manifest.calibration = calibration;

        let why = loaded_as(&stored, load, role).unwrap_err().to_string();

        for fact in facts {
            assert!(why.contains(fact), "{why} names no {fact}");
        }
    }

    /// The level model reads the pair's row and predicts its first value, the mid 0.4, and the
    /// side-call model predicts 0.3 on any row. The calibration takes them to
    /// `C' = 0.1 + 0.5 * 0.4 = 0.3` and `D' = 1.5 * (0.3 - 0.1) = 0.3`: the long expects
    /// `0.3 + 0.3 / 2` and the short `0.3 - 0.3 / 2`.
    #[rstest]
    fn a_model_sets_pair_expects_each_sides_r_through_its_calibration() {
        let dir = tempfile::tempdir().unwrap();
        let models = models(dir.path(), &config());
        let fingerprint = blueprint(&config()).fingerprint().unwrap().to_string();
        let names = models.levels().primary.feature_names().to_vec();
        let mut published = model_set(MIDNIGHT, &[], false);
        let width = names.len();
        let (level, side_call) = pair_of(&mut published);

        for (stored, learner) in [
            (level, LearnerConfig::Fake {}),
            (side_call, LearnerConfig::Baseline {}),
        ] {
            stored.manifest.fingerprint.clone_from(&fingerprint);
            stored.manifest.feature_names.clone_from(&names);
            let set = TrainingSet::new(width, vec![0.2; width], vec![0.3]).unwrap();
            stored.model = learner.fit(&set).unwrap().save().unwrap();
            stored.manifest.learner = learner;
        }
        models.publish(&published).unwrap();
        let mut model_sets = models.swap();
        let midnight = at(MIDNIGHT);

        let (_, model_set) = model_sets.at(midnight, &[midnight]).unwrap().unwrap();
        let LoadedLevel::Pair { pair, features, .. } = &model_set.levels().primary else {
            panic!("{model_set:?}");
        };
        let expected = pair
            .expect(
                features,
                &[0.4],
                PerSide {
                    long: &[0.01, 0.02],
                    short: &[0.03, 0.04],
                },
                None,
            )
            .unwrap();

        for (actual, by_hand) in [
            (expected.level, 0.3),
            (expected.side_call, 0.3),
            (expected.of(Side::Long), 0.45),
            (expected.of(Side::Short), 0.15),
        ] {
            assert!((actual - by_hand).abs() < 1e-12, "{expected:?}");
        }
    }

    /// The level model's file holds the side-call model and the reverse, as a publish never writes
    /// them: the model set reads, and loading it refuses the level model's file.
    #[rstest]
    fn a_model_set_whose_level_and_side_call_files_are_swapped_is_refused_at_load() {
        let dir = tempfile::tempdir().unwrap();
        let models = models(dir.path(), &config());
        models.publish(&model_set(MIDNIGHT, &[], false)).unwrap();
        let primary = models
            .model_set(at(MIDNIGHT))
            .join(models.manifest(at(MIDNIGHT)).unwrap().publish)
            .join(Level::Primary.name());
        let (level, side_call) = (
            primary.join(ModelRole::Level.file()),
            primary.join(ModelRole::SideCall.file()),
        );
        fs::rename(&level, primary.join("swapped")).unwrap();
        fs::rename(&side_call, &level).unwrap();
        fs::rename(primary.join("swapped"), &side_call).unwrap();
        let midnight = at(MIDNIGHT);

        let refused = models
            .swap()
            .at(midnight, &[midnight])
            .map(|_| ())
            .unwrap_err();

        assert!(models.read(midnight).is_ok());
        let why = format!("{refused:#}");
        assert!(why.contains("the primary's level model"), "{why}");
        assert!(why.contains("role side_call"), "{why}");
    }

    /// Rewrites the calibrations of the model set's manifest valid from `MIDNIGHT` in `models`.
    fn with_calibrations(models: &ModelStore, calibrations: BTreeMap<Level, Ksplit>) {
        let manifest = ModelSetManifest {
            calibrations,
            ..models.manifest(at(MIDNIGHT)).unwrap()
        };
        fs::write(
            models.model_set(at(MIDNIGHT)).join(MANIFEST),
            serde_json::to_string(&manifest).unwrap(),
        )
        .unwrap();
    }

    #[rstest]
    fn a_model_set_holding_no_calibration_of_a_pair_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let models = models(dir.path(), &config());
        models
            .publish(&model_set(MIDNIGHT, &[vec![0.5]], false))
            .unwrap();
        with_calibrations(&models, BTreeMap::new());

        let why = format!("{:#}", models.read(at(MIDNIGHT)).unwrap_err());

        assert!(
            why.contains("no calibration of the primary's pair"),
            "{why}"
        );
    }

    #[rstest]
    fn a_model_set_holding_a_calibration_of_a_level_calibrated_alone_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let mut long_only = config();
        long_only.levels.primary.label = Label::NetR(NetR {
            margin: Margin::PerSide(Margins {
                long: Some(SideMargin::AtLeast(R::new(0.5))),
                short: None,
            }),
        });
        let models = models(dir.path(), &long_only);
        let mut published = model_set(MIDNIGHT, &[vec![0.5]], false);
        published.levels.primary = StoredLevel::One(Box::new(model(ModelRole::Long, &[vec![0.5]])));
        models.publish(&published).unwrap();
        with_calibrations(&models, BTreeMap::from([(Level::Primary, PAIR)]));

        let why = format!("{:#}", models.read(at(MIDNIGHT)).unwrap_err());

        assert!(why.contains("a calibration of the primary's pair"), "{why}");
        assert!(why.contains("long model is calibrated alone"), "{why}");
    }

    fn pair_calibrated_side(mut current: serde_json::Value) -> serde_json::Value {
        let manifest = current["manifest"].as_object_mut().unwrap();
        manifest.insert(
            "calibration".to_string(),
            serde_json::json!({"pair": {
                "valid_from": MIDNIGHT,
                "sides": ["long", "short"],
                "lines": {"level": {"alpha": 0.0, "beta": 1.0}, "side_call": 1.0}
            }}),
        );
        current
    }

    /// The manifest of a side model of store version 15, naming its side and no role.
    fn sided(mut current: serde_json::Value) -> serde_json::Value {
        let manifest = current["manifest"].as_object_mut().unwrap();
        manifest.remove("role");
        manifest.insert("side".to_string(), serde_json::json!("long"));
        current
    }

    fn platt_side(mut current: serde_json::Value) -> serde_json::Value {
        let manifest = current["manifest"].as_object_mut().unwrap();
        manifest.insert(
            "calibration".to_string(),
            serde_json::json!({"a": -0.9, "b": 0.0}),
        );
        manifest.insert(
            "payoff".to_string(),
            serde_json::json!({"win": 1.5, "loss": 1.25}),
        );
        current
    }

    #[rstest]
    #[case::of_a_pair_calibrated_side(pair_calibrated_side)]
    #[case::of_a_platt_side(platt_side)]
    #[case::of_a_side_naming_no_role(sided)]
    fn a_model_of_an_earlier_manifest_is_refused_naming_its_file(
        #[case] earlier: fn(serde_json::Value) -> serde_json::Value,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let models = models(dir.path(), &config());
        models.publish(&model_set(MIDNIGHT, &[], false)).unwrap();
        let manifest = models.manifest(at(MIDNIGHT)).unwrap();
        let path = models
            .model_set(at(MIDNIGHT))
            .join(manifest.publish)
            .join(Level::Primary.name())
            .join(ModelRole::Level.file());
        let current = serde_json::to_value(model(ModelRole::Level, &[])).unwrap();
        fs::write(&path, earlier(current).to_string()).unwrap();

        let refused = models.read(at(MIDNIGHT)).unwrap_err();

        let message = format!("{refused:#}");
        assert!(message.contains(&path.display().to_string()), "{message}");
    }
}
