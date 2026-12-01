//! Holds the model section of a strategy's TOML.
//!
//! `[model]` holds what a strategy's two levels of models share: the decision rule, the target, the
//! retrain and the dataset venue. Each level has a table of its own, `[model.primary]` (required)
//! and `[model.meta]` (optional), with its label, learner, window and fewest horizons (`LevelConfig`).
//! The two are one value, `Levels`.
//!
//! A level's label is what it learns, and carries the level's decision rule (`Label`). A `net_r`
//! label has one key, `margin`, whose form is the rule and decides the level's models (`Margin`):
//! - A per-side table, `margin = { long, short }`, picks the side, each side held to its margin,
//!   a value in R or `"any"` (`SideMargin`, `store::Pair`, `payoff::pick`). Trading both sides,
//!   it has a level model and a side-call model, calibrated together; trading one, that side's
//!   model, calibrated by its level line (`Margins::traded`).
//! - A single value, `margin = "0.2R"`, takes or leaves the side picked: one model of the pick's
//!   residual over the primary's `E'`, calibrated by its centered slope, the `E'` plus it held to
//!   the margin (`store::LoadedMeta`).
//!
//! A `realized_vol` label, with its `band`, passes or holds a decision on the forecast volatility
//! over one R (`RealizedVolLabel`), learned from the dataset's columns `realized_vol` and
//! `base_vol`.
//!
//! Only these pairs of levels load: a primary with a per-side `margin` and no meta, or with a meta
//! with a single `margin`, and a primary labeled `realized_vol` with a meta with a per-side
//! `margin`. Any other pair is refused at parsing, naming the field. A `realized_vol` label's
//! settings are checked against the strategy's series and warmup as the section is validated
//! (`validate_realized_vol`). The keys of the earlier flat layout are refused by name, each with
//! the place it now goes (`ModelFields`, `LevelFields`), and so is `calibration`, which no level
//! has: a level is calibrated out of fold over its whole window (`train`). A meta section has no
//! meta section of its own. Writing one is refused at load as an unknown field.

use std::fmt::Display;

use jiff::SignedDuration;
use nautilus_common::config::{ConfigError, ConfigErrorCollector, ConfigResult};
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{self, IgnoredAny, IntoDeserializer},
};

use super::{
    dataset::DatasetVenue,
    decide::DecisionRule,
    learner::LearnerConfig,
    schedule::Retrain,
    targets::{Side, Target, TargetConfig, VolSeries},
    train::CALIBRATION_FOLDS,
    volatility::VolatilityForecast,
};
use crate::strategy::{
    TradedInstrument,
    conversions::Conversions,
    requirements::DataRequirements,
    risk::{R, Risk},
};

/// A strategy's model.
///
/// For example:
///
/// ```toml
/// [model]
/// decision = { every = "1h" }
/// target = { bracket = { take_profit = { atr = 2.0 }, stop = { atr = 1.0 } }, limit = "45m" }
/// retrain = "168h"
/// dataset = { commission = { rate = "0.00003" }, balance = "10000 USD" }
///
/// [model.primary]
/// label = { net_r = { margin = { long = "0.5R", short = "0.5R" } } }
/// learner = { kind = "lightgbm" }
/// window = "720h"
/// min_horizons = 300
/// ```
///
/// The target `T` is a `Target` until `ModelSection::trading`.
#[derive(Debug, Clone, PartialEq, Deserialize, bon::Builder)]
#[serde(try_from = "ModelFields<T>")]
pub struct ModelConfig<T = TargetConfig> {
    /// When the strategy decides.
    pub decision: DecisionRule,
    /// The target. A level labeled `net_r` learns its net R.
    pub target: T,
    /// How often the model is retrained, at every multiple of the interval since the Unix epoch
    /// (`model::schedule`).
    ///
    /// Left out, the model never retrains (`Retrain::Never`), and each `train --at` trains a model
    /// set at its time.
    #[builder(default, into)]
    pub retrain: Retrain,
    /// The `[model.primary]` and `[model.meta]` tables.
    pub levels: Levels,
    /// The venue the dataset runs are made at. It keys the dataset and the stores
    /// (`dataset::fingerprint`). So `train`, a backtest and a live node read the one store,
    /// whatever the commission, balance and latency of the backtest.
    pub dataset: DatasetVenue,
}

/// The keys of a `ModelConfig`, plus the keys of the earlier flat layout.
///
/// Parsing refuses each earlier key, naming where it now goes, before it looks for a primary.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ModelFields<T> {
    decision: DecisionRule,
    target: T,
    #[serde(default)]
    retrain: Retrain,
    primary: Option<LevelConfig>,
    meta: Option<LevelConfig>,
    dataset: DatasetVenue,
    window: Option<IgnoredAny>,
    calibration: Option<IgnoredAny>,
    min_horizons: Option<IgnoredAny>,
    min_rows: Option<IgnoredAny>,
    learner: Option<IgnoredAny>,
    margins: Option<IgnoredAny>,
}

impl<T> TryFrom<ModelFields<T>> for ModelConfig<T> {
    type Error = String;

    fn try_from(fields: ModelFields<T>) -> Result<Self, String> {
        let ModelFields {
            decision,
            target,
            retrain,
            primary,
            meta,
            dataset,
            window,
            calibration,
            min_horizons,
            min_rows,
            learner,
            margins,
        } = fields;

        if calibration.is_some() {
            return Err(NO_CALIBRATION.to_string());
        }

        if min_rows.is_some() {
            return Err(
                "`min_rows` is no key of [model]: it is now `min_horizons` of [model.primary], \
                 and of [model.meta] for a meta; it counts a fold's independent trade horizons, \
                 the sum of its rows' uniqueness"
                    .to_string(),
            );
        }

        for (key, set) in [
            ("window", window.is_some()),
            ("min_horizons", min_horizons.is_some()),
            ("learner", learner.is_some()),
        ] {
            if set {
                return Err(format!(
                    "`{key}` is no key of [model]: each level sets its own, `{key}` of \
                     [model.primary], and of [model.meta] for a meta"
                ));
            }
        }

        if margins.is_some() {
            return Err(
                "`margins` is no key of [model]: they are the per-side `margin` of the primary's \
                 label, `label = { net_r = { margin = { long = \"0.5R\", short = \"0.5R\" } } }` \
                 of [model.primary]"
                    .to_string(),
            );
        }
        Ok(Self {
            decision,
            target,
            retrain,
            levels: Levels::paired(primary.ok_or("missing field `primary`")?, meta)?,
            dataset,
        })
    }
}

/// A strategy's levels: the primary, and the meta if it has one.
///
/// The config's levels are `Levels<LevelConfig>`. The store, the train and a decision hold a value
/// of their own for each level in it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Levels<T = LevelConfig> {
    pub primary: T,
    pub meta: Option<T>,
}

/// A level of a strategy's models.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Level {
    /// The level that decides first, `[model.primary]`.
    Primary,
    /// The level that decides on the primary's pick, `[model.meta]`.
    Meta,
}

/// The refusal of a `calibration` key, in `[model]` or a level's table.
const NO_CALIBRATION: &str = "`calibration` is no key: a level is calibrated out of fold over its \
     whole window, each of 5 folds of its rows predicted by models fitted on the rest, purged of \
     the rows whose trades overlap the fold's; remove the key";

/// A level's settings, the table `[model.primary]` or `[model.meta]`.
///
/// A probability `threshold`, a `size`, a bare `margin`, a `calibration` or a `min_rows` is
/// refused at parsing (`LevelFields`).
#[derive(Debug, Clone, PartialEq, Deserialize, bon::Builder)]
#[serde(try_from = "LevelFields")]
pub struct LevelConfig {
    /// What the level learns, with its decision rule.
    pub label: Label,
    /// The learner and its settings.
    pub learner: LearnerConfig,
    /// How far back from a retrain its rows go. A meta's train fits an out-of-fold primary as of
    /// this much before. The out-of-sample picks of that primary over the window are its rows.
    pub window: SignedDuration,
    /// The fewest independent trade horizons each fold's models are fitted on, at least one
    /// (`train`). A train with fewer fails.
    pub min_horizons: usize,
}

/// The keys of a `LevelConfig`, plus `margin`, `threshold`, `size`, `calibration` and `min_rows`.
///
/// Parsing refuses each of the five, naming what takes its place, before it looks for a label or
/// `min_horizons`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LevelFields {
    label: Option<Label>,
    learner: LearnerConfig,
    window: SignedDuration,
    min_horizons: Option<usize>,
    min_rows: Option<IgnoredAny>,
    margin: Option<IgnoredAny>,
    threshold: Option<IgnoredAny>,
    size: Option<IgnoredAny>,
    calibration: Option<IgnoredAny>,
}

impl TryFrom<LevelFields> for LevelConfig {
    type Error = String;

    fn try_from(fields: LevelFields) -> Result<Self, String> {
        let LevelFields {
            label,
            learner,
            window,
            min_horizons,
            min_rows,
            margin,
            threshold,
            size,
            calibration,
        } = fields;

        if calibration.is_some() {
            return Err(NO_CALIBRATION.to_string());
        }

        if min_rows.is_some() {
            return Err(
                "`min_rows` is now `min_horizons`: it counts a fold's independent trade horizons, \
                 the sum of its rows' uniqueness; rename the key"
                    .to_string(),
            );
        }

        if threshold.is_some() {
            return Err(
                "a level has no probability `threshold`: a meta takes the trade of the side \
                 picked from the `margin` of its label, the net R it expects of the trade, \
                 such as `label = { net_r = { margin = \"0.2R\" } }`"
                    .to_string(),
            );
        }

        if size.is_some() {
            return Err(
                "a level has no `size`: a meta takes or leaves the decision's trade, which the \
                 strategy sends at its stake, `[trade] risk` times the multiple it picks"
                    .to_string(),
            );
        }

        if margin.is_some() {
            return Err(
                "`margin` is no key of a level: it is the rule of a meta's label, \
                 `label = { net_r = { margin = \"0.2R\" } }`"
                    .to_string(),
            );
        }
        Ok(Self {
            label: label.ok_or("missing field `label`")?,
            learner,
            window,
            min_horizons: min_horizons.ok_or("missing field `min_horizons`")?,
        })
    }
}

/// What a level learns, with the rule that decides on what it learned, such as
/// `{ net_r = { margin = { long = "0.5R", short = "0.5R" } } }`.
#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Label {
    /// The realized net R of a trade (`earnings::Example::realized`).
    NetR(NetR),
    /// The realized volatility of the traded instrument's series over the target's limit after a
    /// decision, relative to the trailing one before it (`realized_vol`): the dataset's columns
    /// `realized_vol` and `base_vol` (`dataset::DatasetRow`).
    RealizedVol(RealizedVolLabel),
}

/// The settings of a `realized_vol` label, such as
/// `{ band = { floor = "0.5R" }, sub_intervals = 30, trailing = "24h" }`.
///
/// The estimator reads the traded instrument's series by the rule the target's ATR picks its
/// series by: quotes, else trades, else the strategy's own bars of the instrument
/// (`targets::VolSeries`).
#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RealizedVolLabel {
    /// The forecast volatility over one R a decision the level passes lies in.
    pub band: Band,
    /// The sub-intervals `M` the limit is split into on quotes or trades, at least 2. Left out, 30
    /// (`sub_intervals_on_ticks`). On bars alone a step is one bar, and setting it is refused.
    #[serde(default)]
    pub sub_intervals: Option<u32>,
    /// The open-market time the trailing `σ_base` spans, at least the target's limit. Left out,
    /// a day.
    #[serde(default = "a_day")]
    pub trailing: SignedDuration,
}

/// The forecast volatility over one R a volatility primary passes a decision in: at least the
/// floor, positive, and at most the ceiling, above the floor, if set.
#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Band {
    pub floor: R,
    #[serde(default)]
    pub ceiling: Option<R>,
}

impl Band {
    /// Returns whether the band passes the decision of `forecast`: its geometric mean is at least
    /// the floor and, if set, at most the ceiling. A forecast that is no finite number is held.
    #[must_use]
    pub fn passes(self, forecast: &VolatilityForecast) -> bool {
        let volatility = forecast.geometric_mean();
        volatility.is_finite()
            && self.floor.as_f64() <= volatility
            && self
                .ceiling
                .is_none_or(|ceiling| volatility <= ceiling.as_f64())
    }
}

const fn a_day() -> SignedDuration {
    SignedDuration::from_hours(24)
}

/// The settings of a `net_r` label.
#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NetR {
    /// The margin, whose form is the level's rule.
    pub margin: Margin,
}

/// A `net_r` label's `margin`: the calibrated expected net R a trade must clear. Its form is the
/// level's rule.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Margin {
    /// A per-side table, `{ long = "0.5R", short = "any" }`, picks the side: a model for each side
    /// traded, whose calibrated expected R must clear the side's margin (`payoff::pick`).
    PerSide(Margins),
    /// A single value, `"0.2R"`, takes or leaves the side picked: one model, whose calibrated
    /// expected R of the picked side's trade must be at least the margin (`R::reached_by`).
    Single(R),
}

impl<'de> Deserialize<'de> for Margin {
    /// Reads a table as `PerSide` and a string as `Single`, refusing any other value naming both
    /// forms.
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(MarginForm)
    }
}

struct MarginForm;

impl<'de> de::Visitor<'de> for MarginForm {
    type Value = Margin;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(
            "a `net_r` label's `margin`: a per-side table, such as \
             `{ long = \"0.5R\", short = \"0.5R\" }`, for the level that picks the side, or a \
             single value, such as `\"0.2R\"`, for a meta that takes or leaves the side picked",
        )
    }

    fn visit_str<E: de::Error>(self, text: &str) -> Result<Margin, E> {
        R::deserialize(text.into_deserializer()).map(Margin::Single)
    }

    fn visit_map<A: de::MapAccess<'de>>(self, map: A) -> Result<Margin, A::Error> {
        Margins::deserialize(de::value::MapAccessDeserializer::new(map)).map(Margin::PerSide)
    }
}

/// The sides a strategy trades, each with the margin its calibrated expected net R must clear
/// (`SideMargin`, `payoff`). A side without one has no model, so it is not trained, stored, scored
/// or traded. For example, `{ long = "0.5R" }` is a long-only model, and `{ long = "any", short =
/// "any" }` trades the side expected the more, whatever its expected R.
#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Margins {
    pub long: Option<SideMargin>,
    pub short: Option<SideMargin>,
}

impl Margins {
    /// Returns the margin of `side`, if it is traded.
    #[must_use]
    pub const fn of(&self, side: Side) -> Option<SideMargin> {
        match side {
            Side::Long => self.long,
            Side::Short => self.short,
        }
    }

    /// Returns the sides traded, the long first, each with its margin.
    pub fn sides(self) -> impl Iterator<Item = (Side, SideMargin)> {
        Side::BOTH
            .into_iter()
            .filter_map(move |side| self.of(side).map(|margin| (side, margin)))
    }

    /// Returns whether it trades one side or both, which decides the models of its level
    /// (`store::StoredLevel`).
    ///
    /// # Panics
    ///
    /// Panics if it trades no side, which validation refuses (`LevelConfig::validate`).
    #[must_use]
    pub fn traded(self) -> Traded {
        match (self.long, self.short) {
            (Some(_), Some(_)) => Traded::Both,
            (Some(_), None) => Traded::One(Side::Long),
            (None, Some(_)) => Traded::One(Side::Short),
            (None, None) => unreachable!("a per-side margin naming no side is refused"),
        }
    }
}

/// A traded side's margin in a per-side `margin`: the least calibrated expected net R its trade
/// must have, such as `"0.5R"`, or `"any"`, which any finite expected R clears.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SideMargin {
    /// The least expected net R, such as `"0.5R"`.
    AtLeast(R),
    /// No floor, written `"any"`: any finite expected net R clears.
    Any,
}

impl SideMargin {
    /// Returns whether `expected` clears it.
    #[must_use]
    pub fn cleared_by(self, expected: R) -> bool {
        match self {
            Self::AtLeast(margin) => expected >= margin,
            Self::Any => true,
        }
    }
}

impl Display for SideMargin {
    /// Writes it as a config does, `0.5R` or `any`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AtLeast(margin) => margin.fmt(f),
            Self::Any => f.write_str("any"),
        }
    }
}

impl<'de> Deserialize<'de> for SideMargin {
    /// Reads `"any"` as `Any` and a value in R as `AtLeast`, refusing any other value naming both.
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(SideMarginForm)
    }
}

struct SideMarginForm;

impl de::Visitor<'_> for SideMarginForm {
    type Value = SideMargin;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(SIDE_MARGIN_FORMS)
    }

    fn visit_str<E: de::Error>(self, text: &str) -> Result<SideMargin, E> {
        if text == "any" {
            return Ok(SideMargin::Any);
        }
        text.parse()
            .map(SideMargin::AtLeast)
            .map_err(|e: anyhow::Error| {
                E::custom(format!("{text:?} is not {SIDE_MARGIN_FORMS}: {e:#}"))
            })
    }
}

/// The forms of a `SideMargin`, which its refusals name.
const SIDE_MARGIN_FORMS: &str = "a side's margin, a value in R such as \"0.5R\" or \"any\", \
     which any finite expected R clears";

/// The sides a per-side `margin` trades.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Traded {
    /// One side, whose model regresses its own net R.
    One(Side),
    /// Both sides, whose level model regresses their mean net R and side-call model the long's
    /// less the short's.
    Both,
}

impl RealizedVolLabel {
    /// The default `sub_intervals`.
    pub const SUB_INTERVALS: u32 = 30;

    /// Returns the sub-intervals of the limit on quotes or trades: the set ones, else 30.
    #[must_use]
    pub fn sub_intervals_on_ticks(&self) -> u32 {
        self.sub_intervals.unwrap_or(Self::SUB_INTERVALS)
    }
}

impl Levels {
    /// Returns the levels of `primary` and `meta`.
    ///
    /// # Errors
    ///
    /// Returns an error if the pair is not one of those that load, naming the field: a primary
    /// with a per-side `margin`, alone or with a meta with a single `margin`, or a primary labeled
    /// `realized_vol` with a meta with a per-side `margin`.
    fn paired(primary: LevelConfig, meta: Option<LevelConfig>) -> Result<Self, String> {
        if let Some(LevelConfig {
            label: Label::RealizedVol(_),
            ..
        }) = meta
        {
            return Err(
                "`model.meta.label.realized_vol`: a meta takes or picks the trade of what the \
                 primary passes, learning its net R; volatility is learned by the primary alone, \
                 whose label of [model.primary] it can be"
                    .to_string(),
            );
        }

        if let Label::RealizedVol(_) = primary.label {
            return match meta {
                None => Err(
                    "`model.primary.label.realized_vol`: a volatility primary passes or holds a \
                     decision and picks no side, so it needs a meta picking the side, \
                     [model.meta] with `label = { net_r = { margin = { long, short } } }`"
                        .to_string(),
                ),
                Some(LevelConfig {
                    label:
                        Label::NetR(NetR {
                            margin: Margin::Single(_),
                        }),
                    ..
                }) => Err(
                    "`model.meta.label.net_r.margin`: a meta behind a volatility primary picks \
                     the side of what it passes, from a per-side `margin = { long, short }`"
                        .to_string(),
                ),
                meta => Ok(Self { primary, meta }),
            };
        }

        if let Label::NetR(NetR {
            margin: Margin::Single(_),
        }) = primary.label
        {
            return Err(
                "`model.primary.label.net_r.margin`: the primary picks the side, from a per-side \
                 `margin = { long, short }`; a single `margin` takes or leaves the side picked, on \
                 the label of [model.meta]"
                    .to_string(),
            );
        }

        if let Some(LevelConfig {
            label: Label::NetR(NetR {
                margin: Margin::PerSide(_),
            }),
            ..
        }) = meta
        {
            return Err(
                "`model.meta.label.net_r.margin`: a meta behind a primary with a per-side \
                 `margin` takes or leaves the side the primary picks, from a single `margin`, \
                 such as `label = { net_r = { margin = \"0.2R\" } }`"
                    .to_string(),
            );
        }
        Ok(Self { primary, meta })
    }
}

impl<T> Levels<T> {
    /// Iterates over each level, the primary first.
    pub fn iter(&self) -> impl Iterator<Item = (Level, &T)> {
        std::iter::once((Level::Primary, &self.primary))
            .chain(self.meta.as_ref().map(|meta| (Level::Meta, meta)))
    }

    /// Returns the levels with `f` applied to each.
    pub fn map<U>(&self, mut f: impl FnMut(Level, &T) -> U) -> Levels<U> {
        Levels {
            primary: f(Level::Primary, &self.primary),
            meta: self.meta.as_ref().map(|meta| f(Level::Meta, meta)),
        }
    }

    /// Returns the levels with `f` applied to each.
    ///
    /// # Errors
    ///
    /// Returns an error if `f` returns one, the first.
    pub fn try_map<U, E>(
        &self,
        mut f: impl FnMut(Level, &T) -> Result<U, E>,
    ) -> Result<Levels<U>, E> {
        Ok(Levels {
            primary: f(Level::Primary, &self.primary)?,
            meta: self
                .meta
                .as_ref()
                .map(|meta| f(Level::Meta, meta))
                .transpose()?,
        })
    }
}

impl Level {
    /// Returns its name: its table under `[model]` and its directory in a model set.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Primary => "primary",
            Self::Meta => "meta",
        }
    }
}

/// A model section whose target trades nothing yet.
pub type ModelSection = ModelConfig<Target>;

impl ModelSection {
    /// Returns the section with its target trading `traded` at `risk` through `conversions`
    /// (`Target::trading`).
    #[must_use]
    pub fn trading(
        self,
        traded: &TradedInstrument,
        risk: Risk,
        conversions: Conversions,
    ) -> ModelConfig {
        let Self {
            decision,
            target,
            retrain,
            levels,
            dataset,
        } = self;
        ModelConfig {
            decision,
            target: target.trading(traded, risk, conversions),
            retrain,
            levels,
            dataset,
        }
    }
}

impl ModelConfig {
    /// Checks the section against the strategy's data `requirements`.
    ///
    /// Reports every violation as a `ConfigError` under its field, or as `ConfigError::Multiple`
    /// if there are several.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The decision rule or the target is invalid (see `DecisionRule::validate`,
    ///   `TargetConfig::validate`).
    /// - The retrain interval is not positive.
    /// - The target's ATR has no bars built from what the strategy reads for the traded instrument
    ///   (see `TargetConfig::atr_bars`).
    /// - The target's ATR warms over longer than its warmup.
    /// - A level is invalid (see `LevelConfig::validate`).
    /// - A `realized_vol` label is invalid on the strategy's series (see `validate_realized_vol`).
    /// - The target's limit is shorter than the longest time its dataset runs take to process a
    ///   command (see `validate_latency`).
    pub fn validate(&self, requirements: &DataRequirements) -> ConfigResult<()> {
        let mut errors = ConfigErrorCollector::new();
        validate_decisions(
            self.decision,
            &self.target,
            self.retrain,
            requirements,
            &mut errors,
        );

        for (level, config) in self.levels.iter() {
            config.validate(level, &self.target, &mut errors);

            if let Label::RealizedVol(label) = config.label {
                validate_realized_vol(level, &label, &self.target, requirements, &mut errors);
            }
        }
        validate_latency(&self.target, &self.dataset, &mut errors);
        errors.into_result()?;
        warn_unsplittable_leaves(self.decision, &self.target, &self.levels);
        Ok(())
    }
}

/// Warns when a LightGBM level's window cannot hold enough rows or (for a time-only target)
/// enough independent horizons for two leaves even at full density.
///
/// Without bagging, only exact mathematical upper bounds trigger a warning:
/// - A window of length `W` on a grid of spacing `every` holds at most `ceil(W / every)`
///   decisions, so the smallest of `CALIBRATION_FOLDS` contiguous folds trains on at most
///   `max_window_rows - ceil(max_window_rows / CALIBRATION_FOLDS)` rows, and (since every
///   uniqueness weight is at most 1) at most that many horizons.
/// - For a time-only target (`bracket.is_none()`), every settled trade lasts at least `limit`, so
///   by Lebesgue measure the window holds at most `W / limit` independent horizons. Bracket
///   targets are excluded from the `limit` bound because stops or take profits can settle sooner.
///
/// While LightGBM bags (`LightGbmConfig::bag`), each tree grows on a bag drawn row by row with the
/// chance `bagging_fraction`, so a bag's size varies and the bounds are a bag's on average: those
/// of the fold scaled by `bagging_fraction`, its rows floored. A bag larger than average can
/// split, so the warning is that most trees cannot.
fn warn_unsplittable_leaves(rule: DecisionRule, target: &TargetConfig, levels: &Levels) {
    let DecisionRule::Every(every) = rule;
    let Ok(every_ns) = u128::try_from(every.as_nanos()) else {
        return;
    };

    if every_ns == 0 {
        return;
    }
    let limit_ns = u128::try_from(target.settles_within().as_nanos()).ok();
    let folds = CALIBRATION_FOLDS as u128;

    for (level, config) in levels.iter() {
        let LearnerConfig::LightGbm(lgb) = &config.learner else {
            continue;
        };
        let Ok(window_ns) = u128::try_from(config.window.as_nanos()) else {
            continue;
        };
        let section = format!("model.{}", level.name());
        let max_window_rows = window_ns.div_ceil(every_ns);
        let bag = lgb.bag();
        #[allow(
            clippy::cast_precision_loss,
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "a count of rows, floored at a share of itself"
        )]
        let max_fold_rows =
            ((max_window_rows - max_window_rows.div_ceil(folds)) as f64 * bag).floor() as u128;
        let (fold, window, outcome, raise) = if bag < 1.0 {
            (
                format!("a fold's bag of bagging_fraction={bag} holds on average"),
                format!("a bag of bagging_fraction={bag} of a time-only window holds on average"),
                "most of LightGBM's trees cannot split any leaf",
                ", raise bagging_fraction",
            )
        } else {
            (
                "a fold can hold".to_string(),
                "a time-only window can hold".to_string(),
                "LightGBM cannot split any leaf and will fit a constant model",
                "",
            )
        };
        let min_rows = 2 * u128::from(lgb.min_data_in_leaf);

        if max_fold_rows < min_rows {
            log::warn!(
                "{section}: {fold} at most {max_fold_rows} rows (fewer than 2 * min_data_in_leaf \
                 = {min_rows}), so {outcome}; lower min_data_in_leaf{raise} or lengthen window"
            );
        }

        let min_horizons = 2.0 * lgb.min_sum_hessian_in_leaf;
        let threshold = min_horizons * (1.0 - 1e-9);
        #[allow(clippy::cast_precision_loss, reason = "an upper bound of fold rows")]
        let fold_row_horizons = max_fold_rows as f64;
        let time_only_horizons = target
            .spec
            .bracket
            .is_none()
            .then(|| {
                limit_ns.filter(|&ns| ns > 0).map(|ns| {
                    #[allow(clippy::cast_precision_loss, reason = "duration ratio")]
                    {
                        window_ns as f64 / ns as f64 * bag
                    }
                })
            })
            .flatten();

        if let Some(max_window_horizons) =
            time_only_horizons.filter(|&h| h < threshold && h <= fold_row_horizons)
        {
            log::warn!(
                "{section}: {window} at most {max_window_horizons:.2} independent horizons \
                 (fewer than 2 * min_sum_hessian_in_leaf = {min_horizons:.2}), so {outcome}; \
                 lower min_sum_hessian_in_leaf{raise} or lengthen window"
            );
        } else if fold_row_horizons < threshold {
            log::warn!(
                "{section}: {fold} at most {max_fold_rows} rows and therefore at most \
                 {max_fold_rows} independent horizons (fewer than 2 * min_sum_hessian_in_leaf = \
                 {min_horizons:.2}), so {outcome}; lower min_sum_hessian_in_leaf{raise} or \
                 lengthen window"
            );
        }
    }
}

impl ModelConfig {
    /// Returns the `realized_vol` label of a level, if one has it. Only the primary can.
    #[must_use]
    pub fn realized_vol(&self) -> Option<&RealizedVolLabel> {
        self.levels
            .iter()
            .find_map(|(_, level)| match &level.label {
                Label::RealizedVol(label) => Some(label),
                Label::NetR(_) => None,
            })
    }
}

/// Pushes onto `errors` every violation of the `realized_vol` `label` of `level` that its series
/// of the `target`'s instrument, read from `requirements`, makes, each under its field.
///
/// The violations are:
/// - A trailing window shorter than the target's limit, or than the warmup. The window counts
///   open-market time and the warmup calendar time, so a warmup also covers the longest closure.
/// - On quotes or trades, sub-intervals below 2, or giving steps of no whole nanosecond.
/// - On bars alone, `sub_intervals` set, or no bars of the instrument dividing the limit at least
///   twice (`TargetConfig::vol_series`).
/// - A trailing window of more than `realized_vol::MAX_WINDOW` steps, refused by the estimator
///   before it allocates its window.
fn validate_realized_vol(
    level: Level,
    label: &RealizedVolLabel,
    target: &TargetConfig,
    requirements: &DataRequirements,
    errors: &mut ConfigErrorCollector,
) {
    let field = format!("model.{}.label.realized_vol", level.name());
    let (sub_intervals, trailing) = (
        format!("{field}.sub_intervals"),
        format!("{field}.trailing"),
    );
    let (limit, window) = (target.settles_within(), label.trailing);
    let long_enough = window >= limit;
    errors.check(
        long_enough,
        ConfigError::invalid_value(
            &trailing,
            format!(
                "the trailing window {window:#} is shorter than the target's limit {limit:#}: the \
                 baseline would be noisier than the label it divides"
            ),
        ),
    );
    errors.check(
        window <= requirements.warmup,
        ConfigError::invalid_value(
            &trailing,
            format!(
                "the trailing window {window:#} is longer than the warmup {:#}, so the first \
                 decisions would read a cold baseline; the warmup also covers the longest \
                 closure, as the window counts open-market time",
                requirements.warmup
            ),
        ),
    );
    let Some(limit_nanos) = u64::try_from(limit.as_nanos()).ok().filter(|&n| n > 0) else {
        // A limit not positive is the target's violation
        return;
    };
    let steps_fit = match target.vol_series(requirements) {
        Err(e) => {
            errors.push(ConfigError::invalid_value(&field, format!("{e:#}")));
            false
        }
        Ok(VolSeries::Ticks(_)) => {
            let count = label.sub_intervals_on_ticks();
            let reason = if count < 2 {
                Some(format!(
                    "{count} sub-intervals of the limit are fewer than 2"
                ))
            } else if limit_nanos % u64::from(count) != 0 {
                Some(format!(
                    "the limit {limit:#} in {count} sub-intervals gives steps of no whole \
                     nanosecond"
                ))
            } else {
                None
            };

            if let Some(reason) = &reason {
                errors.push(ConfigError::invalid_value(&sub_intervals, reason));
            }
            reason.is_none()
        }
        Ok(VolSeries::Bars(bar_type)) => {
            errors.check(
                label.sub_intervals.is_none(),
                ConfigError::invalid_value(
                    &sub_intervals,
                    format!(
                        "the label reads the bars {bar_type} alone, whose step is one bar, so \
                         it takes no sub-intervals"
                    ),
                ),
            );
            true
        }
    };

    if !(long_enough && steps_fit) {
        return;
    }

    // The series and steps are checked above, so what is left to refuse is the trailing window's
    if let Err(e) = target.trailing_vol(label, requirements) {
        errors.push(ConfigError::invalid_value(&trailing, format!("{e:#}")));
    }
}

/// Refuses a `target` limit shorter than the longest time a dataset run takes to process a command
/// (`DatasetVenue::delay`).
///
/// The time alert would find the entry neither open nor filled (`Order::is_open`), and so not
/// cancel it. A limit of exactly that delay is taken, because the purge timer fires once a minute
/// and the entry is processed before the alert.
fn validate_latency(
    target: &TargetConfig,
    dataset: &DatasetVenue,
    errors: &mut ConfigErrorCollector,
) {
    let Some(latency) = dataset.latency else {
        return;
    };
    let (limit, delay) = (target.settles_within(), dataset.delay());
    errors.check(
        limit >= delay,
        ConfigError::invalid_value(
            "model.target.limit",
            format!(
                "the target's limit {limit:#} is shorter than {delay:#}, the dataset latency \
                 {latency} and the minute a dataset run may wait to process a command: its time \
                 alert could fire before its entry reaches the venue, which would then fill \
                 with no time limit"
            ),
        ),
    );
}

impl LevelConfig {
    /// Pushes onto `errors` every violation of the `level` against the `target`, each under the
    /// level's table.
    ///
    /// The violations are:
    /// - An invalid learner (`LearnerConfig::validate`).
    /// - A target's limit not shorter than the window.
    /// - A minimum number of horizons below one.
    /// - A per-side margin naming no side.
    /// - A `realized_vol` band whose floor is not positive or whose ceiling is not above it.
    pub fn validate(&self, level: Level, target: &TargetConfig, errors: &mut ConfigErrorCollector) {
        let section = format!("model.{}", level.name());
        errors.collect(self.learner.validate().map_err(|e| {
            ConfigError::invalid_value(format!("{section}.learner"), format!("{e:#}"))
        }));
        validate_window(self.window, target, &section, errors);
        validate_min_horizons(self.min_horizons, &section, errors);

        match self.label {
            Label::NetR(NetR {
                margin: Margin::PerSide(margins),
            }) => errors.check(
                margins.sides().next().is_some(),
                ConfigError::invalid_value(
                    format!("{section}.label.net_r.margin"),
                    "the per-side margin names no side to trade",
                ),
            ),
            Label::NetR(NetR {
                margin: Margin::Single(_),
            }) => {}
            Label::RealizedVol(RealizedVolLabel {
                band: Band { floor, ceiling },
                ..
            }) => {
                let band = format!("{section}.label.realized_vol.band");
                errors.check(
                    floor > R::new(0.0),
                    ConfigError::invalid_value(
                        format!("{band}.floor"),
                        format!("the band's floor {floor} is not positive"),
                    ),
                );

                if let Some(ceiling) = ceiling {
                    errors.check(
                        ceiling > floor,
                        ConfigError::invalid_value(
                            format!("{band}.ceiling"),
                            format!("the band's ceiling {ceiling} is not above its floor {floor}"),
                        ),
                    );
                }
            }
        }
    }
}

fn validate_decisions(
    rule: DecisionRule,
    target: &TargetConfig,
    retrain: Retrain,
    requirements: &DataRequirements,
    errors: &mut ConfigErrorCollector,
) {
    errors.collect(
        rule.validate()
            .map_err(|e| ConfigError::invalid_value("model.decision", format!("{e:#}"))),
    );
    errors.collect(target.validate(rule, requirements));
    retrain.validate(errors);

    // An ATR without bars is the target's violation, pushed above
    if let Ok(Some(atr)) = target.atr_bars(rule, requirements) {
        // A dataset run replays only the warmup before its first day, and a cold ATR opens no
        // target.
        let warms = i32::try_from(atr.args.period)
            .ok()
            .and_then(|period| atr.bar_type.spec().timedelta().checked_mul(period));
        errors.check(
            warms.is_some_and(|warms| warms <= requirements.warmup),
            ConfigError::invalid_value(
                target.spec.atr_field(),
                format!(
                    "the target's ATR of {} bars of {} warms over longer than the warmup {:#}",
                    atr.args.period, atr.bar_type, requirements.warmup
                ),
            ),
        );
    }
}

/// Refuses a `target` limit not shorter than `window`, under the window of `section`.
fn validate_window(
    window: SignedDuration,
    target: &TargetConfig,
    section: &str,
    errors: &mut ConfigErrorCollector,
) {
    let limit = target.settles_within();
    errors.check(
        limit < window,
        ConfigError::invalid_value(
            format!("{section}.window"),
            format!("the target's limit {limit:#} is not shorter than the window {window:#}"),
        ),
    );
}

fn validate_min_horizons(min_horizons: usize, section: &str, errors: &mut ConfigErrorCollector) {
    errors.check(
        min_horizons >= 1,
        ConfigError::invalid_value(
            format!("{section}.min_horizons"),
            format!("the minimum of horizons is {min_horizons}, not at least one"),
        ),
    );
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        data::{BarType, NautilusDataType},
        identifiers::InstrumentId,
        types::Money,
    };
    use rstest::rstest;
    use rust_decimal::Decimal;

    use super::*;
    use crate::{
        backtest::Commission,
        model::{
            dataset::DatasetVenue,
            targets::{BracketSpec, DEFAULT_ATR, Distance},
            volatility::Smearing,
        },
        strategy::{AtrArgs, requirements::TickSeries},
    };

    const GOLD: &str = "XAUUSD.ICMARKETS";

    const SECTION: &str = r#"
        decision = { every = "1h" }
        target = { bracket = { take_profit = { bps = 7.5 }, stop = { bps = 5 } }, limit = "45m" }
        retrain = "24h"
        dataset = { commission = { per_quantity = "0.035 USD" }, balance = "10000 USD" }
    "#;

    const PRIMARY: &str = r#"
        [primary]
        label = { net_r = { margin = { long = "0.5R", short = "0.5R" } } }
        window = "48h"
        min_horizons = 30
        learner = { kind = "fake" }
    "#;

    /// `table` with the line of `line`'s key replaced by `line`, or `line` appended.
    fn replaced(table: &str, line: &str) -> String {
        let key = line.split('=').next().unwrap().trim();
        let kept = table
            .lines()
            .filter(|kept| kept.split('=').next().unwrap().trim() != key);
        kept.chain([line]).collect::<Vec<_>>().join("\n")
    }

    /// The section with `line` in `[model]`, then the primary.
    fn section(line: &str) -> String {
        format!("{}\n{PRIMARY}", replaced(SECTION, line))
    }

    /// The section with `line` in `[model.primary]`.
    fn primary(line: &str) -> String {
        format!("{SECTION}\n{}", replaced(PRIMARY, line))
    }

    fn whole() -> String {
        format!("{SECTION}\n{PRIMARY}")
    }

    fn reading(instrument: &str) -> DataRequirements {
        DataRequirements {
            bar_types: vec![],
            ticks: vec![TickSeries {
                data: NautilusDataType::QuoteTick,
                instrument_id: InstrumentId::from(instrument),
            }],
            custom: vec![],
            options: vec![],
            warmup: SignedDuration::ZERO,
        }
    }

    fn gold() -> TradedInstrument {
        TradedInstrument {
            instrument_id: InstrumentId::from(GOLD),
        }
    }

    fn parse(toml: &str) -> anyhow::Result<ModelConfig> {
        Ok(toml::from_str::<ModelSection>(toml)?.trading(
            &gold(),
            "0.5%".parse().unwrap(),
            Conversions::default(),
        ))
    }

    fn load(toml: &str) -> anyhow::Result<ModelConfig> {
        load_warming(toml, SignedDuration::ZERO)
    }

    fn load_warming(toml: &str, warmup: SignedDuration) -> anyhow::Result<ModelConfig> {
        let config = parse(toml)?;
        config.validate(&reading_gold_for(warmup))?;
        Ok(config)
    }

    fn refused(toml: &str) -> String {
        format!("{:#}", load(toml).unwrap_err())
    }

    /// The parse error's message. It is no config error, because nothing else was looked at.
    fn refused_parsing(toml: &str) -> String {
        let err = load(toml).unwrap_err();
        assert!(err.downcast_ref::<ConfigError>().is_none(), "{err:#}");
        format!("{err:#}")
    }

    fn refused_fields(toml: &str) -> Vec<String> {
        refused_fields_warming(toml, SignedDuration::ZERO)
    }

    fn refused_fields_warming(toml: &str, warmup: SignedDuration) -> Vec<String> {
        let err = load_warming(toml, warmup).unwrap_err();
        let errors = match err.downcast_ref::<ConfigError>() {
            Some(ConfigError::Multiple { errors }) => errors.clone(),
            Some(err) => vec![err.clone()],
            None => panic!("not a config error: {err:#}"),
        };
        errors
            .into_iter()
            .map(|e| match e {
                ConfigError::InvalidValue { field, .. } => field,
                e => panic!("unexpected config error {e:?}"),
            })
            .collect()
    }

    #[rstest]
    fn a_section_reads_from_toml() {
        let config = load(&whole()).unwrap();

        assert_eq!(
            config.decision,
            DecisionRule::Every(SignedDuration::from_hours(1))
        );
        assert_eq!(config.target.instrument_id, InstrumentId::from(GOLD));
        assert_eq!(
            config.target.settles_within(),
            SignedDuration::from_mins(45)
        );
        assert_eq!(
            config.retrain,
            Retrain::Every(SignedDuration::from_hours(24))
        );
        assert_eq!(
            config.levels,
            Levels {
                primary: LevelConfig {
                    label: Label::NetR(NetR {
                        margin: Margin::PerSide(Margins {
                            long: Some(SideMargin::AtLeast(R::new(0.5))),
                            short: Some(SideMargin::AtLeast(R::new(0.5)))
                        })
                    }),
                    learner: LearnerConfig::Fake {},
                    window: SignedDuration::from_hours(48),
                    min_horizons: 30,
                },
                meta: None,
            }
        );
    }

    #[rstest]
    fn a_section_refuses_an_unknown_field() {
        assert!(refused(&section("retrain_every = \"24h\"")).contains("retrain_every"));
    }

    #[rstest]
    #[case::nought("0h")]
    #[case::negative("-24h")]
    fn a_retrain_interval_not_positive_is_refused_with_the_sections_other_violations(
        #[case] retrain: &str,
    ) {
        let toml = section(&format!(r#"retrain = "{retrain}""#))
            .replace("min_horizons = 30", "min_horizons = 0");

        assert_eq!(
            refused_fields(&toml),
            ["model.retrain", "model.primary.min_horizons"]
        );
    }

    #[rstest]
    #[case::time_only(r#"target = { limit = "48h", atr = { period = 1 } }"#)]
    #[case::bracket(
        r#"target = { bracket = { take_profit = { bps = 7.5 }, stop = { bps = 5 } }, limit = "49h" }"#
    )]
    fn a_limit_not_shorter_than_the_window_is_refused_under_the_levels_window(
        #[case] target: &str,
    ) {
        let warmup = SignedDuration::from_hours(1);
        let toml = section(target);

        assert_eq!(
            refused_fields_warming(&toml, warmup),
            ["model.primary.window"]
        );
    }

    #[rstest]
    #[case::bracket(
        r#"bracket = { take_profit = { bps = 7.5 }, stop = { bps = 5 } }, limit = "1h""#
    )]
    #[case::time_only(r#"limit = "90m", atr = { period = 1 }"#)]
    fn a_target_may_reach_or_outlast_the_next_decision(#[case] target: &str) {
        let warmup = SignedDuration::from_hours(1);
        let toml = section(&format!("target = {{ {target} }}"));

        load_warming(&toml, warmup).unwrap();
    }

    #[rstest]
    fn a_time_only_target_loads_with_its_atr_and_no_exits() {
        let toml = section(r#"target = { limit = "30m", atr = { period = 3 } }"#);

        let config = load_warming(&toml, SignedDuration::from_hours(3)).unwrap();

        assert_eq!(config.target.spec.bracket, None);
        assert_eq!(
            config.target.settles_within(),
            SignedDuration::from_mins(30)
        );
        let atr = config
            .target
            .atr_bars(config.decision, &reading(GOLD))
            .unwrap()
            .unwrap();
        assert_eq!(
            (atr.bar_type, atr.args.period),
            (BarType::from("XAUUSD.ICMARKETS-1-HOUR-MID-INTERNAL"), 3)
        );
    }

    #[rstest]
    #[case::take_profit_alone("take_profit = { bps = 7.5 }", "stop")]
    #[case::stop_alone("stop = { bps = 5 }", "take_profit")]
    fn a_take_profit_or_a_stop_alone_is_refused_at_parsing_on_its_own(
        #[case] bracket: &str,
        #[case] missing: &str,
    ) {
        let toml = section(&format!(
            r#"target = {{ bracket = {{ {bracket} }}, limit = "45m" }}"#
        ))
        .replace("min_horizons = 30", "min_horizons = 0");

        let err = refused_parsing(&toml);

        assert!(err.contains(&format!("missing field `{missing}`")), "{err}");
        assert!(!err.contains("min_horizons"), "{err}");
    }

    #[rstest]
    #[case::both(
        r#"target = { take_profit = { bps = 7.5 }, stop = { bps = 5 }, limit = "45m" }"#,
        "stop"
    )]
    #[case::take_profit(
        r#"target = { take_profit = { bps = 7.5 }, limit = "45m" }"#,
        "take_profit"
    )]
    #[case::stop(r#"target = { stop = { bps = 5 }, limit = "45m" }"#, "stop")]
    fn exits_beside_the_limit_are_refused_as_unknown(#[case] target: &str, #[case] key: &str) {
        let err = refused_parsing(&section(target));

        assert!(err.contains(&format!("`{key}`")), "{err}");
    }

    #[rstest]
    #[case::of_the_primary(primary(r#"calibration = "12h""#))]
    #[case::of_the_meta(with_meta(&format!("{META}\ncalibration = \"12h\"")))]
    #[case::of_the_model_section(section(r#"calibration = "12h""#))]
    fn a_calibration_is_refused_at_parsing_naming_the_out_of_fold_calibration(
        #[case] toml: String,
    ) {
        let err = refused_parsing(&toml);

        assert!(
            err.contains("`calibration`") && err.contains("out of fold") && err.contains("remove"),
            "{err}"
        );
        assert!(!err.contains("unknown field"), "{err}");
    }

    #[rstest]
    fn a_per_side_margin_naming_no_side_is_refused() {
        assert_eq!(
            refused_fields(&primary("label = { net_r = { margin = {} } }")),
            ["model.primary.label.net_r.margin"]
        );
        assert!(
            refused(&primary(
                r#"label = { net_r = { margin = { both = "0.5R" } } }"#
            ))
            .contains("both")
        );
    }

    #[rstest]
    fn a_per_side_margin_of_one_side_trades_that_side_alone() {
        let config = load(&primary(
            r#"label = { net_r = { margin = { long = "0.5R" } } }"#,
        ))
        .unwrap();

        let Label::NetR(NetR {
            margin: Margin::PerSide(margins),
        }) = config.levels.primary.label
        else {
            panic!("{:?}", config.levels.primary.label);
        };
        assert_eq!(
            margins.sides().collect::<Vec<_>>(),
            [(Side::Long, SideMargin::AtLeast(R::new(0.5)))]
        );
        assert_eq!(margins.of(Side::Short), None);
    }

    #[rstest]
    #[case::both_any(
        r#"{ long = "any", short = "any" }"#,
        Margins { long: Some(SideMargin::Any), short: Some(SideMargin::Any) }
    )]
    #[case::the_long_any(r#"{ long = "any" }"#, Margins { long: Some(SideMargin::Any), short: None })]
    #[case::any_beside_a_value_in_r(
        r#"{ long = "any", short = "0.1R" }"#,
        Margins {
            long: Some(SideMargin::Any),
            short: Some(SideMargin::AtLeast(R::new(0.1))),
        }
    )]
    #[case::a_value_below_nought(
        r#"{ long = "-0.02R" }"#,
        Margins { long: Some(SideMargin::AtLeast(R::new(-0.02))), short: None }
    )]
    fn a_per_side_margin_reads_any_and_values_in_r(#[case] margin: &str, #[case] read: Margins) {
        let config = load(&primary(&format!(
            "label = {{ net_r = {{ margin = {margin} }} }}"
        )))
        .unwrap();

        assert_eq!(
            config.levels.primary.label,
            Label::NetR(NetR {
                margin: Margin::PerSide(read)
            })
        );
    }

    #[rstest]
    #[case::none(r#""none""#)]
    #[case::another_word(r#""all""#)]
    #[case::any_capitalized(r#""Any""#)]
    #[case::a_float("0.5")]
    #[case::an_integer("1")]
    #[case::a_value_in_r_unsuffixed(r#""0.5""#)]
    fn a_sides_margin_of_neither_form_is_refused_at_parsing_naming_both(#[case] margin: &str) {
        let err = refused_parsing(&primary(&format!(
            "label = {{ net_r = {{ margin = {{ long = {margin} }} }} }}"
        )));

        assert!(err.contains(r#""any""#), "the unbounded form: {err}");
        assert!(err.contains(r#""0.5R""#), "the form in R: {err}");
    }

    fn dataset_of(line: &str) -> anyhow::Result<DatasetVenue> {
        Ok(load(&section(line))?.dataset)
    }

    #[rstest]
    fn a_section_declares_the_commission_and_balance_of_its_dataset_runs() {
        let exact = Money::from_str_exact("0.035 USD").unwrap();
        assert_ne!(exact, Money::from("0.04 USD"));
        assert_eq!(
            load(&whole()).unwrap().dataset,
            DatasetVenue {
                commission: Commission::PerQuantity(exact),
                balance: Money::from("10000 USD"),
                latency: None,
            }
        );
    }

    #[rstest]
    #[case::per_order(r#"per_order = "3 EUR""#, Commission::PerOrder(Money::from("3 EUR")))]
    #[case::rate(r#"rate = "0.0005""#, Commission::Rate(Decimal::new(5, 4)))]
    #[case::per_quantity(
        r#"per_quantity = "0.035 EUR""#,
        Commission::PerQuantity(Money::from_str_exact("0.035 EUR").unwrap())
    )]
    fn a_dataset_commission_is_per_order_a_rate_or_per_quantity(
        #[case] commission: &str,
        #[case] expected: Commission,
    ) {
        let dataset = dataset_of(&format!(
            r#"dataset = {{ commission = {{ {commission} }}, balance = "1000 EUR" }}"#
        ))
        .unwrap();

        assert_eq!(dataset.commission, expected);
    }

    /// Nautilus refuses a negative amount per order or quantity as it builds the fee model. Helix
    /// refuses a negative rate.
    #[rstest]
    #[case::per_order(r#"per_order = "-3 USD""#, "greater than or equal to zero")]
    #[case::rate(r#"rate = "-0.0005""#, "commission rate -0.0005 must not be negative")]
    #[case::per_quantity(r#"per_quantity = "-0.035 USD""#, "greater than or equal to zero")]
    fn a_negative_dataset_commission_is_refused_at_parsing(
        #[case] commission: &str,
        #[case] reason: &str,
    ) {
        let line =
            format!(r#"dataset = {{ commission = {{ {commission} }}, balance = "1000 USD" }}"#);

        let err = refused_parsing(&section(&line));

        assert!(err.contains(reason), "{err}");
    }

    #[rstest]
    fn a_dataset_commission_or_balance_that_is_no_amount_is_refused_at_parsing() {
        for dataset in [
            r#"{ commission = { rate = 0.0005 }, balance = "1000 USD" }"#,
            r#"{ commission = { per_quantity = "0.035" }, balance = "1000 USD" }"#,
            r#"{ commission = { per_order = "3 XYZ" }, balance = "1000 USD" }"#,
            r#"{ commission = { rate = "0.0005" }, balance = "1000" }"#,
            r#"{ commission = { rate = "0.0005" }, balance = 1000 }"#,
        ] {
            assert!(
                dataset_of(&format!("dataset = {dataset}")).is_err(),
                "{dataset}"
            );
        }
    }

    #[rstest]
    #[case::nought("0 USD", "0.00 USD")]
    #[case::negative("-1000 USD", "-1000.00 USD")]
    fn a_dataset_balance_not_positive_is_refused_at_parsing(
        #[case] balance: &str,
        #[case] refused: &str,
    ) {
        let line =
            format!(r#"dataset = {{ commission = {{ rate = "0.0005" }}, balance = "{balance}" }}"#);

        let err = format!("{:#}", dataset_of(&line).unwrap_err());

        assert!(err.contains(refused), "{err}");
    }

    #[rstest]
    fn a_dataset_venue_may_declare_the_latency_of_its_runs() {
        let line = r#"dataset = { commission = { rate = "0.0005" }, balance = "1000 USD", latency = "150ms" }"#;

        let latency = dataset_of(line).unwrap().latency;

        assert_eq!(
            latency.map(|latency| latency.to_string()),
            Some("150ms".into())
        );
    }

    fn at_latency(limit: &str, latency: &str) -> String {
        let target = format!(
            r#"target = {{ bracket = {{ take_profit = {{ bps = 7.5 }}, stop = {{ bps = 5 }} }}, limit = "{limit}" }}"#
        );
        let dataset = format!(
            r#"dataset = {{ commission = {{ rate = "0.00003" }}, balance = "10000 USD", latency = "{latency}" }}"#
        );
        let kept = SECTION.lines().filter(|line| {
            let key = line.split('=').next().unwrap().trim();
            key != "target" && key != "dataset"
        });
        let section = kept
            .chain([target.as_str(), dataset.as_str()])
            .collect::<Vec<_>>()
            .join("\n");
        format!("{section}\n{PRIMARY}")
    }

    #[rstest]
    #[case::of_half_a_minute("30s", "1m")]
    #[case::of_a_minute("1m", "150ms")]
    fn a_limit_shorter_than_its_dataset_runs_latency_and_a_minute_is_refused_naming_both(
        #[case] limit: &str,
        #[case] latency: &str,
    ) {
        let toml = at_latency(limit, latency);

        assert_eq!(refused_fields(&toml), ["model.target.limit"]);
        let err = refused(&toml);
        assert!(
            err.contains(&format!("limit {limit}")) && err.contains(&format!("latency {latency}")),
            "{err}"
        );
    }

    #[rstest]
    #[case::the_shortest("61s", "1s")]
    #[case::of_45_minutes("45m", "150ms")]
    fn a_limit_as_long_as_its_dataset_runs_latency_and_a_minute_loads(
        #[case] limit: &str,
        #[case] latency: &str,
    ) {
        assert!(load(&at_latency(limit, latency)).is_ok());
    }

    #[rstest]
    #[case::negative("-1s", "1s ago")]
    #[case::nought("0s", "0s")]
    fn a_dataset_latency_that_is_no_positive_duration_is_refused_at_parsing(
        #[case] latency: &str,
        #[case] named: &str,
    ) {
        let line = format!(
            r#"dataset = {{ commission = {{ rate = "0.0005" }}, balance = "1000 USD", latency = "{latency}" }}"#
        );

        let err = format!("{:#}", dataset_of(&line).unwrap_err());

        assert!(
            err.contains(&format!("must be positive, not {named}")),
            "{err}"
        );
    }

    #[rstest]
    fn a_dataset_venue_refuses_an_unknown_field() {
        let line =
            r#"dataset = { commission = { rate = "0.0005" }, balance = "1000 USD", leverage = 1 }"#;
        let err = format!("{:#}", dataset_of(line).unwrap_err());
        assert!(err.contains("leverage"), "{err}");
    }

    /// The floor is the 20 rows of the adapter's dataset, which is also the default of
    /// `min_data_in_leaf`.
    #[rstest]
    #[case::of_one_row(1, &["model.primary.learner"])]
    #[case::of_19_rows(19, &["model.primary.learner"])]
    #[case::of_20_rows(20, &[])]
    #[case::of_50_rows(50, &[])]
    fn lightgbm_leaves_of_fewer_than_20_rows_are_refused(
        #[case] rows: u32,
        #[case] refused: &[&str],
    ) {
        let toml = primary(&format!(
            r#"learner = {{ kind = "lightgbm", min_data_in_leaf = {rows} }}"#
        ));

        let fields = match load(&toml) {
            Ok(_) => vec![],
            Err(_) => refused_fields(&toml),
        };

        assert_eq!(fields, refused);
    }

    #[rstest]
    fn a_traded_instrument_the_strategy_does_not_read_is_no_error() {
        let config = parse(&whole()).unwrap();

        config.validate(&reading("EURUSD.ICMARKETS")).unwrap();
    }

    fn atr_section(atr: Option<&str>) -> String {
        let atr = atr.map_or_default(|atr| format!(", atr = {atr}"));
        section(&format!(
            r#"target = {{ bracket = {{ take_profit = {{ atr = 2.0 }}, stop = {{ atr = 1.5 }}{atr} }}, limit = "45m" }}"#
        ))
    }

    fn reading_gold_for(warmup: SignedDuration) -> DataRequirements {
        DataRequirements {
            warmup,
            ..reading(GOLD)
        }
    }

    #[rstest]
    #[case::of_14_bars(None, 14)]
    #[case::of_3_bars(Some("{ period = 3 }"), 3)]
    fn a_target_atr_warming_longer_than_the_warmup_is_refused(
        #[case] atr: Option<&str>,
        #[case] hours: i64,
    ) {
        let config = parse(&atr_section(atr)).unwrap();

        let shorter = SignedDuration::from_hours(hours - 1);
        let err = format!(
            "{:#}",
            config.validate(&reading_gold_for(shorter)).unwrap_err()
        );
        assert!(err.contains("warmup"), "{err}");
        assert!(err.contains("model.target.bracket.atr"), "{err}");
        let warmup = SignedDuration::from_hours(hours);
        assert!(config.validate(&reading_gold_for(warmup)).is_ok());
    }

    /// Reads the `ticks` of gold by the name Nautilus parses, and `bar_types`, warming 14 hours.
    fn reading_gold(ticks: &[&str], bar_types: &[&str]) -> DataRequirements {
        DataRequirements {
            bar_types: bar_types
                .iter()
                .map(|&bar_type| BarType::from(bar_type))
                .collect(),
            ticks: ticks
                .iter()
                .map(|data| TickSeries {
                    data: data.parse().unwrap(),
                    instrument_id: InstrumentId::from(GOLD),
                })
                .collect(),
            custom: vec![],
            options: vec![],
            warmup: SignedDuration::from_hours(14),
        }
    }

    #[rstest]
    fn a_time_only_target_without_an_atr_is_refused_under_its_atr() {
        let toml = section(r#"target = { limit = "30m" }"#)
            .replace("min_horizons = 30", "min_horizons = 0");

        assert_eq!(
            refused_fields(&toml),
            ["model.target.atr", "model.primary.min_horizons"]
        );
        let err = refused(&toml);
        assert!(err.contains("ATR") && err.contains("unit"), "{err}");
    }

    #[rstest]
    #[case::bracket(
        atr_section(Some("{ period = 14, bar_interval = '15m' }")),
        "model.target.bracket.atr"
    )]
    #[case::time_only(
        section("target = { limit = '45m', atr = { period = 14, bar_interval = '15m' } }"),
        "model.target.atr"
    )]
    fn target_atr_interval_requires_fourteen_complete_quarter_hours_of_warmup(
        #[case] toml: String,
        #[case] owner: &str,
    ) {
        let toml = toml.replace("every = \"1h\"", "every = \"1m\"");
        let threshold = SignedDuration::from_mins(210);
        assert_eq!(
            refused_fields_warming(&toml, threshold - SignedDuration::from_nanos(1)),
            [owner]
        );
        let config = load_warming(&toml, threshold).unwrap();
        assert_eq!(
            config.decision,
            DecisionRule::Every(SignedDuration::from_mins(1))
        );
        let bars = config
            .target
            .atr_bars(config.decision, &reading(GOLD))
            .unwrap()
            .unwrap();
        assert_eq!(bars.args.period, 14);
        assert_eq!(
            bars.bar_type,
            BarType::from("XAUUSD.ICMARKETS-15-MINUTE-MID-INTERNAL")
        );
    }

    #[rstest]
    #[case::zero("0s")]
    #[case::negative("-15m")]
    #[case::submillisecond("1us")]
    #[case::unsupported_step("7m")]
    fn target_atr_interval_must_make_a_positive_supported_time_bar(#[case] interval: &str) {
        let toml = atr_section(Some(&format!(
            "{{ period = 1, bar_interval = '{interval}' }}"
        )));
        let fields = refused_fields_warming(&toml, SignedDuration::from_hours(14));
        assert!(
            fields
                .iter()
                .any(|f| f == "model.target.bracket.atr"
                    || f == "model.target.bracket.atr.bar_interval"),
            "{fields:?}"
        );
    }

    #[rstest]
    fn target_atr_interval_cannot_fall_back_to_buildable_decision_bars() {
        let config = parse(&section(
            "target = { limit = '45m', atr = { period = 1, bar_interval = '15m' } }",
        ))
        .unwrap();
        let requirements = reading_gold(
            &[],
            &["XAUUSD.ICMARKETS-1-DAY-LAST-INTERNAL@1-HOUR-EXTERNAL"],
        );
        let err = config.validate(&requirements).unwrap_err();
        assert!(err.to_string().contains("model.target.atr"), "{err}");
    }

    #[rstest]
    fn target_atr_interval_is_not_a_setting_for_basis_point_exits() {
        let toml = section(
            "target = { limit = '45m', bracket = { take_profit = { bps = 20 }, stop = { bps = 10 }, atr = { period = 1, bar_interval = '15m' } } }",
        );
        assert_eq!(
            refused_fields_warming(&toml, SignedDuration::from_hours(1)),
            ["model.target.bracket.atr"]
        );
    }

    /// The section deciding `every`, with the target's ATR table `atr` under `owner`.
    fn deciding_with_atr(every: &str, owner: &str, atr: &str) -> String {
        let toml = match owner {
            "model.target.atr" => section(&format!("target = {{ limit = '45m', atr = {atr} }}")),
            "model.target.bracket.atr" => atr_section(Some(atr)),
            owner => panic!("no ATR under {owner}"),
        };
        toml.replace("every = \"1h\"", &format!("every = \"{every}\""))
    }

    #[rstest]
    fn a_target_atr_falling_back_to_a_sub_minute_decision_interval_is_refused_under_it(
        #[values("30s", "1s", "250ms")] every: &str,
        #[values("model.target.atr", "model.target.bracket.atr")] owner: &str,
    ) {
        let toml = deciding_with_atr(every, owner, "{ period = 2 }");

        assert_eq!(
            refused_fields_warming(&toml, SignedDuration::from_hours(14)),
            [owner]
        );
        let err = format!(
            "{:#}",
            load_warming(&toml, SignedDuration::from_hours(14)).unwrap_err()
        );
        assert!(err.contains(every) && err.contains("bar_interval"), "{err}");
    }

    #[rstest]
    fn a_brackets_default_atr_falling_back_to_a_sub_minute_decision_interval_is_refused_under_it() {
        let toml = atr_section(None).replace("every = \"1h\"", "every = \"30s\"");

        assert_eq!(
            refused_fields_warming(&toml, SignedDuration::from_hours(14)),
            ["model.target.bracket.atr"]
        );
        let err = format!(
            "{:#}",
            load_warming(&toml, SignedDuration::from_hours(14)).unwrap_err()
        );
        assert!(err.contains("30s") && err.contains("bar_interval"), "{err}");
    }

    #[rstest]
    #[case::sub_minute_on_its_interval(
        "250ms",
        "250ms",
        "XAUUSD.ICMARKETS-250-MILLISECOND-MID-INTERNAL"
    )]
    #[case::seconds_on_a_second_grid("1s", "1s", "XAUUSD.ICMARKETS-1-SECOND-MID-INTERNAL")]
    #[case::quarter_hours_on_a_second_grid("1s", "15m", "XAUUSD.ICMARKETS-15-MINUTE-MID-INTERNAL")]
    #[case::seconds_on_an_hourly_grid("1h", "30s", "XAUUSD.ICMARKETS-30-SECOND-MID-INTERNAL")]
    fn a_target_atr_with_its_bar_interval_loads_at_any_decision_interval(
        #[case] every: &str,
        #[case] interval: &str,
        #[case] bar_type: &str,
        #[values("model.target.atr", "model.target.bracket.atr")] owner: &str,
    ) {
        let toml = deciding_with_atr(
            every,
            owner,
            &format!("{{ period = 2, bar_interval = '{interval}' }}"),
        );

        let config = load_warming(&toml, SignedDuration::from_hours(14)).unwrap();

        let atr = config
            .target
            .atr_bars(config.decision, &reading(GOLD))
            .unwrap()
            .unwrap();
        assert_eq!(atr.bar_type, BarType::from(bar_type));
    }

    #[rstest]
    #[case::a_minute("1m", "XAUUSD.ICMARKETS-1-MINUTE-MID-INTERNAL")]
    #[case::two_minutes("2m", "XAUUSD.ICMARKETS-2-MINUTE-MID-INTERNAL")]
    #[case::an_hour("1h", "XAUUSD.ICMARKETS-1-HOUR-MID-INTERNAL")]
    fn a_target_atr_without_its_bar_interval_takes_a_decision_interval_of_a_minute_or_more(
        #[case] every: &str,
        #[case] bar_type: &str,
        #[values("model.target.atr", "model.target.bracket.atr")] owner: &str,
    ) {
        let toml = deciding_with_atr(every, owner, "{ period = 2 }");

        let config = load_warming(&toml, SignedDuration::from_hours(14)).unwrap();

        let atr = config
            .target
            .atr_bars(config.decision, &reading(GOLD))
            .unwrap()
            .unwrap();
        assert_eq!(atr.bar_type, BarType::from(bar_type));
    }

    #[rstest]
    fn a_time_only_targets_atr_warming_longer_than_the_warmup_is_refused_under_it() {
        let toml = section(r#"target = { limit = "30m", atr = { period = 3 } }"#);

        assert_eq!(
            refused_fields_warming(&toml, SignedDuration::from_hours(2)),
            ["model.target.atr"]
        );
        assert!(load_warming(&toml, SignedDuration::from_hours(3)).is_ok());
    }

    #[rstest]
    fn an_atr_table_no_distance_uses_is_refused_under_the_bracket() {
        let toml = section(
            r#"target = { bracket = { take_profit = { bps = 7.5 }, stop = { bps = 5 }, atr = { period = 3 } }, limit = "45m" }"#,
        )
        .replace("min_horizons = 30", "min_horizons = 0");

        assert_eq!(
            refused_fields(&toml),
            ["model.target.bracket.atr", "model.primary.min_horizons"]
        );
    }

    #[rstest]
    fn a_bracket_mixing_atrs_and_basis_points_loads() {
        let config = parse(&section(
            r#"target = { bracket = { take_profit = { atr = 1.5 }, stop = { bps = 7.5 }, atr = { period = 3 } }, limit = "45m" }"#,
        ))
        .unwrap();

        config
            .validate(&reading_gold_for(SignedDuration::from_hours(3)))
            .unwrap();
        assert_eq!(
            config.target.spec.bracket,
            Some(BracketSpec {
                take_profit: Distance::Atr(Decimal::new(15, 1)),
                stop: Distance::BasisPoints(Decimal::new(75, 1)),
                atr: Some(
                    AtrArgs {
                        period: 3,
                        ..DEFAULT_ATR
                    }
                    .into()
                ),
            })
        );
    }

    #[rstest]
    #[case::a_take_profit_of_nought("take_profit = { bps = 0 }, stop = { bps = 5 }")]
    #[case::a_negative_stop("take_profit = { bps = 7.5 }, stop = { bps = -1 }")]
    fn a_distance_not_positive_is_refused_under_the_bracket(#[case] bracket: &str) {
        let toml = section(&format!(
            r#"target = {{ bracket = {{ {bracket} }}, limit = "45m" }}"#
        ));

        assert_eq!(refused_fields(&toml), ["model.target.bracket"]);
    }

    #[rstest]
    #[case::trades(reading_gold(&["trades"], &[]))]
    #[case::source_bars(reading_gold(
        &[],
        &["XAUUSD.ICMARKETS-1-HOUR-LAST-INTERNAL@1-MINUTE-EXTERNAL"],
    ))]
    fn a_target_atr_is_built_from_the_trades_or_the_bars_of_a_strategy_without_quotes(
        #[case] requirements: DataRequirements,
    ) {
        let config = parse(&atr_section(None)).unwrap();

        assert!(config.validate(&requirements).is_ok());
    }

    const META: &str = r#"
        [meta]
        label = { net_r = { margin = "0.25R" } }
        window = "36h"
        min_horizons = 20
        learner = { kind = "baseline" }
    "#;

    fn with_meta(meta: &str) -> String {
        format!("{}\n{meta}", whole())
    }

    #[rstest]
    fn a_meta_section_reads_from_toml() {
        let config = load(&with_meta(META)).unwrap();

        assert_eq!(
            config.levels.meta,
            Some(LevelConfig {
                label: Label::NetR(NetR {
                    margin: Margin::Single(R::new(0.25))
                }),
                learner: LearnerConfig::Baseline {},
                window: SignedDuration::from_hours(36),
                min_horizons: 20,
            })
        );
    }

    #[rstest]
    fn a_nested_meta_section_is_refused() {
        let nested = format!(
            "{}\n{}",
            with_meta(META),
            META.replace("[meta]", "[meta.meta]")
        );

        let err = refused(&nested);

        assert!(err.contains("unknown field `meta`"), "{err}");
    }

    #[rstest]
    fn a_meta_model_on_a_time_only_target_is_loaded() {
        let toml = section(r#"target = { limit = "30m", atr = { period = 1 } }"#);

        let config =
            load_warming(&format!("{toml}\n{META}"), SignedDuration::from_hours(1)).unwrap();

        assert_eq!(config.target.spec.bracket, None);
        assert!(config.levels.meta.is_some());
    }

    #[rstest]
    #[case::alone(META.replace(r#"label = { net_r = { margin = "0.25R" } }"#, "threshold = 0.55"))]
    #[case::beside_a_label(format!("{META}\nthreshold = 0.55"))]
    fn a_meta_threshold_is_refused_at_parsing_naming_the_margin(#[case] meta: String) {
        let err = refused_parsing(&with_meta(&meta));

        assert!(
            err.contains("threshold") && err.contains("`margin`"),
            "{err}"
        );
        assert!(!err.contains("unknown field"), "{err}");
    }

    #[rstest]
    fn a_level_without_a_label_is_refused_at_parsing() {
        let meta = META.replace(r#"label = { net_r = { margin = "0.25R" } }"#, "");

        let err = refused_parsing(&with_meta(&meta));

        assert!(err.contains("missing field `label`"), "{err}");
    }

    #[rstest]
    fn a_meta_size_is_refused_at_parsing_pointing_to_the_stake() {
        let err = refused_parsing(&with_meta(&format!(
            "{META}\nsize = {{ min = 0.5, max = 2 }}"
        )));

        assert!(
            err.contains("`size`") && err.contains("stake") && err.contains("risk"),
            "{err}"
        );
        assert!(!err.contains("trade_size"), "{err}");
    }

    #[rstest]
    #[case::window(r#"window = "45m""#, &["model.meta.window"])]
    #[case::min_horizons("min_horizons = 0", &["model.meta.min_horizons"])]
    #[case::learner(
        r#"learner = { kind = "lightgbm", min_data_in_leaf = 1 }"#,
        &["model.meta.learner"]
    )]
    #[case::min_sum_hessian_in_leaf(
        r#"learner = { kind = "lightgbm", min_sum_hessian_in_leaf = 0.0 }"#,
        &["model.meta.learner"]
    )]
    #[case::bagging_fraction_at_no_bagging_freq(
        r#"learner = { kind = "lightgbm", bagging_fraction = 0.8 }"#,
        &["model.meta.learner"]
    )]
    #[case::perpetual_memory_limit(
        r#"learner = { kind = "perpetual", memory_limit = 0.0 }"#,
        &["model.meta.learner"]
    )]
    #[case::perpetual_budget(
        r#"learner = { kind = "perpetual", memory_limit = 1.0, budget = 0.0 }"#,
        &["model.meta.learner"]
    )]
    #[case::perpetual_iteration_limit(
        r#"learner = { kind = "perpetual", memory_limit = 1.0, iteration_limit = 0 }"#,
        &["model.meta.learner"]
    )]
    fn a_metas_violation_is_refused_under_its_table(#[case] line: &str, #[case] fields: &[&str]) {
        let toml = with_meta(&replaced(META, line));

        assert_eq!(refused_fields(&toml), fields);
    }

    #[rstest]
    fn a_section_without_a_primary_is_refused_at_parsing() {
        let err = refused_parsing(SECTION);

        assert!(err.contains("missing field `primary`"), "{err}");
    }

    /// The flat layout's level settings sit at the top of `[model]`, beside a primary.
    #[rstest]
    #[case::window(r#"window = "48h""#, "window")]
    #[case::min_horizons("min_horizons = 30", "min_horizons")]
    #[case::min_rows("min_rows = 30", "min_rows")]
    #[case::learner(r#"learner = { kind = "fake" }"#, "learner")]
    #[case::margins(r#"margins = { long = "0.5R", short = "0.5R" }"#, "margins")]
    fn a_flat_level_key_in_the_model_section_is_refused_at_parsing_naming_the_primarys_table(
        #[case] line: &str,
        #[case] key: &str,
    ) {
        let err = refused_parsing(&section(line));

        assert!(
            err.contains(&format!("`{key}`")) && err.contains("[model.primary]"),
            "{err}"
        );
        assert!(!err.contains("unknown field"), "{err}");
    }

    #[rstest]
    fn a_top_level_min_rows_is_refused_naming_min_horizons() {
        let err = refused_parsing(&section("min_rows = 30"));

        assert!(
            err.contains("`min_rows`")
                && err.contains("`min_horizons`")
                && err.contains("[model.primary]"),
            "{err}"
        );
    }

    #[rstest]
    #[case::primary_replacing(
        format!("{SECTION}\n{}", PRIMARY.replace("min_horizons = 30", "min_rows = 30"))
    )]
    #[case::primary_beside(primary("min_rows = 30"))]
    #[case::meta_replacing(with_meta(&META.replace("min_horizons = 20", "min_rows = 20")))]
    #[case::meta_beside(with_meta(&format!("{META}\nmin_rows = 20")))]
    fn min_rows_in_a_level_is_refused_at_parsing_naming_min_horizons(#[case] toml: String) {
        let err = refused_parsing(&toml);

        assert!(
            err.contains("`min_rows`") && err.contains("`min_horizons`"),
            "{err}"
        );
        assert!(!err.contains("unknown field"), "{err}");
    }

    #[rstest]
    fn a_level_without_min_horizons_is_refused_at_parsing() {
        let toml = format!("{SECTION}\n{}", PRIMARY.replace("min_horizons = 30", ""));

        let err = refused_parsing(&toml);

        assert!(err.contains("missing field `min_horizons`"), "{err}");
    }

    #[rstest]
    fn a_margins_flat_key_is_refused_naming_the_net_r_label() {
        let err = refused_parsing(&section(r#"margins = { long = "0.5R" }"#));

        assert!(err.contains("net_r") && err.contains("label"), "{err}");
    }

    #[rstest]
    fn a_metas_flat_margin_is_refused_at_parsing_naming_the_net_r_label() {
        let meta = META.replace(
            r#"label = { net_r = { margin = "0.25R" } }"#,
            r#"margin = "0.25R""#,
        );

        let err = refused_parsing(&with_meta(&meta));

        assert!(
            err.contains("`margin`") && err.contains("net_r") && err.contains("label"),
            "{err}"
        );
        assert!(!err.contains("unknown field"), "{err}");
    }

    #[rstest]
    fn a_net_r_label_without_a_margin_is_refused_at_parsing_naming_it() {
        let err = refused_parsing(&primary("label = { net_r = {} }"));

        assert!(err.contains("`margin`"), "{err}");
    }

    #[rstest]
    #[case::alone(r#"{ margins = { long = "0.5R" } }"#)]
    #[case::beside_a_margin(r#"{ margin = { long = "0.5R" }, margins = { long = "0.5R" } }"#)]
    fn a_margins_key_is_refused_at_parsing_as_unknown_naming_it(#[case] rule: &str) {
        let err = refused_parsing(&primary(&format!("label = {{ net_r = {rule} }}")));

        assert!(err.contains("unknown field `margins`"), "{err}");
    }

    #[rstest]
    #[case::a_float("0.2")]
    #[case::an_integer("1")]
    #[case::a_boolean("true")]
    #[case::an_array(r#"["0.2R"]"#)]
    fn a_margin_of_neither_form_is_refused_at_parsing_naming_it_and_both_forms(
        #[case] margin: &str,
    ) {
        let err = refused_parsing(&primary(&format!(
            "label = {{ net_r = {{ margin = {margin} }} }}"
        )));

        assert!(err.contains("`margin`"), "{err}");
        assert!(
            err.contains("long = ") && err.contains("short = "),
            "the per-side form: {err}"
        );
        assert!(err.contains(r#""0.2R""#), "the single form: {err}");
        assert!(!err.contains("variant"), "{err}");
    }

    #[rstest]
    fn an_unknown_label_is_refused_at_parsing() {
        let err = refused_parsing(&primary(r#"label = { best_side_r = { margin = "0.2R" } }"#));

        assert!(err.contains("best_side_r"), "{err}");
    }

    #[rstest]
    fn a_primary_with_a_single_margin_is_refused_at_parsing_naming_its_field_and_the_per_side_form()
    {
        let err = refused_parsing(&primary(r#"label = { net_r = { margin = "0.2R" } }"#));

        assert!(
            err.contains("model.primary.label.net_r.margin") && err.contains("{ long"),
            "{err}"
        );
        assert!(!err.contains("margins"), "{err}");
    }

    #[rstest]
    fn a_meta_with_a_per_side_margin_is_refused_at_parsing_naming_its_field_and_the_single_form() {
        let meta = META.replace(
            r#"label = { net_r = { margin = "0.25R" } }"#,
            r#"label = { net_r = { margin = { long = "0.25R" } } }"#,
        );

        let err = refused_parsing(&with_meta(&meta));

        assert!(
            err.contains("model.meta.label.net_r.margin") && err.contains(r#"margin = "0.2R""#),
            "{err}"
        );
        assert!(!err.contains("margins"), "{err}");
    }

    #[rstest]
    fn lightgbm_validation_warns_on_provably_unsplittable_leaves_and_never_on_bracket_limit() {
        let name =
            "lightgbm_validation_warns_on_provably_unsplittable_leaves_and_never_on_bracket_limit";

        if !crate::log_capture::alone(module_path!(), name) {
            return;
        }
        crate::log_capture::capture(log::LevelFilter::Warn);

        // 1. Bracket target with long limit (24h) on a 720h window (576 max fold rows >= 400):
        //    must NOT warn even though W / limit = 30 < 400, because bracket stops/TPs can settle
        //    faster than limit.
        let bracket_long_limit = format!(
            "{}\n{}",
            replaced(
                SECTION,
                r#"target = { bracket = { take_profit = { bps = 7.5 }, stop = { bps = 5 } }, limit = "24h" }"#
            ),
            replaced(
                &replaced(PRIMARY, r#"window = "720h""#),
                r#"learner = { kind = "lightgbm" }"#
            )
        );
        load(&bracket_long_limit).unwrap();
        assert!(
            crate::log_capture::lines().is_empty(),
            "{:?}",
            crate::log_capture::lines()
        );

        // 2. Time-only target with long limit (24h) on a 720h window (576 max fold rows, but
        //    W / limit = 30 horizons < 400): MUST warn naming model.primary and
        //    min_sum_hessian_in_leaf.
        let time_only_long_limit = format!(
            "{}\n{}",
            replaced(
                SECTION,
                r#"target = { limit = "24h", atr = { period = 1 } }"#
            ),
            replaced(
                &replaced(PRIMARY, r#"window = "720h""#),
                r#"learner = { kind = "lightgbm" }"#
            )
        );
        load_warming(&time_only_long_limit, SignedDuration::from_hours(1)).unwrap();
        let lines = crate::log_capture::lines();
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(
            lines[0].contains("WARN")
                && lines[0].contains("model.primary")
                && lines[0].contains("min_sum_hessian_in_leaf")
                && lines[0].contains("30.00"),
            "{lines:?}"
        );

        // 3. Short window (48h, 38 max fold rows < 2 * 20 = 40) with low min_sum_hessian_in_leaf:
        //    MUST warn naming model.primary and min_data_in_leaf.
        let too_few_rows = primary(
            r#"learner = { kind = "lightgbm", min_data_in_leaf = 20, min_sum_hessian_in_leaf = 5.0 }"#,
        );
        load(&too_few_rows).unwrap();
        let lines = crate::log_capture::lines();
        assert_eq!(lines.len(), 2, "{lines:?}");
        assert!(
            lines[1].contains("WARN")
                && lines[1].contains("model.primary")
                && lines[1].contains("min_data_in_leaf")
                && lines[1].contains("38"),
            "{lines:?}"
        );

        // 4. Meta level with short window (36h, 28 max fold rows) warns naming model.meta.
        let meta_short = with_meta(&replaced(
            META,
            r#"learner = { kind = "lightgbm", min_data_in_leaf = 20, min_sum_hessian_in_leaf = 5.0 }"#,
        ));
        load(&meta_short).unwrap();
        let lines = crate::log_capture::lines();
        assert_eq!(lines.len(), 3, "{lines:?}");
        assert!(
            lines[2].contains("WARN")
                && lines[2].contains("model.meta")
                && lines[2].contains("min_data_in_leaf"),
            "{lines:?}"
        );

        // 5. Bracket target on a 720h window: 576 max fold rows hold 2 * 250 horizons, but a bag
        //    of 0.8 of them holds 460 on average: MUST warn naming the bag.
        let bagged = |learner: &str| {
            format!(
                "{}\n{}",
                replaced(
                    SECTION,
                    r#"target = { bracket = { take_profit = { bps = 7.5 }, stop = { bps = 5 } }, limit = "24h" }"#
                ),
                replaced(&replaced(PRIMARY, r#"window = "720h""#), learner)
            )
        };
        load(&bagged(
            r#"learner = { kind = "lightgbm", min_sum_hessian_in_leaf = 250.0 }"#,
        ))
        .unwrap();
        assert_eq!(crate::log_capture::lines().len(), 3);
        load(&bagged(
            r#"learner = { kind = "lightgbm", min_sum_hessian_in_leaf = 250.0, bagging_fraction = 0.8, bagging_freq = 1 }"#,
        ))
        .unwrap();
        let lines = crate::log_capture::lines();
        assert_eq!(lines.len(), 4, "{lines:?}");
        assert!(
            lines[3].contains("model.primary")
                && lines[3].contains("bagging_fraction=0.8")
                && lines[3].contains("460 rows")
                && lines[3].contains("min_sum_hessian_in_leaf")
                && lines[3].contains("most of LightGBM's trees")
                && !lines[3].contains("constant"),
            "{lines:?}"
        );
    }

    const VOLATILITY: &str = r#"
        [primary]
        label = { realized_vol = { band = { floor = "0.5R" } } }
        window = "48h"
        min_horizons = 30
        learner = { kind = "fake" }
    "#;

    const PICKING_META: &str = r#"
        [meta]
        label = { net_r = { margin = { long = "0.25R", short = "0.25R" } } }
        window = "36h"
        min_horizons = 20
        learner = { kind = "baseline" }
    "#;

    const DAY: SignedDuration = SignedDuration::from_hours(24);

    /// The section of a volatility primary, with `line` in its `realized_vol` label's table, and a
    /// meta picking the side.
    fn volatility(line: &str) -> String {
        volatility_of(SECTION, line)
    }

    /// As `volatility`, in the `[model]` table `section`.
    fn volatility_of(section: &str, line: &str) -> String {
        let label = format!(
            r#"label = {{ realized_vol = {{ band = {{ floor = "0.5R" }}{} }} }}"#,
            if line.is_empty() {
                String::new()
            } else {
                format!(", {line}")
            }
        );
        format!(
            "{section}\n{}\n{PICKING_META}",
            replaced(VOLATILITY, &label)
        )
    }

    fn realized_vol(config: &ModelConfig) -> RealizedVolLabel {
        let Label::RealizedVol(label) = config.levels.primary.label else {
            panic!("{:?}", config.levels.primary.label);
        };
        label
    }

    #[rstest]
    fn a_realized_vol_label_reads_with_its_defaults() {
        let config = load_warming(&volatility(""), DAY).unwrap();

        assert_eq!(
            realized_vol(&config),
            RealizedVolLabel {
                band: Band {
                    floor: R::new(0.5),
                    ceiling: None,
                },
                sub_intervals: None,
                trailing: DAY,
            }
        );
        assert_eq!(realized_vol(&config).sub_intervals_on_ticks(), 30);
    }

    #[rstest]
    fn a_realized_vol_label_reads_its_ceiling_sub_intervals_and_trailing() {
        let toml = volatility(r#"sub_intervals = 9, trailing = "2h""#).replace(
            r#"band = { floor = "0.5R" }"#,
            r#"band = { floor = "0.5R", ceiling = "2R" }"#,
        );

        let config = load_warming(&toml, SignedDuration::from_hours(2)).unwrap();

        assert_eq!(
            realized_vol(&config),
            RealizedVolLabel {
                band: Band {
                    floor: R::new(0.5),
                    ceiling: Some(R::new(2.0)),
                },
                sub_intervals: Some(9),
                trailing: SignedDuration::from_hours(2),
            }
        );
    }

    #[rstest]
    fn a_realized_vol_label_on_the_meta_is_refused_at_parsing_naming_its_field() {
        let meta = META.replace(
            r#"label = { net_r = { margin = "0.25R" } }"#,
            r#"label = { realized_vol = { band = { floor = "0.5R" } } }"#,
        );

        let err = refused_parsing(&with_meta(&meta));

        assert!(err.contains("model.meta.label.realized_vol"), "{err}");
    }

    #[rstest]
    fn a_realized_vol_primary_without_a_meta_is_refused_at_parsing_naming_its_field() {
        let toml = volatility("").replace(PICKING_META, "");

        let err = refused_parsing(&toml);

        assert!(
            err.contains("model.primary.label.realized_vol") && err.contains("[model.meta]"),
            "{err}"
        );
    }

    #[rstest]
    fn a_meta_with_a_single_margin_behind_a_realized_vol_primary_is_refused_at_parsing_naming_its_field_and_the_per_side_form()
     {
        let toml = volatility("").replace(
            r#"label = { net_r = { margin = { long = "0.25R", short = "0.25R" } } }"#,
            r#"label = { net_r = { margin = "0.25R" } }"#,
        );

        let err = refused_parsing(&toml);

        assert!(
            err.contains("model.meta.label.net_r.margin") && err.contains("{ long"),
            "{err}"
        );
        assert!(!err.contains("margins"), "{err}");
    }

    #[rstest]
    #[case::a_floor_of_nought(r#"floor = "0R""#, "model.primary.label.realized_vol.band.floor")]
    #[case::a_negative_floor(r#"floor = "-0.5R""#, "model.primary.label.realized_vol.band.floor")]
    #[case::a_ceiling_at_the_floor(
        r#"floor = "0.5R", ceiling = "0.5R""#,
        "model.primary.label.realized_vol.band.ceiling"
    )]
    #[case::a_ceiling_under_the_floor(
        r#"floor = "0.5R", ceiling = "0.25R""#,
        "model.primary.label.realized_vol.band.ceiling"
    )]
    fn a_band_not_above_nought_and_its_floor_is_refused_under_its_field(
        #[case] band: &str,
        #[case] field: &str,
    ) {
        let toml = volatility("").replace(
            r#"band = { floor = "0.5R" }"#,
            &format!("band = {{ {band} }}"),
        );

        assert_eq!(refused_fields_warming(&toml, DAY), [field]);
    }

    #[rstest]
    #[case::one(volatility("sub_intervals = 1"))]
    #[case::steps_of_no_whole_nanosecond(volatility("sub_intervals = 7"))]
    fn sub_intervals_giving_no_whole_steps_are_refused_under_their_field(#[case] toml: String) {
        assert_eq!(
            refused_fields_warming(&toml, DAY),
            ["model.primary.label.realized_vol.sub_intervals"]
        );
    }

    #[rstest]
    fn a_trailing_window_shorter_than_the_limit_is_refused_under_its_field() {
        let toml = volatility(r#"trailing = "44m""#);

        assert_eq!(
            refused_fields_warming(&toml, DAY),
            ["model.primary.label.realized_vol.trailing"]
        );
        assert!(load_warming(&volatility(r#"trailing = "45m""#), DAY).is_ok());
    }

    /// Steps of a millisecond, the limit of 45 minutes in 2,700,000.
    #[rstest]
    #[case::of_two_to_the_22_entries("4194304ms", true)]
    #[case::of_one_more("4194305ms", false)]
    fn a_trailing_window_of_more_than_two_to_the_22_entries_is_refused_under_its_field(
        #[case] trailing: &str,
        #[case] loads: bool,
    ) {
        let toml = volatility(&format!(
            r#"sub_intervals = 2700000, trailing = "{trailing}""#
        ));

        if loads {
            load_warming(&toml, DAY).unwrap();
        } else {
            assert_eq!(
                refused_fields_warming(&toml, DAY),
                ["model.primary.label.realized_vol.trailing"]
            );
        }
    }

    #[rstest]
    fn a_warmup_shorter_than_the_trailing_window_is_refused_under_it() {
        let config = parse(&volatility("")).unwrap();

        let err = format!(
            "{:#}",
            config
                .validate(&reading_gold_for(DAY - SignedDuration::from_secs(1)))
                .unwrap_err()
        );

        assert!(
            err.contains("model.primary.label.realized_vol.trailing") && err.contains("warmup"),
            "{err}"
        );
        config.validate(&reading_gold_for(DAY)).unwrap();
    }

    /// Reads gold's bars of `bar_types` alone, warming a day.
    fn reading_gold_bars(bar_types: &[&str]) -> DataRequirements {
        DataRequirements {
            warmup: DAY,
            ..reading_gold(&[], bar_types)
        }
    }

    fn refused_fields_reading(toml: &str, requirements: &DataRequirements) -> Vec<String> {
        let err = parse(toml).unwrap().validate(requirements).unwrap_err();
        match err {
            ConfigError::Multiple { errors } => errors,
            err => vec![err],
        }
        .into_iter()
        .map(|e| match e {
            ConfigError::InvalidValue { field, .. } => field,
            e => panic!("unexpected config error {e:?}"),
        })
        .collect()
    }

    #[rstest]
    #[case::of_15_minutes(&["XAUUSD.ICMARKETS-15-MINUTE-LAST-EXTERNAL"])]
    #[case::of_a_minute_beside_hours(&[
        "XAUUSD.ICMARKETS-1-HOUR-LAST-EXTERNAL",
        "XAUUSD.ICMARKETS-1-MINUTE-LAST-EXTERNAL",
    ])]
    fn a_bars_only_label_loads_on_bars_dividing_the_limit_at_least_twice(#[case] bars: &[&str]) {
        let config = parse(&volatility("")).unwrap();

        config.validate(&reading_gold_bars(bars)).unwrap();
    }

    /// The section of a volatility primary on a target closing after `limit`.
    fn volatility_closing_after(limit: &str) -> String {
        let target = format!(
            r#"target = {{ bracket = {{ take_profit = {{ bps = 7.5 }}, stop = {{ bps = 5 }} }}, limit = "{limit}" }}"#
        );
        volatility_of(&replaced(SECTION, &target), "")
    }

    #[rstest]
    #[case::not_dividing_it("45m", &["XAUUSD.ICMARKETS-30-MINUTE-LAST-EXTERNAL"])]
    #[case::dividing_it_once("15m", &["XAUUSD.ICMARKETS-15-MINUTE-LAST-EXTERNAL"])]
    #[case::of_another_instrument("45m", &["EURUSD.ICMARKETS-1-MINUTE-LAST-EXTERNAL"])]
    #[case::of_a_composite_whose_source_divides_it(
        "45m",
        &["XAUUSD.ICMARKETS-1-HOUR-LAST-INTERNAL@1-MINUTE-EXTERNAL"]
    )]
    fn a_bars_only_label_without_bars_dividing_the_limit_at_least_twice_is_refused_under_it(
        #[case] limit: &str,
        #[case] bars: &[&str],
    ) {
        assert_eq!(
            refused_fields_reading(&volatility_closing_after(limit), &reading_gold_bars(bars)),
            ["model.primary.label.realized_vol"]
        );
    }

    #[rstest]
    fn sub_intervals_on_a_bars_only_label_are_refused_under_their_field() {
        assert_eq!(
            refused_fields_reading(
                &volatility("sub_intervals = 30"),
                &reading_gold_bars(&["XAUUSD.ICMARKETS-15-MINUTE-LAST-EXTERNAL"])
            ),
            ["model.primary.label.realized_vol.sub_intervals"]
        );
    }

    #[rstest]
    fn a_realized_vol_label_reads_the_trades_of_a_strategy_without_quotes() {
        let config = parse(&volatility("sub_intervals = 30")).unwrap();

        config
            .validate(&DataRequirements {
                warmup: DAY,
                ..reading_gold(&["trades"], &[])
            })
            .unwrap();
    }

    /// A forecast of `ŷ` over a `base_vol` of one R, smeared by nothing.
    fn forecast_of(calibrated: f64) -> VolatilityForecast {
        VolatilityForecast::new(calibrated, 1.0, Smearing::fit(&[(0.0, 0.0)]).unwrap())
    }

    #[rstest]
    #[case::overflowing_without_a_ceiling(forecast_of(1e3), None)]
    #[case::overflowing_under_a_ceiling(forecast_of(1e3), Some(R::new(2.0)))]
    #[case::not_a_number_without_a_ceiling(forecast_of(f64::NAN), None)]
    fn a_band_holds_a_forecast_that_is_no_finite_number(
        #[case] forecast: VolatilityForecast,
        #[case] ceiling: Option<R>,
    ) {
        let band = Band {
            floor: R::new(0.5),
            ceiling,
        };

        assert!(!band.passes(&forecast));
    }
}
