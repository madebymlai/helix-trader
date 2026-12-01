//! Builds the store and models for the decision tests.

use std::{path::Path, rc::Rc};

use jiff::{SignedDuration, Timestamp};
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::NautilusDataType,
    enums::AssetClass,
    identifiers::{InstrumentId, StrategyId, Symbol},
    instruments::{Cfd, InstrumentAny},
    types::{Currency, Money, Price, Quantity},
};
use rust_decimal::Decimal;

use crate::{
    backtest::Commission,
    model::{
        blueprint::ModelBlueprint,
        calibration::{CenteredSlope, Ksplit, Line},
        config::{
            Band, Label, Level, LevelConfig, Levels, Margin, Margins, ModelConfig, NetR,
            RealizedVolLabel, SideMargin,
        },
        dataset::DatasetVenue,
        decide::DecisionRule,
        features::{FeatureSet, LevelFeatures, testing::last_mid},
        learner::{LearnerConfig, TrainingSet},
        store::{
            ModelCalibration, ModelManifest, ModelRole, ModelStore, Probe, StoredLevel,
            StoredModel, StoredModelSet,
        },
        targets::{DEFAULT_ATR, Side, Target, TargetConfig},
        volatility::Smearing,
    },
    strategy::{
        AtrArgs,
        requirements::{DataRequirements, TickSeries},
        risk::R,
    },
};

pub(crate) const STRATEGY: &str = "HANDLE-001";
pub(crate) const AUD: &str = "AUD/USD.SIM";
pub(crate) const GOLD: &str = "XAUUSD.ICMARKETS";

/// Returns XAUUSD as IC defines it (`crates/ctrader/README.md`, "Instruments and account").
pub(crate) fn gold() -> InstrumentAny {
    let margin = Decimal::ONE / Decimal::from(30);
    InstrumentAny::Cfd(
        Cfd::builder()
            .instrument_id(InstrumentId::from(GOLD))
            .raw_symbol(Symbol::from("XAUUSD"))
            .asset_class(AssetClass::Commodity)
            .base_currency(Currency::from("XAU"))
            .quote_currency(Currency::USD())
            .price_precision(2)
            .size_precision(0)
            .price_increment(Price::from("0.01"))
            .size_increment(Quantity::from(1))
            .lot_size(Quantity::from(100))
            .min_quantity(Quantity::from(1))
            .max_quantity(Quantity::from(10_000))
            .margin_init(margin)
            .margin_maint(margin)
            .ts_event(UnixNanos::default())
            .ts_init(UnixNanos::default())
            .build()
            .unwrap(),
    )
}

/// The centered slope `0.5 (f - 0.1)` of every meta model: a meta predicting `f` expects the
/// primary's `E'` plus it.
pub(crate) const CALIBRATION: CenteredSlope = CenteredSlope {
    center: 0.1,
    beta: 0.5,
    scale: 1.0,
};

/// The R a baseline of `tenths` predicts: `(tenths - 5) / 10`.
pub(crate) fn r(tenths: usize) -> f64 {
    (tenths as f64 - 5.0) / 10.0
}

/// The level line that leaves a one-sided primary's prediction as it is, `E' = E`.
pub(crate) const AS_PREDICTED: Line = Line {
    alpha: 0.0,
    beta: 1.0,
    center: 0.0,
    scale: 1.0,
};

/// The calibration that leaves a two-sided primary's predictions as they are, `C' = C` and
/// `D' = D`.
pub(crate) const UNCHANGED: Ksplit = Ksplit {
    level: AS_PREDICTED,
    side_call: CenteredSlope {
        center: 0.0,
        beta: 1.0,
        scale: 1.0,
    },
};

/// What a fixture's primary predicts whatever the row, its calibration leaving it as it is.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Predicting {
    /// One side's R, `r(tenths)`.
    One(Side, usize),
    /// Both sides': the level model's mean R `level` and the side-call model's long's R less the
    /// short's `side_call`. The long expects `level + side_call / 2` and the short
    /// `level - side_call / 2`.
    Both { level: f64, side_call: f64 },
}

/// A level labeled with the net R `rule`, its window 48 hours.
pub(crate) fn net_r(rule: NetR) -> LevelConfig {
    LevelConfig::builder()
        .label(Label::NetR(rule))
        .window(SignedDuration::from_hours(48))
        .min_horizons(1)
        .learner(LearnerConfig::Baseline {})
        .build()
}

pub(crate) fn at(time: &str) -> Timestamp {
    time.parse().unwrap()
}

pub(crate) fn features() -> Rc<FeatureSet> {
    last_mid(InstrumentId::from(AUD)).build().unwrap()
}

/// Configures hourly decisions on a time-only target.
pub(crate) fn config() -> ModelConfig {
    ModelConfig::builder()
        .decision(DecisionRule::Every(SignedDuration::from_hours(1)))
        .target(
            TargetConfig::builder()
                .instrument_id(InstrumentId::from(AUD))
                .risk("0.5%".parse().unwrap())
                .spec(
                    Target::builder()
                        .limit(SignedDuration::from_hours(1))
                        .atr(AtrArgs {
                            period: 1,
                            ..DEFAULT_ATR
                        })
                        .build(),
                )
                .build(),
        )
        .retrain(SignedDuration::from_hours(24))
        .dataset(venue())
        .levels(Levels {
            primary: net_r(NetR {
                margin: Margin::PerSide(Margins {
                    long: Some(SideMargin::AtLeast(R::new(0.0))),
                    short: None,
                }),
            }),
            meta: None,
        })
        .build()
}

pub(crate) fn both_sides() -> ModelConfig {
    let mut config = config();
    config.levels.primary.label = Label::NetR(NetR {
        margin: Margin::PerSide(Margins {
            long: Some(SideMargin::AtLeast(R::new(0.0))),
            short: Some(SideMargin::AtLeast(R::new(0.0))),
        }),
    });
    config
}

/// A filtering meta from 0.15R.
pub(crate) fn meta() -> LevelConfig {
    net_r(NetR {
        margin: Margin::Single(R::new(0.15)),
    })
}

pub(crate) fn with_meta(meta: LevelConfig) -> ModelConfig {
    let mut config = config();
    config.levels.meta = Some(meta);
    config
}

pub(crate) fn requirements() -> DataRequirements {
    DataRequirements {
        bar_types: vec![],
        ticks: vec![TickSeries {
            data: NautilusDataType::QuoteTick,
            instrument_id: InstrumentId::from(AUD),
        }],
        custom: vec![],
        options: vec![],
        warmup: SignedDuration::ZERO,
    }
}

pub(crate) fn venue() -> DatasetVenue {
    DatasetVenue {
        commission: Commission::Rate(Decimal::new(3, 5)),
        balance: Money::from("10000000 USD"),
        latency: None,
    }
}

pub(crate) fn blueprint_of(
    features: &Rc<FeatureSet>,
    config: &ModelConfig,
    requirements: DataRequirements,
) -> ModelBlueprint {
    ModelBlueprint::new(
        StrategyId::from(STRATEGY),
        Rc::clone(features),
        config.clone(),
        requirements,
    )
    .unwrap()
}

pub(crate) fn model_store(
    models: &Path,
    features: &Rc<FeatureSet>,
    config: &ModelConfig,
) -> ModelStore {
    blueprint_of(features, config, requirements())
        .model_store(models)
        .unwrap()
}

pub(crate) fn store(models: &Path) -> ModelStore {
    model_store(models, &features(), &config())
}

pub(crate) fn baseline(valid_from: &str, tenths: usize) -> StoredModelSet {
    model_set_of(
        &features(),
        &config(),
        valid_from,
        Predicting::One(Side::Long, tenths),
        None,
    )
}

pub(crate) fn model_set_of(
    features: &Rc<FeatureSet>,
    config: &ModelConfig,
    valid_from: &str,
    primary: Predicting,
    meta: Option<StoredModel>,
) -> StoredModelSet {
    let model = |role, prediction| Box::new(baseline_for(features, config, role, prediction));
    StoredModelSet {
        valid_from: at(valid_from),
        levels: Levels {
            primary: match primary {
                Predicting::One(side, tenths) => {
                    StoredLevel::One(model(ModelRole::of(side), r(tenths)))
                }
                Predicting::Both { level, side_call } => StoredLevel::Orthogonal {
                    level: model(ModelRole::Level, level),
                    side_call: model(ModelRole::SideCall, side_call),
                    calibration: UNCHANGED,
                },
            },
            meta: meta.map(|meta| StoredLevel::One(Box::new(meta))),
        },
    }
}

/// A baseline of `config`'s primary model of `role` that predicts `prediction` whatever the row,
/// probed on one row, reading the primary's features (`baseline_named`).
pub(crate) fn baseline_for(
    features: &Rc<FeatureSet>,
    config: &ModelConfig,
    role: ModelRole,
    prediction: f64,
) -> StoredModel {
    let (payoff, primary) = (config.target.payoff_names(), features.level(Level::Primary));
    let names = match role {
        ModelRole::Level | ModelRole::SideCall => primary.pair_names(&payoff),
        ModelRole::Long | ModelRole::Short | ModelRole::Meta => primary.side_names(&payoff),
        ModelRole::Volatility => primary.names().to_vec(),
    };
    baseline_named(features, config, role, names, prediction)
}

/// A baseline of `config`'s model of `role` reading `names` that predicts `prediction` whatever
/// the row, probed on one row. A one-sided primary's model is calibrated by `AS_PREDICTED`, a
/// meta's by `CALIBRATION`, a volatility primary's by `AS_PREDICTED` and no smearing.
pub(crate) fn baseline_named(
    features: &Rc<FeatureSet>,
    config: &ModelConfig,
    role: ModelRole,
    names: Vec<String>,
    prediction: f64,
) -> StoredModel {
    let calibration = match role {
        ModelRole::Level | ModelRole::SideCall => None,
        ModelRole::Long | ModelRole::Short => Some(ModelCalibration::Line(AS_PREDICTED)),
        ModelRole::Meta => Some(ModelCalibration::Centered(CALIBRATION)),
        ModelRole::Volatility => Some(ModelCalibration::Smeared {
            line: AS_PREDICTED,
            smearing: Smearing::fit(&[(0.0, 0.0)]).unwrap(),
        }),
    };
    let width = names.len();
    let set = TrainingSet::new(width, vec![0.5; width], vec![prediction]).unwrap();
    let model = LearnerConfig::Baseline {}.fit(&set).unwrap();
    let probe = vec![0.7; width];
    let config = config.clone();
    StoredModel {
        manifest: ModelManifest {
            // The strategy reads the quotes of what it trades, which the target's ATR is built from
            fingerprint: blueprint_of(
                features,
                &config,
                DataRequirements {
                    ticks: vec![TickSeries {
                        data: NautilusDataType::QuoteTick,
                        instrument_id: config.target.instrument_id,
                    }],
                    ..requirements()
                },
            )
            .fingerprint()
            .unwrap()
            .to_string(),
            feature_names: names,
            calibration,
            target: config.target,
            role,
            learner: config.levels.primary.learner,
            baseline: prediction,
            out_of_fold: None,
            probes: vec![Probe {
                prediction: model.predict(&probe).unwrap(),
                row: probe,
            }],
        },
        model: model.save().unwrap(),
    }
}

/// A baseline meta model that predicts `r(tenths)` whatever the row, with no probe.
pub(crate) fn meta_baseline(
    features: &Rc<FeatureSet>,
    config: &ModelConfig,
    tenths: usize,
) -> StoredModel {
    let names = features
        .level(Level::Meta)
        .meta_names(&config.target.payoff_names());
    let set = TrainingSet::new(names.len(), vec![0.5; names.len()], vec![r(tenths)]).unwrap();
    let mut meta = baseline_for(features, config, ModelRole::Meta, r(tenths));
    meta.manifest.feature_names = names;
    meta.manifest.probes.clear();
    meta.model = LearnerConfig::Baseline {}
        .fit(&set)
        .unwrap()
        .save()
        .unwrap();
    meta
}

/// `config` with a volatility primary passing in `band` over a trailing window of two hours, and
/// behind it a meta pair picking the side by the primary's per-side margin.
pub(crate) fn behind_volatility(config: ModelConfig, band: Band) -> ModelConfig {
    let mut config = config;
    let picking = config.levels.primary.clone();
    config.levels.primary.label = Label::RealizedVol(RealizedVolLabel {
        band,
        sub_intervals: None,
        trailing: SignedDuration::from_hours(2),
    });
    config.levels.meta = Some(picking);
    config
}

/// The volatility primary of `config` (`behind_volatility`): a fake forecasting `ŷ` by `line` from
/// its row's first feature, with the smearing factors of `residuals`, each a calibrated forecast
/// and its label (`Smearing::fit`).
pub(crate) fn volatility_primary(
    features: &Rc<FeatureSet>,
    config: &ModelConfig,
    line: Line,
    residuals: &[(f64, f64)],
) -> StoredModel {
    let mut primary = baseline_for(features, config, ModelRole::Volatility, 0.0);
    let width = primary.manifest.feature_names.len();
    let set = TrainingSet::new(width, vec![0.5; width], vec![0.0]).unwrap();
    let model = LearnerConfig::Fake {}.fit(&set).unwrap();
    let probe = primary.manifest.probes[0].row.clone();
    primary.manifest.learner = LearnerConfig::Fake {};
    primary.manifest.calibration = Some(ModelCalibration::Smeared {
        line,
        smearing: Smearing::fit(residuals).unwrap(),
    });
    primary.manifest.probes = vec![Probe {
        prediction: model.predict(&probe).unwrap(),
        row: probe,
    }];
    primary.model = model.save().unwrap();
    primary
}

/// A model set of `config` (`behind_volatility`) valid from `valid_from`: `primary`, and behind it
/// a meta pair predicting as `meta` says whatever the row, each row then the forecast, calibrated
/// as it is.
pub(crate) fn volatility_set_of(
    features: &Rc<FeatureSet>,
    config: &ModelConfig,
    valid_from: &str,
    primary: StoredModel,
    meta: Predicting,
) -> StoredModelSet {
    let (payoff, reads) = (config.target.payoff_names(), features.level(Level::Meta));
    let model = |role, names, prediction| {
        Box::new(baseline_named(
            features,
            config,
            role,
            LevelFeatures::forecast_names(names),
            prediction,
        ))
    };
    StoredModelSet {
        valid_from: at(valid_from),
        levels: Levels {
            primary: StoredLevel::One(Box::new(primary)),
            meta: Some(match meta {
                Predicting::One(side, tenths) => StoredLevel::One(model(
                    ModelRole::of(side),
                    reads.side_names(&payoff),
                    r(tenths),
                )),
                Predicting::Both { level, side_call } => StoredLevel::Orthogonal {
                    level: model(ModelRole::Level, reads.pair_names(&payoff), level),
                    side_call: model(ModelRole::SideCall, reads.pair_names(&payoff), side_call),
                    calibration: UNCHANGED,
                },
            }),
        },
    }
}
