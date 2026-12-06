//! Model option flow, an example strategy that trades on a learned model of an option flow.
//!
//! At each decision of its `[model]` section, the model handle (`model::handle`) predicts each
//! side from the option flow of each option series of `[data]`, the premium its trades paid
//! signed by their side and weighted by each option's delta (`flow.rs`, `features.rs`). A side
//! expected to clear its margin is a decision (`handle::Decision`).
//!
//! The strategy sends the trade of each decision at the config's stake through
//! `strategy::orders`:
//! - The trade uses the target the model learned.
//! - It closes at the target's limit, counted from the send.
//! - It is sized at `[trade] risk` of equity.
//!
//! The handle skips executable entries while a trade is outstanding. It decides only once its
//! features and the target's ATR are initialized. They initialize from the replay in a backtest
//! or dataset run, and live from the warmup of the series' first set, once IB's client has listed
//! its options. The data hooks are the handle's (`model_data_hooks!`).
//!
//! In a dataset run (`Mode::Dataset`, see `model::ModelStrategy`) the strategy places no trade of
//! its own. The handle opens the target of each decision through the same module and is handed
//! the order and position events.

mod features;
mod flow;

use std::rc::Rc;

use nautilus_common::{
    actor::DataActor,
    config::{ConfigError, ConfigResult},
    timer::TimeEvent,
};
use nautilus_model::{
    events::{OrderCanceled, OrderDenied, OrderRejected, PositionClosed},
    identifiers::{InstrumentId, StrategyId},
};
use nautilus_trading::{
    nautilus_strategy,
    strategy::{StrategyConfig, StrategyCore},
};
use serde::Deserialize;

use crate::{
    model::{
        self, ModelPart, ModelStrategy, blueprint::ModelBlueprint, decide, features::FeatureSet,
        handle::ModelHandle,
    },
    strategy::{
        Declaration, Mode, Part, Runnable, Series, StandardConfig, Visitor, conversions::Rates,
        orders, risk::Stake, warmup::Warmup,
    },
};

/// The config of the `model_option_flow` strategy.
///
/// Its part, `ModelOptionFlowParams`, has no fields of its own.
pub type ModelOptionFlowConfig = StandardConfig<ModelOptionFlowParams>;

/// The part of the `model_option_flow` config.
///
/// It trades the one instrument of `[trade]` on a model. Its features are the option flow of
/// `[indicators.flow]` on each option series of `[data]`, whose underlying's price comes from the
/// futures the series reads beside its members.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelOptionFlowParams {}

impl Part for ModelOptionFlowParams {
    const INSTRUMENTS: usize = 1;
    const INDICATORS: &'static [&'static dyn Declaration] = &[&features::FLOW];
    const TAKES_MODEL: bool = true;

    /// Sets only the strategy id, which Nautilus tags orders with.
    ///
    /// Leaves `oms_type` unset. Nautilus keeps positions as the venue's execution client does, in
    /// a backtest as in live.
    fn default_base() -> StrategyConfig {
        StrategyConfig {
            strategy_id: Some(StrategyId::from("MODEL_OPTION_FLOW-001")),
            ..Default::default()
        }
    }

    /// Builds the option flow of each option series, warmed over the warmup.
    ///
    /// # Errors
    ///
    /// Returns an error if `data.series` lists no option series, or not the trades of the
    /// underlying of one (`features::features`). The error is reported under that field.
    fn features(config: &ModelOptionFlowConfig) -> ConfigResult<Option<Rc<FeatureSet>>> {
        features::features(config)
            .map(Some)
            .map_err(|e| ConfigError::invalid_value("data.series", format!("{e:#}")))
    }

    /// Returns what the features and the target's ATR read (`model::reads`).
    fn reads(config: &ModelOptionFlowConfig) -> ConfigResult<Vec<Series>> {
        model::reads(config)
    }
}

impl ModelPart for ModelOptionFlowParams {
    /// Builds the option flow of each option series, warmed over the warmup.
    ///
    /// # Errors
    ///
    /// Returns an error if `data.series` lists no option series, or not the trades of the
    /// underlying of one (`features::features`). The error is reported under that field.
    fn features(config: &ModelOptionFlowConfig) -> ConfigResult<Rc<FeatureSet>> {
        features::features(config)
            .map_err(|e| ConfigError::invalid_value("data.series", format!("{e:#}")))
    }
}

#[derive(Debug)]
pub struct ModelOptionFlow {
    core: StrategyCore,
    model: Rc<ModelHandle>,
    stake: Stake,
    rates: Rates,
}

impl ModelStrategy for ModelOptionFlow {
    type Params = ModelOptionFlowParams;

    /// Creates the strategy, which decides on the model of `blueprint`.
    ///
    /// Live, it requests its warmup at start.
    ///
    /// # Errors
    ///
    /// Returns an error if `ModelHandle::new` fails, or if Nautilus refuses the base
    /// (`StrategyCore::new_checked`).
    fn with_blueprint(
        config: ModelOptionFlowConfig,
        blueprint: ModelBlueprint,
        mode: Mode,
    ) -> anyhow::Result<Self> {
        let model = ModelHandle::new(&blueprint, &mode)?;
        Ok(Self {
            core: StrategyCore::new_checked(config.base.clone())?,
            model,
            stake: config.stake(),
            rates: config.rates(),
        })
    }

    /// Returns the warmup of the model handle.
    fn warmup(&self) -> Rc<Warmup> {
        self.model.warmup()
    }
}

impl Runnable for ModelOptionFlow {
    type Params = ModelOptionFlowParams;

    fn new(config: ModelOptionFlowConfig, mode: Mode) -> anyhow::Result<Self> {
        let model = ModelHandle::from_config(&config, &mode)?;
        Ok(Self {
            core: StrategyCore::new_checked(config.base.clone())?,
            model,
            stake: config.stake(),
            rates: config.rates(),
        })
    }

    fn warmup(&self) -> Rc<Warmup> {
        self.model.warmup()
    }
}

/// Hands the strategy to `visitor` as one trading on a model (`strategy::Visitor`).
pub fn visit<V: Visitor>(visitor: V) -> V::Output {
    visitor.model::<ModelOptionFlow>()
}

nautilus_strategy!(ModelOptionFlow, {
    /// The instruments the config claims, which the live node registers.
    fn external_order_instrument_ids(&self) -> Option<Vec<InstrumentId>> {
        self.config().external_order_instrument_ids.clone()
    }

    fn on_order_canceled(&mut self, event: &OrderCanceled) {
        self.model.on_order_canceled(self, event);
    }

    fn on_order_denied(&mut self, event: OrderDenied) {
        Rc::clone(&self.model).on_order_denied(self, &event);
    }

    fn on_order_rejected(&mut self, event: OrderRejected) {
        self.model.on_order_rejected(&event);
    }

    fn on_position_closed(&mut self, event: PositionClosed) {
        Rc::clone(&self.model).on_position_closed(self, &event);
    }
});

impl DataActor for ModelOptionFlow {
    /// Starts the model handle. The handle starts the warmup and, live, subscribes.
    fn on_start(&mut self) -> anyhow::Result<()> {
        orders::arm_open_trades(self)?;
        Rc::clone(&self.model).start(self)
    }

    crate::model_data_hooks!(model);

    fn on_time_event(&mut self, event: &TimeEvent) -> anyhow::Result<()> {
        if decide::is_decision(event) {
            return match Rc::clone(&self.model).decide(self, event)? {
                Some(decision) => decision.trade().send(self, self.stake, self.rates),
                None => Ok(()),
            };
        }

        if !orders::on_time_event(self, event)? {
            Rc::clone(&self.model).on_time_event(self, event)?;
        }
        Ok(())
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        self.model.on_stop();
        Ok(())
    }
}

#[cfg(all(test, feature = "strategy-tests"))]
mod tests {
    use nautilus_trading::strategy::Strategy;
    use rstest::rstest;

    use super::*;
    use crate::{model::handle::SettledRows, venues::StreamLimits};

    #[rstest]
    fn the_example_config_loads() {
        ModelOptionFlowConfig::load(include_str!("../../../../config/model_option_flow.toml"))
            .unwrap();
    }

    /// Without `[base]`, only the strategy id is set.
    #[rstest]
    fn defaults_its_base_to_its_strategy_id_alone() {
        let base =
            ModelOptionFlowConfig::load(include_str!("../../../../config/model_option_flow.toml"))
                .unwrap()
                .base;
        assert_eq!(
            base.strategy_id,
            Some(StrategyId::from("MODEL_OPTION_FLOW-001"))
        );
        assert_eq!(base.order_id_tag, None);
        assert_eq!(base.oms_type, None);
    }

    enum TestMode {
        Backtest,
        Live,
        Dataset,
    }

    #[rstest]
    #[case::backtest(TestMode::Backtest)]
    #[case::live(TestMode::Live)]
    #[case::dataset(TestMode::Dataset)]
    fn runnable_constructs_across_modes(#[case] kind: TestMode) {
        let models = tempfile::tempdir().unwrap();
        let mode = match kind {
            TestMode::Backtest => crate::strategy::Mode::Backtest {
                models: models.path().to_path_buf(),
                deciding_from: jiff::Timestamp::UNIX_EPOCH,
            },
            TestMode::Live => crate::strategy::Mode::Live {
                models: models.path().to_path_buf(),
                limits: StreamLimits::default(),
            },
            TestMode::Dataset => crate::strategy::Mode::Dataset {
                rows: SettledRows::default(),
            },
        };
        let config =
            ModelOptionFlowConfig::load(include_str!("../../../../config/model_option_flow.toml"))
                .unwrap();

        let strategy = <ModelOptionFlow as crate::strategy::Runnable>::new(config, mode).unwrap();

        assert_eq!(
            strategy.external_order_instrument_ids(),
            Some(vec![InstrumentId::from("XAUUSD.ICMARKETS")])
        );
        crate::strategy::Runnable::warmup(&strategy)
            .cache_config()
            .unwrap();
    }
}
