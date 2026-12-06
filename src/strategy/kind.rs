//! The interface the command line runs every strategy through.
//!
//! `StrategyName::visit` hands each strategy to `Visitor::visit` as a `Runnable`.

use std::{fmt::Debug, rc::Rc};

use nautilus_common::{actor::DataActorNative, component::Component};
use nautilus_trading::strategy::{Strategy, StrategyNative};

use super::{Part, StandardConfig, warmup::Warmup};
use crate::model::handle::Mode;

/// Handles a strategy for the command line.
///
/// The `visit` function in a strategy's folder calls `visit` with its type:
///
/// ```ignore
/// pub fn visit<V: Visitor>(visitor: V) -> V::Output {
///     visitor.visit::<ModelEma>()
/// }
/// ```
pub trait Visitor {
    type Output;

    /// Works on a strategy.
    fn visit<S: Runnable>(self) -> Self::Output;
}

/// A strategy the command line runs, built from its config and run mode.
pub trait Runnable:
    Strategy + StrategyNative + DataActorNative + Component + Debug + Sized + 'static
{
    /// The strategy's part of its config.
    type Params: Part;

    /// Creates the strategy for `config` in `mode`.
    ///
    /// # Errors
    ///
    /// Returns an error if the config is invalid, the mode is unsupported, or Nautilus refuses
    /// the base.
    fn new(config: StandardConfig<Self::Params>, mode: Mode) -> anyhow::Result<Self>;

    /// Returns the warmup. A live node sizes its cache from it.
    fn warmup(&self) -> Rc<Warmup>;
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::strategy::StrategyName;

    struct TakesModel;

    impl Visitor for TakesModel {
        type Output = bool;

        fn visit<S: Runnable>(self) -> Self::Output {
            S::Params::TAKES_MODEL
        }
    }

    #[rstest]
    #[case::ema(StrategyName::Ema, false)]
    #[case::model_ema(StrategyName::ModelEma, true)]
    #[case::model_cross(StrategyName::ModelCross, true)]
    #[case::model_option_flow(StrategyName::ModelOptionFlow, true)]
    fn strategy_name_visits_each_runnable_strategy(
        #[case] strategy: StrategyName,
        #[case] takes_model: bool,
    ) {
        assert_eq!(strategy.visit(TakesModel), takes_model);
    }
}
