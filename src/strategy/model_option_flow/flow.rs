//! Defines the option flow, the feature of the `model_option_flow` strategy: the premium the
//! trades of an option series paid over a window, signed by each trade's side and weighted by each
//! option's delta, so that bought calls and sold puts count up and sold calls and bought puts down.
//!
//! A trade's side is its source's, else the tick rule's (`TickRule`). Its delta is Nautilus'
//! (`GreeksCalculator::instrument_greeks`), from the implied volatility of the trade's price and
//! the underlying's last price in the cache, at the exact time to expiry of the trade's time, with
//! no dividend yield, so a cost of carry of 0: Black-76, as for an option on a future. Its premium
//! is its price times its size times the option's multiplier.

use std::{
    cell::RefCell,
    collections::{BTreeSet, VecDeque},
    fmt::Debug,
    rc::Rc,
};

use jiff::{SignedDuration, Timestamp};
use nautilus_common::{cache::Cache, clock::Clock, greeks::GreeksCalculator};
use nautilus_core::UnixNanos;
use nautilus_indicators::indicator::Indicator;
use nautilus_model::{data::TradeTick, enums::AggressorSide, identifiers::InstrumentId};
use serde::{Deserialize, Serialize};

use crate::{
    model::features::{Feature, OptionSetHandler, TickRule},
    option_series::SetChange,
    strategy::IndicatorArgs,
};

/// The delta-weighted signed premium of the trades of an option series' set over `window`, up to
/// its latest trade.
///
/// It reads the trades of the set's members, the only trades the series hands it. The futures
/// they sit on, which the series reads too, reach only the cache, for the underlying's price. A trade Nautilus cannot value, its underlying unpriced in the cache or its
/// volatility unsolved, counts nothing and is logged. It is initialized from its first valued trade.
pub(super) struct OptionFlow {
    window: SignedDuration,
    members: BTreeSet<InstrumentId>,
    signs: TickRule,
    greeks: Option<GreeksCalculator>,
    flows: VecDeque<(UnixNanos, f64)>,
}

impl Debug for OptionFlow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(OptionFlow))
            .field("window", &self.window)
            .field("members", &self.members)
            .field("flows", &self.flows)
            .finish_non_exhaustive()
    }
}

impl Indicator for OptionFlow {
    fn name(&self) -> String {
        "OptionFlow".to_string()
    }

    fn has_inputs(&self) -> bool {
        !self.flows.is_empty()
    }

    fn initialized(&self) -> bool {
        !self.flows.is_empty()
    }

    fn handle_trade(&mut self, trade: &TradeTick) {
        if !self.members.contains(&trade.instrument_id) {
            return;
        }
        let ruled = self.signs.sign(trade);
        let sign = match trade.aggressor_side {
            AggressorSide::NoAggressor => ruled,
            side => side,
        };
        let sign = match sign {
            AggressorSide::Buy => 1.0,
            AggressorSide::Sell => -1.0,
            AggressorSide::NoAggressor => 0.0,
        };
        let greeks = self
            .greeks
            .as_ref()
            .expect("a member's trade comes after the set it joined");
        let valued = greeks.instrument_greeks(
            trade.instrument_id,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some(trade.ts_event),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        );
        let greeks = match valued {
            Ok(greeks) => greeks,
            Err(e) => {
                log::debug!("The option flow counts nothing of {trade}: {e:#}");
                return;
            }
        };
        let premium = trade.price.as_f64() * trade.size.as_f64() * greeks.multiplier;
        self.flows
            .push_back((trade.ts_event, sign * greeks.greeks.delta * premium));
        let since = UnixNanos::from(Timestamp::from(trade.ts_event) - self.window);
        while self.flows.front().is_some_and(|&(time, _)| time <= since) {
            self.flows.pop_front();
        }
    }

    fn reset(&mut self) {
        self.signs = TickRule::default();
        self.flows.clear();
    }
}

impl Feature for OptionFlow {
    fn value(&self) -> f64 {
        self.flows.iter().map(|&(_, flow)| flow).sum()
    }

    fn option_set_handler(&mut self) -> Option<&mut dyn OptionSetHandler> {
        Some(self)
    }
}

impl OptionSetHandler for OptionFlow {
    fn on_set_change(
        &mut self,
        change: &SetChange,
        cache: &Rc<RefCell<Cache>>,
        clock: &Rc<RefCell<dyn Clock>>,
    ) {
        for id in &change.left {
            self.signs.forget(*id);
        }
        self.members.clone_from(change.set.members());
        self.greeks
            .get_or_insert_with(|| GreeksCalculator::new(Rc::clone(cache), Rc::clone(clock)));
    }
}

/// The arguments of `OptionFlow`: the `window` its value sums the trades of, as `"24h"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FlowArgs {
    pub window: SignedDuration,
}

impl IndicatorArgs for FlowArgs {
    type Indicator = OptionFlow;

    /// # Errors
    ///
    /// Returns an error if the window is not positive.
    fn build(self) -> anyhow::Result<OptionFlow> {
        anyhow::ensure!(
            self.window.is_positive(),
            "the window {} must be positive",
            self.window
        );
        Ok(OptionFlow {
            window: self.window,
            members: BTreeSet::new(),
            signs: TickRule::default(),
            greeks: None,
            flows: VecDeque::new(),
        })
    }
}
