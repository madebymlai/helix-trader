//! The tick rule: a trade's side inferred from the trades of its instrument alone.

use std::collections::BTreeMap;

use nautilus_model::{
    data::TradeTick, enums::AggressorSide, identifiers::InstrumentId, types::Price,
};

/// Signs trades by the tick rule, each instrument apart, for a feature reading trades whose source
/// gives no aggressor side (LSE's US options').
///
/// A trade above its instrument's previous trade price is a buyer's, one below a seller's, and one
/// at it takes the side of the last price change. An instrument's first trade, or one before any
/// change, has no side. Nautilus keeps a tick rule only inside its VPIN indicator, with no public
/// function.
#[derive(Debug, Clone, Default)]
pub struct TickRule {
    last: BTreeMap<InstrumentId, (Price, AggressorSide)>,
}

impl TickRule {
    /// Returns the side of `trade` by the tick rule, `NoAggressor` if it has none, and takes it as
    /// the instrument's previous trade.
    pub fn sign(&mut self, trade: &TradeTick) -> AggressorSide {
        let side = match self.last.get(&trade.instrument_id) {
            None => AggressorSide::NoAggressor,
            Some(&(price, side)) if trade.price == price => side,
            Some(&(price, _)) if trade.price > price => AggressorSide::Buy,
            Some(_) => AggressorSide::Sell,
        };
        self.last.insert(trade.instrument_id, (trade.price, side));
        side
    }

    /// Forgets the trades of `instrument_id`, a contract that left the set.
    pub fn forget(&mut self, instrument_id: InstrumentId) {
        self.last.remove(&instrument_id);
    }
}

#[cfg(test)]
mod tests {
    use nautilus_core::UnixNanos;
    use nautilus_model::{identifiers::TradeId, types::Quantity};
    use rstest::rstest;

    use super::*;

    fn trade(instrument_id: &str, price: &str) -> TradeTick {
        TradeTick::new(
            InstrumentId::from(instrument_id),
            Price::from(price),
            Quantity::from(1),
            AggressorSide::NoAggressor,
            TradeId::new("1"),
            UnixNanos::default(),
            UnixNanos::default(),
        )
    }

    const CALL: &str = "SPXW  261211C06000000.OPRA";
    const PUT: &str = "SPXW  261211P06000000.OPRA";

    #[rstest]
    fn each_trade_takes_the_side_of_its_instruments_last_price_change() {
        let mut rule = TickRule::default();

        let sides: Vec<AggressorSide> = [
            (CALL, "10.00"),
            (CALL, "10.00"),
            (CALL, "10.50"),
            (PUT, "4.00"),
            (CALL, "10.50"),
            (PUT, "3.90"),
            (CALL, "10.20"),
            (CALL, "10.20"),
        ]
        .iter()
        .map(|&(id, price)| rule.sign(&trade(id, price)))
        .collect();

        assert_eq!(
            sides,
            [
                AggressorSide::NoAggressor,
                AggressorSide::NoAggressor,
                AggressorSide::Buy,
                AggressorSide::NoAggressor,
                AggressorSide::Buy,
                AggressorSide::Sell,
                AggressorSide::Sell,
                AggressorSide::Sell,
            ]
        );
    }

    #[rstest]
    fn a_contract_forgotten_starts_again_with_no_side() {
        let mut rule = TickRule::default();
        rule.sign(&trade(CALL, "10.00"));
        rule.sign(&trade(CALL, "10.50"));

        rule.forget(InstrumentId::from(CALL));

        assert_eq!(rule.sign(&trade(CALL, "11.00")), AggressorSide::NoAggressor);
    }
}
