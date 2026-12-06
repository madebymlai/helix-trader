//! Sends trades, closes them at their time limit and arms them again at a restart, on Nautilus'
//! own orders, cache and clock.
//!
//! A `Trade` is an instrument, a side, its `Exits` and its one R. One R is the distance in price
//! from the exits' reference price to the stop.
//!
//! `Trade::send` sizes the trade at a `Stake` with Nautilus' fixed-risk sizer over its one R
//! (`Trade::size`). `Trade::send_at` sizes at a fixed equity instead, a dataset run's balance.
//! The send tags the entry with its R in money and the multiple (`entry_risk`), with the expected
//! net R of the model decision whose trade it is (`entry_expected_r`), and with the bid and ask of
//! the instrument's latest quote in the cache, if it holds one (`entry_quote`).
//!
//! The send places:
//! - With a `Bracket`, it sends a Nautilus bracket, in a backtest as live. The legs are
//!   reduce-only. The take profit is post-only where the broker takes such orders
//!   (`venues::takes_reduce_only_and_post_only`).
//! - Without one, it sends a market entry.
//!
//! A time limit sets a time alert named after the entry (`TIME_ALERT`) and tags the entry with
//! the limit (`TIME_LIMIT_TAG`). The cache keeps the tag, and is persisted live.
//!
//! The limit runs from the send (the entry's `ts_init`), not the fill. A dataset run labels a
//! target from the decision, and on a market entry the two differ by the venue's latency only.
//!
//! Time events reach only the strategy, which hands each to `on_time_event`. At a trade's alert
//! the strategy cancels the open orders. If the trade is open, it also closes the position
//! without waiting for the cancels. The close is `close_position`, reduce-only and tagged
//! `TIME_CLOSE_TAG` (see `is_time_close`, and `venues/ib/README.md` for the risk on IB).
//!
//! A trade is open while both of these hold:
//! - An open position holds its entry's fill.
//! - No leg is filled whole. A leg is an order Nautilus names a child of the entry. A partly
//!   filled leg leaves the rest open.
//!
//! On a hedging venue the position is the entry's own. On a netting venue it is the venue's one,
//! so closing a trade closes the trades it holds, and a later alert finds each closed. A position
//! closed and reopened is a new one, with none of the earlier fills. Open orders and positions
//! are never purged from the cache.
//!
//! Nautilus has no time limit on a position, so the alert and close are ours, and
//! `arm_open_trades` sets the alerts again at a restart. Nautilus' GTD expiry on the legs does
//! not fit:
//! - An expired leg leaves the position open.
//! - IC sends no leg's time in force (its legs become the position's stop loss and take profit).
//! - OKX takes GTC orders alone in an order list.
//!
//! OKX denies a bracket whole, since its stop loss is a stop order in an order list. That holds
//! until `nautilus_trader#5668` is fixed.

use std::{cmp::Ordering, collections::BTreeSet, str::FromStr};

use anyhow::Context;
use jiff::{SignedDuration, Timestamp};
use nautilus_common::{
    actor::{DataActor, DataActorNative},
    cache::CacheApi,
    timer::TimeEvent,
};
use nautilus_model::{
    accounts::Account,
    enums::{OrderSide, OrderStatus},
    identifiers::{AccountId, ClientOrderId, InstrumentId, Venue},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    position::Position,
    types::{Money, Price, Quantity},
};
use nautilus_risk::sizing::calculate_fixed_risk_position_size;
use nautilus_trading::strategy::{Strategy, StrategyNative};
use rust_decimal::{Decimal, prelude::ToPrimitive};
use ustr::Ustr;

use super::{
    conversions::Rates,
    risk::{R, Stake},
};
use crate::venues::{self, EquitySource};

const TIME_ALERT: &str = "TRADE-TIME:";

/// Tag prefix of a trade's time limit, `TIME_LIMIT:PT4H`.
const TIME_LIMIT_TAG: &str = "TIME_LIMIT:";

const TIME_CLOSE_TAG: &str = "TIME_CLOSE";

/// The tag of a bracket's entry, Nautilus' default (`OrderFactory::bracket`).
const ENTRY_TAG: &str = "ENTRY";

/// Tag prefix of an entry's R in money, `R:500.00 USD` (`entry_risk`).
const R_TAG: &str = "R:";

/// Tag prefix of an entry's stake multiple, `MULTIPLE:2` (`entry_risk`).
const MULTIPLE_TAG: &str = "MULTIPLE:";

/// Tag prefix of the expected net R of the decision an entry was sent on, `EXPECTED_R:0.42R`
/// (`entry_expected_r`).
const EXPECTED_R_TAG: &str = "EXPECTED_R:";

/// Tag prefix of the bid of an entry's quote, `BID:0.70140` (`entry_quote`).
const BID_TAG: &str = "BID:";

/// Tag prefix of the ask of an entry's quote, `ASK:0.70160` (`entry_quote`).
const ASK_TAG: &str = "ASK:";

/// A trade to send, of `instrument_id` on `side`.
///
/// One R spans `one_r` in price from `reference`. The exits are set from `reference`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Trade {
    instrument_id: InstrumentId,
    side: OrderSide,
    reference: Price,
    one_r: Decimal,
    exits: Exits,
    expected_r: Option<R>,
}

/// What an entry sent at a stake risks, as its tags say (`entry_risk`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntryRisk {
    /// The R in money, in the instrument's P&L currency.
    pub r: Money,
    /// The multiple of the config's risk that the entry was staked at.
    pub multiple: Decimal,
}

/// The instrument's latest quote in the cache when an entry was sent, as its tags say
/// (`entry_quote`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntryQuote {
    /// The quote's bid.
    pub bid: Price,
    /// The quote's ask.
    pub ask: Price,
}

/// How a trade ends: at a bracket exit or at its time limit after the send.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Exits {
    pub bracket: Option<Bracket>,
    pub time_limit: Option<SignedDuration>,
}

/// A trade's take profit and stop loss prices.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bracket {
    pub take_profit: Price,
    pub stop_loss: Price,
}

/// Rounds `price` to the nearer of the `instrument`'s ticks around it.
///
/// A tie goes the way `away` points from the decision's price (1 up, -1 down), so an exit is not
/// nearer than its distance. Nautilus' `make_price` rounds to the precision alone. That is no
/// tick when the tick is coarser.
///
/// # Errors
///
/// Returns an error if `price` is outside the instrument's prices.
pub fn nearest_tick(
    instrument: &InstrumentAny,
    price: Decimal,
    away: Decimal,
) -> anyhow::Result<Price> {
    let id = instrument.id();
    let value = price
        .to_f64()
        .with_context(|| format!("the exit {price} of {id}"))?;
    let (Some(below), Some(above)) = (
        instrument.next_bid_price(value, 0),
        instrument.next_ask_price(value, 0),
    ) else {
        anyhow::bail!("the exit {price} is outside the prices of {id}");
    };
    let (down, up) = (price - below.as_decimal(), above.as_decimal() - price);
    Ok(match down.cmp(&up) {
        Ordering::Less => below,
        Ordering::Greater => above,
        Ordering::Equal if away.is_sign_positive() => above,
        Ordering::Equal => below,
    })
}

/// The client order ids of a trade's entry and legs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderIds {
    pub entry: ClientOrderId,
    pub take_profit: ClientOrderId,
    pub stop_loss: ClientOrderId,
}

impl Trade {
    /// Creates a trade ended by `exits`.
    ///
    /// One R spans `one_r` from `reference`. It is the distance to the stop, or an ATR's for a
    /// trade ended by its time alone.
    #[must_use]
    pub const fn new(
        instrument_id: InstrumentId,
        side: OrderSide,
        reference: Price,
        one_r: Decimal,
        exits: Exits,
    ) -> Self {
        Self {
            instrument_id,
            side,
            reference,
            one_r,
            exits,
            expected_r: None,
        }
    }

    /// Returns the trade of a decision that expects `expected_r` of it, which its send tags on the
    /// entry (`entry_expected_r`).
    #[must_use]
    pub const fn expecting(self, expected_r: R) -> Self {
        Self {
            expected_r: Some(expected_r),
            ..self
        }
    }

    /// Sends the trade at `stake` of the account's equity.
    ///
    /// It sends a bracket with a `Bracket` and a market entry without. It also sets the time
    /// alert if the trade has a time limit.
    ///
    /// The equity is that of the account the risk engine checks orders against
    /// (`routed_account`), as its broker reports it (`equity`), converted into the P&L currency
    /// at `rates`. Live on IB it is net liquidation. That counts every position of the account,
    /// on any venue and of any process. Otherwise positions on the broker's other venues are left
    /// out.
    ///
    /// It sends nothing, and logs why, if:
    /// - the account holds no equity
    /// - `rates` do not convert it
    /// - the size rounds down to none
    ///
    /// The risk engine denies a quantity below the instrument's minimum or a margin beyond the
    /// free balance.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The instrument is not in the cache.
    /// - The instrument is inverse (as `refuse_inverse` refuses it).
    /// - The converted equity overflows.
    /// - The stop is outside the instrument's prices.
    /// - Nautilus fails to size the trade.
    /// - Nautilus refuses an order or the alert.
    pub fn send<S>(&self, strategy: &mut S, stake: Stake, rates: Rates) -> anyhow::Result<()>
    where
        S: Strategy + StrategyNative + DataActor + DataActorNative,
    {
        let instrument_id = self.instrument_id;
        let venue = instrument_id.venue;
        let instrument = linear(strategy, instrument_id)?;
        let currency = instrument.cost_currency();
        let account = routed_account(strategy, venue);
        let named = || account.map_or_else(|| format!("of {venue}"), |account| account.to_string());
        let held = equity(strategy, venue, account);
        if held.is_empty() {
            log::error!(
                "not sending the {} of {instrument_id} at a stake of {stake}: the account {} \
                 holds no equity, the cache holding no balance of it",
                self.side,
                named()
            );
            return Ok(());
        }
        let converted = rates.convert(&strategy.cache_ref(), held.iter().copied(), currency);
        let Some(equity) = converted? else {
            let held: Vec<String> = held.iter().map(ToString::to_string).collect();
            log::error!(
                "not sending the {} of {instrument_id} at a stake of {stake}: the account {} \
                 holds [{}], not converted into {currency}, the currency of its P&L, at {rates}",
                self.side,
                named(),
                held.join(", ")
            );
            return Ok(());
        };
        self.sized(strategy, &instrument, stake, equity, None)
    }

    /// Sends the trade at `stake` of a fixed `equity`, with its orders named `ids`.
    ///
    /// The equity is a dataset run's balance, converted at the decision's rate. A target's row is
    /// priced at that rate whatever the run's P&L (`model::targets`).
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The instrument is not in the cache.
    /// - The instrument is inverse (as `refuse_inverse` refuses it).
    /// - The stop is outside the instrument's prices.
    /// - Nautilus fails to size the trade.
    /// - Nautilus refuses an order or the alert (see `send`).
    pub fn send_at<S>(
        &self,
        strategy: &mut S,
        stake: Stake,
        equity: Money,
        ids: OrderIds,
    ) -> anyhow::Result<()>
    where
        S: Strategy + StrategyNative + DataActor + DataActorNative,
    {
        let instrument = linear(strategy, self.instrument_id)?;
        self.sized(strategy, &instrument, stake, equity, Some(ids))
    }

    /// Returns the size at `stake` of `equity` in the P&L currency.
    ///
    /// This is Nautilus' fixed-risk size (`calculate_fixed_risk_position_size`). It is rounded
    /// down to the size increment, is at most the maximum quantity, and counts no commission. The
    /// stop is one R from the reference, on the tick grid. When one R is no whole count of ticks,
    /// the stop is the tick away, so the size never risks more than the stake over one R. The
    /// size is zero if it rounds down to none.
    ///
    /// # Errors
    ///
    /// Returns an error if the stop is outside the instrument's prices or Nautilus fails to size
    /// the trade.
    pub fn size(
        &self,
        instrument: &InstrumentAny,
        stake: Stake,
        equity: Money,
    ) -> anyhow::Result<Quantity> {
        calculate_fixed_risk_position_size(
            instrument,
            self.reference,
            self.stop(instrument)?,
            equity,
            stake.fraction(),
            Decimal::ZERO,
            Decimal::ONE,
            None,
            instrument.size_increment().as_decimal(),
            1,
        )
        // In the message, not as context: Nautilus logs only the top error of the chain
        .map_err(|e| anyhow::anyhow!("sizing the {} of {}: {e}", self.side, self.instrument_id))
    }

    /// Returns the R in money on `quantity`.
    ///
    /// This is what one R is worth in the P&L currency, exact (`worth`).
    ///
    /// # Errors
    ///
    /// Returns an error if the worth overflows or is more money than Nautilus holds.
    pub fn risk(&self, instrument: &InstrumentAny, quantity: Quantity) -> anyhow::Result<Money> {
        Money::from_decimal_native(
            worth(instrument, quantity, self.one_r)?,
            instrument.cost_currency(),
        )
        .map_err(|e| anyhow::anyhow!("the R of {quantity} of {}: {e}", self.instrument_id))
    }

    fn sized<S>(
        &self,
        strategy: &mut S,
        instrument: &InstrumentAny,
        stake: Stake,
        equity: Money,
        ids: Option<OrderIds>,
    ) -> anyhow::Result<()>
    where
        S: Strategy + StrategyNative + DataActor + DataActorNative,
    {
        let quantity = self.size(instrument, stake, equity)?;
        if quantity.is_zero() {
            log::warn!(
                "not sending the {} of {}: at a stake of {stake} of {equity}, its size rounds \
                 down to zero, one R of {} from {} worth more than that on its size increment {}",
                self.side,
                self.instrument_id,
                self.one_r,
                self.reference,
                instrument.size_increment()
            );
            return Ok(());
        }
        let r = self.risk(instrument, quantity)?;
        let quote = strategy.cache().quote(&self.instrument_id);
        let tags: Vec<Ustr> = [
            format!("{R_TAG}{r}"),
            format!("{MULTIPLE_TAG}{}", stake.multiple().normalize()),
        ]
        .into_iter()
        .chain(self.expected_r.map(|r| format!("{EXPECTED_R_TAG}{r}")))
        .chain(quote.into_iter().flat_map(|quote| {
            [
                format!("{BID_TAG}{}", quote.bid_price),
                format!("{ASK_TAG}{}", quote.ask_price),
            ]
        }))
        .map(|tag| Ustr::from(&tag))
        .collect();
        self.submit(strategy, instrument, quantity, &tags, ids)
    }

    /// # Errors
    ///
    /// Returns an error if it is outside the instrument's prices.
    fn stop(&self, instrument: &InstrumentAny) -> anyhow::Result<Price> {
        let (reference, one_r) = (self.reference.as_decimal(), self.one_r);
        let sell = self.side == OrderSide::Sell;
        let stop = if sell {
            reference + one_r
        } else {
            reference - one_r
        };
        stop.to_f64()
            .and_then(|value| {
                if sell {
                    instrument.next_ask_price(value, 0)
                } else {
                    instrument.next_bid_price(value, 0)
                }
            })
            .with_context(|| {
                format!(
                    "the stop {stop} of the {} of {} is outside its prices",
                    self.side,
                    instrument.id()
                )
            })
    }

    fn submit<S>(
        &self,
        strategy: &mut S,
        instrument: &InstrumentAny,
        quantity: Quantity,
        tags: &[Ustr],
        ids: Option<OrderIds>,
    ) -> anyhow::Result<()>
    where
        S: Strategy + StrategyNative + DataActor + DataActorNative,
    {
        let instrument_id = instrument.id();
        let limit_tag = self
            .exits
            .time_limit
            .map(|limit| Ustr::from(&format!("{TIME_LIMIT_TAG}{limit}")));
        let tagged = |first: Option<Ustr>| -> Vec<Ustr> {
            first
                .into_iter()
                .chain(limit_tag)
                .chain(tags.iter().copied())
                .collect()
        };
        let entry = match self.exits.bracket {
            Some(Bracket {
                take_profit,
                stop_loss,
            }) => {
                let takes = venues::takes_reduce_only_and_post_only(instrument_id.venue);
                let orders = strategy
                    .order()
                    .bracket()
                    .instrument_id(instrument_id)
                    .order_side(self.side)
                    .quantity(quantity)
                    .entry_tags(tagged(Some(Ustr::from(ENTRY_TAG))))
                    .maybe_entry_client_order_id(ids.map(|ids| ids.entry))
                    .maybe_tp_client_order_id(ids.map(|ids| ids.take_profit))
                    .maybe_sl_client_order_id(ids.map(|ids| ids.stop_loss))
                    .tp_price(take_profit)
                    .tp_post_only(takes)
                    .tp_reduce_only(takes)
                    .sl_trigger_price(stop_loss)
                    .sl_reduce_only(takes)
                    .call();
                // Nautilus' bracket is the entry, then its legs
                let entry = orders[0].client_order_id();
                // Denied whole on OKX until nautilus_trader#5668 is fixed
                strategy.submit_order_list(orders, None, None, None)?;
                entry
            }
            None => {
                let tags = tagged(None);
                let order = strategy.order().market(
                    instrument_id,
                    self.side,
                    quantity,
                    None,
                    None,
                    None,
                    None,
                    None,
                    (!tags.is_empty()).then_some(tags),
                    ids.map(|ids| ids.entry),
                );
                let entry = order.client_order_id();
                strategy.submit_order(order, None, None, None)?;
                entry
            }
        };

        match self.exits.time_limit {
            Some(limit) => {
                let at = Timestamp::from(strategy.clock().timestamp_ns()) + limit;
                strategy
                    .clock()
                    .set_time_alert(&time_alert(entry), at, None, None)
            }
            None => Ok(()),
        }
    }
}

/// Returns the account an order on `venue` is checked against, as Nautilus' risk engine selects
/// it (`docs/concepts/execution/index.md`, "Account selection", rules 4 and 5;
/// `RiskEngine::order_account_id`).
///
/// It is the account the cache registers for the execution client routed for the venue, else for
/// the default client (`Cache::client_id_for_venue`). A live node routes by its clients'
/// `RoutingConfig`. IB is the default, and its account is issued under IB, not under the
/// exchanges its instruments name. A backtest routes each simulated venue to its own client. With
/// none, it is the account issued under `venue`. It is read from the native cache (`cache_ref`),
/// since the strategy's cache facade holds no client's account.
fn routed_account<S>(strategy: &S, venue: Venue) -> Option<AccountId>
where
    S: DataActorNative,
{
    let cache = strategy.cache_ref();
    cache
        .client_id_for_venue(&venue)
        .and_then(|client| cache.account_id_for_client(client))
        .copied()
}

/// Returns the equity of `account` per currency, from the source its broker names
/// (`venues::equity_source`).
///
/// The source is one of:
/// - `Portfolio::equity`, which is balance totals plus the open P&L of its positions on `venue`.
/// - For IB, balance totals alone, since its balance holds that P&L already.
///
/// The latter is read only while the account is as its broker reports it. A backtest's simulated
/// account holds no open P&L, since Nautilus calculates its state from its fills
/// (`Account::calculated_account_state`). It is read from `Portfolio::equity`, as is the account
/// issued under `venue` when none is routed.
fn equity<S>(strategy: &S, venue: Venue, account: Option<AccountId>) -> Vec<Money>
where
    S: Strategy + StrategyNative + DataActorNative,
{
    if venues::equity_source(venue) == EquitySource::BalanceTotals {
        let cache = strategy.cache_ref();

        if let Some(reported) = account
            .and_then(|id| cache.account(&id))
            .filter(|account| !account.calculated_account_state())
        {
            return reported.balances_total().into_values().collect();
        }
    }
    strategy
        .portfolio()
        .equity(&venue, account.as_ref())
        .into_values()
        .collect()
}

/// # Errors
///
/// Returns an error if it is not there.
fn cached<S>(strategy: &S, instrument_id: InstrumentId) -> anyhow::Result<InstrumentAny>
where
    S: DataActor + DataActorNative,
{
    strategy
        .cache()
        .instrument(&instrument_id)
        .with_context(|| format!("instrument {instrument_id} not in cache"))
}

/// Returns the linear instrument from `strategy`'s cache.
///
/// # Errors
///
/// Returns an error if it is not in the cache or is inverse.
fn linear<S>(strategy: &S, instrument_id: InstrumentId) -> anyhow::Result<InstrumentAny>
where
    S: DataActor + DataActorNative,
{
    let instrument = cached(strategy, instrument_id)?;
    ensure_linear(&instrument)?;
    Ok(instrument)
}

/// Refuses an inverse instrument that `strategy` trades, from its start.
///
/// An instrument not in the cache yet is refused at its first send.
///
/// # Errors
///
/// Returns an error if it is inverse.
pub fn refuse_inverse<S>(strategy: &S, instrument_id: InstrumentId) -> anyhow::Result<()>
where
    S: DataActor + DataActorNative,
{
    match strategy.cache().instrument(&instrument_id) {
        Some(instrument) => ensure_linear(&instrument),
        None => Ok(()),
    }
}

/// Checks that `instrument` is linear.
///
/// Nautilus' fixed-risk sizer reads P&L as a multiple of a distance in price. An inverse
/// instrument's P&L is not, and neither are the worths of distances on it (`worth`).
///
/// # Errors
///
/// Returns an error if it is inverse.
pub(crate) fn ensure_linear(instrument: &InstrumentAny) -> anyhow::Result<()> {
    anyhow::ensure!(
        !instrument.is_inverse(),
        "{} is inverse: a trade on it can neither be sized at a stake nor have its R in money, \
         a model target's unit, worked out, Nautilus' fixed-risk sizer reading its P&L as a \
         multiple of a distance in price, which an inverse instrument's is not",
        instrument.id()
    );
    Ok(())
}

/// Returns what a `distance` in price is worth on `quantity` of linear `instrument`, in its P&L
/// currency.
///
/// This is quantity times multiplier times distance, unrounded. Nautilus' notional value of the
/// distance is rounded, and Nautilus has no call returning one unrounded. So this product is
/// ours. It is written as `Position` makes its P&L.
///
/// # Errors
///
/// Returns an error if the worth overflows.
pub(crate) fn worth(
    instrument: &InstrumentAny,
    quantity: Quantity,
    distance: Decimal,
) -> anyhow::Result<Decimal> {
    quantity
        .as_decimal()
        .checked_mul(instrument.multiplier().as_decimal())
        .and_then(|value| value.checked_mul(distance))
        .with_context(|| {
            format!(
                "the worth of {distance} on {quantity} of {} overflows",
                instrument.id()
            )
        })
}

/// Returns whether `event` is a trade's time alert.
///
/// At the alert, it cancels the trade's orders that are still open. If the trade is open, it
/// also closes the position, tagged as a time close.
///
/// # Errors
///
/// Returns an error if Nautilus refuses the cancel or the close.
pub fn on_time_event<S>(strategy: &mut S, event: &TimeEvent) -> anyhow::Result<bool>
where
    S: Strategy + StrategyNative + DataActor + DataActorNative,
{
    let Some(entry) = event
        .name
        .strip_prefix(TIME_ALERT)
        .and_then(|entry| ClientOrderId::new_checked(entry).ok())
    else {
        return Ok(false);
    };
    let strategy_id = strategy.strategy_id();
    let (orders, position) = {
        let cache = strategy.cache();
        let orders: Vec<ClientOrderId> = cache
            .orders_open(None, None, strategy_id.as_ref(), None, None)
            .iter()
            .filter(|order| {
                order.client_order_id() == entry || order.parent_order_id() == Some(entry)
            })
            .map(Order::client_order_id)
            .collect();
        let position = cache
            .positions_open(None, None, strategy_id.as_ref(), None, None)
            .into_iter()
            .find(|position| holds_open(&cache, position, entry));
        (orders, position)
    };

    if !orders.is_empty() {
        strategy.cancel_orders(orders, None, None)?;
    }

    if let Some(position) = position {
        let tags = Some(vec![Ustr::from(TIME_CLOSE_TAG)]);
        let reduce_only = venues::takes_reduce_only_and_post_only(position.instrument_id.venue);
        strategy.close_position(&position, None, tags, None, Some(reduce_only), None, None)?;
    }
    Ok(true)
}

/// Sets the time alert of each open trade again after a restart.
///
/// The alert is at the entry's creation plus the tagged limit, or now if that has passed. A
/// trade is open if either holds:
/// - Its entry is an open order of the strategy (as Nautilus' `reactivate_gtd_timers` walks
///   them).
/// - An open position of the strategy holds its fill, and no leg of it is filled whole.
///
/// # Errors
///
/// Returns an error if Nautilus refuses an alert.
pub fn arm_open_trades<S>(strategy: &mut S) -> anyhow::Result<()>
where
    S: Strategy + StrategyNative + DataActor + DataActorNative,
{
    let strategy_id = strategy.strategy_id();
    let open: Vec<(ClientOrderId, Timestamp)> = {
        let cache = strategy.cache();
        let unfilled = cache
            .orders_open(None, None, strategy_id.as_ref(), None, None)
            .into_iter()
            .map(|order| order.client_order_id());
        let filled = cache
            .positions_open(None, None, strategy_id.as_ref(), None, None)
            .into_iter()
            .flat_map(|position| {
                position
                    .client_order_ids()
                    .into_iter()
                    .filter(|&entry| holds_open(&cache, &position, entry))
                    .collect::<Vec<_>>()
            });
        let entries: BTreeSet<ClientOrderId> = unfilled.chain(filled).collect();
        entries
            .into_iter()
            .filter_map(|entry| {
                let order = cache.order(&entry)?;
                let limit = time_limit(&order)?;
                Some((entry, Timestamp::from(order.ts_init()) + limit))
            })
            .collect()
    };

    for (entry, at) in open {
        strategy
            .clock()
            .set_time_alert(&time_alert(entry), at, None, None)?;
    }
    Ok(())
}

/// Returns whether `order` is the close of a trade at its time limit (`on_time_event`).
#[must_use]
pub fn is_time_close(order: &OrderAny) -> bool {
    order
        .tags()
        .is_some_and(|tags| tags.contains(&Ustr::from(TIME_CLOSE_TAG)))
}

/// Returns whether `position` holds the trade of `entry` open (see the module doc).
///
/// It reads the position's fills and the legs' parent link, not the entry's order or
/// `Cache::position_for_order`. Nautilus purges a closed order with its index
/// (`purge_closed_orders`, a dataset run's a minute after it closes) unless an order linked to
/// it is still open. So a market entry with a time limit, which is linked to none, goes while
/// its position stays open. A bracket's filled entry stays while a leg is open. Live keeps
/// closed orders a week (`live::node`).
fn holds_open(cache: &CacheApi<'_>, position: &Position, entry: ClientOrderId) -> bool {
    let filled = position.client_order_ids();
    filled.contains(&entry)
        && !filled.iter().any(|id| {
            cache.order(id).is_some_and(|leg| {
                leg.parent_order_id() == Some(entry) && leg.status() == OrderStatus::Filled
            })
        })
}

/// Returns what `entry` risks, as tagged by a send at a stake (`Trade::send`).
///
/// Returns `None` for an order sent otherwise.
#[must_use]
pub fn entry_risk(entry: &OrderAny) -> Option<EntryRisk> {
    let tags = entry.tags()?;
    let tagged = |prefix: &str| {
        tags.iter()
            .find_map(|tag| tag.as_str().strip_prefix(prefix))
    };
    Some(EntryRisk {
        r: Money::from_str_exact(tagged(R_TAG)?).ok()?,
        multiple: Decimal::from_str(tagged(MULTIPLE_TAG)?).ok()?,
    })
}

/// Returns the expected net R of the decision `entry` was sent on (`Trade::expecting`).
///
/// Returns `None` for an order no decision sent.
#[must_use]
pub fn entry_expected_r(entry: &OrderAny) -> Option<R> {
    entry
        .tags()?
        .iter()
        .find_map(|tag| R::from_str(tag.as_str().strip_prefix(EXPECTED_R_TAG)?).ok())
}

/// Returns the instrument's latest quote in the cache when `entry` was sent (`Trade::send`).
///
/// Returns `None` for an order sent otherwise, or sent before the cache held a quote of it.
#[must_use]
pub fn entry_quote(entry: &OrderAny) -> Option<EntryQuote> {
    let tags = entry.tags()?;
    let tagged = |prefix: &str| {
        tags.iter()
            .find_map(|tag| Price::from_str(tag.as_str().strip_prefix(prefix)?).ok())
    };
    Some(EntryQuote {
        bid: tagged(BID_TAG)?,
        ask: tagged(ASK_TAG)?,
    })
}

fn time_limit(entry: &OrderAny) -> Option<SignedDuration> {
    entry
        .tags()?
        .iter()
        .find_map(|tag| SignedDuration::from_str(tag.as_str().strip_prefix(TIME_LIMIT_TAG)?).ok())
}

fn time_alert(entry: ClientOrderId) -> String {
    format!("{TIME_ALERT}{entry}")
}

#[cfg(test)]
mod tests {
    //! Sets up the module's seam for tests.
    //!
    //! A strategy is registered without a node. Its orders are read from the cache, its fills are
    //! played into the cache as the execution engine does, and its time events come from a virtual
    //! clock.

    use std::{cell::RefCell, rc::Rc};

    use ibapi::orders::OcaType;
    use nautilus_common::{
        cache::Cache,
        clock::{Clock, VirtualClock},
        timer::TimeEventCallback,
    };
    use nautilus_core::{UUID4, UnixNanos};
    use nautilus_interactive_brokers::{
        config::InteractiveBrokersInstrumentProviderConfig,
        execution::transform::nautilus_order_to_ib_order,
        providers::instruments::InteractiveBrokersInstrumentProvider,
    };
    use nautilus_model::{
        accounts::{AccountAny, MarginAccount},
        data::QuoteTick,
        enums::{AccountType, AssetClass, OmsType, OrderStatus, OrderType},
        events::{AccountState, OrderEventAny},
        identifiers::{
            AccountId, ClientId, PositionId, StrategyId, TradeId, TraderId, VenueOrderId,
        },
        instruments::{
            Cfd, CryptoPerpetual, InstrumentAny,
            stubs::{audusd_sim, btcusd_bybit},
        },
        orders::{builder::OrderTestBuilder, stubs::TestOrderEventStubs},
        types::{AccountBalance, Currency, Money},
    };
    use nautilus_portfolio::portfolio::Portfolio;
    use nautilus_trading::{
        nautilus_strategy,
        strategy::{StrategyConfig, StrategyCore},
    };
    use rstest::rstest;

    use super::*;
    use crate::{log_capture, strategy::conversions::Conversions};

    const STRATEGY: &str = "ORDERS-001";
    /// AUD/USD at Pepperstone, whose live broker takes reduce-only and post-only orders.
    const AUD: &str = "AUDUSD.PEPPERSTONE";
    /// AUD/USD on IDEALPRO, IB's venue, whose execution client takes neither.
    const IB_AUD: &str = "AUD/USD.IDEALPRO";
    const IC_AUD: &str = "AUDUSD.ICMARKETS";

    /// 2026-10-26T10:00:00Z.
    const NOW: u64 = 1_792_922_400_000_000_000;
    const MINUTE: u64 = 60_000_000_000;

    #[derive(Debug)]
    struct Probe {
        core: StrategyCore,
    }

    nautilus_strategy!(Probe);

    impl DataActor for Probe {}

    fn registered_on(
        cache: &Rc<RefCell<Cache>>,
        strategy: &str,
        now: u64,
    ) -> (Probe, Rc<RefCell<VirtualClock>>) {
        let mut probe = Probe {
            core: StrategyCore::new(StrategyConfig {
                strategy_id: Some(StrategyId::from(strategy)),
                order_id_tag: Some("001".to_string()),
                ..Default::default()
            }),
        };
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        clock.borrow_mut().advance_time(UnixNanos::from(now), true);
        clock
            .borrow_mut()
            .register_default_handler(TimeEventCallback::from(|_: TimeEvent| {}));
        let portfolio = Rc::new(RefCell::new(Portfolio::new(
            clock.clone(),
            cache.clone(),
            None,
        )));
        probe
            .core
            .register(
                TraderId::from("HELIX-001"),
                clock.clone(),
                cache.clone(),
                portfolio,
            )
            .unwrap();
        (probe, clock)
    }

    fn cache() -> Rc<RefCell<Cache>> {
        cache_holding("100000 USD")
    }

    fn cache_holding(balance: &str) -> Rc<RefCell<Cache>> {
        let cache = Rc::new(RefCell::new(Cache::default()));

        for aud in [aud(InstrumentId::from(AUD)), ib_aud()] {
            let account = AccountId::from(format!("{}-001", aud.id().venue).as_str());
            let mut cache = cache.borrow_mut();
            cache.add_instrument(aud).unwrap();
            cache.add_account(margin_account(account, balance)).unwrap();
        }
        cache
    }

    fn margin_account(account: AccountId, balance: &str) -> AccountAny {
        AccountAny::Margin(MarginAccount::new(margin_state(account, balance), true))
    }

    /// The cache keeps an execution client's account as its first reported state makes it
    /// (`Cache::update_account_state`).
    fn reported_margin_account(account: AccountId, balance: &str) -> AccountAny {
        AccountAny::from(margin_state(account, balance))
    }

    fn margin_state(account: AccountId, balance: &str) -> AccountState {
        let total = Money::from(balance);
        AccountState::new(
            account,
            AccountType::Margin,
            vec![AccountBalance::new(
                total,
                Money::new(0.0, total.currency),
                total,
            )],
            vec![],
            true,
            UUID4::new(),
            UnixNanos::default(),
            UnixNanos::default(),
            None,
        )
    }

    fn aud(id: InstrumentId) -> InstrumentAny {
        let pair = audusd_sim();
        InstrumentAny::Cfd(
            Cfd::builder()
                .instrument_id(id)
                .raw_symbol(id.symbol)
                .asset_class(AssetClass::FX)
                .base_currency(pair.base_currency)
                .quote_currency(pair.quote_currency)
                .price_precision(pair.price_precision)
                .size_precision(pair.size_precision)
                .price_increment(pair.price_increment)
                .size_increment(pair.size_increment)
                .maybe_lot_size(pair.lot_size)
                .maybe_min_quantity(pair.min_quantity)
                .maybe_max_quantity(pair.max_quantity)
                .margin_init(pair.margin_init)
                .margin_maint(pair.margin_maint)
                .maybe_tick_scheme(pair.tick_scheme)
                .ts_event(pair.ts_event)
                .ts_init(pair.ts_init)
                .build()
                .unwrap(),
        )
    }

    fn ib_aud() -> InstrumentAny {
        let mut pair = audusd_sim();
        pair.id = InstrumentId::from(IB_AUD);
        InstrumentAny::CurrencyPair(pair)
    }

    fn registered() -> (Probe, Rc<RefCell<VirtualClock>>) {
        registered_on(&cache(), STRATEGY, NOW)
    }

    fn id(s: &str) -> ClientOrderId {
        ClientOrderId::from(s)
    }

    fn ids(entry: &str) -> OrderIds {
        OrderIds {
            entry: id(entry),
            take_profit: id(&format!("{entry}-TP")),
            stop_loss: id(&format!("{entry}-SL")),
        }
    }

    fn decimal(s: &str) -> Decimal {
        s.parse().unwrap()
    }

    fn stake() -> Stake {
        Stake::new("0.5%".parse().unwrap())
    }

    fn unconverted() -> Rates {
        Conversions::default().rates()
    }

    fn equity() -> Money {
        Money::from("100000 USD")
    }

    fn buy(exits: Exits) -> Trade {
        Trade::new(
            InstrumentId::from(AUD),
            OrderSide::Buy,
            Price::from("0.70150"),
            decimal("0.00500"),
            exits,
        )
    }

    fn bracket(hours: i64) -> Exits {
        Exits {
            bracket: Some(Bracket {
                take_profit: Price::from("0.70700"),
                stop_loss: Price::from("0.69650"),
            }),
            time_limit: Some(SignedDuration::from_hours(hours)),
        }
    }

    fn held(hours: i64) -> Exits {
        Exits {
            bracket: None,
            time_limit: Some(SignedDuration::from_hours(hours)),
        }
    }

    fn accept(probe: &Probe, order: &str) {
        let cache = probe.cache_rc();
        let order = cache.borrow().order_owned(&id(order)).unwrap();
        let account = AccountId::from("SIM-001");

        for event in [
            TestOrderEventStubs::submitted(&order, account),
            TestOrderEventStubs::accepted(
                &order,
                account,
                VenueOrderId::from(order.client_order_id().as_str()),
            ),
        ] {
            cache.borrow_mut().update_order(&event).unwrap();
        }
    }

    fn fill(probe: &Probe, order: &str, position: &str, ts: u64, oms: OmsType) {
        fill_of(probe, order, None, position, ts, oms);
    }

    /// Fills `quantity` (all if none) of the accepted order into `position` at `ts`.
    fn fill_of(
        probe: &Probe,
        order: &str,
        quantity: Option<Quantity>,
        position: &str,
        ts: u64,
        oms: OmsType,
    ) {
        let cache = probe.cache_rc();
        let order = cache.borrow().order_owned(&id(order)).unwrap();
        let instrument = cache
            .borrow()
            .instrument(&order.instrument_id())
            .cloned()
            .unwrap();
        let filled = TestOrderEventStubs::filled(
            &order,
            &instrument,
            Some(TradeId::from(order.client_order_id().as_str())),
            Some(PositionId::from(position)),
            Some(Price::from("0.70000")),
            quantity,
            None,
            None,
            Some(UnixNanos::from(ts)),
            Some(AccountId::from("SIM-001")),
        );
        let OrderEventAny::Filled(event) = &filled else {
            panic!("not a fill");
        };
        let mut cache = cache.borrow_mut();
        cache.update_order(&filled).unwrap();
        let position = PositionId::from(position);
        cache
            .add_position_id(
                &position,
                &event.instrument_id.venue,
                &event.client_order_id,
                &event.strategy_id,
            )
            .unwrap();

        match cache.position(&position).map(|p| p.is_open()) {
            Some(true) => {
                cache.update_position_from_fill(position, event).unwrap();
            }
            _ => cache
                .add_position(&Position::new(&instrument, event.clone()), oms)
                .unwrap(),
        }
    }

    fn sent(probe: &mut Probe, entry: &str, trade: Trade) {
        trade.send_at(probe, stake(), equity(), ids(entry)).unwrap();
        accept(probe, entry);
        if trade.exits.bracket.is_some() {
            accept(probe, &format!("{entry}-TP"));
            accept(probe, &format!("{entry}-SL"));
        }
    }

    fn advance(probe: &mut Probe, clock: &Rc<RefCell<VirtualClock>>, to: u64) -> Vec<String> {
        let events = clock.borrow_mut().advance_time(UnixNanos::from(to), true);
        events
            .into_iter()
            .filter(|event| on_time_event(probe, event).unwrap())
            .map(|event| event.name.to_string())
            .collect()
    }

    fn closes(probe: &Probe) -> Vec<(OrderSide, Quantity, bool, bool)> {
        probe
            .cache()
            .orders(None, None, None, None, None)
            .into_iter()
            .filter(|order| !order.client_order_id().as_str().starts_with("T-"))
            .map(|order| {
                (
                    order.order_side(),
                    order.quantity(),
                    order.is_reduce_only(),
                    is_time_close(&order),
                )
            })
            .collect()
    }

    fn status(probe: &Probe, order: &str) -> OrderStatus {
        probe.cache().order(&id(order)).unwrap().status()
    }

    fn alert(clock: &Rc<RefCell<VirtualClock>>, entry: &str) -> Option<UnixNanos> {
        clock.borrow().next_time_ns(&time_alert(id(entry)))
    }

    fn close() -> (OrderSide, Quantity, bool, bool) {
        (OrderSide::Sell, Quantity::from(100_000), true, true)
    }

    /// A trade's legs are reduce-only and its take profit is post-only where the venue's live broker
    /// takes such orders.
    #[rstest]
    #[case::pepperstone(AUD, true, true)]
    #[case::ib(IB_AUD, false, false)]
    fn a_trade_with_both_exits_is_a_bracket_its_legs_on_them(
        #[case] instrument_id: &str,
        #[case] reduce_only: bool,
        #[case] post_only: bool,
    ) {
        let (mut probe, _) = registered();
        let trade = Trade {
            instrument_id: InstrumentId::from(instrument_id),
            ..buy(bracket(4))
        };

        trade
            .send_at(&mut probe, stake(), equity(), ids("T-1"))
            .unwrap();

        let cache = probe.cache();
        let order = |of: &str| cache.order(&id(of)).unwrap();
        let entry = order("T-1");
        assert_eq!(
            (entry.order_type(), entry.order_side(), entry.quantity()),
            (OrderType::Market, OrderSide::Buy, Quantity::from(100_000))
        );
        let take_profit = order("T-1-TP");
        assert_eq!(
            (
                take_profit.order_type(),
                take_profit.order_side(),
                take_profit.price(),
                take_profit.is_reduce_only(),
                take_profit.is_post_only(),
                take_profit.parent_order_id()
            ),
            (
                OrderType::Limit,
                OrderSide::Sell,
                Some(Price::from("0.70700")),
                reduce_only,
                post_only,
                Some(id("T-1"))
            )
        );
        let stop_loss = order("T-1-SL");
        assert_eq!(
            (
                stop_loss.order_type(),
                stop_loss.order_side(),
                stop_loss.trigger_price(),
                stop_loss.is_reduce_only(),
                stop_loss.is_post_only(),
                stop_loss.parent_order_id()
            ),
            (
                OrderType::StopMarket,
                OrderSide::Sell,
                Some(Price::from("0.69650")),
                reduce_only,
                false,
                Some(id("T-1"))
            )
        );
    }

    fn on_ib(trade: Trade) -> Trade {
        Trade {
            instrument_id: InstrumentId::from(IB_AUD),
            ..trade
        }
    }

    fn oca_at_ib(order: &OrderAny) -> (String, OcaType) {
        let provider = InteractiveBrokersInstrumentProvider::new(
            InteractiveBrokersInstrumentProviderConfig::default(),
        )
        .unwrap();
        let sent =
            nautilus_order_to_ib_order(order, &provider, 1, order.client_order_id().as_str())
                .unwrap();
        (sent.oca_group, sent.oca_type)
    }

    fn exits(probe: &Probe) -> Vec<OrderAny> {
        orders(probe)
            .into_iter()
            .filter(|order| order.parent_order_id().is_some())
            .collect()
    }

    /// IB links an API bracket's exits itself (paper, 2026-11-14 and 2026-11-16).
    ///
    /// It uses an OCA group named after the entry's permId. The group cancels the other exit when one
    /// fills. A trade on IB sends its exits in no OCA group of its own, with Nautilus' tags alone.
    #[rstest]
    fn a_trade_on_ib_sends_its_exits_in_no_oca_group_of_its_own() {
        let (mut probe, _) = registered();

        on_ib(buy(bracket(4)))
            .send_at(&mut probe, stake(), equity(), ids("T-1"))
            .unwrap();

        let sent: Vec<(String, OcaType)> = exits(&probe).iter().map(oca_at_ib).collect();
        let unlinked = (String::new(), OcaType::None);
        assert_eq!(sent, [unlinked.clone(), unlinked]);
        let tags = |of: &str| {
            probe
                .cache()
                .order(&id(of))
                .unwrap()
                .tags()
                .unwrap()
                .to_vec()
        };
        assert_eq!(tags("T-1-TP"), [Ustr::from("TAKE_PROFIT")]);
        assert_eq!(tags("T-1-SL"), [Ustr::from("STOP_LOSS")]);
    }

    /// IC, a cTrader broker, links a bracket's exits itself as protections on the position.
    #[rstest]
    fn a_trade_at_ic_tags_its_exits_as_nautilus_does() {
        let cache = cache();
        cache
            .borrow_mut()
            .add_instrument(aud(InstrumentId::from(IC_AUD)))
            .unwrap();
        let (mut probe, _) = registered_on(&cache, STRATEGY, NOW);
        let trade = Trade {
            instrument_id: InstrumentId::from(IC_AUD),
            ..buy(bracket(4))
        };

        trade
            .send_at(&mut probe, stake(), equity(), ids("T-1"))
            .unwrap();

        let tags = |of: &str| {
            probe
                .cache()
                .order(&id(of))
                .unwrap()
                .tags()
                .unwrap()
                .to_vec()
        };
        assert_eq!(tags("T-1-TP"), [Ustr::from("TAKE_PROFIT")]);
        assert_eq!(tags("T-1-SL"), [Ustr::from("STOP_LOSS")]);
    }

    #[rstest]
    fn a_trade_without_a_bracket_is_one_market_entry() {
        let (mut probe, _) = registered();

        buy(held(1))
            .send(&mut probe, stake(), unconverted())
            .unwrap();

        let cache = probe.cache();
        let orders = cache.orders(None, None, None, None, None);
        let [entry] = orders.as_slice() else {
            panic!("{orders:?}")
        };
        assert_eq!(
            (
                entry.order_type(),
                entry.order_side(),
                entry.quantity(),
                entry.is_reduce_only()
            ),
            (
                OrderType::Market,
                OrderSide::Buy,
                Quantity::from(100_000),
                false
            )
        );
    }

    fn orders(probe: &Probe) -> Vec<OrderAny> {
        probe.cache().orders(None, None, None, None, None)
    }

    fn entry_quantity(probe: &Probe) -> Quantity {
        let orders = orders(probe);
        let [entry] = orders.as_slice() else {
            panic!("{orders:?}")
        };
        entry.quantity()
    }

    #[rstest]
    fn a_trade_risks_its_stake_of_equity_over_its_one_r_rounded_down_to_its_size() {
        let (mut probe, _) = registered();
        let trade = Trade::new(
            InstrumentId::from(AUD),
            OrderSide::Buy,
            Price::from("0.70010"),
            decimal("0.00360"),
            held(1),
        );

        trade.send(&mut probe, stake(), unconverted()).unwrap();

        assert_eq!(entry_quantity(&probe), Quantity::from(138_888));
    }

    /// One R of 0.0043215 from 0.70000 is no whole count of ticks.
    #[rstest]
    #[case::buy(OrderSide::Buy)]
    #[case::sell(OrderSide::Sell)]
    fn a_trade_is_sized_at_its_stop_on_the_tick_away_from_its_price(#[case] side: OrderSide) {
        let (mut probe, _) = registered();
        let trade = Trade::new(
            InstrumentId::from(AUD),
            side,
            Price::from("0.70000"),
            decimal("0.0043215"),
            held(1),
        );

        trade.send(&mut probe, stake(), unconverted()).unwrap();

        assert_eq!(entry_quantity(&probe), Quantity::from(115_473));
    }

    #[rstest]
    fn a_trades_entry_is_tagged_with_its_r_in_money_and_its_stakes_multiple() {
        let (mut probe, _) = registered();

        sent(&mut probe, "T-1", buy(bracket(4)));

        let entry = probe.cache().order(&id("T-1")).unwrap();
        assert_eq!(
            entry_risk(&entry),
            Some(EntryRisk {
                r: Money::from("500 USD"),
                multiple: Decimal::ONE,
            })
        );
        assert_eq!(time_limit(&entry), Some(SignedDuration::from_hours(4)));
    }

    #[rstest]
    fn a_decisions_trade_tags_its_entry_with_its_expected_r_and_another_trade_does_not() {
        let (mut probe, _) = registered();

        sent(&mut probe, "T-1", buy(bracket(4)).expecting(R::new(0.42)));
        sent(&mut probe, "T-2", buy(bracket(4)));

        let decided = probe.cache().order(&id("T-1")).unwrap();
        let undecided = probe.cache().order(&id("T-2")).unwrap();
        assert_eq!(entry_expected_r(&decided), Some(R::new(0.42)));
        assert_eq!(entry_expected_r(&undecided), None);
    }

    /// The cache's latest AUD/USD quote at the second send bids 0.70140 and asks 0.70160, the earlier
    /// one gone stale.
    #[rstest]
    fn a_trades_entry_is_tagged_with_its_instruments_latest_quote_and_with_none_before_one() {
        let (mut probe, _) = registered();
        let cache = probe.cache_rc();
        let quoted = |bid: &str, ask: &str| {
            cache
                .borrow_mut()
                .add_quote(QuoteTick::new(
                    InstrumentId::from(AUD),
                    Price::from(bid),
                    Price::from(ask),
                    Quantity::from(1_000_000),
                    Quantity::from(1_000_000),
                    UnixNanos::from(NOW),
                    UnixNanos::from(NOW),
                ))
                .unwrap();
        };

        sent(&mut probe, "T-1", buy(bracket(4)));
        quoted("0.70120", "0.70130");
        quoted("0.70140", "0.70160");
        sent(&mut probe, "T-2", buy(held(4)));

        let unquoted = probe.cache().order(&id("T-1")).unwrap();
        let quoted = probe.cache().order(&id("T-2")).unwrap();
        assert_eq!(entry_quote(&unquoted), None);
        assert_eq!(
            entry_quote(&quoted),
            Some(EntryQuote {
                bid: Price::from("0.70140"),
                ask: Price::from("0.70160"),
            })
        );
    }

    #[rstest]
    fn a_trade_whose_size_rounds_to_none_sends_nothing_and_logs_why() {
        let name = "a_trade_whose_size_rounds_to_none_sends_nothing_and_logs_why";
        if !log_capture::alone(module_path!(), name) {
            return;
        }
        log_capture::capture(log::LevelFilter::Info);
        let (mut probe, clock) = registered_on(&cache_holding("0.50 USD"), STRATEGY, NOW);

        buy(bracket(4))
            .send(&mut probe, stake(), unconverted())
            .unwrap();

        assert_eq!(orders(&probe), []);
        assert_eq!(clock.borrow().timer_names(), Vec::<&str>::new());
        let lines = log_capture::lines();
        let line = lines
            .iter()
            .find(|line| line.starts_with("WARN") && line.contains(AUD))
            .unwrap_or_else(|| panic!("{lines:#?}"));

        for named in ["0.5% × 1", "0.50 USD"] {
            assert!(line.contains(named), "{named}: {line}");
        }
    }

    /// Pepperstone's account holds 100,000 EUR and no USD, AUD/USD's P&L currency.
    #[rstest]
    fn a_trade_without_equity_in_its_pnl_currency_sends_nothing_and_logs_why() {
        let name = "a_trade_without_equity_in_its_pnl_currency_sends_nothing_and_logs_why";
        if !log_capture::alone(module_path!(), name) {
            return;
        }
        log_capture::capture(log::LevelFilter::Info);
        let (mut probe, clock) = registered_on(&cache_holding("100000 EUR"), STRATEGY, NOW);

        buy(bracket(4))
            .send(&mut probe, stake(), unconverted())
            .unwrap();

        assert_eq!(orders(&probe), []);
        assert_eq!(clock.borrow().timer_names(), Vec::<&str>::new());
        let lines = log_capture::lines();
        assert!(
            lines.iter().any(|line| line.starts_with("ERROR")
                && line.contains(AUD)
                && line.contains("USD")),
            "{lines:#?}"
        );
    }

    /// No account of Pepperstone is cached yet, as before its execution client reports one.
    #[rstest]
    fn a_trade_on_an_account_holding_no_equity_sends_nothing_and_logs_why() {
        let name = "a_trade_on_an_account_holding_no_equity_sends_nothing_and_logs_why";
        if !log_capture::alone(module_path!(), name) {
            return;
        }
        log_capture::capture(log::LevelFilter::Info);
        let cache = Rc::new(RefCell::new(Cache::default()));
        cache
            .borrow_mut()
            .add_instrument(aud(InstrumentId::from(AUD)))
            .unwrap();
        let (mut probe, clock) = registered_on(&cache, STRATEGY, NOW);

        buy(bracket(4))
            .send(&mut probe, stake(), unconverted())
            .unwrap();

        assert_eq!(orders(&probe), []);
        assert_eq!(clock.borrow().timer_names(), Vec::<&str>::new());
        let lines = log_capture::lines();
        assert!(
            lines.iter().any(|line| line.starts_with("ERROR")
                && line.contains(AUD)
                && line.contains("of PEPPERSTONE")),
            "{lines:#?}"
        );
    }

    /// EUR/USD at Pepperstone, a CFD as AUD/USD is.
    const EURUSD: &str = "EURUSD.PEPPERSTONE";

    fn cache_converting() -> Rc<RefCell<Cache>> {
        let cache = cache_holding("100000 EUR");
        let InstrumentAny::Cfd(mut eurusd) = aud(InstrumentId::from(EURUSD)) else {
            panic!("Pepperstone's pairs are CFDs")
        };
        eurusd.base_currency = Some(Currency::EUR());
        cache
            .borrow_mut()
            .add_instrument(InstrumentAny::Cfd(eurusd))
            .unwrap();
        cache
    }

    fn through_eurusd() -> Rates {
        Conversions::new(vec![InstrumentId::from(EURUSD)]).rates()
    }

    /// The first EUR/USD quote has not come yet, as at a live start. The message names the venue whose
    /// rates it lacks, Pepperstone. No client is routed to Pepperstone, so the account is named as its
    /// venue's.
    #[rstest]
    fn a_trade_sent_before_its_pairs_first_quote_sends_nothing_and_logs_why() {
        let name = "a_trade_sent_before_its_pairs_first_quote_sends_nothing_and_logs_why";
        if !log_capture::alone(module_path!(), name) {
            return;
        }
        log_capture::capture(log::LevelFilter::Info);
        let (mut probe, clock) = registered_on(&cache_converting(), STRATEGY, NOW);

        buy(bracket(4))
            .send(&mut probe, stake(), through_eurusd())
            .unwrap();

        assert_eq!(orders(&probe), []);
        assert_eq!(clock.borrow().timer_names(), Vec::<&str>::new());
        let lines = log_capture::lines();
        let line = lines
            .iter()
            .find(|line| line.starts_with("ERROR") && line.contains(AUD))
            .unwrap_or_else(|| panic!("{lines:#?}"));
        let beside = line.replace(AUD, "").replace("of PEPPERSTONE", "");
        for named in ["EUR", "USD", "PEPPERSTONE"] {
            assert!(beside.contains(named), "{named}: {line}");
        }
    }

    /// IB's account is issued under IB, not IDEALPRO, the venue of the AUD/USD it trades.
    ///
    /// The cache registers it for IB's execution client, which is the default client the live node
    /// routes IDEALPRO's orders to. This is how Nautilus' risk engine picks an order's account.
    #[rstest]
    fn a_trade_is_sized_on_the_account_of_the_client_its_venue_routes_to() {
        let cache = Rc::new(RefCell::new(Cache::default()));
        let account = AccountId::from("IB-DU1234567");
        {
            let mut cache = cache.borrow_mut();
            cache.add_instrument(ib_aud()).unwrap();
            cache
                .add_account(margin_account(account, "200000 USD"))
                .unwrap();
            cache.add_client_account(ClientId::from("IB"), account);
            cache.set_default_client(ClientId::from("IB"));
        }
        let (mut probe, _) = registered_on(&cache, STRATEGY, NOW);
        let trade = Trade {
            instrument_id: InstrumentId::from(IB_AUD),
            ..buy(held(1))
        };

        trade.send(&mut probe, stake(), unconverted()).unwrap();

        assert_eq!(entry_quantity(&probe), Quantity::from(200_000));
    }

    fn holding_open_pnl(
        instrument: &InstrumentAny,
        client: &str,
        account: AccountAny,
    ) -> Rc<RefCell<Cache>> {
        let cache = Rc::new(RefCell::new(Cache::default()));
        let id = instrument.id();
        let order = OrderTestBuilder::new(OrderType::Market)
            .instrument_id(id)
            .side(OrderSide::Buy)
            .quantity(Quantity::from(1_000_000))
            .build();
        let filled = TestOrderEventStubs::filled(
            &order,
            instrument,
            Some(TradeId::from("OPEN-1")),
            Some(PositionId::from("OPEN-1")),
            Some(Price::from("0.70000")),
            None,
            None,
            None,
            Some(UnixNanos::from(NOW - MINUTE)),
            Some(account.id()),
        );
        let OrderEventAny::Filled(fill) = filled else {
            panic!("not a fill");
        };
        let mut held = cache.borrow_mut();
        held.add_instrument(instrument.clone()).unwrap();
        held.add_client_account(ClientId::from(client), account.id());
        held.add_client_route(ClientId::from(client), id.venue);
        held.add_account(account).unwrap();
        held.add_position_without_order(&Position::new(instrument, fill), OmsType::Netting)
            .unwrap();
        held.add_quote(QuoteTick::new(
            id,
            Price::from("0.72000"),
            Price::from("0.72010"),
            Quantity::from(1_000_000),
            Quantity::from(1_000_000),
            UnixNanos::from(NOW),
            UnixNanos::from(NOW),
        ))
        .unwrap();
        drop(held);
        cache
    }

    fn sized_from(cache: &Rc<RefCell<Cache>>, instrument_id: InstrumentId) -> Quantity {
        let (mut probe, _) = registered_on(cache, STRATEGY, NOW);
        let trade = Trade {
            instrument_id,
            ..buy(held(1))
        };
        trade.send(&mut probe, stake(), unconverted()).unwrap();
        entry_quantity(&probe)
    }

    /// IB reports its net liquidation as the balance, which holds the open P&L already. A cTrader
    /// broker reports its balance without open positions. A backtest simulates IB's account with a
    /// balance calculated from fills, holding no open P&L, whatever IB reports live.
    #[rstest]
    #[case::reported_by_ib(
        ib_aud(),
        "IB",
        reported_margin_account(AccountId::from("IB-DU1234567"), "200000 USD"),
        Quantity::from(200_000)
    )]
    #[case::reported_by_a_ctrader_broker(
        aud(InstrumentId::from(AUD)),
        "PEPPERSTONE",
        reported_margin_account(AccountId::from("PEPPERSTONE-001"), "200000 USD"),
        Quantity::from(220_000)
    )]
    #[case::simulated_for_ib(
        ib_aud(),
        "IDEALPRO",
        margin_account(AccountId::from("IDEALPRO-001"), "200000 USD"),
        Quantity::from(220_000)
    )]
    fn a_trade_is_sized_on_its_open_pnl_counted_once(
        #[case] instrument: InstrumentAny,
        #[case] client: &str,
        #[case] account: AccountAny,
        #[case] quantity: Quantity,
    ) {
        let cache = holding_open_pnl(&instrument, client, account);

        let sized = sized_from(&cache, instrument.id());

        assert_eq!(sized, quantity);
    }

    const IB_EURUSD: &str = "EUR/USD.IDEALPRO";

    fn through_ib_eurusd() -> Rates {
        Conversions::new(vec![InstrumentId::from(IB_EURUSD)]).rates()
    }

    fn defining_ib_eurusd(cache: &Rc<RefCell<Cache>>) {
        let mut pair = audusd_sim();
        pair.id = InstrumentId::from(IB_EURUSD);
        pair.base_currency = Currency::EUR();
        cache
            .borrow_mut()
            .add_instrument(InstrumentAny::CurrencyPair(pair))
            .unwrap();
    }

    /// An account without a base currency holds each currency apart.
    #[rstest]
    fn a_trade_on_an_account_without_a_base_currency_is_sized_on_each_currency_converted_and_summed()
     {
        let account = margin_account(AccountId::from("IDEALPRO-001"), "100000 EUR");
        let cache = holding_open_pnl(&ib_aud(), "IDEALPRO", account);
        defining_ib_eurusd(&cache);
        cache
            .borrow_mut()
            .add_quote(QuoteTick::new(
                InstrumentId::from(IB_EURUSD),
                Price::from("1.24990"),
                Price::from("1.25010"),
                Quantity::from(1),
                Quantity::from(1),
                UnixNanos::from(NOW),
                UnixNanos::from(NOW),
            ))
            .unwrap();
        let (mut probe, _) = registered_on(&cache, STRATEGY, NOW);
        let trade = Trade {
            instrument_id: InstrumentId::from(IB_AUD),
            ..buy(held(1))
        };

        trade
            .send(&mut probe, stake(), through_ib_eurusd())
            .unwrap();

        assert_eq!(entry_quantity(&probe), Quantity::from(145_000));
    }

    /// Nautilus' sizer is linear.
    ///
    /// An inverse instrument's P&L is no multiple of a distance in price.
    #[rstest]
    fn an_inverse_instrument_is_refused_naming_it() {
        let cache = cache();
        let btc: CryptoPerpetual = btcusd_bybit();
        let inverse = btc.id;
        cache
            .borrow_mut()
            .add_instrument(InstrumentAny::CryptoPerpetual(btc))
            .unwrap();
        let (probe, _) = registered_on(&cache, STRATEGY, NOW);

        let err = refuse_inverse(&probe, inverse).unwrap_err();

        assert!(
            err.to_string().contains(&inverse.to_string()) && err.to_string().contains("inverse"),
            "{err}"
        );
        refuse_inverse(&probe, InstrumentId::from(AUD)).unwrap();
    }

    #[rstest]
    fn a_trade_sent_at_an_equity_is_sized_on_it_not_on_the_accounts() {
        let (mut probe, _) = registered();

        buy(held(1))
            .send_at(&mut probe, stake(), Money::from("40000 USD"), ids("D0-L-E"))
            .unwrap();

        let entry = probe.cache().order(&id("D0-L-E")).unwrap();
        assert_eq!(entry.quantity(), Quantity::from(40_000));
        assert_eq!(
            entry_risk(&entry),
            Some(EntryRisk {
                r: Money::from("200 USD"),
                multiple: Decimal::ONE,
            })
        );
    }

    #[rstest]
    #[case::of_the_accounts_equity("100000 USD", 100_000, "500 USD")]
    #[case::of_too_little("0.50 USD", 0, "0 USD")]
    fn a_trades_size_and_its_r_are_those_it_is_sent_at(
        #[case] equity: &str,
        #[case] size: u32,
        #[case] r: &str,
    ) {
        let instrument = aud(InstrumentId::from(AUD));
        let trade = buy(held(1));

        let sized = trade
            .size(&instrument, stake(), Money::from(equity))
            .unwrap();
        let risked = trade.risk(&instrument, sized).unwrap();

        assert_eq!(sized, Quantity::from(size));
        assert_eq!(risked, Money::from(r));
    }

    /// A trade sent at 10:00 and held 4 hours has its alert at 14:00, not a nanosecond earlier.
    #[rstest]
    fn a_trades_time_limit_runs_from_its_send() {
        let (mut probe, clock) = registered();
        sent(&mut probe, "T-1", buy(bracket(4)));

        assert!(advance(&mut probe, &clock, NOW + 240 * MINUTE - 1).is_empty());
        assert_eq!(
            advance(&mut probe, &clock, NOW + 240 * MINUTE),
            ["TRADE-TIME:T-1"]
        );
    }

    #[rstest]
    fn a_trade_without_a_time_limit_has_no_alert() {
        let (mut probe, clock) = registered();
        let trade = buy(Exits {
            time_limit: None,
            ..bracket(1)
        });
        sent(&mut probe, "T-1", trade);

        assert!(advance(&mut probe, &clock, NOW + 1000 * 60 * MINUTE).is_empty());
    }

    #[rstest]
    fn another_time_event_is_not_the_modules() {
        let (mut probe, clock) = registered();
        clock
            .borrow_mut()
            .set_time_alert_ns("DECIDE", UnixNanos::from(NOW + MINUTE), None, None)
            .unwrap();

        assert!(advance(&mut probe, &clock, NOW + MINUTE).is_empty());
    }

    /// A trade is filled into its position on a hedging venue (Pepperstone) or a netting one (IB),
    /// with neither leg filled. The time close is reduce-only except on IB, whose execution client
    /// denies it.
    #[rstest]
    #[case::pepperstone(AUD, OmsType::Hedging, true)]
    #[case::ib(IB_AUD, OmsType::Netting, false)]
    fn at_its_time_an_open_trade_is_closed_and_its_legs_cancelled(
        #[case] instrument_id: &str,
        #[case] oms: OmsType,
        #[case] reduce_only: bool,
    ) {
        let (mut probe, clock) = registered();
        let trade = Trade {
            instrument_id: InstrumentId::from(instrument_id),
            ..buy(bracket(4))
        };
        sent(&mut probe, "T-1", trade);
        fill(&probe, "T-1", "P-1", NOW, oms);

        advance(&mut probe, &clock, NOW + 240 * MINUTE);

        assert_eq!(status(&probe, "T-1-TP"), OrderStatus::PendingCancel);
        assert_eq!(status(&probe, "T-1-SL"), OrderStatus::PendingCancel);
        assert_eq!(
            closes(&probe),
            [(OrderSide::Sell, Quantity::from(100_000), reduce_only, true)]
        );
    }

    /// A dataset run purges closed orders a minute after they close (Nautilus'
    /// `purge_closed_orders`).
    #[rstest]
    fn at_its_time_a_trade_its_filled_entry_purged_is_closed_and_its_legs_cancelled() {
        let (mut probe, clock) = registered();
        sent(&mut probe, "T-1", buy(bracket(4)));
        fill(&probe, "T-1", "P-1", NOW, OmsType::Hedging);
        probe
            .cache_rc()
            .borrow_mut()
            .purge_order(id("T-1"), false)
            .unwrap();

        advance(&mut probe, &clock, NOW + 240 * MINUTE);

        assert_eq!(status(&probe, "T-1-TP"), OrderStatus::PendingCancel);
        assert_eq!(status(&probe, "T-1-SL"), OrderStatus::PendingCancel);
        assert_eq!(closes(&probe), [close()]);
    }

    #[rstest]
    fn at_its_time_an_unfilled_entry_is_cancelled_and_nothing_closed() {
        let (mut probe, clock) = registered();
        sent(&mut probe, "T-1", buy(held(1)));

        advance(&mut probe, &clock, NOW + 60 * MINUTE);

        assert_eq!(status(&probe, "T-1"), OrderStatus::PendingCancel);
        assert_eq!(closes(&probe), []);
    }

    /// On a netting venue, two trades sent at 10:00 and 10:30 add into one 200,000 position.
    #[rstest]
    fn on_a_netting_venue_a_trades_time_closes_the_position_with_the_trades_it_holds() {
        let (mut probe, clock) = registered();
        sent(&mut probe, "T-1", buy(held(1)));
        fill(&probe, "T-1", "P-NET", NOW, OmsType::Netting);
        advance(&mut probe, &clock, NOW + 30 * MINUTE);
        sent(&mut probe, "T-2", buy(held(1)));
        fill(&probe, "T-2", "P-NET", NOW + 30 * MINUTE, OmsType::Netting);

        advance(&mut probe, &clock, NOW + 60 * MINUTE);
        let close = probe
            .cache()
            .orders(None, None, None, None, None)
            .into_iter()
            .find(is_time_close)
            .unwrap();
        assert_eq!(close.quantity(), Quantity::from(200_000));
        accept(&probe, close.client_order_id().as_str());
        fill(
            &probe,
            close.client_order_id().as_str(),
            "P-NET",
            NOW + 60 * MINUTE,
            OmsType::Netting,
        );
        advance(&mut probe, &clock, NOW + 90 * MINUTE);

        assert_eq!(
            closes(&probe),
            [(OrderSide::Sell, Quantity::from(200_000), true, true)]
        );
    }

    #[rstest]
    fn a_trade_its_leg_ended_is_not_closed_at_its_time() {
        let (mut probe, clock) = registered();
        sent(&mut probe, "T-1", buy(bracket(1)));
        fill(&probe, "T-1", "P-NET", NOW, OmsType::Netting);
        advance(&mut probe, &clock, NOW + 30 * MINUTE);
        sent(&mut probe, "T-2", buy(bracket(1)));
        fill(&probe, "T-2", "P-NET", NOW + 30 * MINUTE, OmsType::Netting);
        fill(
            &probe,
            "T-1-SL",
            "P-NET",
            NOW + 40 * MINUTE,
            OmsType::Netting,
        );

        advance(&mut probe, &clock, NOW + 60 * MINUTE);
        assert_eq!(closes(&probe), []);
        advance(&mut probe, &clock, NOW + 90 * MINUTE);
        assert_eq!(closes(&probe), [close()]);
    }

    #[rstest]
    fn a_trade_its_leg_partly_filled_is_closed_at_its_time() {
        let (mut probe, clock) = registered();
        sent(&mut probe, "T-1", buy(bracket(4)));
        fill(&probe, "T-1", "P-1", NOW, OmsType::Hedging);
        fill_of(
            &probe,
            "T-1-TP",
            Some(Quantity::from(40_000)),
            "P-1",
            NOW + 60 * MINUTE,
            OmsType::Hedging,
        );

        advance(&mut probe, &clock, NOW + 240 * MINUTE);

        assert_eq!(status(&probe, "T-1-TP"), OrderStatus::PendingCancel);
        assert_eq!(status(&probe, "T-1-SL"), OrderStatus::PendingCancel);
        assert_eq!(
            closes(&probe),
            [(OrderSide::Sell, Quantity::from(60_000), true, true)]
        );
    }

    #[rstest]
    fn a_trade_whose_position_closed_and_opened_again_is_not_closed_at_its_time() {
        let (mut probe, clock) = registered();
        sent(&mut probe, "T-1", buy(held(1)));
        fill(&probe, "T-1", "P-NET", NOW, OmsType::Netting);
        let sell = Trade {
            side: OrderSide::Sell,
            exits: Exits {
                time_limit: None,
                ..held(1)
            },
            ..buy(held(1))
        };
        sent(&mut probe, "T-2", sell);
        fill(&probe, "T-2", "P-NET", NOW + 20 * MINUTE, OmsType::Netting);
        advance(&mut probe, &clock, NOW + 30 * MINUTE);
        sent(&mut probe, "T-3", buy(held(1)));
        fill(&probe, "T-3", "P-NET", NOW + 30 * MINUTE, OmsType::Netting);

        assert_eq!(
            advance(&mut probe, &clock, NOW + 60 * MINUTE),
            ["TRADE-TIME:T-1"]
        );
        assert_eq!(closes(&probe), []);
    }

    fn before_a_restart(cache: &Rc<RefCell<Cache>>) {
        let (mut before, clock) = registered_on(cache, STRATEGY, NOW - 300 * MINUTE);
        sent(&mut before, "T-1", buy(bracket(4)));
        fill(&before, "T-1", "P-1", NOW - 300 * MINUTE, OmsType::Hedging);
        clock
            .borrow_mut()
            .advance_time(UnixNanos::from(NOW - 20 * MINUTE), true);
        sent(&mut before, "T-2", buy(held(4)));
        fill(&before, "T-2", "P-2", NOW - 19 * MINUTE, OmsType::Hedging);
    }

    /// A trade sent 20 minutes before the restart and filled a minute later is closed 3 hours 40
    /// minutes after the restart, which is 4 hours after its send.
    #[rstest]
    fn a_restart_sets_each_open_trades_time_again_from_its_send() {
        let cache = cache();
        before_a_restart(&cache);
        let (mut probe, clock) = registered_on(&cache, STRATEGY, NOW);

        arm_open_trades(&mut probe).unwrap();

        assert_eq!(alert(&clock, "T-1"), Some(UnixNanos::from(NOW)));
        assert_eq!(
            alert(&clock, "T-2"),
            Some(UnixNanos::from(NOW + 220 * MINUTE))
        );
    }

    #[rstest]
    fn a_trade_open_at_a_restart_is_closed_at_its_time() {
        let cache = cache();
        before_a_restart(&cache);
        let (mut probe, clock) = registered_on(&cache, STRATEGY, NOW);
        arm_open_trades(&mut probe).unwrap();

        advance(&mut probe, &clock, NOW);

        assert_eq!(closes(&probe), [close()]);
    }

    #[rstest]
    fn a_restart_sets_no_time_for_another_strategys_trade() {
        let cache = cache();
        before_a_restart(&cache);
        let (mut probe, clock) = registered_on(&cache, "OTHER-001", NOW);

        arm_open_trades(&mut probe).unwrap();

        assert_eq!(clock.borrow().timer_names(), Vec::<&str>::new());
    }

    #[rstest]
    fn a_restart_sets_no_time_for_a_trade_without_a_time_limit() {
        let cache = cache();
        let (mut before, _) = registered_on(&cache, STRATEGY, NOW - 20 * MINUTE);
        let trade = buy(Exits {
            time_limit: None,
            ..bracket(1)
        });
        sent(&mut before, "T-1", trade);
        fill(&before, "T-1", "P-1", NOW - 20 * MINUTE, OmsType::Hedging);
        let (mut probe, clock) = registered_on(&cache, STRATEGY, NOW);

        arm_open_trades(&mut probe).unwrap();

        assert_eq!(clock.borrow().timer_names(), Vec::<&str>::new());
    }

    #[rstest]
    fn a_restart_sets_the_time_of_each_trade_in_a_netting_position_again() {
        let cache = cache();
        let (mut before, clock) = registered_on(&cache, STRATEGY, NOW - 50 * MINUTE);
        sent(&mut before, "T-1", buy(bracket(4)));
        fill(&before, "T-1", "P-NET", NOW - 50 * MINUTE, OmsType::Netting);
        clock
            .borrow_mut()
            .advance_time(UnixNanos::from(NOW - 20 * MINUTE), true);
        sent(&mut before, "T-2", buy(bracket(4)));
        fill(&before, "T-2", "P-NET", NOW - 20 * MINUTE, OmsType::Netting);
        let (mut probe, clock) = registered_on(&cache, STRATEGY, NOW);

        arm_open_trades(&mut probe).unwrap();

        assert_eq!(
            alert(&clock, "T-1"),
            Some(UnixNanos::from(NOW + 190 * MINUTE))
        );
        assert_eq!(
            alert(&clock, "T-2"),
            Some(UnixNanos::from(NOW + 220 * MINUTE))
        );
    }

    #[rstest]
    fn a_restart_sets_no_time_for_a_trade_its_leg_ended() {
        let cache = cache();
        let (mut before, clock) = registered_on(&cache, STRATEGY, NOW - 50 * MINUTE);
        sent(&mut before, "T-1", buy(bracket(4)));
        fill(&before, "T-1", "P-NET", NOW - 50 * MINUTE, OmsType::Netting);
        clock
            .borrow_mut()
            .advance_time(UnixNanos::from(NOW - 20 * MINUTE), true);
        sent(&mut before, "T-2", buy(bracket(4)));
        fill(&before, "T-2", "P-NET", NOW - 20 * MINUTE, OmsType::Netting);
        fill(
            &before,
            "T-1-SL",
            "P-NET",
            NOW - 10 * MINUTE,
            OmsType::Netting,
        );
        let (mut probe, clock) = registered_on(&cache, STRATEGY, NOW);

        arm_open_trades(&mut probe).unwrap();

        assert_eq!(alert(&clock, "T-1"), None);
        assert_eq!(
            alert(&clock, "T-2"),
            Some(UnixNanos::from(NOW + 220 * MINUTE))
        );
    }

    #[rstest]
    fn a_restart_sets_the_time_of_a_trade_its_leg_partly_filled_again() {
        let cache = cache();
        let (mut before, _) = registered_on(&cache, STRATEGY, NOW - 20 * MINUTE);
        sent(&mut before, "T-1", buy(bracket(4)));
        fill(&before, "T-1", "P-1", NOW - 20 * MINUTE, OmsType::Hedging);
        fill_of(
            &before,
            "T-1-TP",
            Some(Quantity::from(40_000)),
            "P-1",
            NOW - 10 * MINUTE,
            OmsType::Hedging,
        );
        let (mut probe, clock) = registered_on(&cache, STRATEGY, NOW);

        arm_open_trades(&mut probe).unwrap();

        assert_eq!(
            alert(&clock, "T-1"),
            Some(UnixNanos::from(NOW + 220 * MINUTE))
        );
    }

    #[rstest]
    fn a_restart_sets_the_time_of_an_unfilled_entry_again() {
        let cache = cache();
        let (mut before, _) = registered_on(&cache, STRATEGY, NOW - 20 * MINUTE);
        sent(&mut before, "T-1", buy(bracket(4)));
        let (mut probe, clock) = registered_on(&cache, STRATEGY, NOW);

        arm_open_trades(&mut probe).unwrap();

        assert_eq!(
            alert(&clock, "T-1"),
            Some(UnixNanos::from(NOW + 220 * MINUTE))
        );
    }

    #[rstest]
    fn a_restart_sets_the_time_of_a_partly_filled_entry_again() {
        let cache = cache();
        let (mut before, _) = registered_on(&cache, STRATEGY, NOW - 20 * MINUTE);
        sent(&mut before, "T-1", buy(bracket(4)));
        fill_of(
            &before,
            "T-1",
            Some(Quantity::from(40_000)),
            "P-1",
            NOW - 20 * MINUTE,
            OmsType::Hedging,
        );
        let (mut probe, clock) = registered_on(&cache, STRATEGY, NOW);

        arm_open_trades(&mut probe).unwrap();

        assert_eq!(
            alert(&clock, "T-1"),
            Some(UnixNanos::from(NOW + 220 * MINUTE))
        );
    }

    #[rstest]
    fn a_restart_sets_no_time_for_a_trade_whose_position_closed_since() {
        let cache = cache();
        let (mut before, clock) = registered_on(&cache, STRATEGY, NOW - 90 * MINUTE);
        sent(&mut before, "T-1", buy(held(4)));
        fill(&before, "T-1", "P-NET", NOW - 90 * MINUTE, OmsType::Netting);
        let sell = Trade {
            side: OrderSide::Sell,
            exits: Exits {
                time_limit: None,
                ..held(1)
            },
            ..buy(held(1))
        };
        sent(&mut before, "T-2", sell);
        fill(&before, "T-2", "P-NET", NOW - 30 * MINUTE, OmsType::Netting);
        clock
            .borrow_mut()
            .advance_time(UnixNanos::from(NOW - 20 * MINUTE), true);
        sent(&mut before, "T-3", buy(held(4)));
        fill(&before, "T-3", "P-NET", NOW - 20 * MINUTE, OmsType::Netting);
        let (mut probe, clock) = registered_on(&cache, STRATEGY, NOW);

        arm_open_trades(&mut probe).unwrap();

        assert_eq!(alert(&clock, "T-1"), None);
        assert_eq!(
            alert(&clock, "T-3"),
            Some(UnixNanos::from(NOW + 220 * MINUTE))
        );
    }
}
