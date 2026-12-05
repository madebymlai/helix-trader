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
mod tests;
