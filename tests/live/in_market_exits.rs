//! The probe of a bracket exit already past the market when its entry fills, shared by the brokers'
//! modules (`ctrader_in_market_exits_demo`, `ib_in_market_exits`).
//!
//! A model strategy's trade is sent as helix sends it live (`orders::Trade`): a market buy with its
//! stop loss and take profit, the legs reduce-only and the take profit post-only where the broker
//! takes such orders (`venues::takes_reduce_only_and_post_only`), and no time limit. It is sized at
//! the instrument's smallest quantity, with a fixed equity (`Trade::send_at`). One exit is already
//! through the bid when the bracket is sent (`Case`).
//!
//! Each step runs a node in a child process of the test binary, under the test's own trader (one
//! node per process, `main.rs`):
//!
//! 1. `Step::Send` sends the bracket on a flat instrument and records every order and position
//!    event until the market's `observed` after the entry has ended (filled, rejected, denied or
//!    canceled). It
//!    leaves the position as it is, so that the test reads it at the broker.
//! 2. `Step::Flatten` cancels every open order of the instrument and closes every open position of
//!    it, whatever the first step did or left.
//!
//! The test reads the account before, between and after the steps. It refuses to send unless the
//! account is flat, and asserts that it is flat at the end. It asserts nothing of what the venue did
//! with the exit: that is printed.

use std::{cell::Cell, path::PathBuf, process::Command, time::Duration};

use helix_trader::{
    strategy::{
        orders::{Bracket, Exits, OrderIds, Trade},
        risk::{Risk, Stake},
    },
    venues,
};
use nautilus_common::actor::DataActor;
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{QuoteTick, TradeTick},
    enums::OrderSide,
    events::{OrderEventAny, PositionEvent},
    identifiers::{InstrumentId, StrategyId, TraderId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    position::Position,
    types::{Money, Price},
};
use nautilus_trading::{
    nautilus_strategy,
    strategy::{Strategy, StrategyConfig, StrategyCore},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::common::cache::delete_trader;

const STEP: &str = "HELIX_IN_MARKET_EXIT_STEP";
const REPORT: &str = "HELIX_IN_MARKET_EXIT_REPORT";
const TRADER: &str = "HELIX_IN_MARKET_EXIT_TRADER";

/// How long the probe waits for its entry to end, from the send.
const ENTRY_WAIT: Duration = Duration::from_secs(90);

/// How long the flatten waits for the instrument to be flat before it acts again, and how often it
/// acts.
const FLATTEN_WAIT: Duration = Duration::from_secs(20);
const FLATTEN_TRIES: u32 = 3;

/// The stake the trade is sized at, and its fraction of equity.
const RISK: &str = "1%";
const FRACTION: Decimal = Decimal::from_parts(1, 0, 0, false, 2);

/// Which exit of a long is past the bid when the bracket is sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Case {
    /// The stop is `into` above the bid: a stop the price has passed. The trade's reference is one
    /// R above the stop and its take profit one R above that, as if the decision had been taken
    /// before the price fell.
    StopAboveTheBid,

    /// The take profit is `into` below the bid: a limit that would cross. The reference is one R
    /// below it and the stop one R below that, as if the price had risen since the decision.
    TakeProfitBelowTheBid,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Step {
    Send(Case),
    Flatten,
}

/// The instrument the probe trades on a broker, and how its exits are placed.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Market {
    pub(crate) instrument_id: InstrumentId,

    /// A pair whose quotes Nautilus' risk engine needs to convert the margin into the account's
    /// currency, if any (see `ctrader_orders_demo.rs`).
    pub(crate) rate: Option<InstrumentId>,

    /// The step the exits are rounded out to, a multiple of the venue's tick.
    pub(crate) grid: Decimal,

    /// How far the exit in the market is past the bid, at least.
    pub(crate) into: Decimal,

    /// One R in price.
    pub(crate) one_r: Decimal,

    /// How long the probe records after its entry has ended.
    pub(crate) observed: Duration,

    /// Whether the venue's trades are recorded too, from the send.
    pub(crate) trades: bool,
}

/// What a step recorded, written to `REPORT` when it finishes.
#[derive(Debug, Default, Serialize, Deserialize)]
struct Report {
    lines: Vec<String>,
    failures: Vec<String>,
    done: bool,
}

/// Returns whether this process is a step's child.
pub(crate) fn stepping() -> bool {
    std::env::var_os(STEP).is_some()
}

/// Runs the step the test asked for, if this process is a step's child, on the node `run` runs
/// the probe on until it stops.
///
/// # Panics
///
/// Panics if the node fails or does not stop within 5 minutes, or the step did not finish.
pub(crate) async fn step(
    market: Market,
    run: impl AsyncFnOnce(TraderId, Probe) -> anyhow::Result<()>,
) {
    let Ok(step) = std::env::var(STEP) else {
        return;
    };
    let step: Step = serde_json::from_str(&step).unwrap();
    let report = PathBuf::from(std::env::var(REPORT).unwrap());
    let trader_id = TraderId::from(std::env::var(TRADER).unwrap().as_str());
    let probe = Probe::new(step, market, report.clone());
    let ran = tokio::time::timeout(Duration::from_secs(300), Box::pin(run(trader_id, probe))).await;
    ran.expect("the node stops within 5 minutes").unwrap();
    let report: Report = serde_json::from_str(&std::fs::read_to_string(report).unwrap()).unwrap();
    assert!(report.failures.is_empty(), "{:#?}", report.failures);
    assert!(report.done, "the step did not finish");
}

/// The steps of one test, each run as a child process of the test binary.
///
/// Made `with_flatten_step`, it runs the flatten step when dropped after a send without one, as
/// when the test panics between them.
pub(crate) struct Run {
    /// The step's test, `<module>::step`.
    test: &'static str,
    trader: &'static str,
    report: tempfile::NamedTempFile,
    flatten_step: bool,
    sent: Cell<bool>,
    flattened: Cell<bool>,
}

impl Run {
    /// Returns the steps of a test whose node flattens the account (`Step::Flatten`).
    pub(crate) fn with_flatten_step(test: &'static str, trader: &'static str) -> Self {
        Self::new(test, trader, true)
    }

    /// Returns the steps of a test that flattens the account itself, not by a node.
    pub(crate) fn without_flatten_step(test: &'static str, trader: &'static str) -> Self {
        Self::new(test, trader, false)
    }

    fn new(test: &'static str, trader: &'static str, flatten_step: bool) -> Self {
        Self {
            test,
            trader,
            report: tempfile::NamedTempFile::new().unwrap(),
            flatten_step,
            sent: Cell::new(false),
            flattened: Cell::new(false),
        }
    }

    /// Runs `step`, which prints what it records, and returns whether it finished.
    pub(crate) fn step(&self, step: Step) -> bool {
        match step {
            Step::Send(_) => self.sent.set(true),
            Step::Flatten => self.flattened.set(true),
        }
        std::fs::write(self.report.path(), "").unwrap();
        let finished = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", self.test, "--nocapture"])
            .env(STEP, serde_json::to_string(&step).unwrap())
            .env(REPORT, self.report.path())
            .env(TRADER, self.trader)
            .status()
            .unwrap()
            .success();
        println!("step {step:?} finished: {finished}");
        finished
    }
}

impl Drop for Run {
    fn drop(&mut self) {
        if self.flatten_step && self.sent.get() && !self.flattened.get() {
            self.step(Step::Flatten);
        }
        let deleted = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(delete_trader(self.trader))
        });
        println!("deleted the Redis records of {}: {deleted:?}", self.trader);
    }
}

/// The strategy a step runs (see the module doc).
#[derive(Debug)]
pub(crate) struct Probe {
    core: StrategyCore,
    step: Step,
    market: Market,
    report_path: PathBuf,
    rate_known: bool,
    sent: Option<(OrderIds, UnixNanos)>,
    entry_ended: Option<UnixNanos>,
    flattened: Option<(u32, UnixNanos)>,
    report: Report,
}

impl Probe {
    fn new(step: Step, market: Market, report_path: PathBuf) -> Self {
        Self {
            core: StrategyCore::new(StrategyConfig {
                strategy_id: Some(StrategyId::from("IN_MARKET_EXIT-001")),
                order_id_tag: Some("001".to_string()),
                external_order_instrument_ids: Some(vec![market.instrument_id]),
                ..Default::default()
            }),
            step,
            market,
            report_path,
            rate_known: market.rate.is_none(),
            sent: None,
            entry_ended: None,
            flattened: None,
            report: Report::default(),
        }
    }

    fn note(&mut self, line: String) {
        println!("PROBE {line}");
        self.report.lines.push(line);
    }

    fn fail(&mut self, why: String) {
        println!("PROBE FAILURE {why}");
        self.report.failures.push(why);
    }

    fn finish(&mut self) -> anyhow::Result<()> {
        self.report.done = true;
        std::fs::write(&self.report_path, serde_json::to_string(&self.report)?)?;
        let pid = std::process::id().to_string();
        let status = Command::new("kill").args(["-INT", &pid]).status()?;
        anyhow::ensure!(status.success(), "SIGINT to {pid} failed");
        Ok(())
    }

    fn open_positions(&self) -> Vec<Position> {
        self.cache()
            .positions_open(None, Some(&self.market.instrument_id), None, None, None)
            .iter()
            .map(|position| (*position).clone())
            .collect()
    }

    fn live_orders(&self) -> Vec<OrderAny> {
        let cache = self.cache();
        let id = Some(&self.market.instrument_id);
        let mut orders: Vec<OrderAny> = cache
            .orders_open(None, id, None, None, None)
            .iter()
            .map(|order| (*order).clone())
            .collect();
        orders.extend(
            cache
                .orders_inflight(None, id, None, None, None)
                .iter()
                .map(|order| (*order).clone()),
        );
        orders
    }

    fn is_flat(&self) -> bool {
        self.open_positions().is_empty() && self.live_orders().is_empty()
    }

    fn note_state(&mut self, when: &str) {
        let positions = self.open_positions();
        let orders = self.live_orders();
        self.note(format!(
            "{when}: {} positions open, {} orders open or in flight",
            positions.len(),
            orders.len()
        ));

        for position in positions {
            self.note(format!(
                "  position {} {:?} qty={} avg_px_open={} orders={:?}",
                position.id,
                position.side,
                position.quantity,
                position.avg_px_open,
                position.client_order_ids(),
            ));
        }

        for order in orders {
            self.note(format!("  {}", described(&order)));
        }
    }

    fn note_orders(&mut self, ids: OrderIds) {
        for (leg, id) in [
            ("entry", ids.entry),
            ("stop loss", ids.stop_loss),
            ("take profit", ids.take_profit),
        ] {
            let order = self.cache().order(&id);
            let line = order.map_or_else(|| format!("{id} not in the cache"), |o| described(&o));
            self.note(format!("  {leg}: {line}"));
        }
    }

    /// Returns the trade of `case` from the `bid`, with its exits rounded out to the grid.
    fn trade(&self, instrument: &InstrumentAny, case: Case, bid: Decimal) -> (Trade, Bracket) {
        let Market {
            instrument_id,
            grid,
            into,
            one_r,
            ..
        } = self.market;
        let price = |value: Decimal| instrument.make_price_from_decimal(value);
        let (reference, take_profit, stop_loss) = match case {
            Case::StopAboveTheBid => {
                let stop = ((bid + into) / grid).ceil() * grid;
                (stop + one_r, stop + one_r + one_r, stop)
            }
            Case::TakeProfitBelowTheBid => {
                let take_profit = ((bid - into) / grid).floor() * grid;
                (
                    take_profit - one_r,
                    take_profit,
                    take_profit - one_r - one_r,
                )
            }
        };
        let bracket = Bracket {
            take_profit: price(take_profit),
            stop_loss: price(stop_loss),
        };
        let exits = Exits {
            bracket: Some(bracket),
            time_limit: None,
        };
        let trade = Trade::new(
            instrument_id,
            OrderSide::Buy,
            price(reference),
            one_r,
            exits,
        );
        (trade, bracket)
    }

    fn send(&mut self, case: Case, quote: &QuoteTick) -> anyhow::Result<()> {
        if !self.is_flat() {
            self.note_state("not flat");
            self.fail(format!(
                "{} not flat at the start",
                self.market.instrument_id
            ));
            return self.finish();
        }
        let instrument = self
            .cache()
            .instrument(&self.market.instrument_id)
            .ok_or_else(|| anyhow::anyhow!("{} not in the cache", self.market.instrument_id))?;
        let (trade, bracket) = self.trade(&instrument, case, quote.bid_price.as_decimal());

        // An equity whose stake over one R is the smallest quantity and half an increment, which
        // the sizer rounds down to the smallest quantity
        let increment = instrument.size_increment().as_decimal();
        let smallest = instrument
            .min_quantity()
            .map_or(increment, |quantity| quantity.as_decimal());
        let risked = (smallest + increment / Decimal::TWO)
            * instrument.multiplier().as_decimal()
            * self.market.one_r;
        let equity = Money::from_decimal_native(risked / FRACTION, instrument.cost_currency())?;
        let stake = Stake::new(RISK.parse::<Risk>().map_err(anyhow::Error::msg)?);
        let size = trade.size(&instrument, stake, equity)?;

        if size.as_decimal() != smallest {
            self.fail(format!(
                "sized {size}, not the smallest quantity {smallest}"
            ));
            return self.finish();
        }
        let ids = OrderIds {
            entry: self.order().generate_client_order_id(),
            take_profit: self.order().generate_client_order_id(),
            stop_loss: self.order().generate_client_order_id(),
        };
        self.note(format!(
            "sending {case:?} at bid {} ask {}: buy {size} {}, stop loss {} ({}), take profit {} \
             ({}), one R {}, orders {ids:?}, post-only and reduce-only legs: {}",
            quote.bid_price,
            quote.ask_price,
            self.market.instrument_id,
            bracket.stop_loss,
            relative(bracket.stop_loss, quote),
            bracket.take_profit,
            relative(bracket.take_profit, quote),
            self.market.one_r,
            venues::takes_reduce_only_and_post_only(self.market.instrument_id.venue),
        ));
        self.sent = Some((ids, quote.ts_init));
        trade.send_at(self, stake, equity, ids)
    }

    /// Ends the send once its entry has ended and `observed` has passed, or `ENTRY_WAIT` after the
    /// send.
    fn observe(&mut self, ids: OrderIds, sent_at: UnixNanos, now: UnixNanos) -> anyhow::Result<()> {
        let ended = self
            .cache()
            .order(&ids.entry)
            .is_some_and(|entry| entry.is_closed());

        if ended && self.entry_ended.is_none() {
            self.entry_ended = Some(now);
        }
        let since = |at: UnixNanos| Duration::from_nanos(now.as_u64().saturating_sub(at.as_u64()));

        match self.entry_ended {
            Some(at) if since(at) >= self.market.observed => self.note("observed".to_string()),
            None if since(sent_at) >= ENTRY_WAIT => {
                self.note(format!(
                    "the entry has not ended {ENTRY_WAIT:?} after the send"
                ));
            }
            _ => return Ok(()),
        }
        self.note_orders(ids);
        self.note_state("left at the end of the send");
        self.finish()
    }

    /// Cancels the instrument's open orders and closes its open positions, then again every
    /// `FLATTEN_WAIT` while any is left, `FLATTEN_TRIES` times in all.
    fn flatten(&mut self, now: UnixNanos) -> anyhow::Result<()> {
        if self.is_flat() {
            self.note_state("flat");
            return self.finish();
        }
        let tries = match self.flattened {
            None => 0,
            Some((tries, at))
                if now.as_u64().saturating_sub(at.as_u64()) >= nanos(FLATTEN_WAIT) =>
            {
                tries
            }
            Some(_) => return Ok(()),
        };

        if tries == FLATTEN_TRIES {
            self.note_state("not flat after the flatten");
            return self.finish();
        }
        self.flattened = Some((tries + 1, now));
        self.note_state("flattening");

        for order in self.live_orders() {
            self.cancel_order(order.client_order_id(), None, None)?;
        }
        let venue = self.market.instrument_id.venue;
        let reduce_only = venues::takes_reduce_only_and_post_only(venue);

        for position in self.open_positions() {
            self.close_position(&position, None, None, None, Some(reduce_only), None, None)?;
        }
        Ok(())
    }
}

fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).expect("a short duration")
}

/// Returns where `price` is against `quote`.
fn relative(price: Price, quote: &QuoteTick) -> String {
    let (bid, ask) = (quote.bid_price.as_decimal(), quote.ask_price.as_decimal());
    let price = price.as_decimal();
    if price > ask {
        format!("{} above the ask", price - ask)
    } else if price < bid {
        format!("{} below the bid", bid - price)
    } else {
        "inside the spread".to_string()
    }
}

fn described(order: &OrderAny) -> String {
    format!(
        "{} {:?} {:?} {} price={:?} trigger={:?} post_only={} reduce_only={} status={:?} \
         filled={} avg_px={:?} venue_order_id={:?}",
        order.client_order_id(),
        order.order_type(),
        order.order_side(),
        order.quantity(),
        order.price(),
        order.trigger_price(),
        order.is_post_only(),
        order.is_reduce_only(),
        order.status(),
        order.filled_qty(),
        order.avg_px(),
        order.venue_order_id(),
    )
}

fn position_event(event: &PositionEvent) -> String {
    match event {
        PositionEvent::PositionOpened(opened) => format!(
            "position opened {} {:?} qty={} at {} by {}",
            opened.position_id,
            opened.side,
            opened.quantity,
            opened.avg_px_open,
            opened.opening_order_id
        ),
        PositionEvent::PositionChanged(changed) => format!(
            "position changed {} {:?} qty={} last {} at {} avg_px_open={} avg_px_close={:?} \
             realized={:?}",
            changed.position_id,
            changed.side,
            changed.quantity,
            changed.last_qty,
            changed.last_px,
            changed.avg_px_open,
            changed.avg_px_close,
            changed.realized_pnl
        ),
        PositionEvent::PositionClosed(closed) => format!(
            "position closed {} by {:?} last {} at {} avg_px_open={} avg_px_close={:?} \
             realized={:?}",
            closed.position_id,
            closed.closing_order_id,
            closed.last_qty,
            closed.last_px,
            closed.avg_px_open,
            closed.avg_px_close,
            closed.realized_pnl
        ),
        PositionEvent::PositionAdjusted(adjusted) => format!("position adjusted {adjusted:?}"),
    }
}

nautilus_strategy!(Probe, {
    fn external_order_instrument_ids(&self) -> Option<Vec<InstrumentId>> {
        self.config().external_order_instrument_ids.clone()
    }

    fn on_order_event(&mut self, event: OrderEventAny) {
        self.note(format!("order event {event}"));
    }

    fn on_position_event(&mut self, event: PositionEvent) {
        self.note(position_event(&event));
    }
});

impl DataActor for Probe {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.note_state("start");

        if let Some(rate) = self.market.rate {
            self.subscribe_quotes(rate, None, None);
        }
        self.subscribe_quotes(self.market.instrument_id, None, None);

        if self.market.trades {
            self.subscribe_trades(self.market.instrument_id, None, None);
        }
        Ok(())
    }

    fn on_trade(&mut self, trade: &TradeTick) -> anyhow::Result<()> {
        if self.sent.is_some() && !self.report.done {
            self.note(format!(
                "trade {} at {}, ts_event {}",
                trade.size, trade.price, trade.ts_event
            ));
        }
        Ok(())
    }

    fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        if Some(quote.instrument_id) == self.market.rate {
            self.rate_known = true;
            return Ok(());
        }

        if self.report.done || !self.rate_known {
            return Ok(());
        }

        match (self.step, self.sent) {
            (Step::Send(case), None) => self.send(case, quote),
            (Step::Send(_), Some((ids, sent_at))) => self.observe(ids, sent_at, quote.ts_init),
            (Step::Flatten, _) => self.flatten(quote.ts_init),
        }
    }
}
