//! What IB's paper account does with a bracket exit already past the market when its entry fills
//! (`in_market_exits`). helix's bracket on EXS1.IBIS, one share, goes as IB's parent market order
//! with its stop and take profit as children IB holds until the parent fills. IB takes no
//! post-only or reduce-only order, so the legs are plain (`venues::takes_reduce_only_and_post_only`):
//!
//! - `a_long_whose_stop_is_above_the_bid`: the stop is 0.50 EUR or more above the bid.
//! - `a_long_whose_take_profit_is_below_the_bid`: the take profit is 0.50 EUR or more below the
//!   bid.
//!
//! The exits are on a 0.10 EUR grid, which is on Xetra's tick at any of its price bands (IB's own
//! tick, 0.0001, is not Xetra's: see `ib_restart.rs`). Each test prints every order and position
//! event, what the node holds once the entry has ended, then IB's EXS1 position, open orders and
//! completed orders, before the flatten. If the flatten's node leaves EXS1 held, as when it cannot
//! start, the test cancels the nodes' EXS1 orders and trades the position away on IB directly. It
//! asserts only that the account holds no EXS1 position or order at the start and at the end.
//!
//! Gated as `ib_restart.rs`, by `NAUTILUS_IB_RUN=1` and `NAUTILUS_IB_LIVE_ORDERS=1` in the shell,
//! and refused before any request unless `NAUTILUS_IB_ACCOUNT_ID` is a paper account (`DU...`).
//! Needs the paper gateway, Docker for Redis, and Xetra open:
//!
//! ```sh
//! NAUTILUS_IB_RUN=1 NAUTILUS_IB_LIVE_ORDERS=1 cargo test --test live ib_in_market_exits:: -- --test-threads=1 --nocapture
//! ```
//!
//! Client id 60 is the nodes', 61 the checks'.

use std::time::Duration;

use helix_trader::{live::Live, strategy::requirements::DataRequirements, venues::ib::IbAccount};
use ibapi::{Client, accounts::PositionUpdate, contracts::Contract, orders::Orders};
use jiff::SignedDuration;
use nautilus_common::logging::logger::LoggerConfig;
use nautilus_model::{data::BarType, identifiers::InstrumentId};
use rust_decimal::Decimal;

use crate::in_market_exits::{self, Case, Market, Run, Step};

const STEP_TEST: &str = "ib_in_market_exits::step";
const INSTRUMENT: &str = "EXS1.IBIS";
const SYMBOL: &str = "EXS1";
const NODE_CLIENT: u16 = 60;
const CHECK_CLIENT: i32 = 61;

fn market() -> Market {
    Market {
        instrument_id: InstrumentId::from(INSTRUMENT),
        rate: None,
        grid: Decimal::new(1, 1),
        into: Decimal::new(5, 1),
        one_r: Decimal::from(2),
    }
}

/// Returns the paper account if the test is opted in, reading the shell before `.env`, and claims
/// the process.
///
/// # Panics
///
/// Panics if the account is not a paper account.
fn opted_in(test: &str) -> Option<IbAccount> {
    let set = |name| std::env::var(name).is_ok_and(|value| value == "1");
    if !(set("NAUTILUS_IB_RUN") && set("NAUTILUS_IB_LIVE_ORDERS")) {
        println!(
            "{test}: skipped; set NAUTILUS_IB_RUN=1 and NAUTILUS_IB_LIVE_ORDERS=1 to place orders"
        );
        return None;
    }
    crate::claim_process(module_path!());
    dotenvy::dotenv().ok();
    let account: IbAccount = std::env::var("NAUTILUS_IB_ACCOUNT_ID")
        .expect("NAUTILUS_IB_ACCOUNT_ID, a paper account")
        .parse()
        .unwrap();
    assert!(
        account.to_string().starts_with("DU"),
        "the in-market exit probes run on a paper account (DU...) only"
    );
    Some(account)
}

#[tokio::test(flavor = "multi_thread")]
async fn step() {
    if !in_market_exits::stepping() {
        return;
    }
    let account = opted_in("step").expect("a step runs opted in");
    let requirements = DataRequirements {
        bar_types: vec![BarType::from(
            format!("{INSTRUMENT}-1-MINUTE-MID-INTERNAL").as_str(),
        )],
        ticks: vec![],
        custom: vec![],
        options: vec![],
        warmup: SignedDuration::from_mins(10),
    };
    let catalog = tempfile::tempdir().unwrap();

    let staging = tempfile::tempdir().unwrap();
    let live = |trader_id| Live {
        trader_id,
        venues: crate::venues(&[
            "--account",
            &account.to_string(),
            "--client-id",
            &NODE_CLIENT.to_string(),
        ]),
        logging: LoggerConfig::default(),
        catalog: catalog.path().to_path_buf(),
        recording: crate::recording(staging.path()),
    };
    in_market_exits::step(live, market(), &requirements).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_whose_stop_is_above_the_bid() {
    let Some(account) = opted_in("a_long_whose_stop_is_above_the_bid") else {
        return;
    };
    probe(&account, Case::StopAboveTheBid, "HELIXTEST-060").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_whose_take_profit_is_below_the_bid() {
    let Some(account) = opted_in("a_long_whose_take_profit_is_below_the_bid") else {
        return;
    };
    probe(&account, Case::TakeProfitBelowTheBid, "HELIXTEST-061").await;
}

async fn probe(account: &IbAccount, case: Case, trader: &'static str) {
    let start = at_ib(account, false).await.unwrap();
    assert_eq!(
        start.held(),
        (0.0, 0),
        "{SYMBOL} is not flat on the paper account: flatten it first\n{start:#?}"
    );
    let run = Run::new(STEP_TEST, trader);
    let send_finished = run.step(Step::Send(case));

    // Read without panicking, so that the flatten runs whatever the read does
    match at_ib(account, true).await {
        Ok(state) => println!("IB after the send: {state:#?}"),
        Err(e) => println!("IB could not be read after the send: {e:#}"),
    }
    let flatten_finished = run.step(Step::Flatten);
    let mut end = at_ib(account, false).await.unwrap();
    println!("IB after the flatten: {end:#?}");

    if end.held() != (0.0, 0) {
        flatten_at_ib(account, &end).await.unwrap();
        end = at_ib(account, false).await.unwrap();
        println!("IB after flattening on IB directly: {end:#?}");
    }
    assert_eq!(
        end.held(),
        (0.0, 0),
        "{SYMBOL} left open on the paper account"
    );
    assert!(send_finished, "the send did not finish");
    assert!(flatten_finished, "the flatten did not finish");
}

/// IB's EXS1 on the account: its position, its open orders and, if asked, its completed orders.
#[derive(Debug)]
struct AtIb {
    position: f64,
    open: Vec<String>,
    #[expect(dead_code, reason = "printed")]
    completed: Vec<String>,

    /// The ids of the open orders the nodes' client placed.
    nodes_orders: Vec<i32>,
}

impl AtIb {
    fn held(&self) -> (f64, usize) {
        (self.position, self.open.len())
    }
}

async fn at_ib(account: &IbAccount, completed: bool) -> anyhow::Result<AtIb> {
    let client = Client::connect("127.0.0.1:4002", CHECK_CLIENT).await?;
    let updates = client
        .positions()
        .await?
        .collect_until(Duration::from_secs(30), |updates| {
            matches!(updates.last(), Some(PositionUpdate::PositionEnd))
        })
        .await;
    anyhow::ensure!(
        matches!(updates.last(), Some(PositionUpdate::PositionEnd)),
        "no end of positions from IB: {updates:?}"
    );
    let position = updates
        .iter()
        .filter_map(|update| match update {
            PositionUpdate::Position(position)
                if position.account == account.to_string()
                    && position.contract.symbol == SYMBOL =>
            {
                Some(position.position)
            }
            _ => None,
        })
        .sum();
    let open_orders = client
        .all_open_orders()
        .await?
        .collect_for(Duration::from_secs(10))
        .await;
    let nodes_orders = open_orders
        .iter()
        .filter_map(|order| match order {
            Orders::OrderData(data)
                if data.contract.symbol == SYMBOL
                    && data.order.client_id == i32::from(NODE_CLIENT) =>
            {
                Some(data.order_id)
            }
            _ => None,
        })
        .collect();
    let open = described(&open_orders);
    let completed = if completed {
        described(
            &client
                .completed_orders(false)
                .await?
                .collect_for(Duration::from_secs(10))
                .await,
        )
    } else {
        vec![]
    };
    Ok(AtIb {
        position,
        open,
        completed,
        nodes_orders,
    })
}

/// Cancels the nodes' open EXS1 orders and trades the EXS1 position away at market, on IB directly,
/// for when the flatten step's node did not.
///
/// It connects as the nodes' client, since IB cancels an order only for the client that placed it.
async fn flatten_at_ib(account: &IbAccount, held: &AtIb) -> anyhow::Result<()> {
    let client = Client::connect("127.0.0.1:4002", i32::from(NODE_CLIENT)).await?;

    for &order_id in &held.nodes_orders {
        let answer = client
            .cancel_order(order_id, "")
            .await?
            .collect_for(Duration::from_secs(5))
            .await;
        println!("cancelled IB order {order_id} on IB directly: {answer:?}");
    }

    if held.position != 0.0 {
        let contract = Contract::stock(SYMBOL)
            .on_exchange("SMART")
            .primary("IBIS")
            .in_currency("EUR")
            .build();
        let order = client.order(&contract);
        let side = if held.position > 0.0 {
            order.sell(held.position)
        } else {
            order.buy(-held.position)
        };
        let order_id = side.market().account(account.to_string()).submit().await?;
        println!(
            "traded {} {SYMBOL} away at market on IB directly: IB order {order_id}",
            held.position
        );
    }

    // IB reports the trade and the cancels a moment later
    tokio::time::sleep(Duration::from_secs(10)).await;
    Ok(())
}

/// Returns the EXS1 orders among `orders`, each as a line.
fn described(orders: &[Orders]) -> Vec<String> {
    orders
        .iter()
        .filter_map(|order| match order {
            Orders::OrderData(data) if data.contract.symbol == SYMBOL => Some(format!(
                "IB order {} parent {} {:?} {} {} lmt={:?} aux={:?} status={:?} \
                 completed={:?} at {:?} reject={:?} warning={:?} ref={:?}",
                data.order_id,
                data.order.parent_id,
                data.order.action,
                data.order.total_quantity,
                data.order.order_type,
                data.order.limit_price,
                data.order.aux_price,
                data.order_state.status,
                data.order_state.completed_status,
                data.order_state.completed_time,
                data.order_state.reject_reason,
                data.order_state.warning_text,
                data.order.order_ref,
            )),
            _ => None,
        })
        .collect()
}
