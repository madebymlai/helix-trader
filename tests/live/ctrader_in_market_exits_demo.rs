//! What a cTrader broker's demo does with a bracket exit already past the market when its entry
//! fills (`in_market_exits`). helix's bracket on XAU/USD, at gold's smallest quantity, goes as one
//! market order that carries its stop loss and take profit as the position's protections
//! (`crates/ctrader`):
//!
//! - `a_long_whose_stop_is_above_the_bid`: the stop is 3.00 or more above the bid.
//! - `a_long_whose_take_profit_is_below_the_bid`: the post-only take profit is 3.00 or more below
//!   the bid.
//!
//! Each prints every order and position event, what the node holds once the entry has ended, then
//! the broker's positions and open orders (a position's protections are its `-SL` and `-TP`
//! orders), before the flatten. It asserts only that the account is flat at the start and at the
//! end. EUR/USD's quotes are read for IC's account in EUR (see `ctrader_orders_demo.rs`).
//!
//! Needs what `ctrader_orders_demo.rs` needs, gold's market open and the demo account flat. The
//! tests trade the same account, so they run one at a time:
//!
//! ```sh
//! NAUTILUS_CTRADER_RUN=ic cargo test --test live ctrader_in_market_exits_demo:: -- --test-threads=1 --nocapture
//! ```

use std::{cell::RefCell, rc::Rc, time::Duration};

use ctrader::{CTraderExecutionClientConfig, CTraderExecutionClientFactory};
use helix_trader::{
    live::Live,
    strategy::{requirements::DataRequirements, warmup::Warmup},
};
use jiff::SignedDuration;
use nautilus_common::{
    cache::Cache, clock::VirtualClock, factories::ExecutionClientFactory,
    live::runner::replace_exec_event_sender, logging::logger::LoggerConfig,
    messages::ExecutionEvent,
};
use nautilus_model::{
    accounts::AccountAny, data::BarType, identifiers::TraderId, reports::ExecutionMassStatus,
};
use rust_decimal::Decimal;

use crate::{
    demo_broker::{DemoBroker, opted_in},
    in_market_exits::{self, Case, Market, Run, Step},
};

const STEP_TEST: &str = "ctrader_in_market_exits_demo::step";

fn market(broker: &DemoBroker) -> Market {
    Market {
        instrument_id: broker.gold(),
        rate: Some(broker.eurusd()),
        grid: Decimal::new(1, 2),
        into: Decimal::from(3),
        one_r: Decimal::from(10),
        observed: Duration::from_secs(30),
        trades: false,
    }
}

fn requirements(broker: &DemoBroker) -> DataRequirements {
    DataRequirements {
        bar_types: [broker.gold(), broker.eurusd()]
            .map(|id| BarType::from(format!("{id}-1-MINUTE-MID-INTERNAL").as_str()))
            .to_vec(),
        ticks: vec![],
        custom: vec![],
        options: vec![],
        warmup: SignedDuration::from_mins(2),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn step() {
    if !in_market_exits::stepping() {
        return;
    }
    let broker = opted_in("step", module_path!()).expect("a step runs opted in");
    let catalog = tempfile::tempdir().unwrap();

    let staging = tempfile::tempdir().unwrap();
    let requirements = requirements(broker);
    in_market_exits::step(market(broker), async |trader_id, probe| {
        let live = Live {
            trader_id,
            venues: crate::venues(&[]),
            logging: LoggerConfig::default(),
            catalog: catalog.path().to_path_buf(),
            recording: crate::recording(staging.path()),
        };
        Box::pin(live.run(&requirements, &Warmup::live(&requirements), probe, None)).await
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_whose_stop_is_above_the_bid() {
    let Some(broker) = opted_in("a_long_whose_stop_is_above_the_bid", module_path!()) else {
        return;
    };
    probe(broker, Case::StopAboveTheBid, "HELIXTEST-110").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_whose_take_profit_is_below_the_bid() {
    let Some(broker) = opted_in("a_long_whose_take_profit_is_below_the_bid", module_path!()) else {
        return;
    };
    probe(broker, Case::TakeProfitBelowTheBid, "HELIXTEST-111").await;
}

async fn probe(broker: &DemoBroker, case: Case, trader: &'static str) {
    let start = mass_status(broker).await.unwrap();
    assert_eq!(
        open(&start),
        (0, 0),
        "the demo account is not flat: flatten it first\n{start}"
    );
    let run = Run::with_flatten_step(STEP_TEST, trader);
    let send_finished = run.step(Step::Send(case));

    // Read without panicking, so that the flatten runs whatever the read does
    match mass_status(broker).await {
        Ok(status) => print_at_broker("after the send", &status),
        Err(e) => println!("the broker could not be read after the send: {e:#}"),
    }
    let flatten_finished = run.step(Step::Flatten);
    let end = mass_status(broker).await.unwrap();
    print_at_broker("at the end", &end);
    assert_eq!(open(&end), (0, 0), "the demo account is not flat");
    assert!(send_finished, "the send did not finish");
    assert!(flatten_finished, "the flatten did not finish");
}

/// Returns the open positions and open orders in `status`.
fn open(status: &ExecutionMassStatus) -> (usize, usize) {
    (
        status
            .position_reports()
            .values()
            .flatten()
            .filter(|r| !r.is_flat())
            .count(),
        status
            .order_reports()
            .values()
            .filter(|r| !r.order_status.is_closed())
            .count(),
    )
}

fn print_at_broker(when: &str, status: &ExecutionMassStatus) {
    let (positions, orders) = open(status);
    println!("the broker {when}: {positions} open positions, {orders} open orders");

    for report in status.position_reports().values().flatten() {
        if !report.is_flat() {
            println!("  {report}");
        }
    }

    for report in status.order_reports().values() {
        if !report.order_status.is_closed() {
            println!("  {report}");
        }
    }
}

/// Returns the broker's report of the account, as startup reconciliation reads it.
async fn mass_status(broker: &DemoBroker) -> anyhow::Result<ExecutionMassStatus> {
    let (tx, mut events) = tokio::sync::mpsc::unbounded_channel();
    replace_exec_event_sender(tx);
    let cache = Rc::new(RefCell::new(Cache::default()));
    let config = CTraderExecutionClientConfig::new(broker.connection(), vec![broker.gold()]);
    let factory = CTraderExecutionClientFactory::new(&config);
    let mut client = factory.create(
        TraderId::from("HELIXTEST-112"),
        factory.name(),
        &config,
        cache.clone().into(),
        Rc::new(RefCell::new(VirtualClock::new())),
    )?;
    client.start()?;
    let register = async {
        let event = tokio::time::timeout(Duration::from_secs(30), events.recv())
            .await
            .map_err(|_| anyhow::anyhow!("no account state within 30 s"))?
            .ok_or_else(|| anyhow::anyhow!("the execution events ended"))?;
        let ExecutionEvent::Account(state) = event else {
            anyhow::bail!("not an account state: {event:?}");
        };
        cache
            .borrow_mut()
            .add_account(AccountAny::from_events(std::slice::from_ref(&state))?)?;
        Ok(())
    };
    let (connected, registered) = tokio::join!(client.connect(), register);
    connected?;
    registered?;
    let status = client.generate_mass_status(Some(60)).await;
    client.disconnect().await?;
    status?.ok_or_else(|| anyhow::anyhow!("no mass status"))
}
