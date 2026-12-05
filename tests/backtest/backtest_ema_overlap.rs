//! Tests that on simulated IC Markets the EMA's second cross opens a short beside the still-open
//! long. Each closes on its own 4-hour hold alert (`common::trades`). The moves are too small to
//! reach a stop loss (50 bps) or take profit (100 bps).
//!
//! The 32 USD risk budget over a stop about 3.10 USD away sizes each at 10 ounces.
//!
//! - 13:00 at 610.60: cross up, buy 10 at 610.65.
//! - 14:00 at 608.60: cross down, sell 10 at 608.55.
//! - 17:00: the long's hold sells at the bid 609.55, for -11.00.
//! - 18:00: the short's hold buys at the ask 607.65, for +9.00.
//!
//! On a netting venue the sell at 14:00 would have closed the long there.

use std::process::Command;

use helix_trader::{
    backtest::{Backtest, Commission},
    strategy::{Series, ema::EmaCross},
};
use jiff::SignedDuration;
use nautilus_model::{data::BarType, identifiers::InstrumentId, types::Money};
use rstest::rstest;

use crate::common::{self, ic, trades};

const LEVELS: [f64; 7] = [610.0, 608.0, 608.0, 608.0, 609.0, 607.0, 608.0];

#[rstest]
fn on_a_hedging_venue_overlapping_trades_are_two_positions_each_closed_by_its_hold() {
    let instrument_id = InstrumentId::from(ic::INSTRUMENT_ID);
    let mut quotes = trades::quotes(&LEVELS);
    for quote in &mut quotes {
        quote.instrument_id = instrument_id;
    }
    let end = trades::end(&LEVELS);
    let catalog = ic::catalog_of(quotes, trades::at("09:00"), end);
    let backtest = Backtest {
        start: trades::start(),
        end,
        balance: Money::from("10000 USD"),
        commission: Commission::PerOrder(Money::from("0 USD")),
        ..ic::backtest(&catalog)
    };
    let mut config = common::ema_config(1, 2, Some(common::session()));
    config.data.series = vec![Series::Bars(BarType::from(ic::HOUR_BARS))];
    config.trade.instruments[0].instrument_id = instrument_id;

    let result = backtest.run(EmaCross::new(config).unwrap()).unwrap().result;

    // Two brackets of 3 orders, two closes
    assert_eq!(result.total_orders, 8);
    assert_eq!(result.total_positions, 2);
    let pnl = &result.stats_pnls["USD"];
    assert_eq!(pnl["Max Loser"], -11.0);
    assert_eq!(pnl["Max Winner"], 9.0);
    assert_eq!(
        result.summary["account.ICMARKETS.balance.USD.total"],
        "9998.00 USD"
    );
}

/// Starting at 13:30 (between the 13:00 cross up and the 14:00 cross down) with `warmup = "3h30m"`
/// replays from 10:00 so the EMAs warm up, suppresses the 13:00 cross inside `[10:00, 13:30)`, and
/// takes only the 14:00 short (+9.00 USD).
#[rstest]
fn a_plain_backtest_warms_up_before_start_and_suppresses_warmup_crosses() {
    let instrument_id = InstrumentId::from(ic::INSTRUMENT_ID);
    let mut quotes = trades::quotes(&LEVELS);
    for quote in &mut quotes {
        quote.instrument_id = instrument_id;
    }
    let end = trades::end(&LEVELS);
    let catalog = ic::catalog_of(quotes, trades::at("09:00"), end);
    let start = trades::at("13:30");

    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("ema.toml");
    std::fs::write(
        &config,
        format!(
            r#"
            [data]
            series = [
                {{ data = "bars", instrument_id = "{id}", bar_spec = {{ step = 1, aggregation = "HOUR", price_type = "MID" }} }},
            ]
            warmup = "3h30m"
            session = {{ open = "09:00", close = "17:30", time_zone = "Europe/Berlin" }}

            [indicators.fast]
            period = 1

            [indicators.slow]
            period = 2

            [trade]
            instruments = [{{ instrument_id = "{id}" }}]
            risk = "0.32%"
            "#,
            id = ic::INSTRUMENT_ID,
        ),
    )
    .unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_helix-trader"))
        .args(["backtest", "ema", "--config"])
        .arg(&config)
        .arg("--catalog")
        .arg(catalog.path())
        .args(["--start", &start.to_string(), "--end", &end.to_string()])
        .args(["--balance", "10000 USD", "--commission", "0 USD"])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(output.status.success(), "{stdout}\n{stderr}");
    assert!(stdout.contains("Orders: 4\nPositions: 1\n"), "{stdout}");
    assert!(stdout.contains("10009.00 USD"), "{stdout}");
    assert!(!stdout.contains("Max Loser: -11"), "{stdout}");

    // Direct API check: `run_after_warmup` with `EmaCross::backtest` matches and trims returns.
    let mut ema_config = common::ema_config(1, 2, Some(common::session()));
    ema_config.data.series = vec![Series::Bars(BarType::from(ic::HOUR_BARS))];
    ema_config.trade.instruments[0].instrument_id = instrument_id;
    let backtest = Backtest {
        start,
        end,
        balance: Money::from("10000 USD"),
        commission: Commission::PerOrder(Money::from("0 USD")),
        ..ic::backtest(&catalog)
    };
    let outcome = backtest
        .run_after_warmup(
            EmaCross::backtest(ema_config, start).unwrap(),
            SignedDuration::from_mins(210),
        )
        .unwrap();
    assert_eq!(outcome.result.total_orders, 4);
    assert_eq!(outcome.result.total_positions, 1);
    assert_eq!(outcome.result.stats_pnls["USD"]["Max Winner"], 9.0);
}
