//! Tests the binary's refusals of a command line before it runs anything. It refuses:
//! - a flag its subcommand does not take
//! - a required flag left out
//! - two flags that conflict
//! - a value it cannot read
//! - an unknown strategy
//! - a window, or a train's span, that does not end after its start
//! - a config it cannot load, an option series it cannot read among them
//! - a train for a strategy with no model
//! - a train of an option series whose products the catalog defines no option of on its
//!   underlying
//!
//! Each refusal exits non-zero and puts the flag or the facts in stderr ahead of clap's usage,
//! with no output and no catalog created.
//!
//! The binary runs in a directory of its own with no environment, as the flags fall back on the
//! environment, which `main` loads from `.env`.

use std::process::Command;

use nautilus_core::UnixNanos;
use nautilus_model::{
    enums::{AssetClass, OptionKind},
    identifiers::InstrumentId,
    instruments::{InstrumentAny, OptionContract},
    types::{Currency, Price, Quantity},
};
use nautilus_persistence::backend::parquet::catalog::ParquetDataCatalog;
use rstest::rstest;

const FILL_CATALOG: [&str; 8] = [
    "fill-catalog",
    "ema",
    "--config",
    "ema.toml",
    "--start",
    "2024-01-02",
    "--end",
    "2024-03-01T12:30:00Z",
];

const BACKTEST: [&str; 8] = [
    "backtest",
    "ema",
    "--config",
    "ema.toml",
    "--start",
    "2024-01-02",
    "--end",
    "2024-03-01T12:30:00Z",
];

const COSTS: [&str; 4] = ["--commission", "3 EUR", "--balance", "10000 EUR"];

const LIVE: [&str; 4] = ["live", "ema", "--config", "ema.toml"];

const TRAIN: [&str; 6] = [
    "train",
    "model_ema",
    "--config",
    "model_ema.toml",
    "--at",
    "2026-10-23",
];

const BAD_CONFIG: &str = r#"
[data]
series = []
warmup = "720h"

[trade]
instruments = [{ instrument_id = "ESM24.CME" }]
risk = "0.5%"
"#;

fn argv<'a>(parts: &[&[&'a str]]) -> Vec<&'a str> {
    parts.concat()
}

/// Joins each value to its flag, so that clap reads `-0.035 USD` or `-1s` as a value, not a flag.
#[rstest]
#[case::fill_catalog_given_an_ib_account(
    argv(&[&FILL_CATALOG, &["--account", "DU1234567"]]),
    &["--account"]
)]
#[case::fill_catalog_given_a_leverage(argv(&[&FILL_CATALOG, &["--leverage", "2"]]), &["--leverage"])]
#[case::a_backtest_without_a_commission(
    argv(&[&BACKTEST, &["--balance", "10000 EUR"]]),
    &["--commission", "--commission-rate", "--commission-per-quantity"]
)]
#[case::a_backtest_without_a_balance(
    argv(&[&BACKTEST, &["--commission", "3 EUR"]]),
    &["--balance"]
)]
#[case::a_backtest_given_an_amount_and_a_rate(
    argv(&[&BACKTEST, &COSTS, &["--commission-rate", "0.0005"]]),
    &["--commission <", "--commission-rate"]
)]
#[case::a_backtest_given_an_amount_and_an_amount_per_quantity(
    argv(&[&BACKTEST, &COSTS, &["--commission-per-quantity", "0.035 EUR"]]),
    &["--commission <", "--commission-per-quantity"]
)]
#[case::a_backtest_given_a_rate_and_an_amount_per_quantity(
    argv(&[
        &BACKTEST,
        &["--balance", "10000 EUR", "--commission-rate", "0.0005"],
        &["--commission-per-quantity", "0.035 EUR"],
    ]),
    &["--commission-rate", "--commission-per-quantity"]
)]
#[case::a_negative_commission_per_quantity(
    argv(&[&BACKTEST, &["--balance", "10000 EUR", "--commission-per-quantity=-0.035 USD"]]),
    &["--commission-per-quantity", "-0.035 USD"]
)]
#[case::a_commission_per_quantity_of_no_currency(
    argv(&[&BACKTEST, &["--balance", "10000 EUR", "--commission-per-quantity=0.035"]]),
    &["--commission-per-quantity", "0.035"]
)]
#[case::a_commission_per_quantity_of_no_amount(
    argv(&[&BACKTEST, &["--balance", "10000 EUR", "--commission-per-quantity=USD"]]),
    &["--commission-per-quantity", "USD"]
)]
#[case::a_commission_per_quantity_of_no_currency_nautilus_has(
    argv(&[&BACKTEST, &["--balance", "10000 EUR", "--commission-per-quantity=0.035 XYZ"]]),
    &["--commission-per-quantity", "0.035 XYZ"]
)]
#[case::a_commission_of_no_currency(
    argv(&[&BACKTEST, &["--commission", "3", "--balance", "10000 EUR"]]),
    &["--commission", "'3'"]
)]
#[case::a_commission_of_no_amount(
    argv(&[&BACKTEST, &["--commission", "EUR", "--balance", "10000 EUR"]]),
    &["--commission", "EUR"]
)]
#[case::a_commission_of_no_currency_nautilus_has(
    argv(&[&BACKTEST, &["--commission", "3 XYZ", "--balance", "10000 EUR"]]),
    &["--commission", "3 XYZ"]
)]
#[case::a_commission_in_words(
    argv(&[&BACKTEST, &["--commission", "three EUR", "--balance", "10000 EUR"]]),
    &["--commission", "three EUR"]
)]
#[case::a_balance_of_no_currency(
    argv(&[&BACKTEST, &["--commission", "3 EUR", "--balance", "3"]]),
    &["--balance", "'3'"]
)]
#[case::a_balance_of_no_amount(
    argv(&[&BACKTEST, &["--commission", "3 EUR", "--balance", "EUR"]]),
    &["--balance", "'EUR'"]
)]
#[case::a_balance_of_no_currency_nautilus_has(
    argv(&[&BACKTEST, &["--commission", "3 EUR", "--balance", "3 XYZ"]]),
    &["--balance", "3 XYZ"]
)]
#[case::a_balance_in_words(
    argv(&[&BACKTEST, &["--commission", "3 EUR", "--balance", "three EUR"]]),
    &["--balance", "three EUR"]
)]
#[case::a_negative_latency(argv(&[&BACKTEST, &COSTS, &["--latency=-1s"]]), &["--latency", "-1s"])]
#[case::a_latency_of_nothing(argv(&[&BACKTEST, &COSTS, &["--latency=0s"]]), &["--latency", "0s"])]
#[case::a_latency_of_no_unit(argv(&[&BACKTEST, &COSTS, &["--latency=150"]]), &["--latency", "150"])]
#[case::a_latency_in_words(argv(&[&BACKTEST, &COSTS, &["--latency=fast"]]), &["--latency", "fast"])]
#[case::a_trades_file_that_names_no_file(
    argv(&[&BACKTEST, &COSTS, &["--trades=out/.."]]),
    &["--trades", "out/.."]
)]
#[case::a_backtest_given_a_leverage(
    argv(&[&BACKTEST, &COSTS, &["--leverage", "10"]]),
    &["--leverage"]
)]
#[case::a_backtest_given_a_dataset_balance(
    argv(&[&BACKTEST, &COSTS, &["--dataset-balance", "10000000 EUR"]]),
    &["--dataset-balance"]
)]
#[case::a_trader_id_nautilus_refuses(
    argv(&[&LIVE, &["--trader-id", "HELIX"]]),
    &["--trader-id", "HELIX"]
)]
#[case::live_given_a_leverage(argv(&[&LIVE, &["--leverage", "10"]]), &["--leverage"])]
#[case::live_given_a_retrain_commission(
    argv(&[&LIVE, &["--retrain-commission", "3 USD"]]),
    &["--retrain-commission"]
)]
#[case::live_given_a_retrain_commission_rate(
    argv(&[&LIVE, &["--retrain-commission-rate", "0.00003"]]),
    &["--retrain-commission-rate"]
)]
#[case::live_given_a_retrain_commission_per_quantity(
    argv(&[&LIVE, &["--retrain-commission-per-quantity", "0.035 USD"]]),
    &["--retrain-commission-per-quantity"]
)]
#[case::live_given_a_retrain_balance(
    argv(&[&LIVE, &["--retrain-balance", "10000 USD"]]),
    &["--retrain-balance"]
)]
#[case::a_train_given_a_leverage(argv(&[&TRAIN, &["--leverage", "2"]]), &["--leverage"])]
#[case::a_train_given_a_commission(argv(&[&TRAIN, &["--commission", "3 EUR"]]), &["--commission"])]
#[case::a_train_given_a_commission_rate(
    argv(&[&TRAIN, &["--commission-rate", "0.00003"]]),
    &["--commission-rate"]
)]
#[case::a_train_given_a_commission_per_quantity(
    argv(&[&TRAIN, &["--commission-per-quantity", "0.035 USD"]]),
    &["--commission-per-quantity"]
)]
#[case::a_train_given_a_balance(argv(&[&TRAIN, &["--balance", "10000 USD"]]), &["--balance"])]
#[case::a_train_without_its_time(argv(&[&TRAIN[..4]]), &["--at"])]
#[case::a_train_given_a_time_and_a_span(
    argv(&[&TRAIN, &["--from", "2026-10-21", "--to", "2026-10-23"]]),
    &["--at", "--from"]
)]
#[case::a_train_over_a_span_without_its_end(
    argv(&[&TRAIN[..4], &["--from", "2026-10-21"]]),
    &["--to"]
)]
#[case::a_train_over_a_span_without_its_start(
    argv(&[&TRAIN[..4], &["--to", "2026-10-23"]]),
    &["--from"]
)]
#[case::a_train_over_a_span_ending_before_it_starts(
    argv(&[&TRAIN[..4], &["--from", "2026-10-23", "--to", "2026-10-21"]]),
    &["2026-10-23T00:00:00Z", "2026-10-21T00:00:00Z"]
)]
#[case::fill_catalog_without_a_strategy(
    argv(&[&FILL_CATALOG[..1], &FILL_CATALOG[2..]]),
    &["<STRATEGY>"]
)]
#[case::a_backtest_without_a_strategy(
    argv(&[&BACKTEST[..1], &BACKTEST[2..], &COSTS]),
    &["<STRATEGY>"]
)]
#[case::live_without_a_strategy(argv(&[&LIVE[..1], &LIVE[2..]]), &["<STRATEGY>"])]
#[case::a_train_without_a_strategy(argv(&[&TRAIN[..1], &TRAIN[2..]]), &["<STRATEGY>"])]
#[case::fill_catalog_of_a_strategy_unknown(
    argv(&[&FILL_CATALOG[..1], &["EMA_CROSS"], &FILL_CATALOG[2..]]),
    &["EMA_CROSS"]
)]
#[case::a_backtest_of_a_strategy_unknown(
    argv(&[&BACKTEST[..1], &["EMA_CROSS"], &BACKTEST[2..], &COSTS]),
    &["EMA_CROSS"]
)]
#[case::live_of_a_strategy_unknown(argv(&[&LIVE[..1], &["EMA_CROSS"], &LIVE[2..]]), &["EMA_CROSS"])]
#[case::a_train_of_a_strategy_unknown(
    argv(&[&TRAIN[..1], &["EMA_CROSS"], &TRAIN[2..]]),
    &["EMA_CROSS"]
)]
#[case::a_fill_starting_after_its_end(
    argv(&[&FILL_CATALOG[..5], &["2024-03-02"], &FILL_CATALOG[6..]]),
    &["2024-03-02T00:00:00Z", "2024-03-01T12:30:00Z"]
)]
#[case::a_fill_starting_at_its_end(
    argv(&[&FILL_CATALOG[..5], &["2024-03-01T12:30:00Z"], &FILL_CATALOG[6..]]),
    &["2024-03-01T12:30:00Z"]
)]
#[case::a_backtest_starting_after_its_end(
    argv(&[&BACKTEST[..5], &["2024-03-02"], &BACKTEST[6..], &COSTS]),
    &["2024-03-02T00:00:00Z", "2024-03-01T12:30:00Z"]
)]
#[case::a_config_the_strategy_cannot_load(
    argv(&[&FILL_CATALOG[..3], &["bad.toml"], &FILL_CATALOG[4..]]),
    &["bad.toml", "data.series"]
)]
#[case::a_config_missing(
    argv(&[&FILL_CATALOG[..3], &["missing.toml"], &FILL_CATALOG[4..]]),
    &["missing.toml"]
)]
#[case::a_train_of_a_strategy_with_no_model(
    argv(&[&TRAIN[..1], &["ema"], &TRAIN[2..]]),
    &[" ema "]
)]
fn the_binary_refuses_a_command_line_naming_why_and_runs_nothing(
    #[case] argv: Vec<&str>,
    #[case] named: &[&str],
) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("bad.toml"), BAD_CONFIG).unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_helix-trader"))
        .env_clear()
        .current_dir(dir.path())
        .args(&argv)
        .output()
        .unwrap();

    let (stdout, stderr) = (
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    assert!(!output.status.success(), "{stdout}{stderr}");

    // Clap follows its refusal with the usage, which lists every flag
    let refusal = stderr.split("\nUsage:").next().unwrap();
    for part in named {
        assert!(refusal.contains(part), "{part}: {stderr}");
    }
    assert_eq!(stdout, "");
    assert!(!dir.path().join("catalog").exists());
}

/// The EMA crossover's config, reading its hourly bars and `entry`, an option series.
fn reading_options(entry: &str) -> String {
    format!(
        r#"
[data]
series = [
  {{ data = "bars", instrument_id = "XAUUSD.ICMARKETS", bar_spec = {{ step = 1, aggregation = "HOUR", price_type = "MID" }} }},
  {entry},
]
warmup = "72h"

[indicators.fast]
period = 10

[indicators.slow]
period = 30

[trade]
instruments = [{{ instrument_id = "XAUUSD.ICMARKETS" }}]
risk = "0.5%"
"#
    )
}

const GOLD_OPTIONS: &str =
    r#"{ data = "trades", option_underlying = "GC.GLBX", products = ["OG", "OG1"], expiries = 2 }"#;

/// Each entry is the series `GOLD_OPTIONS` changed in one key. A key of another kind of series is
/// refused beside `option_underlying` as a key foreign to a kind is. The crossover reads its bars
/// alone, so it reads no option series.
#[rstest]
#[case::an_empty_list_of_products(
    GOLD_OPTIONS.replace(r#"["OG", "OG1"]"#, "[]"),
    &["GC.GLBX", "products"]
)]
#[case::no_products(GOLD_OPTIONS.replace(r#"products = ["OG", "OG1"], "#, ""), &["GC.GLBX", "products"])]
#[case::a_product_listed_twice(
    GOLD_OPTIONS.replace(r#"["OG", "OG1"]"#, r#"["OG", "OG1", "OG"]"#),
    &["GC.GLBX", "OG", "products[2]"]
)]
#[case::zero_expiries(GOLD_OPTIONS.replace("expiries = 2", "expiries = 0"), &["GC.GLBX", "expiries"])]
#[case::no_expiries(GOLD_OPTIONS.replace(", expiries = 2", ""), &["GC.GLBX", "expiries"])]
#[case::a_bar_spec(
    GOLD_OPTIONS.replace(" }", r#", bar_spec = { step = 1, aggregation = "HOUR", price_type = "LAST" } }"#),
    &["GC.GLBX", "bar_spec"]
)]
#[case::a_from(
    GOLD_OPTIONS.replace(" }", r#", from = { step = 1, aggregation = "MINUTE", aggregation_source = "EXTERNAL" } }"#),
    &["GC.GLBX", "from"]
)]
#[case::an_instrument_id(
    GOLD_OPTIONS.replace(" }", r#", instrument_id = "GCZ26.GLBX" }"#),
    &["GC.GLBX", "instrument_id"]
)]
#[case::an_identifier(GOLD_OPTIONS.replace(" }", r#", identifier = "OG" }"#), &["GC.GLBX", "identifier"])]
#[case::metadata(
    GOLD_OPTIONS.replace(" }", r#", metadata = { source = "options" } }"#),
    &["GC.GLBX", "metadata"]
)]
#[case::products_without_an_option_underlying(
    GOLD_OPTIONS.replace(r#"option_underlying = "GC.GLBX""#, r#"instrument_id = "GCZ26.GLBX""#),
    &["option_underlying", "products"]
)]
#[case::a_data_kind_its_venue_serves_no_options_as(
    GOLD_OPTIONS.replace(r#""trades""#, r#""quotes""#),
    &["data.series[1]", "GLBX", "TradeTick", "QuoteTick"]
)]
#[case::a_venue_serving_no_options(
    GOLD_OPTIONS.replace("GC.GLBX", "SPY.ARCA"),
    &["data.series[1]", "ARCA", "GLBX", "OPRA"]
)]
#[case::an_option_series_no_feature_reads(
    GOLD_OPTIONS.to_string(),
    &["data.series[1]", "does not read", "TradeTick of the options on GC.GLBX of OG, OG1"]
)]
fn the_binary_refuses_an_option_series_it_cannot_read_naming_its_entry(
    #[case] entry: String,
    #[case] named: &[&str],
) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("ema.toml"), reading_options(&entry)).unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_helix-trader"))
        .env_clear()
        .current_dir(dir.path())
        .args(argv(&[&BACKTEST, &COSTS]))
        .output()
        .unwrap();

    let (stdout, stderr) = (
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    assert!(!output.status.success(), "{stdout}{stderr}");
    for part in named.iter().chain(&["ema.toml"]) {
        assert!(stderr.contains(part), "{part}: {stderr}");
    }
    assert_eq!(stdout, "");
    assert!(!dir.path().join("catalog").exists());
}

/// The option flow's config (`config/model_option_flow.toml`), reading gold's options of `products`.
fn option_flow_reading(products: &str) -> String {
    format!(
        r#"
[data]
series = [
  {{ data = "bars", instrument_id = "XAUUSD.ICMARKETS", bar_spec = {{ step = 1, aggregation = "HOUR", price_type = "MID" }} }},
  {{ data = "trades", instrument_id = "GC.GLBX" }},
  {{ data = "trades", option_underlying = "GC.GLBX", products = {products}, expiries = 2 }},
]
warmup = "48h"

[indicators.flow]
window = "24h"

[trade]
instruments = [{{ instrument_id = "XAUUSD.ICMARKETS" }}]
risk = "0.5%"

[model]
decision = {{ every = "1h" }}
target = {{ limit = "30m", atr = {{ period = 1 }} }}
retrain = "24h"
window = "48h"
calibration = "12h"
margins = {{ long = "0.03R" }}
min_rows = 1
learner = {{ kind = "fake" }}
dataset = {{ commission = {{ rate = "0.00003" }}, balance = "10000 USD" }}
"#
    )
}

/// An option as Nautilus' Databento decoder gives it, on `underlying`.
fn defined_option(id: &str, underlying: &str) -> InstrumentAny {
    let id = InstrumentId::from(id);
    let listed = UnixNanos::from(1_795_564_800_000_000_000);
    InstrumentAny::OptionContract(
        OptionContract::builder()
            .instrument_id(id)
            .raw_symbol(id.symbol)
            .asset_class(AssetClass::Commodity)
            .underlying(underlying.into())
            .option_kind(OptionKind::Put)
            .strike_price(Price::from("3500.00"))
            .strike_currency(Currency::USD())
            .quote_currency(Currency::USD())
            .settlement_currency(Currency::USD())
            .activation_ns(UnixNanos::default())
            .expiration_ns(UnixNanos::from(1_798_482_600_000_000_000))
            .price_precision(2)
            .price_increment(Price::from("0.10"))
            .multiplier(Quantity::from(100))
            .lot_size(Quantity::from(1))
            .ts_event(listed)
            .ts_init(listed)
            .build()
            .unwrap(),
    )
}

/// The catalog defines OG's 3500 put of January 2027, on GC's February future, and silver's SO
/// 30 put, on SIH27, both known from 25 November 2026, beside IC's gold, the traded instrument,
/// over the two days before 27 November. Training on 27 November builds the dataset, which
/// refuses the series before replaying anything, naming it, the product and the underlyings.
#[rstest]
#[case::a_product_no_definition_names(r#"["OG", "OGX"]"#, &["OGX", "GLBX"])]
#[case::a_product_on_another_underlying(r#"["OG", "SO"]"#, &["SO", "SIH27.GLBX", "GC.GLBX"])]
fn the_binary_refuses_to_train_an_option_series_whose_products_are_not_on_its_underlying(
    #[case] products: &str,
    #[case] named: &[&str],
) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("flow.toml"), option_flow_reading(products)).unwrap();
    std::fs::create_dir(dir.path().join("catalog")).unwrap();
    let quote = |time: &str| crate::common::ic::quote(time.parse().unwrap(), "4000.00", "4000.20");
    crate::common::ic::store(
        &dir.path().join("catalog"),
        vec![quote("2026-11-25T00:00:30Z"), quote("2026-11-26T23:59:30Z")],
        "2026-11-25T00:00:00Z".parse().unwrap(),
        "2026-11-27T00:00:00Z".parse().unwrap(),
    );
    ParquetDataCatalog::new(&dir.path().join("catalog"), None, None, None, None)
        .write_instruments(vec![
            defined_option("OGF27 P3500.GLBX", "GCG27"),
            defined_option("SOF27 P30.GLBX", "SIH27"),
        ])
        .unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_helix-trader"))
        .env_clear()
        .current_dir(dir.path())
        .args([
            "train",
            "model_option_flow",
            "--config",
            "flow.toml",
            "--at",
            "2026-11-27",
        ])
        .output()
        .unwrap();

    let (stdout, stderr) = (
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    assert!(!output.status.success(), "{stdout}{stderr}");
    let series = format!(
        "TradeTick of the options on GC.GLBX of {}",
        products.replace(['[', ']', '"'], "")
    );

    for part in named.iter().chain(&[series.as_str()]) {
        assert!(stderr.contains(part), "{part}: {stderr}");
    }
}
