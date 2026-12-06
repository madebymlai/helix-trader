//! The `model_option_flow` strategy's feature (`strategy::model_option_flow`) in a dataset run: the
//! premium of gold's options' trades, signed by side and weighted by Nautilus' delta.
//!
//! The catalog holds IC's gold quoted every minute, CME gold's February future GCG27 with one
//! trade at 3750.00 at 10:00 on Monday 14 December 2026, and OG's January 3700 call
//! (`OGF27 C3700.XCEC`, on GCG27, expiring at 18:30 on 28 December), defined from 1 December, its
//! nearest expiry. The option series reads GCG27's trades, the future its member sits on. The call trades bought, two contracts
//! at 87.1, at 11:00, and sold, one at 92.3, at 15:00.
//!
//! Each trade's delta is worked here from the Black-76 formula, independently of Nautilus: the
//! volatility implied by its price, the future at 3750, a cost of carry of 0 and Nautilus' default
//! rate of 4.25%, at the exact time to expiry on a 365-day year, 0.039212 and 0.038756 years. The
//! prices are those of volatilities of 20% and 22%, rounded to the tick; they imply 20.017% and
//! 22.011%, and deltas of 0.638935 and 0.628808. So the flow, each trade's sign times its delta
//! times its premium (price times size times 100 troy ounces), is 11130.245 from 11:00 and
//! 11130.245 - 5803.901 = 5326.344 from 15:00, both trades within the window of 6 hours. Nautilus
//! values greeks in single precision (`black_scholes_greeks`, `compute_greeks::<f32>`), so its
//! flow matches to a relative 1e-5.

use helix_trader::{
    backtest::Backtest,
    model::handle::{Mode, SettledRows},
    strategy::{
        Part,
        model_option_flow::{ModelOptionFlowConfig, ModelOptionFlowParams},
    },
};
use jiff::{SignedDuration, Timestamp};
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::TradeTick,
    enums::{AggressorSide, AssetClass, OptionKind},
    identifiers::{InstrumentId, Symbol, TradeId},
    instruments::{InstrumentAny, OptionContract, stubs::futures_contract_es},
    types::{Currency, Price, Quantity},
};
use nautilus_persistence::backend::parquet::catalog::ParquetDataCatalog;
use rstest::rstest;
use ustr::Ustr;

use crate::common::{
    dataset::{self, probe_reading},
    ic, ts,
};

const CONFIG: &str = r#"
    [data]
    series = [
        { data = "bars", instrument_id = "XAUUSD.ICMARKETS", bar_spec = { step = 1, aggregation = "HOUR", price_type = "MID" } },
        { data = "trades", option_underlying = "GC.XCEC", products = ["OG"], expiries = 1 },
    ]
    warmup = "6h"

    [indicators.flow]
    window = "6h"

    [trade]
    instruments = [{ instrument_id = "XAUUSD.ICMARKETS" }]
    risk = "0.5%"

    [model]
    decision = { every = "1h" }
    target = { limit = "30m", atr = { period = 1 } }
    retrain = "24h"
    dataset = { commission = { rate = "0.00003" }, balance = "10000000 USD" }

    [model.primary]
    window = "46h"
    label = { net_r = { margin = { long = "any" } } }
    min_horizons = 1
    learner = { kind = "fake" }
"#;

const GCG27: &str = "GCG27.XCEC";
const CALL: &str = "OGF27 C3700.XCEC";

fn on_the_14th(time: &str) -> Timestamp {
    ts(&format!("2026-12-14T{time}Z"))
}

fn start() -> Timestamp {
    on_the_14th("06:00:00")
}

fn end() -> Timestamp {
    on_the_14th("18:00:00")
}

fn definitions() -> Vec<InstrumentAny> {
    let mut future = futures_contract_es(
        Some(UnixNanos::from(ts("2025-02-27T00:00:00Z"))),
        Some(UnixNanos::from(ts("2027-02-24T19:30:00Z"))),
    );
    future.id = InstrumentId::from(GCG27);
    future.raw_symbol = Symbol::from("GCG7");
    future.underlying = Ustr::from("GC");
    let id = InstrumentId::from(CALL);
    let listed = UnixNanos::from(ts("2026-12-01T00:00:00Z"));
    let call = OptionContract::builder()
        .instrument_id(id)
        .raw_symbol(Symbol::from("OGF7 C3700"))
        .asset_class(AssetClass::Commodity)
        .underlying("GCG27".into())
        .option_kind(OptionKind::Call)
        .strike_price(Price::from("3700.0"))
        .strike_currency(Currency::USD())
        .quote_currency(Currency::USD())
        .settlement_currency(Currency::USD())
        .activation_ns(UnixNanos::default())
        .expiration_ns(UnixNanos::from(ts("2026-12-28T18:30:00Z")))
        .price_precision(1)
        .price_increment(Price::from("0.1"))
        .multiplier(Quantity::from(100))
        .lot_size(Quantity::from(1))
        .ts_event(listed)
        .ts_init(listed)
        .build()
        .unwrap();
    vec![
        InstrumentAny::FuturesContract(future),
        InstrumentAny::OptionContract(call),
    ]
}

fn trade(id: &str, time: &str, price: &str, size: u64, side: AggressorSide) -> TradeTick {
    let time = on_the_14th(time);
    TradeTick::new(
        InstrumentId::from(id),
        Price::from(price),
        Quantity::from(size),
        side,
        TradeId::from(time.as_nanosecond().to_string().as_str()),
        time.into(),
        time.into(),
    )
}

fn catalog() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let catalog = ParquetDataCatalog::new(dir.path(), None, None, None, None);
    catalog.write_instruments(definitions()).unwrap();
    let (from, to) = (Some(start().into()), Some(end().into()));
    catalog
        .write_to_parquet(
            &[trade(GCG27, "10:00:00", "3750.00", 1, AggressorSide::Buy)],
            from,
            to,
            None,
        )
        .unwrap();
    catalog
        .write_to_parquet(
            &[
                trade(CALL, "11:00:00", "87.1", 2, AggressorSide::Buy),
                trade(CALL, "15:00:00", "92.3", 1, AggressorSide::Sell),
            ],
            from,
            to,
            None,
        )
        .unwrap();
    let mut quotes = vec![];
    let mut time = start() + SignedDuration::from_secs(30);
    while time < end() {
        quotes.push(ic::quote(time, "4000.00", "4000.20"));
        time += SignedDuration::from_mins(1);
    }
    ic::store(dir.path(), quotes, start(), end());
    dir
}

/// Runs a dataset run of the strategy's features over the catalog, returning each row's decision
/// time and flow.
fn rows() -> Vec<(Timestamp, f64)> {
    let config = ModelOptionFlowConfig::load(CONFIG).unwrap();
    let features = ModelOptionFlowParams::features(&config).unwrap().unwrap();
    let options = config.data_requirements().options;
    let mut requirements = dataset::requirements();
    requirements.options.clone_from(&options);
    let (probe, record) = probe_reading(
        features,
        &dataset::config(),
        &requirements,
        &Mode::Dataset {
            rows: SettledRows::default(),
            deciding_from: Timestamp::UNIX_EPOCH,
        },
    );
    let catalog = catalog();
    let backtest = Backtest {
        options,
        ..dataset::backtest(catalog.path(), start(), end())
    };
    backtest.run_dataset(probe).unwrap();
    record
        .take()
        .rows
        .into_iter()
        .map(|row| (Timestamp::from(row.ts_event), row.features[0]))
        .collect()
}

/// A decision is 10 ms past its hour, so the first row, at 11:00, reads the trade of 11:00, and
/// the row at 15:00 the trade of 15:00.
#[rstest]
fn the_flow_is_the_premium_signed_by_side_and_weighted_by_nautilus_delta() {
    let rows = rows();

    let decided = |time: &str| on_the_14th(time) + SignedDuration::from_millis(10);
    let expected = [
        ("11:00:00", 11_130.245_207_9),
        ("12:00:00", 11_130.245_207_9),
        ("13:00:00", 11_130.245_207_9),
        ("14:00:00", 11_130.245_207_9),
        ("15:00:00", 5_326.344_244_9),
        ("16:00:00", 5_326.344_244_9),
        ("17:00:00", 5_326.344_244_9),
    ];
    assert_eq!(rows.len(), expected.len(), "{rows:?}");
    for ((time, flow), (at, expected)) in rows.iter().zip(expected) {
        assert_eq!(*time, decided(at));
        assert!(
            ((flow - expected) / expected).abs() < 1e-5,
            "{at}: {flow} for {expected}"
        );
    }
}

/// OG alone at its two nearest expiries from 29 July to 25 August 2026, so
/// OG's September options (`OGU26`, expiring at 17:30 on 26 August) and October options (`OGV26`,
/// 17:30 on 24 September), both on October's future GCV26, a month GC's roll calendar never trades.
/// The strategy lists no series of GC's trades: the option series reads GCV26's itself.
///
/// On Wednesday 12 August, GCV26 trades at 3400.00 at 10:00; OGU26's 3400 call is bought, three at
/// 53.5, at 11:00, and OGV26's 3300 put sold, two at 58.5, at 14:00. Worked from Black-76 as above
/// (the future at 3400, a cost of carry of 0, a rate of 4.25%, the exact time to
/// expiry on a 365-day year, 0.039098 and 0.118208 years), the prices are those of volatilities of
/// 20% and 22% rounded to the tick, implying 19.982% and 21.992% and deltas of 0.507038 and
/// -0.330974. So the flow is 8137.952 from 11:00 and 8137.952 + 3872.392 = 12010.343 from 14:00,
/// the sold put's negative delta counting up, and it holds until the next trade.
mod on_october_s_future {
    use super::*;

    const CONFIG: &str = r#"
        [data]
        series = [
            { data = "bars", instrument_id = "XAUUSD.ICMARKETS", bar_spec = { step = 1, aggregation = "HOUR", price_type = "MID" } },
            { data = "trades", option_underlying = "GC.XCEC", products = ["OG"], expiries = 2 },
        ]
        warmup = "6h"

        [indicators.flow]
        window = "6h"

        [trade]
        instruments = [{ instrument_id = "XAUUSD.ICMARKETS" }]
        risk = "0.5%"

        [model]
        decision = { every = "1h" }
        target = { limit = "30m", atr = { period = 1 } }
        retrain = "24h"
        dataset = { commission = { rate = "0.00003" }, balance = "10000000 USD" }

        [model.primary]
        window = "46h"
        label = { net_r = { margin = { long = "any" } } }
        min_horizons = 1
        learner = { kind = "fake" }
    "#;

    const GCV26: &str = "GCV26.XCEC";
    const SEPTEMBER_CALL: &str = "OGU26 C3400.XCEC";
    const OCTOBER_PUT: &str = "OGV26 P3300.XCEC";

    fn start() -> Timestamp {
        ts("2026-07-29T00:00:00Z")
    }

    fn end() -> Timestamp {
        ts("2026-08-25T00:00:00Z")
    }

    fn on_the_12th(time: &str) -> Timestamp {
        ts(&format!("2026-08-12T{time}Z"))
    }

    fn option(id: &str, raw: &str, kind: OptionKind, strike: &str, expiry: &str) -> InstrumentAny {
        let listed = UnixNanos::from(ts("2026-07-01T00:00:00Z"));
        InstrumentAny::OptionContract(
            OptionContract::builder()
                .instrument_id(InstrumentId::from(id))
                .raw_symbol(Symbol::from(raw))
                .asset_class(AssetClass::Commodity)
                .underlying("GCV26".into())
                .option_kind(kind)
                .strike_price(Price::from(strike))
                .strike_currency(Currency::USD())
                .quote_currency(Currency::USD())
                .settlement_currency(Currency::USD())
                .activation_ns(UnixNanos::default())
                .expiration_ns(UnixNanos::from(ts(expiry)))
                .price_precision(1)
                .price_increment(Price::from("0.1"))
                .multiplier(Quantity::from(100))
                .lot_size(Quantity::from(1))
                .ts_event(listed)
                .ts_init(listed)
                .build()
                .unwrap(),
        )
    }

    fn definitions() -> Vec<InstrumentAny> {
        let mut future = futures_contract_es(
            Some(UnixNanos::from(ts("2025-02-27T00:00:00Z"))),
            Some(UnixNanos::from(ts("2026-10-28T18:30:00Z"))),
        );
        future.id = InstrumentId::from(GCV26);
        future.raw_symbol = Symbol::from("GCV6");
        future.underlying = Ustr::from("GC");
        vec![
            InstrumentAny::FuturesContract(future),
            option(
                SEPTEMBER_CALL,
                "OGU6 C3400",
                OptionKind::Call,
                "3400.0",
                "2026-08-26T17:30:00Z",
            ),
            option(
                OCTOBER_PUT,
                "OGV6 P3300",
                OptionKind::Put,
                "3300.0",
                "2026-09-24T17:30:00Z",
            ),
        ]
    }

    fn trade(id: &str, time: &str, price: &str, size: u64, side: AggressorSide) -> TradeTick {
        let time = on_the_12th(time);
        TradeTick::new(
            InstrumentId::from(id),
            Price::from(price),
            Quantity::from(size),
            side,
            TradeId::from(time.as_nanosecond().to_string().as_str()),
            time.into(),
            time.into(),
        )
    }

    fn catalog() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let catalog = ParquetDataCatalog::new(dir.path(), None, None, None, None);
        catalog.write_instruments(definitions()).unwrap();
        let (from, to) = (Some(start().into()), Some(end().into()));
        for trades in [
            vec![trade(GCV26, "10:00:00", "3400.00", 1, AggressorSide::Buy)],
            vec![trade(
                SEPTEMBER_CALL,
                "11:00:00",
                "53.5",
                3,
                AggressorSide::Buy,
            )],
            vec![trade(
                OCTOBER_PUT,
                "14:00:00",
                "58.5",
                2,
                AggressorSide::Sell,
            )],
        ] {
            catalog.write_to_parquet(&trades, from, to, None).unwrap();
        }
        let mut quotes = vec![];
        let mut time = start() + SignedDuration::from_secs(30);
        while time < end() {
            quotes.push(ic::quote(time, "4000.00", "4000.20"));
            time += SignedDuration::from_mins(1);
        }
        ic::store(dir.path(), quotes, start(), end());
        dir
    }

    fn rows() -> Vec<(Timestamp, f64)> {
        let config = ModelOptionFlowConfig::load(CONFIG).unwrap();
        let features = ModelOptionFlowParams::features(&config).unwrap().unwrap();
        let options = config.data_requirements().options;
        let mut requirements = dataset::requirements();
        requirements.options.clone_from(&options);
        let (probe, record) = probe_reading(
            features,
            &dataset::config(),
            &requirements,
            &Mode::Dataset {
                rows: SettledRows::default(),
                deciding_from: Timestamp::UNIX_EPOCH,
            },
        );
        let catalog = catalog();
        let backtest = Backtest {
            options,
            ..dataset::backtest(catalog.path(), start(), end())
        };
        backtest.run_dataset(probe).unwrap();
        record
            .take()
            .rows
            .into_iter()
            .map(|row| (Timestamp::from(row.ts_event), row.features[0]))
            .collect()
    }

    /// Each row is a decision 10 ms past its hour, from the first that reads a valued trade to the
    /// run's last, on the 24th at 23:00.
    #[rstest]
    fn the_flow_counts_the_trades_of_options_on_a_future_gc_never_rolls_through() {
        let rows = rows();

        let decided = |at: Timestamp| at + SignedDuration::from_millis(10);
        let mut expected = Vec::new();
        let mut at = on_the_12th("11:00:00");
        while at < end() {
            let flow = if at < on_the_12th("14:00:00") {
                8_137.951_9
            } else {
                12_010.343_4
            };
            expected.push((decided(at), flow));
            at += SignedDuration::from_hours(1);
        }
        assert_eq!(
            rows.iter().map(|(time, _)| *time).collect::<Vec<_>>(),
            expected.iter().map(|(time, _)| *time).collect::<Vec<_>>()
        );

        for ((time, flow), (_, expected)) in rows.iter().zip(expected) {
            assert!(
                ((flow - expected) / expected).abs() < 1e-5,
                "{time}: {flow} for {expected}"
            );
        }
    }
}
