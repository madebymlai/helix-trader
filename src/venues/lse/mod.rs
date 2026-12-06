//! Serves LSE history and live data through the LSE adapter's data client (`lse`).
//!
//! The node fills history (see `catalog::NodeFill`). The data engine writes the client's answers
//! back to the catalog. The venues are:
//! - `LSEDGE`: London Strategic Edge's derived series. Each is an index instrument named after its
//!   LSE market (`GOLD-FUTURES.LSEDGE`: GOLD in `futures`). Trades come from tick slices. Bars come
//!   from candles, each stamped at its close.
//! - The CME Group venues (`XCME`, `XCBT`, `XNYM`, `XCEC`): contracts on CME Globex, Levels 1 to
//!   3 under Databento's ids, each under its exchange's MIC (`GCZ26.XCEC`), as trades, quotes,
//!   book depths and book deltas.
//! - `XNAS`: Nasdaq TotalView stocks, Levels 1 to 3 under Databento's ids (`NVDA.XNAS`), with the
//!   same data.
//! - `OPRA`: US options under Databento's ids, which are their OSI symbols
//!   (`AAPL 261120C00355000.OPRA`), as trades and bars like an `LSEDGE` series.
//!
//! Live, the client streams the following, through one subscription for each underlying's chain:
//! - Quotes for `LSEDGE` instruments.
//! - Levels 1 to 3 for CME Group contracts and `XNAS` stocks (quotes, trades, book depths and book
//!   deltas).
//! - Trades for `OPRA` contracts.
//!
//! The live node routes the client to those venues (`live_clients`). IB's execution client takes
//! the orders of the CME Group venues, `XNAS` and `OPRA`.
//!
//! A contract's definition comes from the definitions source of its row. For `LSEDGE`, the source
//! is the catalog alone, written by hand, because LSE publishes none. The data engine answers a
//! request for it from the catalog before asking the client. For the other venues, the source is
//! Databento, asked through Nautilus' Databento client. The client converts LSE's prices at the
//! definition's precision.
//!
//! LSE's reference series are custom series (`lse::LseRow`): reference collections, macro
//! releases, yields, and an instrument's splits and dividends. The same client fills them with no
//! definition. Each row is stamped when its values are known. See `README.md`.

use std::num::NonZeroUsize;

use ::lse::{
    CmeGroupVenue, LseDataClientConfig, LseDataClientFactory,
    common::credential::{LseCredential, LseProduct},
    http::{client::LseHttpClient, export::midnight},
};
use anyhow::Context;
use jiff::{SignedDuration, Timestamp};
use nautilus_live::config::RoutingConfig;
use nautilus_model::{
    data::{DEPTH10_LEN, NautilusDataType},
    enums::BookType,
    identifiers::InstrumentId,
};
use nautilus_persistence::backend::parquet::catalog::ParquetDataCatalog;

use super::{BookFormat, DefinitionsSource, Row, StreamLimit, databento::DatabentoHistory};
use crate::{
    catalog::{FillData, FillRequest, NodeClient, NodeFill, Windows, missing, missing_custom},
    live::node::Clients,
    option_series::OptionSeries,
    strategy::requirements::{CustomSlice, SeriesSlice},
};

const DAY: SignedDuration = SignedDuration::from_hours(24);

/// The book format the adapter's data client streams and serves (`venues::book_format`).
///
/// Deltas come from an `L3_MBO` book, with orders at Level 3 by id. The book type a subscription
/// names does not matter (`subscribe_book_deltas`, `crates/lse/src/data.rs:601-605`, reads none;
/// `request_book_deltas`, `:781`). Depth snapshots are ten levels a side, Level 2, the only depth
/// the client serves. Any other depth fails, naming it (`subscribe_book_depth`, `:556-566`;
/// `request_book_depth`, `:739-746`).
pub(super) const BOOK: BookFormat = BookFormat {
    deltas: BookType::L3_MBO,
    depth: NonZeroUsize::new(DEPTH10_LEN),
};

/// Adds to `node` the fill for what the catalog lacks of `slices` (see `catalog::missing`) and of
/// `custom`, LSE's row series (see `catalog::missing_custom`).
///
/// Each contract's definition comes first, from the definitions source of its row.
/// - Databento's client is made by `databento`, and only if Databento has a definition to give. It
///   is asked up to the end of its dataset (`DatabentoHistory::within_datasets`).
/// - The data engine answers LSE's definitions from the catalog. If one is missing, it fails,
///   naming the instrument, before LSE is asked.
///
/// The series and rows follow, each series in `WINDOWS`. They are asked of the client that
/// `config` configures, which reads its keys only when the node creates it. The data engine caches
/// each definition, and the client reads the price precision from it. A custom series has no
/// instrument.
///
/// `now` is the time of the node's clock, which the client reads the span LSE has not loaded from
/// (`lse::http::export::loaded`): the current UTC day, and the day before until LSE holds rows of
/// it. The client answers a window reaching into that span with a response written to no catalog,
/// and a window grown over an empty stretch could reach it from days before. So each series is
/// asked apart from the start of the day before (`apart_from_the_day_before`): the windows before
/// it are written back, and only those from it are asked again by the next fill.
///
/// # Errors
///
/// Returns an error if:
/// - A series is not one the node fills (see `missing`).
/// - The catalog cannot be read.
/// - `databento` or `DatabentoHistory::within_datasets` fails.
pub(super) async fn add_fill(
    node: &mut NodeFill,
    catalog: &ParquetDataCatalog,
    slices: &[SeriesSlice],
    custom: &[CustomSlice],
    config: LseDataClientConfig,
    databento: impl FnOnce() -> anyhow::Result<DatabentoHistory>,
    now: Timestamp,
) -> anyhow::Result<()> {
    let (definitions, requests): (Vec<_>, Vec<_>) =
        missing(catalog, slices)?.into_iter().partition(|request| {
            matches!(request.data, FillData::Instrument(id) if Row::of(id.venue).definitions == DefinitionsSource::Databento)
        });
    let custom = missing_custom(catalog, custom)?;

    if !definitions.is_empty() {
        let databento = databento()?;
        let definitions = databento.within_datasets(&definitions).await?;
        node.add(databento.node_client(), &definitions, |data| {
            unreachable!("Databento is asked definitions alone, not {data}")
        });
    }
    let requests = apart_from_the_day_before(&requests, midnight(now) - DAY);
    node.add_with_custom(node_client(config), &requests, &custom, |_| WINDOWS);
    Ok(())
}

/// The windows every LSE series is asked in: a UTC day, doubling over an empty stretch up to 32
/// days (see `NodeFill::add`).
///
/// The client asks LSE a window in one export (`lse::http::export`). A series with data each day,
/// a future's trades or quotes, stays at day windows, so one answer stays a day of rows. An empty
/// stretch of `n` days costs about `log2(n)` exports rather than `n`, as a strike that never
/// traded. A window after an empty run is at most twice the run and at most 32 days, so one answer
/// of a series that starts trading again stays bounded.
const WINDOWS: Windows = Windows::Growing {
    first: DAY,
    longest: SignedDuration::from_hours(32 * 24),
};

/// Returns `requests`, each series spanning `day_before`, the start of the UTC day before the
/// current one, split at it into `[from, day_before - 1 ns]` and `[day_before, to]`.
fn apart_from_the_day_before(requests: &[FillRequest], day_before: Timestamp) -> Vec<FillRequest> {
    requests
        .iter()
        .flat_map(|&request| {
            let series = !matches!(request.data, FillData::Instrument(_));
            if series && request.from < day_before && day_before <= request.to {
                vec![
                    FillRequest {
                        to: day_before - SignedDuration::from_nanos(1),
                        ..request
                    },
                    FillRequest {
                        from: day_before,
                        ..request
                    },
                ]
            } else {
                vec![request]
            }
        })
        .collect()
}

// The client is on no venue, so only requests that name it ask it (see `NodeFill::add`)
fn node_client(config: LseDataClientConfig) -> NodeClient {
    NodeClient {
        factory: Box::new(LseDataClientFactory::new()),
        config: Box::new(config),
    }
}

/// Returns the live node's clients for `instrument_ids` and the option series `options`.
///
/// This is the adapter's data client and no execution client, because LSE trades nothing.
///
/// The client reads its keys when the node creates it, before anything connects, and its creation
/// fails naming the key missing:
/// - The LSE key for `LSEDGE` and `OPRA`, an `OPRA` option series' chain among them.
/// - The CME key for the CME Group venues, their option series' options among them.
/// - The Nasdaq key for `XNAS`.
///
/// Each option series' underlying is one of the client's option underlyings, so that it streams
/// the contracts of the series' sets as they are subscribed.
///
/// The client is on no venue, so it takes the routes of the instruments' and option series'
/// venues (`RoutingConfig::venues`) and is not the default (see `live::node::Clients`). A run can
/// read only custom LSE rows and have no instrument. Then the client takes no route, and the
/// series' subscription names it by client id (`venues::custom_data_client`).
pub(super) fn live_clients(instrument_ids: &[InstrumentId], options: &[OptionSeries]) -> Clients {
    let mut venues: Vec<String> = Vec::new();
    let mut underlyings: Vec<InstrumentId> = Vec::new();
    for series in options {
        if !underlyings.contains(&series.underlying()) {
            underlyings.push(series.underlying());
        }
    }

    for id in instrument_ids.iter().chain(&underlyings) {
        let venue = id.venue.to_string();
        if !venues.contains(&venue) {
            venues.push(venue);
        }
    }
    Clients {
        data_factory: Box::new(LseDataClientFactory::new()),
        data_config: Box::new(
            LseDataClientConfig::builder()
                .stream_ids(instrument_ids.to_vec())
                .option_underlyings(underlyings)
                .build(),
        ),
        data_routing: RoutingConfig {
            default: false,
            venues: Some(venues),
        },
        exec: None,
    }
}

/// Returns how many contracts LSE's CME stream carries at once at Level 1 for the CME key of
/// `config`, or `LSE_CME_API_KEY`, as LSE names its plan (`/v3/usage`, `LseUsage::
/// cme_level_1_contracts`), an option's and a future's alike. Past it, the stream closes the
/// connection with 1008.
///
/// # Errors
///
/// Returns an error if the CME key is missing, LSE does not answer, or its plan has no cap LSE
/// documents.
pub(super) async fn stream_limit(config: LseDataClientConfig) -> anyhow::Result<StreamLimit> {
    let credential = LseCredential::resolve(LseProduct::Cme, config.cme_api_key.clone(), |var| {
        std::env::var(var).ok()
    })
    .with_context(|| {
        format!(
            "streaming an option series on a CME Group venue needs the CME key: set {}",
            LseProduct::Cme.api_key_var()
        )
    })?;
    let http = LseHttpClient::new(
        config.http_base_url().to_string(),
        &credential,
        config.cme_calls_per_minute,
    )?;
    let usage = http
        .usage()
        .await
        .context("asking LSE for the CME key's plan")?;
    Ok(StreamLimit::new(
        CmeGroupVenue::all().map(CmeGroupVenue::venue).to_vec(),
        vec![NautilusDataType::QuoteTick, NautilusDataType::TradeTick],
        usage.cme_level_1_contracts()? as usize,
        format!(
            "LSE's CME stream at Level 1 on the CME key's plan, {}",
            usage.plan
        ),
    ))
}

#[cfg(test)]
mod tests {
    use std::{
        cell::RefCell,
        collections::HashSet,
        num::{NonZeroU32, NonZeroUsize},
        path::Path,
        rc::Rc,
    };

    use ::lse::{
        LseRow,
        testing::{
            AAPL_CALL, AAPL_CALL_MINUTES, AAPL_CALL_TRADES, AAPL_FACTORS, AAPL_TRADES,
            ALLOWANCE_EXHAUSTED, API_KEY, BTCUSDT_TRADES, CME_API_KEY, DATA_UNAVAILABLE,
            DATA_UNAVAILABLE_TODAY, DATE_NOT_TRADING, EUR_USD_MINUTES, GCZ26, GCZ26_BOOK,
            GCZ26_ORDERS, GCZ26_QUOTES, GCZ26_TRADES, GOLD_FUTURES, GOLD_SPOT, GOLD_SPOT_MINUTES,
            GOLD_TRADES, MockLse, NASDAQ_API_KEY, NVDA, NVDA_BOOK, NVDA_ORDERS, NVDA_QUOTES,
            NVDA_TRADES, OG3Z26_C3700, OG3Z26_C3700_TRADES, OG3Z26_P3700, OGF27_P3500,
            OGF27_P3500_TRADES, PAIRS_CME_OPTIONS_GCG7, PAIRS_CME_OPTIONS_GCG7_WITHOUT_OG3Z6_P3700,
            PAIRS_CME_OPTIONS_GCG27, PAIRS_GCG7, PAIRS_GCZ6, PLAN_REQUIRED, REFERENCE_CATALOGUE,
            REFERENCE_DATA_UNAVAILABLE, ROWS_EXHAUSTED, RY_TRADES, Reply, SPX_MINUTES, SPX_TICKS,
            SYMBOL_UNKNOWN, US_CORE_CPI_CALENDAR, US_CORE_CPI_RELEASES, US10Y_BOND_YIELDS,
            USAGE_CME_LITEPLUS, VOD_TRADES, ZN_COT, gcz26, gold_futures, gold_spot,
        },
    };
    use jiff::Timestamp;
    use nautilus_common::{
        clients::DataClient,
        clock::{Clock, VirtualClock},
        config::ConfigResult,
        messages::data::{SubscribeQuotes, SubscribeTrades, UnsubscribeTrades},
    };
    use nautilus_core::{UnixNanos, string::secret::SecretString};
    use nautilus_model::{
        data::{Bar, BarType, Data, DataType, NautilusDataType, TradeTick},
        enums::{AggressorSide, OptionKind, RecordFlag},
        identifiers::{ClientId, InstrumentId, StrategyId, Symbol, TradeId},
        instruments::{IndexInstrument, Instrument, InstrumentAny},
        types::{Currency, Price, Quantity},
    };
    use nautilus_trading::strategy::StrategyConfig;
    use rstest::rstest;

    use super::*;
    use crate::{
        option_series::{OptionProduct, OptionSeries},
        strategy::{
            Part, Series, StandardConfig,
            requirements::{CustomSeries, DataRequirements, TickSeries},
        },
        venues::{
            StreamLimits,
            databento::testing::{
                GLBX_RANGE_26_NOVEMBER_NOON, GLBX_RANGE_27_NOVEMBER, MockDatabento,
            },
        },
    };

    const NOSUCH: &str = "NOSUCH-FUTURES.LSEDGE";
    const GCG27: &str = "GCG27.XCEC";

    fn at(time: &str) -> Timestamp {
        format!("2026-10-21T{time}Z").parse().unwrap()
    }

    fn defined_as(id: &str) -> InstrumentAny {
        let InstrumentAny::IndexInstrument(mut index) = gold_futures() else {
            unreachable!("an index");
        };
        index.id = InstrumentId::from(id);
        InstrumentAny::IndexInstrument(index)
    }

    fn fill(
        dir: &Path,
        lse: &MockLse,
        id: &str,
        definitions: Vec<InstrumentAny>,
    ) -> anyhow::Result<()> {
        fill_over(
            dir,
            lse,
            id,
            definitions,
            (at("10:00:00"), at("10:00:00.999999999")),
            settled(),
        )
    }

    fn fill_over(
        dir: &Path,
        lse: &MockLse,
        id: &str,
        definitions: Vec<InstrumentAny>,
        (from, to): (Timestamp, Timestamp),
        now: Timestamp,
    ) -> anyhow::Result<()> {
        let requirements = DataRequirements {
            bar_types: vec![],
            ticks: vec![TickSeries {
                data: NautilusDataType::TradeTick,
                instrument_id: InstrumentId::from(id),
            }],
            custom: vec![],
            options: vec![],
            warmup: SignedDuration::ZERO,
        };
        fill_at(dir, lse, None, &requirements, definitions, (from, to), now)
    }

    fn fill_requirements(
        dir: &Path,
        lse: &MockLse,
        requirements: &DataRequirements,
        definitions: Vec<InstrumentAny>,
        from: Timestamp,
        to: Timestamp,
    ) -> anyhow::Result<()> {
        fill_from(dir, lse, None, requirements, definitions, (from, to))
    }

    // Days after every window the tests fill, so LSE has loaded each
    fn settled() -> Timestamp {
        "2026-11-25T12:00:00Z".parse().unwrap()
    }

    fn clock_at(now: Timestamp) -> impl Fn() -> Rc<RefCell<dyn Clock>> + 'static {
        move || {
            let clock = VirtualClock::new();
            clock.set_time(UnixNanos::from(now));
            Rc::new(RefCell::new(clock))
        }
    }

    fn fill_from(
        dir: &Path,
        lse: &MockLse,
        databento: Option<&MockDatabento>,
        requirements: &DataRequirements,
        definitions: Vec<InstrumentAny>,
        window: (Timestamp, Timestamp),
    ) -> anyhow::Result<()> {
        fill_at(
            dir,
            lse,
            databento,
            requirements,
            definitions,
            window,
            settled(),
        )
    }

    // With no Databento peer, Databento is never asked, and an option series' slices come first,
    // as in `venues::fill_history`.
    fn fill_at(
        dir: &Path,
        lse: &MockLse,
        databento: Option<&MockDatabento>,
        requirements: &DataRequirements,
        definitions: Vec<InstrumentAny>,
        (from, to): (Timestamp, Timestamp),
        now: Timestamp,
    ) -> anyhow::Result<()> {
        crate::venues::register_custom_data();
        let mut catalog = ParquetDataCatalog::new(dir, None, None, None, None);
        if !definitions.is_empty() {
            catalog.write_instruments(definitions).unwrap();
        }
        let mut slices = requirements.slices(from, to);
        let config = LseDataClientConfig::builder()
            .api_key(SecretString::from(API_KEY))
            .cme_api_key(SecretString::from(CME_API_KEY))
            .nasdaq_api_key(SecretString::from(NASDAQ_API_KEY))
            .base_url_http(lse.url().to_string())
            // The mock answers at once, as in the crate's own tests
            .calls_per_minute(NonZeroU32::new(6000).unwrap())
            .cme_calls_per_minute(NonZeroU32::new(6000).unwrap())
            .nasdaq_calls_per_minute(NonZeroU32::new(6000).unwrap())
            .build();
        let databento = || {
            let peer = databento.expect("Databento asked for a definition");
            DatabentoHistory::with_base_url(&format!("db-{}", "0".repeat(29)), peer.url())
        };
        let _turn = crate::live::node::turn();
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                if !requirements.options.is_empty() {
                    let options = crate::venues::option_slices(
                        &mut catalog,
                        &crate::venues::databento::DefinitionFiles::of_catalog(dir),
                        requirements,
                        (from, to),
                        &databento()?,
                    )
                    .await?;
                    slices.extend(options);
                }
                let mut node = NodeFill::new();
                add_fill(
                    &mut node,
                    &catalog,
                    &slices,
                    &requirements.custom_slices(from, to),
                    config,
                    databento,
                    now,
                )
                .await?;
                node.run(dir, clock_at(now)).await
            })
    }

    fn asked(lse: &MockLse) -> Vec<(String, String)> {
        lse.calls()
            .iter()
            .map(|call| {
                (
                    call.param("from").unwrap().to_string(),
                    call.param("to").unwrap().to_string(),
                )
            })
            .collect()
    }

    fn stored_trades(dir: &Path) -> Vec<TradeTick> {
        ParquetDataCatalog::new(dir, None, None, None, None)
            .trades()
            .identifiers(vec![GOLD_FUTURES.to_string()])
            .execute()
            .unwrap()
    }

    #[rstest]
    fn the_trades_lse_exports_are_written_back_to_the_catalog() {
        let dir = tempfile::tempdir().unwrap();
        let lse = MockLse::start(vec![Reply::file(GOLD_TRADES)]);

        fill(dir.path(), &lse, GOLD_FUTURES, vec![gold_futures()]).unwrap();

        let stored = stored_trades(dir.path());
        let rows: Vec<_> = stored
            .iter()
            .map(|t| (t.ts_event, t.price, t.size, t.aggressor_side))
            .collect();
        let row = |time, price, size| {
            (
                UnixNanos::from(at(time)),
                Price::from(price),
                Quantity::from(size),
                AggressorSide::NoAggressor,
            )
        };
        assert_eq!(
            rows,
            [
                row("10:00:00.619501", "4136.4", 1),
                row("10:00:00.619501", "4136.4", 1),
                row("10:00:00.690600", "4136.3", 1),
                row("10:00:00.690600", "4136.2", 2),
                row("10:00:00.690600", "4136.1", 2),
                row("10:00:00.901218", "4136.2", 1),
            ]
        );
        let ids: HashSet<_> = stored.iter().map(|t| t.trade_id).collect();
        assert_eq!(ids.len(), stored.len());
        let [export] = &lse.calls()[..] else {
            panic!("{:?}", lse.calls())
        };
        assert_eq!(
            (export.param("from"), export.param("to")),
            (Some("2026-10-21T10:00:00Z"), Some("2026-10-21T10:00:01Z"))
        );
    }

    #[rstest]
    fn lse_s_candles_are_written_back_to_the_catalog_as_bars_stamped_at_their_close() {
        let dir = tempfile::tempdir().unwrap();
        let lse = MockLse::start(vec![Reply::file(GOLD_SPOT_MINUTES)]);
        let bars = format!("{GOLD_SPOT}-1-MINUTE-LAST-EXTERNAL");
        let requirements = DataRequirements {
            bar_types: vec![BarType::from(bars.as_str())],
            ticks: vec![],
            custom: vec![],
            options: vec![],
            warmup: SignedDuration::ZERO,
        };

        fill_requirements(
            dir.path(),
            &lse,
            &requirements,
            vec![gold_spot()],
            at("10:01:00"),
            at("10:05:00"),
        )
        .unwrap();

        let stored = ParquetDataCatalog::new(dir.path(), None, None, None, None)
            .bars()
            .identifiers(vec![bars])
            .execute()
            .unwrap();
        let rows: Vec<_> = stored
            .iter()
            .map(|b| (b.ts_event, b.open, b.high, b.low, b.close, b.volume))
            .collect();
        let row = |close, [open, high, low, last]: [&str; 4]| {
            (
                UnixNanos::from(at(close)),
                Price::from(open),
                Price::from(high),
                Price::from(low),
                Price::from(last),
                Quantity::from(0),
            )
        };
        assert_eq!(
            rows,
            [
                row("10:01:00", ["4118.01", "4119.21", "4116.91", "4118.01"]),
                row("10:02:00", ["4118.15", "4118.24", "4116.25", "4116.94"]),
                row("10:03:00", ["4116.97", "4117.27", "4115.27", "4116.17"]),
                row("10:04:00", ["4116.02", "4116.93", "4115.62", "4116.12"]),
                row("10:05:00", ["4116.25", "4118.36", "4116.25", "4118.16"]),
            ]
        );
        let [export] = &lse.calls()[..] else {
            panic!("{:?}", lse.calls())
        };
        assert_eq!(
            (
                export.param("timeframe"),
                export.param("from"),
                export.param("to")
            ),
            (
                Some("1m"),
                Some("2026-10-21T10:00:00Z"),
                Some("2026-10-21T10:05:00Z")
            )
        );
    }

    fn index(id: &str, raw: &str, precision: u8) -> InstrumentAny {
        InstrumentAny::IndexInstrument(
            IndexInstrument::builder()
                .instrument_id(InstrumentId::from(id))
                .raw_symbol(Symbol::from(raw))
                .currency(Currency::USD())
                .price_precision(precision)
                .size_precision(0)
                .price_increment(Price::new(10f64.powi(-i32::from(precision)), precision))
                .size_increment(Quantity::from(1))
                .ts_event(UnixNanos::default())
                .ts_init(UnixNanos::default())
                .build()
                .unwrap(),
        )
    }

    fn on_the_12th(time: &str) -> Timestamp {
        format!("2026-11-12T{time}Z").parse().unwrap()
    }

    /// The 12 November trade slice of each derived market, as pyarrow reads it.
    /// The futures' entries are in `the_trades_lse_exports_are_written_back_to_the_catalog`.
    #[rstest]
    #[case::us_stocks(
        ("AAPL-US_STOCKS.LSEDGE", "us_stocks", "AAPL"), 4, AAPL_TRADES,
        ("15:00:00", "15:00:00.999999999"), (54, 1829), ("15:00:00.00557", "15:00:00.968094"),
        ("358.54", "358.91")
    )]
    #[case::uk_stocks(
        ("VOD-UK_STOCKS.LSEDGE", "uk_stocks", "VOD"), 2, VOD_TRADES,
        ("10:00:00", "10:00:59.999999999"), (9, 33765), ("10:00:12.677", "10:00:35.279"),
        ("117.8", "117.85")
    )]
    #[case::ca_stocks(
        ("RY-CA_STOCKS.LSEDGE", "ca_stocks", "RY"), 2, RY_TRADES,
        ("15:00:00", "15:00:59.999999999"), (23, 3135), ("15:00:05.973", "15:00:36.614"),
        ("288.65", "288.86")
    )]
    #[case::crypto(
        ("BTCUSDT-CRYPTO.LSEDGE", "crypto", "BTCUSDT"), 2, BTCUSDT_TRADES,
        ("10:00:00", "10:00:00.999999999"), (36, 831_000), ("10:00:00.124", "10:00:00.124"),
        ("73496.29", "73497.39")
    )]
    fn the_trades_of_a_series_of_each_derived_market_fill_under_its_lsedge_id(
        #[case] (id, market, symbol): (&str, &str, &str),
        #[case] precision: u8,
        #[case] export: &[u8],
        #[case] window: (&str, &str),
        #[case] (count, total_size): (usize, u64),
        #[case] times: (&str, &str),
        #[case] prices: (&str, &str),
    ) {
        let dir = tempfile::tempdir().unwrap();
        let lse = MockLse::start(vec![Reply::file(export)]);
        let requirements = DataRequirements {
            bar_types: vec![],
            ticks: vec![TickSeries {
                data: NautilusDataType::TradeTick,
                instrument_id: InstrumentId::from(id),
            }],
            custom: vec![],
            options: vec![],
            warmup: SignedDuration::ZERO,
        };

        fill_requirements(
            dir.path(),
            &lse,
            &requirements,
            vec![index(id, symbol, precision)],
            on_the_12th(window.0),
            on_the_12th(window.1),
        )
        .unwrap();

        let stored = ParquetDataCatalog::new(dir.path(), None, None, None, None)
            .trades()
            .identifiers(vec![id.to_string()])
            .execute()
            .unwrap();
        let at = |time| UnixNanos::from(on_the_12th(time));
        assert_eq!(stored.len(), count);
        assert_eq!(
            (stored[0].ts_event, stored[stored.len() - 1].ts_event),
            (at(times.0), at(times.1))
        );
        assert_eq!(
            stored.iter().map(|t| t.size.as_f64()).sum::<f64>(),
            total_size as f64
        );
        let price = |price: &str| Price::from(price).as_f64();
        let (low, high) = stored.iter().fold((f64::MAX, f64::MIN), |(low, high), t| {
            (low.min(t.price.as_f64()), high.max(t.price.as_f64()))
        });
        assert_eq!((low, high), (price(prices.0), price(prices.1)));
        let [export] = &lse.calls()[..] else {
            panic!("{:?}", lse.calls())
        };
        assert_eq!(
            (
                export.param("market"),
                export.param("symbol"),
                export.param("timeframe")
            ),
            (Some(market), Some(symbol), Some("tick"))
        );
    }

    // Close, then open, high, low and last
    type BarRow = (&'static str, [&'static str; 4]);

    /// The 1-minute candles of a forex pair and an index on 12 November, as pyarrow reads them.
    ///
    /// Each bar is stamped a minute after its row opens.
    #[rstest]
    #[case::a_forex_pair(
        "EUR_USD-FOREX.LSEDGE", "forex", "EUR_USD", 5, EUR_USD_MINUTES, ("10:01:00", "10:05:00"),
        [
            ("10:01:00", ["1.10942", "1.10946", "1.10941", "1.10944"]),
            ("10:02:00", ["1.10942", "1.10944", "1.10933", "1.10938"]),
            ("10:03:00", ["1.10938", "1.10941", "1.10933", "1.10934"]),
            ("10:04:00", ["1.10933", "1.10939", "1.10930", "1.10938"]),
            ("10:05:00", ["1.10936", "1.10941", "1.10930", "1.10930"]),
        ]
    )]
    #[case::an_index(
        "SPX-INDICES.LSEDGE", "indices", "SPX", 2, SPX_MINUTES, ("15:01:00", "15:05:00"),
        [
            ("15:01:00", ["7600.07", "7600.07", "7589.80", "7590.37"]),
            ("15:02:00", ["7590.16", "7593.11", "7587.68", "7587.68"]),
            ("15:03:00", ["7587.39", "7588.30", "7584.93", "7586.79"]),
            ("15:04:00", ["7585.46", "7585.46", "7581.91", "7582.77"]),
            ("15:05:00", ["7583.60", "7590.34", "7582.70", "7588.98"]),
        ]
    )]
    fn the_bars_of_a_forex_pair_and_an_index_fill_under_their_lsedge_ids(
        #[case] id: &str,
        #[case] market: &str,
        #[case] symbol: &str,
        #[case] precision: u8,
        #[case] export: &[u8],
        #[case] window: (&str, &str),
        #[case] rows: [BarRow; 5],
    ) {
        let dir = tempfile::tempdir().unwrap();
        let lse = MockLse::start(vec![Reply::file(export)]);
        let bars = format!("{id}-1-MINUTE-LAST-EXTERNAL");
        let requirements = DataRequirements {
            bar_types: vec![BarType::from(bars.as_str())],
            ticks: vec![],
            custom: vec![],
            options: vec![],
            warmup: SignedDuration::ZERO,
        };

        fill_requirements(
            dir.path(),
            &lse,
            &requirements,
            vec![index(id, symbol, precision)],
            on_the_12th(window.0),
            on_the_12th(window.1),
        )
        .unwrap();

        let stored = ParquetDataCatalog::new(dir.path(), None, None, None, None)
            .bars()
            .identifiers(vec![bars])
            .execute()
            .unwrap();
        let row = |b: &Bar| (b.ts_event, b.open, b.high, b.low, b.close, b.volume);
        let expected = |(close, [open, high, low, last]): BarRow| {
            (
                UnixNanos::from(on_the_12th(close)),
                Price::from(open),
                Price::from(high),
                Price::from(low),
                Price::from(last),
                Quantity::from(0),
            )
        };
        assert_eq!(
            stored.iter().map(row).collect::<Vec<_>>(),
            rows.map(expected)
        );
        let [export] = &lse.calls()[..] else {
            panic!("{:?}", lse.calls())
        };
        assert_eq!(
            (
                export.param("market"),
                export.param("symbol"),
                export.param("timeframe")
            ),
            (Some(market), Some(symbol), Some("1m"))
        );
    }

    #[rstest]
    fn an_index_s_quotes_fill_from_its_tick_slice_under_its_lsedge_id() {
        const SPX: &str = "SPX-INDICES.LSEDGE";
        let dir = tempfile::tempdir().unwrap();
        let lse = MockLse::start(vec![Reply::file(SPX_TICKS)]);
        let requirements = DataRequirements {
            bar_types: vec![],
            ticks: vec![TickSeries {
                data: NautilusDataType::QuoteTick,
                instrument_id: InstrumentId::from(SPX),
            }],
            custom: vec![],
            options: vec![],
            warmup: SignedDuration::ZERO,
        };

        fill_requirements(
            dir.path(),
            &lse,
            &requirements,
            vec![index(SPX, "SPX", 2)],
            on_the_12th("15:00:00"),
            on_the_12th("15:00:04.999999999"),
        )
        .unwrap();

        let stored = ParquetDataCatalog::new(dir.path(), None, None, None, None)
            .quotes()
            .identifiers(vec![SPX.to_string()])
            .execute()
            .unwrap();
        let rows: Vec<_> = stored
            .iter()
            .map(|q| (q.ts_event, q.bid_price, q.ask_price, q.bid_size, q.ask_size))
            .collect();
        let row = |time, value| {
            (
                UnixNanos::from(on_the_12th(time)),
                Price::from(value),
                Price::from(value),
                Quantity::from(0),
                Quantity::from(0),
            )
        };
        assert_eq!(
            rows,
            [
                row("15:00:00.034", "7600.07"),
                row("15:00:02.035", "7599.15"),
                row("15:00:03.067", "7599.18"),
            ]
        );
        let [export] = &lse.calls()[..] else {
            panic!("{:?}", lse.calls())
        };
        assert_eq!(
            (
                export.param("market"),
                export.param("symbol"),
                export.param("timeframe")
            ),
            (Some("indices"), Some("SPX"), Some("tick"))
        );
    }

    #[rstest]
    fn a_fill_of_an_lsedge_instrument_with_no_definition_fails_naming_it() {
        let dir = tempfile::tempdir().unwrap();
        let lse = MockLse::start(vec![Reply::file(GOLD_TRADES)]);

        let err = fill(dir.path(), &lse, GOLD_FUTURES, vec![])
            .unwrap_err()
            .to_string();

        let request = format!("the definition of {GOLD_FUTURES}");
        for part in [request.as_str(), "LSE publishes no instrument definitions"] {
            assert!(err.contains(part), "{part}: {err}");
        }
        assert!(lse.calls().is_empty(), "{:?}", lse.calls());
        assert_eq!(stored_trades(dir.path()), []);
    }

    // Both are in its metadata, under the config's identifier, here the symbol
    fn lse_rows(source: &str, symbol: &str) -> CustomSeries {
        let metadata = nautilus_core::Params::new(
            [
                ("source".to_string(), serde_json::json!(source)),
                ("symbol".to_string(), serde_json::json!(symbol)),
            ]
            .into(),
        );
        CustomSeries::new("LseRow", symbol.to_string(), Some(metadata)).unwrap()
    }

    fn us10y() -> CustomSeries {
        lse_rows("bond_yields", "US10Y")
    }

    fn fill_bond_yields(dir: &Path, lse: &MockLse) -> anyhow::Result<()> {
        fill_bond_yields_over(
            dir,
            lse,
            (november("10T00:00:00"), november("13T00:00:00")),
            settled(),
        )
    }

    fn fill_bond_yields_over(
        dir: &Path,
        lse: &MockLse,
        (from, to): (Timestamp, Timestamp),
        now: Timestamp,
    ) -> anyhow::Result<()> {
        let requirements = DataRequirements {
            bar_types: vec![],
            ticks: vec![],
            custom: vec![us10y()],
            options: vec![],
            warmup: SignedDuration::ZERO,
        };
        fill_at(dir, lse, None, &requirements, vec![], (from, to), now)
    }

    fn november(time: &str) -> Timestamp {
        format!("2026-11-{time}Z").parse().unwrap()
    }

    #[rstest]
    #[case::under_its_symbol(us10y(), "US10Y")]
    #[case::under_the_identifier_its_config_chose(declared_treasury(), "TREASURY-10Y")]
    fn the_bond_yields_lse_exports_are_written_back_as_custom_data_of_their_series(
        #[case] series: CustomSeries,
        #[case] identifier: &str,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let lse = MockLse::start(vec![
            Reply::json(REFERENCE_CATALOGUE),
            Reply::file(US10Y_BOND_YIELDS),
        ]);

        fill_custom(
            dir.path(),
            &lse,
            &series,
            ("2026-11-10T00:00:00Z", "2026-11-13T00:00:00Z"),
        )
        .unwrap();

        let mut catalog = ParquetDataCatalog::new(dir.path(), None, None, None, None);
        let stored = catalog
            .query_custom_data_dynamic(
                "LseRow",
                Some(&[identifier.to_string()]),
                None,
                None,
                None,
                None,
                true,
            )
            .unwrap();
        let rows: Vec<_> = stored
            .iter()
            .map(|data| {
                let Data::Custom(custom) = data else {
                    panic!("not custom data: {data:?}");
                };
                let row = custom.data.as_any().downcast_ref::<LseRow>().unwrap();
                (
                    custom.data_type.clone(),
                    row.ts_init,
                    row.fields["close"].clone(),
                )
            })
            .collect();
        let data_type = DataType::new(
            "LseRow",
            Some(nautilus_core::Params::new(
                [
                    ("source".to_string(), serde_json::json!("bond_yields")),
                    ("symbol".to_string(), serde_json::json!("US10Y")),
                ]
                .into(),
            )),
            Some(identifier.to_string()),
        );
        let row = |day: &str, close: f64| {
            (
                data_type.clone(),
                UnixNanos::from(november(&format!("{day}T00:00:00"))),
                serde_json::json!(close),
            )
        };
        assert_eq!(rows, [row("10", 4.884), row("11", 5.0), row("13", 5.133)]);
    }

    #[derive(Debug, Clone, serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Reader {}

    impl Part for Reader {
        const INSTRUMENTS: usize = 1;

        fn default_base() -> StrategyConfig {
            StrategyConfig {
                strategy_id: Some(StrategyId::from("READER-001")),
                order_id_tag: Some("001".to_string()),
                ..Default::default()
            }
        }

        fn reads(config: &StandardConfig<Self>) -> ConfigResult<Vec<Series>> {
            Ok(config.data.series.clone())
        }
    }

    // US10Y's bond yields are declared under the identifier `TREASURY-10Y`, not the symbol, and
    // loaded after the custom data types are registered, as the process does at its start.
    fn declared_treasury() -> CustomSeries {
        crate::venues::register_custom_data();
        let config: StandardConfig<Reader> = StandardConfig::load(
            r#"
            [data]
            series = [
                { data = "quotes", instrument_id = "XAUUSD.ICMARKETS" },
                { data = "Custom:LseRow", identifier = "TREASURY-10Y", metadata = { source = "bond_yields", symbol = "US10Y" } },
            ]
            warmup = "1h"

            [trade]
            instruments = [{ instrument_id = "XAUUSD.ICMARKETS" }]
            risk = "0.5%"
            "#,
        )
        .unwrap();
        let [series] = <[CustomSeries; 1]>::try_from(config.data_requirements().custom).unwrap();
        series
    }

    /// LSE has no row yet for the last date of the window (`lse`'s data client: the morning after),
    /// so the window is not recorded as stored and the next run asks again.
    #[rstest]
    fn a_window_of_bond_yields_reaching_into_a_day_lse_has_not_loaded_is_asked_again() {
        let dir = tempfile::tempdir().unwrap();
        let stored = MockLse::start(vec![
            Reply::json(REFERENCE_CATALOGUE),
            Reply::file(US10Y_BOND_YIELDS),
        ]);
        fill_bond_yields(dir.path(), &stored).unwrap();
        let now = november("16T12:00:00");
        let not_loaded = || {
            MockLse::start(vec![
                Reply::json(REFERENCE_CATALOGUE),
                Reply::refusal(404, REFERENCE_DATA_UNAVAILABLE),
            ])
        };
        let first = not_loaded();
        fill_bond_yields_over(dir.path(), &first, (november("10T00:00:00"), now), now).unwrap();

        let again = not_loaded();
        fill_bond_yields_over(dir.path(), &again, (november("10T00:00:00"), now), now).unwrap();

        let froms = [&first, &again].map(|lse| {
            lse.calls()
                .last()
                .and_then(|call| call.param("from").map(String::from))
        });
        assert_eq!(
            froms,
            [Some("2026-11-12"), Some("2026-11-12")].map(|from| from.map(String::from))
        );
    }

    /// GC rolls from GCQ26 into GCZ26 at 00:00 UTC on 29 July 2026 (`rolls/README.md`), so LSE is
    /// asked once per contract slice.
    #[rstest]
    fn a_roots_custom_series_fills_contract_by_contract_over_each_slice() {
        let dir = tempfile::tempdir().unwrap();
        let lse = MockLse::start(vec![
            Reply::json(REFERENCE_CATALOGUE),
            Reply::file(US10Y_BOND_YIELDS),
            Reply::json(REFERENCE_CATALOGUE),
            Reply::file(US10Y_BOND_YIELDS),
        ]);
        let metadata = us10y().data_type().metadata().cloned();
        let series = CustomSeries::new("LseRow", "GC.XCEC".to_string(), metadata).unwrap();

        fill_custom(
            dir.path(),
            &lse,
            &series,
            ("2026-07-28T00:00:00Z", "2026-07-30T00:00:00Z"),
        )
        .unwrap();

        let exports: Vec<(String, String)> = lse
            .calls()
            .iter()
            .filter_map(|call| Some((call.param("from")?.into(), call.param("to")?.into())))
            .collect();
        assert_eq!(
            exports,
            [("2026-07-27", "2026-07-27"), ("2026-07-28", "2026-07-29")]
                .map(|(from, to)| (from.to_string(), to.to_string()))
        );
    }

    fn fill_custom(
        dir: &Path,
        lse: &MockLse,
        series: &CustomSeries,
        (from, to): (&str, &str),
    ) -> anyhow::Result<()> {
        let requirements = DataRequirements {
            bar_types: vec![],
            ticks: vec![],
            custom: vec![series.clone()],
            options: vec![],
            warmup: SignedDuration::ZERO,
        };
        fill_requirements(
            dir,
            lse,
            &requirements,
            vec![],
            from.parse().unwrap(),
            to.parse().unwrap(),
        )
    }

    fn stored_stamps(dir: &Path, series: &CustomSeries) -> Vec<UnixNanos> {
        let mut catalog = ParquetDataCatalog::new(dir, None, None, None, None);
        let identifier = series.identifier().to_string();
        catalog
            .query_custom_data_dynamic("LseRow", Some(&[identifier]), None, None, None, None, true)
            .unwrap()
            .iter()
            .map(|data| {
                let Data::Custom(custom) = data else {
                    panic!("not custom data: {data:?}");
                };
                assert_eq!(&custom.data_type, series.data_type());
                custom
                    .data
                    .as_any()
                    .downcast_ref::<LseRow>()
                    .unwrap()
                    .ts_init
            })
            .collect()
    }

    #[rstest]
    #[case::the_economic_calendar(
        lse_rows("economic_calendar", "US.Core Inflation Rate YoY"),
        vec![Reply::json(REFERENCE_CATALOGUE), Reply::file(US_CORE_CPI_CALENDAR)],
        ("2026-03-01T00:00:00Z", "2026-10-31T00:00:00Z"),
        US_CORE_CPI_RELEASED.to_vec()
    )]
    #[case::the_macro_series_of_releases(
        lse_rows("macro_release", "US.Core Inflation Rate YoY"),
        vec![Reply::file(US_CORE_CPI_RELEASES)],
        ("2026-03-01T00:00:00Z", "2026-10-31T00:00:00Z"),
        US_CORE_CPI_RELEASED.to_vec()
    )]
    #[case::the_commitments_of_traders(
        lse_rows("cot", "ZN"),
        vec![Reply::json(REFERENCE_CATALOGUE), Reply::file(ZN_COT)],
        ("2026-09-01T00:00:00Z", "2026-10-01T00:00:00Z"),
        vec![
            "2026-09-04T20:30:16Z",
            "2026-09-11T20:30:11Z",
            "2026-09-18T20:30:09Z",
            "2026-09-25T20:30:08Z",
        ]
    )]
    #[case::an_instrument_s_factors(
        lse_rows("factors_dividends", "AAPL-US_STOCKS"),
        vec![Reply::json(AAPL_FACTORS)],
        ("2026-01-01T00:00:00Z", "2026-10-31T00:00:00Z"),
        vec![
            "2026-02-10T00:00:00Z",
            "2026-05-12T00:00:00Z",
            "2026-08-11T00:00:00Z",
        ]
    )]
    #[case::bond_yields(
        us10y(),
        vec![Reply::json(REFERENCE_CATALOGUE), Reply::file(US10Y_BOND_YIELDS)],
        ("2026-11-10T00:00:00Z", "2026-11-13T00:00:00Z"),
        vec![
            "2026-11-10T00:00:00Z",
            "2026-11-11T00:00:00Z",
            "2026-11-13T00:00:00Z",
        ]
    )]
    fn each_kind_of_lse_s_other_sources_fills_written_back_at_the_times_its_rows_are_known(
        #[case] data_type: CustomSeries,
        #[case] script: Vec<Reply>,
        #[case] window: (&str, &str),
        #[case] stamps: Vec<&str>,
    ) {
        let utc = |time: &str| UnixNanos::from(time.parse::<Timestamp>().unwrap());
        let dir = tempfile::tempdir().unwrap();
        let calls = script.len();
        let lse = MockLse::start(script);

        fill_custom(dir.path(), &lse, &data_type, window).unwrap();
        fill_custom(dir.path(), &lse, &data_type, window).unwrap();

        assert_eq!(
            stored_stamps(dir.path(), &data_type),
            stamps.iter().map(|time| utc(time)).collect::<Vec<_>>()
        );
        assert_eq!(lse.calls().len(), calls, "{:?}", lse.calls());
    }

    const US_CORE_CPI_RELEASED: [&str; 8] = [
        "2026-03-11T12:30:00Z",
        "2026-04-10T12:30:00Z",
        "2026-05-12T12:30:00Z",
        "2026-06-10T12:30:00Z",
        "2026-07-14T12:30:00Z",
        "2026-08-12T12:30:00Z",
        "2026-09-11T12:30:00Z",
        "2026-10-14T12:30:00Z",
    ];

    #[rstest]
    fn a_window_of_releases_lse_has_not_filled_is_asked_again() {
        let dir = tempfile::tempdir().unwrap();
        let calendar = lse_rows("economic_calendar", "US.Core Inflation Rate YoY");
        let february = ("2026-02-01T00:00:00Z", "2026-02-28T00:00:00Z");
        let lse = MockLse::start(vec![
            Reply::json(REFERENCE_CATALOGUE),
            Reply::file(US_CORE_CPI_CALENDAR),
            Reply::json(REFERENCE_CATALOGUE),
            Reply::file(US_CORE_CPI_CALENDAR),
        ]);

        fill_custom(dir.path(), &lse, &calendar, february).unwrap();
        fill_custom(dir.path(), &lse, &calendar, february).unwrap();

        assert_eq!(
            stored_stamps(dir.path(), &calendar),
            Vec::<UnixNanos>::new()
        );
        assert_eq!(lse.calls().len(), 4, "{:?}", lse.calls());
    }

    #[rstest]
    fn a_fill_of_macro_observations_fails_naming_the_releases() {
        let dir = tempfile::tempdir().unwrap();
        let lse = MockLse::start(vec![]);

        let err = fill_custom(
            dir.path(),
            &lse,
            &lse_rows("macro_observation", "US.core_inflation_rate"),
            ("2026-06-01T00:00:00Z", "2026-10-31T00:00:00Z"),
        )
        .unwrap_err();

        assert!(err.to_string().contains("macro_release"), "{err:#}");
        assert!(lse.calls().is_empty(), "{:?}", lse.calls());
    }

    #[rstest]
    #[case::a_plan_required(
        Reply::refusal(403, PLAN_REQUIRED),
        GOLD_FUTURES,
        gold_futures(),
        &["plan-required", "This feed requires a subscription", "CME Group Lite"]
    )]
    #[case::a_symbol_unknown(
        Reply::refusal(404, SYMBOL_UNKNOWN),
        NOSUCH,
        defined_as(NOSUCH),
        &["symbol-unknown", "the trades of NOSUCH-FUTURES.LSEDGE"]
    )]
    fn lse_s_refusal_fails_the_fill_with_its_code_message_and_required_plan(
        #[case] refusal: Reply,
        #[case] id: &str,
        #[case] definition: InstrumentAny,
        #[case] parts: &[&str],
    ) {
        let dir = tempfile::tempdir().unwrap();
        let lse = MockLse::start(vec![refusal]);

        let err = fill(dir.path(), &lse, id, vec![definition])
            .unwrap_err()
            .to_string();

        for part in parts {
            assert!(err.contains(part), "{part}: {err}");
        }
        assert_eq!(stored_trades(dir.path()), []);
    }

    /// The next run asks for the 22nd alone, because LSE holds no row for it.
    #[rstest]
    #[case::of_rows(ROWS_EXHAUSTED)]
    #[case::of_the_allowance(ALLOWANCE_EXHAUSTED)]
    fn a_quota_stops_the_fill_with_lse_s_message_and_the_next_run_asks_only_what_is_missing(
        #[case] quota: &str,
    ) {
        let day = |time: &str| -> Timestamp { time.parse().unwrap() };
        let (from, to) = (
            day("2026-10-21T00:00:00Z"),
            day("2026-10-22T23:59:59.999999999Z"),
        );
        let dir = tempfile::tempdir().unwrap();

        // The first window ends at the first instant of the 22nd, which its export takes
        let refusing = MockLse::start(vec![Reply::file(GOLD_TRADES), Reply::refusal(429, quota)]);

        let err = fill_over(
            dir.path(),
            &refusing,
            GOLD_FUTURES,
            vec![gold_futures()],
            (from, to),
            settled(),
        )
        .unwrap_err()
        .to_string();

        let refusal: serde_json::Value = serde_json::from_str(quota).unwrap();
        let message = refusal["message"].as_str().unwrap();
        assert!(err.contains(message), "{message}: {err}");
        assert_eq!(stored_trades(dir.path()).len(), 6);
        let span = |from: &str, to: &str| (from.to_string(), to.to_string());
        assert_eq!(
            asked(&refusing),
            [
                span("2026-10-21T00:00:00Z", "2026-10-22T00:00:00.000000001Z"),
                span("2026-10-22T00:00:00.000000001Z", "2026-10-23T00:00:00Z"),
            ]
        );

        let resuming = MockLse::start(vec![Reply::refusal(404, DATE_NOT_TRADING)]);
        fill_over(
            dir.path(),
            &resuming,
            GOLD_FUTURES,
            vec![],
            (from, to),
            settled(),
        )
        .unwrap();

        assert_eq!(
            asked(&resuming),
            [(
                "2026-10-22T00:00:00.000000001Z".to_string(),
                "2026-10-23T00:00:00Z".to_string()
            )]
        );

        let done = MockLse::start(vec![]);
        fill_over(
            dir.path(),
            &done,
            GOLD_FUTURES,
            vec![],
            (from, to),
            settled(),
        )
        .unwrap();

        assert!(done.calls().is_empty(), "{:?}", done.calls());
    }

    #[rstest]
    fn a_window_lse_has_not_loaded_is_left_missing_for_the_next_run() {
        let dir = tempfile::tempdir().unwrap();
        let now = november("16T12:00:00");
        let from = now - SignedDuration::from_hours(72);
        let stored_to = now - SignedDuration::from_hours(20);
        let trade = TradeTick::new(
            InstrumentId::from(GOLD_FUTURES),
            Price::from("4136.4"),
            Quantity::from(1),
            AggressorSide::NoAggressor,
            TradeId::new("1"),
            UnixNanos::from(from),
            UnixNanos::from(from),
        );
        ParquetDataCatalog::new(dir.path(), None, None, None, None)
            .write_to_parquet(
                &[trade],
                Some(from.into()),
                Some((stored_to - SignedDuration::from_nanos(1)).into()),
                None,
            )
            .unwrap();

        let not_loaded = || vec![Reply::refusal(404, DATA_UNAVAILABLE_TODAY); 2];
        let first = MockLse::start(not_loaded());

        fill_over(
            dir.path(),
            &first,
            GOLD_FUTURES,
            vec![gold_futures()],
            (from, now),
            now,
        )
        .unwrap();

        let again = MockLse::start(not_loaded());
        fill_over(dir.path(), &again, GOLD_FUTURES, vec![], (from, now), now).unwrap();
        let asked = asked(&again);
        assert_eq!(
            asked.first().map(|(from, _)| from.as_str()),
            Some(stored_to.to_string().as_str()),
            "{asked:?}"
        );
    }

    /// Databento defines OG's 3500 put of January 2027 by its raw symbol `OGF7 P3500`, which
    /// Nautilus' decoder writes `OGF27 P3500.XCEC`, on GCG27. LSE finds it by that name in
    /// `cme_options` and exports its trades by its number a UTC day at a time, as a future's: the
    /// 25th's 21 trades, 15 bought, and none stored on the 26th.
    #[rstest]
    fn a_cme_group_option_fill_takes_its_definition_from_databento_and_its_trades_from_lse_by_the_day()
     {
        let dir = tempfile::tempdir().unwrap();
        let lse = MockLse::start(vec![
            Reply::json(PAIRS_CME_OPTIONS_GCG7),
            Reply::file(OGF27_P3500_TRADES),
            Reply::refusal(404, DATA_UNAVAILABLE),
        ]);
        let databento = MockDatabento::start();
        let requirements = DataRequirements {
            bar_types: vec![],
            ticks: vec![TickSeries {
                data: NautilusDataType::TradeTick,
                instrument_id: InstrumentId::from(OGF27_P3500),
            }],
            custom: vec![],
            options: vec![],
            warmup: SignedDuration::ZERO,
        };

        fill_at(
            dir.path(),
            &lse,
            Some(&databento),
            &requirements,
            vec![],
            (november("25T00:00:00"), november("26T23:59:59.999999999")),
            november("28T12:00:00"),
        )
        .unwrap();

        let mut catalog = ParquetDataCatalog::new(dir.path(), None, None, None, None);
        let [InstrumentAny::OptionContract(definition)] = &catalog
            .instruments(Some(&[OGF27_P3500.to_string()]), None, None)
            .unwrap()[..]
        else {
            panic!("not one option contract");
        };
        assert_eq!(
            (
                definition.raw_symbol.as_str(),
                definition.underlying.as_str(),
                definition.option_kind,
                definition.strike_price,
                definition.multiplier,
                Timestamp::from(definition.expiration_ns),
            ),
            (
                "OGF7 P3500",
                "GCG27",
                OptionKind::Put,
                Price::from("3500.00"),
                Quantity::from(100),
                "2026-12-28T18:30:00Z".parse().unwrap(),
            )
        );
        let trades = catalog
            .trades()
            .identifiers(vec![OGF27_P3500.to_string()])
            .execute()
            .unwrap();
        assert_eq!(trades.len(), 21);
        assert_eq!(
            (trades[0].price, trades[0].aggressor_side),
            (Price::from("131.00"), AggressorSide::Sell)
        );
        assert_eq!(
            trades
                .iter()
                .filter(|trade| trade.aggressor_side == AggressorSide::Buy)
                .count(),
            15
        );
        let definition_asked = databento
            .calls()
            .into_iter()
            .find(|call| call.param("schema") == Some("definition"))
            .unwrap();
        assert_eq!(
            (
                definition_asked.param("symbols"),
                definition_asked.param("stype_in")
            ),
            (Some("OGF7 P3500"), Some("raw_symbol"))
        );
        let asked_of_lse: Vec<_> = lse
            .calls()
            .iter()
            .map(|call| {
                (
                    call.param("market").map(ToString::to_string),
                    call.param("pair_id")
                        .or(call.param("symbol"))
                        .or(call.param("underlying"))
                        .map(ToString::to_string),
                    call.param("from").map(ToString::to_string),
                    call.param("to").map(ToString::to_string),
                )
            })
            .collect();
        let call = |market: &str, instrument: &str, span: Option<(&str, &str)>| {
            (
                Some(market.to_string()),
                Some(instrument.to_string()),
                span.map(|(from, _)| from.to_string()),
                span.map(|(_, to)| to.to_string()),
            )
        };
        assert_eq!(
            asked_of_lse,
            [
                call("cme_options", "GCG7", None),
                call(
                    "cme",
                    "7000498055",
                    Some(("2026-11-25T00:00:00Z", "2026-11-26T00:00:00.000000001Z"))
                ),
                call(
                    "cme",
                    "7000498055",
                    Some(("2026-11-26T00:00:00.000000001Z", "2026-11-27T00:00:00Z"))
                ),
            ]
        );
    }

    /// At noon on the 28th the 27th is the day before, which LSE has not loaded while it holds no
    /// row of it. OG's 3500 put traded on the 25th alone, so the 26th's window, a day from the end
    /// of the 25th's, would end at the 27th's first instant and go unwritten. The fill asks the
    /// 25th and 26th apart from the 27th: they are written back, the 27th is not, and the next run
    /// asks the 27th alone.
    #[rstest]
    fn a_fill_reaching_the_day_before_writes_back_the_days_before_it_and_asks_it_again_alone() {
        let dir = tempfile::tempdir().unwrap();
        let databento = MockDatabento::start();
        let requirements = DataRequirements {
            bar_types: vec![],
            ticks: vec![TickSeries {
                data: NautilusDataType::TradeTick,
                instrument_id: InstrumentId::from(OGF27_P3500),
            }],
            custom: vec![],
            options: vec![],
            warmup: SignedDuration::ZERO,
        };
        let window = (november("25T00:00:00"), november("27T23:59:59.999999999"));
        let first = MockLse::start(vec![
            Reply::json(PAIRS_CME_OPTIONS_GCG7),
            Reply::file(OGF27_P3500_TRADES),
            Reply::refusal(404, DATA_UNAVAILABLE),
            Reply::refusal(404, DATA_UNAVAILABLE),
        ]);
        let again = MockLse::start(vec![
            Reply::json(PAIRS_CME_OPTIONS_GCG7),
            Reply::refusal(404, DATA_UNAVAILABLE),
        ]);

        for lse in [&first, &again] {
            fill_at(
                dir.path(),
                lse,
                Some(&databento),
                &requirements,
                vec![],
                window,
                november("28T12:00:00"),
            )
            .unwrap();
        }

        let span = |from: &str, to: &str| (from.to_string(), to.to_string());
        assert_eq!(
            exports(&first),
            [
                span("2026-11-25T00:00:00Z", "2026-11-26T00:00:00.000000001Z"),
                span("2026-11-26T00:00:00.000000001Z", "2026-11-27T00:00:00Z"),
                span("2026-11-27T00:00:00Z", "2026-11-28T00:00:00Z"),
            ]
        );
        assert_eq!(
            exports(&again),
            [span("2026-11-27T00:00:00Z", "2026-11-28T00:00:00Z")]
        );
        assert_eq!(option_trades(dir.path(), OGF27_P3500).len(), 21);
    }

    /// OG's 3500 put traded on none of the eight days from the 18th, so after the 18th's window
    /// each is twice the one before, the fourth clamped to the end: four exports, not eight.
    #[rstest]
    fn an_empty_stretch_is_asked_in_windows_doubling_from_a_day() {
        let dir = tempfile::tempdir().unwrap();
        let databento = MockDatabento::start();
        let lse = MockLse::start(vec![
            Reply::json(PAIRS_CME_OPTIONS_GCG7),
            Reply::refusal(404, DATA_UNAVAILABLE),
            Reply::refusal(404, DATA_UNAVAILABLE),
            Reply::refusal(404, DATA_UNAVAILABLE),
            Reply::refusal(404, DATA_UNAVAILABLE),
        ]);
        let requirements = DataRequirements {
            bar_types: vec![],
            ticks: vec![TickSeries {
                data: NautilusDataType::TradeTick,
                instrument_id: InstrumentId::from(OGF27_P3500),
            }],
            custom: vec![],
            options: vec![],
            warmup: SignedDuration::ZERO,
        };

        fill_at(
            dir.path(),
            &lse,
            Some(&databento),
            &requirements,
            vec![],
            (november("18T00:00:00"), november("25T23:59:59.999999999")),
            november("28T12:00:00"),
        )
        .unwrap();

        let span = |from: &str, to: &str| (from.to_string(), to.to_string());
        assert_eq!(
            exports(&lse),
            [
                span("2026-11-18T00:00:00Z", "2026-11-19T00:00:00.000000001Z"),
                span(
                    "2026-11-19T00:00:00.000000001Z",
                    "2026-11-21T00:00:00.000000001Z"
                ),
                span(
                    "2026-11-21T00:00:00.000000001Z",
                    "2026-11-25T00:00:00.000000001Z"
                ),
                span("2026-11-25T00:00:00.000000001Z", "2026-11-26T00:00:00Z"),
            ]
        );
    }

    // Each export's span, of the exports by listing number
    fn exports(lse: &MockLse) -> Vec<(String, String)> {
        lse.calls()
            .iter()
            .filter(|call| call.param("pair_id").is_some())
            .map(|call| {
                (
                    call.param("from").unwrap().to_string(),
                    call.param("to").unwrap().to_string(),
                )
            })
            .collect()
    }

    /// Gold's options of OG and of its third Friday weekly OG3 at their nearest expiry, over 25
    /// November 2026. Databento defines OG's 3500 put of January 2027 (standing for OG's options)
    /// and OG3's 3700 call and put expiring on 18 December, the nearer expiry, so the set: LSE
    /// stores three trades of the call that day and none of the put.
    fn gold_options_on_the_25th() -> DataRequirements {
        DataRequirements {
            bar_types: vec![],
            ticks: vec![],
            custom: vec![],
            options: vec![
                OptionSeries::new(
                    NautilusDataType::TradeTick,
                    InstrumentId::from("GC.XCEC"),
                    vec![
                        OptionProduct::new("OG").unwrap(),
                        OptionProduct::new("OG3").unwrap(),
                    ],
                    NonZeroUsize::MIN,
                )
                .unwrap(),
            ],
            warmup: SignedDuration::ZERO,
        }
    }

    /// GCG7 of 2027, `GCG27.XCEC`, the future OG3Z26's options sit on, as GCZ26 is defined but for
    /// its id and expiry. No capture of its definition is at hand, so the catalog holds it before
    /// a fill, which answers it from there.
    fn gcg27() -> InstrumentAny {
        let InstrumentAny::FuturesContract(mut future) = gcz26() else {
            unreachable!("a future");
        };
        future.id = InstrumentId::from(GCG27);
        future.raw_symbol = Symbol::from("GCG7");
        future.expiration_ns = "2027-02-24T19:30:00Z".parse::<Timestamp>().unwrap().into();
        InstrumentAny::FuturesContract(future)
    }

    fn fill_gold_options(
        dir: &Path,
        lse: &MockLse,
        databento: &MockDatabento,
    ) -> anyhow::Result<()> {
        fill_at(
            dir,
            lse,
            Some(databento),
            &gold_options_on_the_25th(),
            vec![gcg27()],
            (november("25T00:00:00"), november("25T23:59:59.999999999")),
            november("28T12:00:00"),
        )
    }

    /// Every definition stored by a fill of the 25th, by id: each contract's earliest, of the 24th,
    /// the day before the window, beside GCG27's. The 25th defines none earlier, so it stores none.
    const DEFINED_ON_THE_24TH: [&str; 4] = [GCG27, OG3Z26_C3700, OG3Z26_P3700, OGF27_P3500];

    fn option_definitions(dir: &Path) -> Vec<String> {
        let catalog = ParquetDataCatalog::new(dir, None, None, None, None);
        let mut ids: Vec<String> = catalog
            .instruments(None, None, None)
            .unwrap()
            .iter()
            .map(|instrument| Instrument::id(instrument).to_string())
            .collect();
        ids.sort();
        ids
    }

    fn option_trades(dir: &Path, id: &str) -> Vec<(Price, AggressorSide)> {
        ParquetDataCatalog::new(dir, None, None, None, None)
            .trades()
            .identifiers(vec![id.to_string()])
            .execute()
            .unwrap()
            .iter()
            .map(|trade| (trade.price, trade.aggressor_side))
            .collect()
    }

    // What LSE was asked: each lookup's market and name, each export's listing
    fn asked_of_lse(lse: &MockLse) -> Vec<(String, String)> {
        lse.calls()
            .iter()
            .map(|call| {
                (
                    call.param("market").unwrap().to_string(),
                    call.param("pair_id")
                        .or(call.param("symbol"))
                        .or(call.param("underlying"))
                        .unwrap()
                        .to_string(),
                )
            })
            .collect()
    }

    fn lse_call(market: &str, instrument: &str) -> (String, String) {
        (market.to_string(), instrument.to_string())
    }

    /// LSE's CME stream carries as many contracts at once at Level 1 as LSE's WebSocket
    /// documentation gives the CME key's plan, `cme:liteplus` in its captured usage: 10,000,
    /// quotes and trades of any CME Group venue's contract counting together, COMEX's options
    /// beside CME's future.
    #[tokio::test]
    async fn the_cme_key_s_plan_sets_the_contracts_lse_streams_at_once_at_level_1() {
        let lse = MockLse::start(vec![Reply::json(USAGE_CME_LITEPLUS)]);
        let config = LseDataClientConfig::builder()
            .base_url_http(lse.url().to_string())
            .cme_api_key(SecretString::from(CME_API_KEY))
            .build();

        let limits = StreamLimits::new(vec![stream_limit(config).await.unwrap()]);

        // Each contract's quotes and trades, ESZ26's among them, and a depth, which Level 1 does
        // not carry
        let streamed = |count: usize| -> Vec<(NautilusDataType, InstrumentId)> {
            (1..count)
                .map(|strike| InstrumentId::from(format!("OGF27 C{strike}.XCEC").as_str()))
                .chain([InstrumentId::from("ESZ26.XCME")])
                .flat_map(|id| {
                    [
                        (NautilusDataType::QuoteTick, id),
                        (NautilusDataType::TradeTick, id),
                    ]
                })
                .chain([(
                    NautilusDataType::OrderBookDepth,
                    InstrumentId::from("GCG27.XCEC"),
                )])
                .collect()
        };
        limits.refuse_past(&streamed(10_000)).unwrap();
        let err = limits
            .refuse_past(&streamed(10_001))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("10001") && err.contains("cme:liteplus"),
            "{err}"
        );
        let [call] = <[_; 1]>::try_from(lse.calls()).unwrap();
        assert_eq!(
            (call.path.as_str(), call.api_key.as_deref()),
            ("/v3/usage", Some(CME_API_KEY))
        );
    }

    /// Each product is asked of Databento by its parent symbol a day at a time, Databento's end
    /// exclusive: both of COMEX's products on the last weekday before the window, Tuesday the 24th,
    /// which defines contracts, then each over the window. Every contract it defines is stored.
    /// The set's contracts are filled from LSE alone, their definitions answered from the catalog,
    /// then GCG27, the future they sit on, which LSE holds no trade of here. OG's put, out of the
    /// set, is not asked.
    #[rstest]
    fn an_option_series_fill_stores_its_products_definitions_and_fills_its_set_alone() {
        let dir = tempfile::tempdir().unwrap();
        let databento = MockDatabento::start_with_glbx_range(GLBX_RANGE_27_NOVEMBER);
        let lse = MockLse::start(vec![
            Reply::json(PAIRS_CME_OPTIONS_GCG7),
            Reply::file(OG3Z26_C3700_TRADES),
            Reply::refusal(404, DATA_UNAVAILABLE),
            Reply::json(PAIRS_GCG7),
            Reply::refusal(404, DATA_UNAVAILABLE),
        ]);

        fill_gold_options(dir.path(), &lse, &databento).unwrap();

        assert_eq!(option_definitions(dir.path()), DEFINED_ON_THE_24TH);
        assert_eq!(
            option_trades(dir.path(), OG3Z26_C3700),
            [
                (Price::from("46.50"), AggressorSide::Buy),
                (Price::from("47.40"), AggressorSide::Sell),
                (Price::from("64.90"), AggressorSide::Buy),
            ]
        );
        assert_eq!(option_trades(dir.path(), OGF27_P3500), []);
        let definitions: Vec<_> = databento
            .calls()
            .iter()
            .filter(|call| call.param("schema") == Some("definition"))
            .map(|call| {
                ["symbols", "stype_in", "start", "end"]
                    .map(|param| call.param(param).unwrap().to_string())
            })
            .collect();
        let parent = |symbols: &str, (start, end): (&str, &str)| {
            [symbols, "parent", start, end].map(String::from)
        };
        let the_24th = ("1795478400000000000", "1795564800000000000");
        let the_25th = ("1795564800000000000", "1795651200000000000");
        assert_eq!(
            definitions,
            [
                parent("OG.OPT", the_24th),
                parent("OG3.OPT", the_24th),
                parent("OG.OPT", the_25th),
                parent("OG3.OPT", the_25th),
            ]
        );
        assert_eq!(
            asked_of_lse(&lse),
            [
                lse_call("cme_options", "GCG7"),
                lse_call("cme", "7026674522"),
                lse_call("cme", "7026674562"),
                lse_call("cme", "GCG7"),
                lse_call("cme", "4000000192"),
            ]
        );
    }

    /// LSE lists OG3Z6's call but not its put, which Databento defines and the set holds: the
    /// fill stores the call's trades and none of the put's, whose listing LSE is asked again for
    /// once and whose trades it is never asked, and goes on to GCG27, warning once, naming the put,
    /// that its trades are absent, as a live run of the set does.
    #[rstest]
    fn an_option_series_fill_of_a_member_lse_lists_no_listing_of_warns_once_and_fills_the_rest() {
        let name = "an_option_series_fill_of_a_member_lse_lists_no_listing_of_warns_once_and_fills_the_rest";

        // The fill's node logs through Nautilus' logger, which prints its records
        if let Some(printed) = crate::log_capture::run_alone(module_path!(), name) {
            let warned: Vec<&str> = printed
                .lines()
                .filter(|line| line.contains("no listing"))
                .collect();
            let [warning] = <[&str; 1]>::try_from(warned).unwrap();
            assert!(
                warning.contains("[WARN]") && warning.contains(OG3Z26_P3700),
                "{warning}"
            );
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let databento = MockDatabento::start_with_glbx_range(GLBX_RANGE_27_NOVEMBER);
        let lse = MockLse::start(vec![
            Reply::json(PAIRS_CME_OPTIONS_GCG7_WITHOUT_OG3Z6_P3700),
            Reply::file(OG3Z26_C3700_TRADES),
            Reply::json(PAIRS_CME_OPTIONS_GCG27),
            Reply::json(PAIRS_CME_OPTIONS_GCG7_WITHOUT_OG3Z6_P3700),
            Reply::json(PAIRS_GCG7),
            Reply::refusal(404, DATA_UNAVAILABLE),
        ]);

        fill_gold_options(dir.path(), &lse, &databento).unwrap();

        assert_eq!(option_trades(dir.path(), OG3Z26_C3700).len(), 3);
        assert_eq!(option_trades(dir.path(), OG3Z26_P3700), []);
        assert_eq!(
            asked_of_lse(&lse),
            [
                lse_call("cme_options", "GCG7"),
                lse_call("cme", "7026674522"),
                lse_call("cme_options", "GCG27"),
                lse_call("cme_options", "GCG7"),
                lse_call("cme", "GCG7"),
                lse_call("cme", "4000000192"),
            ]
        );
    }

    /// A live run's LSE client of GC's options, connected to a mock LSE answering GCG7's listings,
    /// GCG27's, none, and GCG7's again, and a mock CME stream. Its cache defines OGF27's 3500 call,
    /// which LSE lists, and its 3500 put moved to expire on 29 December, which it lists none of.
    struct LiveCme {
        lse: MockLse,
        stream: ::lse::testing::MockExchangeStream,
        client: Box<dyn DataClient>,
        unlisted: InstrumentId,
        listed: InstrumentId,
    }

    impl LiveCme {
        async fn connected() -> Self {
            use ::lse::testing::{
                CME_ESZ6_DOCUMENTED, MockExchangeStream, dbn_frames, ogf27_p3500, sent,
            };
            use nautilus_common::{
                cache::Cache, factories::DataClientFactory, live::runner::replace_data_event_sender,
            };
            use nautilus_model::enums::OptionKind;

            let lse = MockLse::start(vec![
                Reply::json(PAIRS_CME_OPTIONS_GCG7),
                Reply::json(PAIRS_CME_OPTIONS_GCG27),
                Reply::json(PAIRS_CME_OPTIONS_GCG7),
            ]);
            let stream = MockExchangeStream::cme(|_, _| {
                sent(dbn_frames(
                    &CME_ESZ6_DOCUMENTED.replace("ESZ6", "OGF7 C3500"),
                ))
            });
            let InstrumentAny::OptionContract(mut unlisted) = ogf27_p3500() else {
                unreachable!("an option")
            };
            let mut listed = unlisted.clone();
            listed.id = InstrumentId::from("OGF27 C3500.XCEC");
            listed.raw_symbol = "OGF7 C3500".into();
            listed.option_kind = OptionKind::Call;
            listed.expiration_ns = "2026-12-28T18:30:00Z".parse::<Timestamp>().unwrap().into();
            unlisted.expiration_ns = "2026-12-29T18:30:00Z".parse::<Timestamp>().unwrap().into();
            let mut cache = Cache::default();
            for option in [&unlisted, &listed] {
                cache
                    .add_instrument(InstrumentAny::OptionContract(option.clone()))
                    .unwrap();
            }
            let (tx, _events) = tokio::sync::mpsc::unbounded_channel();
            replace_data_event_sender(tx);
            let config = LseDataClientConfig::builder()
                .base_url_http(lse.url().to_string())
                .base_url_ws_cme(stream.url().to_string())
                .cme_api_key(SecretString::from(CME_API_KEY))
                .cme_calls_per_minute(NonZeroU32::new(6000).unwrap())
                .option_underlyings(vec![InstrumentId::from("GC.XCEC")])
                .build();
            let factory = LseDataClientFactory::new();
            let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
            let mut client = factory
                .create(
                    factory.name(),
                    &config,
                    Rc::new(RefCell::new(cache)).into(),
                    clock,
                )
                .unwrap();
            client.connect().await.unwrap();
            Self {
                lse,
                stream,
                client,
                unlisted: unlisted.id,
                listed: listed.id,
            }
        }

        fn trades(id: InstrumentId) -> SubscribeTrades {
            SubscribeTrades::new(
                vec![id],
                Some(ClientId::from("LSE")),
                None,
                nautilus_core::UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            )
        }

        /// The symbols each subscription of the stream named.
        fn streamed(&self) -> Vec<serde_json::Value> {
            self.stream
                .received()
                .into_iter()
                .map(|(_, frame)| frame["symbols"].clone())
                .collect()
        }
    }

    /// The warnings logged that LSE lists no listing of an option.
    fn unlisted_warnings() -> Vec<String> {
        crate::log_capture::lines()
            .into_iter()
            .filter(|line| line.starts_with("WARN") && line.contains("no listing"))
            .collect()
    }

    async fn warned() {
        nautilus_common::testing::wait_until_async(
            || {
                let warned = !unlisted_warnings().is_empty();
                async move { warned }
            },
            std::time::Duration::from_secs(10),
        )
        .await;
    }

    fn on_its_own_runtime(test: impl std::future::Future<Output = ()>) {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(test);
    }

    /// A live run's LSE client of GC's options streams the members LSE lists and none of one it
    /// lists no listing of, which stays defined: its subscription asks GCG7's listings again once,
    /// warns once naming it, and streams nothing; its drop as it leaves the set and its
    /// subscription as it joins again are no error and ask LSE nothing more, as a fill of the set
    /// treats it.
    #[rstest]
    fn a_live_member_lse_lists_no_listing_of_warns_once_and_streams_nothing() {
        let name = "a_live_member_lse_lists_no_listing_of_warns_once_and_streams_nothing";
        if !crate::log_capture::alone(module_path!(), name) {
            return;
        }
        crate::log_capture::capture(log::LevelFilter::Warn);
        on_its_own_runtime(async {
            let mut live = LiveCme::connected().await;

            live.client
                .subscribe_trades(LiveCme::trades(live.unlisted))
                .unwrap();
            warned().await;
            let dropped = live.client.unsubscribe_trades(&UnsubscribeTrades::new(
                vec![live.unlisted],
                Some(ClientId::from("LSE")),
                None,
                nautilus_core::UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            ));
            live.client
                .subscribe_trades(LiveCme::trades(live.unlisted))
                .unwrap();
            live.client
                .subscribe_trades(LiveCme::trades(live.listed))
                .unwrap();
            live.stream
                .wait_until(|received| !received.is_empty())
                .await;
            live.client.disconnect().await.unwrap();

            dropped.unwrap();
            assert_eq!(live.streamed(), [serde_json::json!(["OGF7 C3500"])]);
            assert_eq!(live.lse.calls().len(), 3);
            let [warning] = <[String; 1]>::try_from(unlisted_warnings()).unwrap();
            assert!(warning.contains(OGF27_P3500), "{warning}");
        });
    }

    /// A member's trades and quotes, subscribed at once, look it up twice at once, both missing
    /// it: the client warns of it once. The listed call subscribed after them streams once both
    /// lookups are done.
    #[rstest]
    fn two_lookups_at_once_of_a_member_lse_lists_no_listing_of_warn_once() {
        let name = "two_lookups_at_once_of_a_member_lse_lists_no_listing_of_warn_once";
        if !crate::log_capture::alone(module_path!(), name) {
            return;
        }
        crate::log_capture::capture(log::LevelFilter::Warn);
        on_its_own_runtime(async {
            let mut live = LiveCme::connected().await;

            live.client
                .subscribe_trades(LiveCme::trades(live.unlisted))
                .unwrap();
            live.client
                .subscribe_quotes(SubscribeQuotes::new(
                    vec![live.unlisted],
                    Some(ClientId::from("LSE")),
                    None,
                    nautilus_core::UUID4::new(),
                    UnixNanos::default(),
                    None,
                    None,
                ))
                .unwrap();
            warned().await;
            live.client
                .subscribe_trades(LiveCme::trades(live.listed))
                .unwrap();
            live.stream
                .wait_until(|received| !received.is_empty())
                .await;
            live.client.disconnect().await.unwrap();

            assert_eq!(live.streamed(), [serde_json::json!(["OGF7 C3500"])]);
            assert_eq!(live.lse.calls().len(), 3);
            let [warning] = <[String; 1]>::try_from(unlisted_warnings()).unwrap();
            assert!(warning.contains(OGF27_P3500), "{warning}");
        });
    }

    /// Databento defines no option of OG's or OG3's on the five weekdays before the window, 18 to
    /// 24 November, so nothing listed then could be missed: the fill goes on to the window's day,
    /// whose definitions it stores, and fills the set of that day.
    #[rstest]
    fn an_option_series_fill_with_no_definition_a_week_before_its_window_fills_the_window() {
        let dir = tempfile::tempdir().unwrap();
        let the_18th_to_the_24th = &[
            "1795478400000000000",
            "1795392000000000000",
            "1795132800000000000",
            "1795046400000000000",
            "1794960000000000000",
        ];
        let databento =
            MockDatabento::start_defining_none_on(GLBX_RANGE_27_NOVEMBER, the_18th_to_the_24th);
        let lse = MockLse::start(vec![
            Reply::json(PAIRS_CME_OPTIONS_GCG7),
            Reply::file(OG3Z26_C3700_TRADES),
            Reply::refusal(404, DATA_UNAVAILABLE),
            Reply::json(PAIRS_GCG7),
            Reply::refusal(404, DATA_UNAVAILABLE),
        ]);

        fill_gold_options(dir.path(), &lse, &databento).unwrap();

        let asked: Vec<(String, String)> = databento
            .calls()
            .iter()
            .filter(|call| call.param("schema") == Some("definition"))
            .map(|call| {
                (
                    call.param("symbols").unwrap().to_string(),
                    call.param("start").unwrap().to_string(),
                )
            })
            .collect();
        let mut expected = Vec::new();

        for day in the_18th_to_the_24th {
            for parent in ["OG.OPT", "OG3.OPT"] {
                expected.push((parent.to_string(), (*day).to_string()));
            }
        }

        for parent in ["OG.OPT", "OG3.OPT"] {
            expected.push((parent.to_string(), "1795564800000000000".to_string()));
        }
        assert_eq!(asked, expected);
        assert_eq!(
            option_definitions(dir.path()),
            [GCG27, OG3Z26_C3700, OG3Z26_P3700, OGF27_P3500]
        );
        assert_eq!(option_trades(dir.path(), OG3Z26_C3700).len(), 3);
    }

    /// OG3Z26's call and put sit on GCG27, so the fill reads GCG27's trades over the slice its
    /// options are in the set, the 25th, by GCG7's listing in LSE's `cme`, its definition answered
    /// from the catalog as any future's (`gcg27`). No capture of GCG7's trades is at hand, so LSE's
    /// export of OG3Z6 C3700's trades of that day stands in for its answer.
    #[rstest]
    fn an_option_series_fill_fills_its_members_underlying_over_their_slices() {
        let dir = tempfile::tempdir().unwrap();
        let databento = MockDatabento::start_with_glbx_range(GLBX_RANGE_27_NOVEMBER);
        let lse = MockLse::start(vec![
            Reply::json(PAIRS_CME_OPTIONS_GCG7),
            Reply::file(OG3Z26_C3700_TRADES),
            Reply::refusal(404, DATA_UNAVAILABLE),
            Reply::json(PAIRS_GCG7),
            Reply::file(OG3Z26_C3700_TRADES),
        ]);

        fill_gold_options(dir.path(), &lse, &databento).unwrap();

        let exports: Vec<_> = lse
            .calls()
            .iter()
            .filter(|call| call.param("pair_id") == Some("4000000192"))
            .map(|call| {
                (
                    call.param("from").unwrap().to_string(),
                    call.param("to").unwrap().to_string(),
                )
            })
            .collect();
        assert_eq!(
            exports,
            [(
                "2026-11-25T00:00:00Z".to_string(),
                "2026-11-26T00:00:00Z".to_string()
            )]
        );
        assert_eq!(option_trades(dir.path(), GCG27).len(), 3);
    }

    /// Runs the definitions step of a fill of gold's options over `window` into the catalog at
    /// `dir`, as `venues::fill_history` runs it before the node, and returns the product and day
    /// each definition ask named, its start in nanoseconds.
    fn define_gold_options(
        dir: &Path,
        databento: &MockDatabento,
        window: (Timestamp, Timestamp),
    ) -> Vec<(String, String)> {
        let (defined, asked) = try_define_gold_options(dir, databento, window);
        defined.unwrap();
        asked
    }

    /// Runs `define_gold_options`' step, returning whether it succeeded beside the asks it made.
    fn try_define_gold_options(
        dir: &Path,
        databento: &MockDatabento,
        window: (Timestamp, Timestamp),
    ) -> (anyhow::Result<()>, Vec<(String, String)>) {
        let mut catalog = ParquetDataCatalog::new(dir, None, None, None, None);
        let history =
            DatabentoHistory::with_base_url(&format!("db-{}", "0".repeat(29)), databento.url())
                .unwrap();
        let before = databento.calls().len();
        let defined = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(crate::venues::option_slices(
                &mut catalog,
                &crate::venues::databento::DefinitionFiles::of_catalog(dir),
                &gold_options_on_the_25th(),
                window,
                &history,
            ))
            .map(|_| ());
        let asked = databento.calls()[before..]
            .iter()
            .filter(|call| call.param("schema") == Some("definition"))
            .map(|call| {
                (
                    call.param("symbols").unwrap().to_string(),
                    call.param("start").unwrap().to_string(),
                )
            })
            .collect();
        (defined, asked)
    }

    const THE_24TH: &str = "1795478400000000000";
    const THE_25TH: &str = "1795564800000000000";
    const THE_26TH: &str = "1795651200000000000";

    fn of_both_products(days: &[&str]) -> Vec<(String, String)> {
        days.iter()
            .flat_map(|day| {
                ["OG.OPT", "OG3.OPT"].map(|parent| (parent.to_string(), day.to_string()))
            })
            .collect()
    }

    fn the_25th() -> (Timestamp, Timestamp) {
        (november("25T00:00:00"), november("25T23:59:59.999999999"))
    }

    /// The catalog's definitions stamped in each day asked are the record of it: Tuesday the
    /// 24th, the last weekday before the window, and the 25th, each defined by Databento.
    #[rstest]
    fn a_second_definitions_fill_over_the_same_window_asks_databento_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let databento = MockDatabento::start_with_glbx_range(GLBX_RANGE_27_NOVEMBER);

        let first = define_gold_options(dir.path(), &databento, the_25th());
        let second = define_gold_options(dir.path(), &databento, the_25th());

        assert_eq!(first, of_both_products(&[THE_24TH, THE_25TH]));
        assert_eq!(second, []);
    }

    #[rstest]
    fn a_definitions_fill_over_a_longer_window_asks_only_its_new_days() {
        let dir = tempfile::tempdir().unwrap();
        let databento = MockDatabento::start_with_glbx_range(GLBX_RANGE_27_NOVEMBER);

        define_gold_options(dir.path(), &databento, the_25th());
        let longer = define_gold_options(
            dir.path(),
            &databento,
            (november("25T00:00:00"), november("26T23:59:59.999999999")),
        );

        assert_eq!(longer, of_both_products(&[THE_26TH]));
    }

    /// While Databento's dataset ends at noon on the 26th, that day is asked short of its end, so
    /// it stores nothing, not even OG3's 3725 call of its midnight snapshot. Asked again once the
    /// day is complete, it stores that call and the 3750 call listed at 15:00.
    #[rstest]
    fn a_day_the_dataset_ends_within_is_asked_again_once_complete() {
        let dir = tempfile::tempdir().unwrap();
        let window = (november("25T00:00:00"), november("26T23:59:59.999999999"));
        let at_noon = MockDatabento::start_with_glbx_range(GLBX_RANGE_26_NOVEMBER_NOON);
        let complete = MockDatabento::start_with_glbx_range(GLBX_RANGE_27_NOVEMBER);

        define_gold_options(dir.path(), &at_noon, window);
        let again = define_gold_options(dir.path(), &complete, window);

        assert_eq!(again, of_both_products(&[THE_26TH]));
        let defined_at = |id: &str| -> Vec<Timestamp> {
            ParquetDataCatalog::new(dir.path(), None, None, None, None)
                .instruments(Some(&[id.to_string()]), None, None)
                .unwrap()
                .iter()
                .map(|instrument| Timestamp::from(instrument.ts_init()))
                .collect()
        };
        assert_eq!(
            (
                defined_at("OG3Z26 C3725.XCEC"),
                defined_at("OG3Z26 C3750.XCEC")
            ),
            (vec![november("26T00:00:00")], vec![november("26T15:00:00")])
        );
    }

    /// A day Databento defines nothing on stores no definition, but its answer is kept as each
    /// product's DBN file of the day, so it is not asked again.
    #[rstest]
    fn a_day_databento_defines_nothing_on_is_not_asked_again() {
        let dir = tempfile::tempdir().unwrap();
        let databento = MockDatabento::start_defining_none_on(GLBX_RANGE_27_NOVEMBER, &[THE_26TH]);
        let window = (november("25T00:00:00"), november("26T23:59:59.999999999"));

        let first = define_gold_options(dir.path(), &databento, window);
        let again = define_gold_options(dir.path(), &databento, window);

        let window_days = ["OG.OPT", "OG3.OPT"].into_iter().flat_map(|parent| {
            [THE_25TH, THE_26TH].map(|day| (parent.to_string(), day.to_string()))
        });
        assert_eq!(
            first,
            of_both_products(&[THE_24TH])
                .into_iter()
                .chain(window_days)
                .collect::<Vec<_>>()
        );
        assert_eq!(again, []);
        let files = dir.path().join("databento/GLBX.MDP3");
        assert!(
            ["OG.OPT", "OG3.OPT"].iter().all(|parent| files
                .join(parent)
                .join("2026-11-26.definition.dbn.zst")
                .is_file()),
            "{}",
            files.display()
        );
    }

    /// Databento's gateway timing out a day's ask (504) is asked again, and the fill goes on.
    #[rstest]
    fn a_day_databento_s_gateway_times_out_is_asked_again() {
        let dir = tempfile::tempdir().unwrap();
        let databento = MockDatabento::start_refusing_first(GLBX_RANGE_27_NOVEMBER, &[], &[504]);

        let asked = define_gold_options(dir.path(), &databento, the_25th());

        let mut expected = vec![("OG.OPT".to_string(), THE_24TH.to_string())];
        expected.extend(of_both_products(&[THE_24TH, THE_25TH]));
        assert_eq!(asked, expected);
        assert_eq!(
            option_definitions(dir.path()),
            [OG3Z26_C3700, OG3Z26_P3700, OGF27_P3500]
        );
    }

    /// Databento refusing a day's ask itself (422) fails the fill at once, naming the day, and
    /// leaves no file of it, so the next fill asks it again.
    #[rstest]
    fn a_day_databento_refuses_fails_the_fill_and_keeps_no_file() {
        let dir = tempfile::tempdir().unwrap();
        let databento = MockDatabento::start_refusing_first(GLBX_RANGE_27_NOVEMBER, &[], &[422]);

        let (defined, asked) = try_define_gold_options(dir.path(), &databento, the_25th());

        let err = defined.unwrap_err();
        assert!(format!("{err:#}").contains("OG.OPT.XCEC"), "{err:#}");
        assert_eq!(asked, [("OG.OPT".to_string(), THE_24TH.to_string())]);
        assert!(
            !dir.path()
                .join("databento/GLBX.MDP3/OG.OPT/2026-11-24.definition.dbn.zst")
                .exists()
        );
    }

    /// LSE's quota stops the fill at the put. The next run asks LSE for the put and GCG27, the
    /// future the set sits on, alone, and a third asks for them alone again: Nautilus records an
    /// empty answer only by extending a stored file beside it
    /// (`ParquetDataCatalog::record_empty_coverage`), and neither traded here. The later runs store
    /// no definition, the first's DBN files recording each day it asked.
    #[rstest]
    fn an_option_series_fill_stopped_by_a_quota_resumes_asking_only_what_is_missing() {
        let dir = tempfile::tempdir().unwrap();
        let databento = MockDatabento::start_with_glbx_range(GLBX_RANGE_27_NOVEMBER);
        let stopped = MockLse::start(vec![
            Reply::json(PAIRS_CME_OPTIONS_GCG7),
            Reply::file(OG3Z26_C3700_TRADES),
            Reply::refusal(429, ROWS_EXHAUSTED),
        ]);
        let resuming = MockLse::start(vec![
            Reply::json(PAIRS_CME_OPTIONS_GCG7),
            Reply::refusal(404, DATA_UNAVAILABLE),
            Reply::json(PAIRS_GCG7),
            Reply::refusal(404, DATA_UNAVAILABLE),
        ]);
        let again = MockLse::start(vec![
            Reply::json(PAIRS_CME_OPTIONS_GCG7),
            Reply::refusal(404, DATA_UNAVAILABLE),
            Reply::json(PAIRS_GCG7),
            Reply::refusal(404, DATA_UNAVAILABLE),
        ]);

        let err = fill_gold_options(dir.path(), &stopped, &databento)
            .unwrap_err()
            .to_string();
        fill_gold_options(dir.path(), &resuming, &databento).unwrap();
        fill_gold_options(dir.path(), &again, &databento).unwrap();

        let refusal: serde_json::Value = serde_json::from_str(ROWS_EXHAUSTED).unwrap();
        let message = refusal["message"].as_str().unwrap();
        assert!(err.contains(message), "{message}: {err}");
        assert_eq!(
            asked_of_lse(&resuming),
            [
                lse_call("cme_options", "GCG7"),
                lse_call("cme", "7026674562"),
                lse_call("cme", "GCG7"),
                lse_call("cme", "4000000192"),
            ]
        );
        assert_eq!(asked_of_lse(&again), asked_of_lse(&resuming));
        assert_eq!(option_trades(dir.path(), OG3Z26_C3700).len(), 3);
        assert_eq!(option_definitions(dir.path()), DEFINED_ON_THE_24TH);
    }

    /// A contract counts from its earliest definition whatever order the windows are filled in:
    /// with OG3's 3700 call stored as Databento defines it on the 26th, a fill of the 25th stores
    /// the 25th's definition beside it and fills the call's trades of that day.
    #[rstest]
    fn an_option_series_fill_of_a_day_before_a_stored_definition_fills_its_contracts_of_that_day() {
        let dir = tempfile::tempdir().unwrap();
        let databento = MockDatabento::start_with_glbx_range(GLBX_RANGE_27_NOVEMBER);
        let lse = MockLse::start(vec![
            Reply::json(PAIRS_CME_OPTIONS_GCG7),
            Reply::file(OG3Z26_C3700_TRADES),
            Reply::refusal(404, DATA_UNAVAILABLE),
            Reply::json(PAIRS_GCG7),
            Reply::refusal(404, DATA_UNAVAILABLE),
        ]);
        let manifest = env!("CARGO_MANIFEST_DIR");
        let mut on_the_26th: Vec<InstrumentAny> = crate::venues::databento::read_options(
            &mut crate::venues::databento::datasets().unwrap(),
            Path::new(&format!(
                "{manifest}/src/venues/databento/test_data/definition_og3z6_c3700_p3700.dbn.zst"
            )),
        )
        .unwrap()
        .into_iter()
        .filter(|contract| contract.id == InstrumentId::from(OG3Z26_C3700))
        .map(InstrumentAny::OptionContract)
        .collect();
        let InstrumentAny::OptionContract(call) = &mut on_the_26th[0] else {
            panic!("not an option");
        };
        (call.ts_event, call.ts_init) = (
            november("26T00:00:00").into(),
            november("26T00:00:00").into(),
        );

        fill_at(
            dir.path(),
            &lse,
            Some(&databento),
            &gold_options_on_the_25th(),
            [on_the_26th, vec![gcg27()]].concat(),
            (november("25T00:00:00"), november("25T23:59:59.999999999")),
            november("28T12:00:00"),
        )
        .unwrap();

        assert_eq!(
            option_trades(dir.path(), OG3Z26_C3700),
            [
                (Price::from("46.50"), AggressorSide::Buy),
                (Price::from("47.40"), AggressorSide::Sell),
                (Price::from("64.90"), AggressorSide::Buy),
            ]
        );
    }

    /// The definition is Databento's. Neither client claims a venue, so each request reaches the
    /// client it names.
    #[rstest]
    fn a_cme_group_fill_takes_its_definition_from_databento_and_its_trades_and_quotes_from_lse() {
        let dir = tempfile::tempdir().unwrap();
        let lse = MockLse::start(vec![
            Reply::json(PAIRS_GCZ6),
            Reply::file(GCZ26_TRADES),
            Reply::file(GCZ26_QUOTES),
        ]);
        let databento = MockDatabento::start();
        let second: (Timestamp, Timestamp) = (
            "2026-11-12T14:30:00Z".parse().unwrap(),
            "2026-11-12T14:30:00.999999999Z".parse().unwrap(),
        );

        let requirements = DataRequirements {
            bar_types: vec![],
            ticks: [NautilusDataType::TradeTick, NautilusDataType::QuoteTick]
                .map(|data| TickSeries {
                    data,
                    instrument_id: InstrumentId::from(GCZ26),
                })
                .to_vec(),
            custom: vec![],
            options: vec![],
            warmup: SignedDuration::ZERO,
        };

        fill_from(
            dir.path(),
            &lse,
            Some(&databento),
            &requirements,
            vec![],
            second,
        )
        .unwrap();

        let mut catalog = ParquetDataCatalog::new(dir.path(), None, None, None, None);
        let [InstrumentAny::FuturesContract(definition)] = &catalog
            .instruments(Some(&[GCZ26.to_string()]), None, None)
            .unwrap()[..]
        else {
            panic!("not one futures contract");
        };
        assert_eq!(
            (
                definition.raw_symbol.as_str(),
                definition.price_precision,
                definition.price_increment,
                definition.multiplier,
                Timestamp::from(definition.expiration_ns),
            ),
            (
                "GCZ6",
                2,
                Price::from("0.10"),
                Quantity::from(100),
                "2026-12-29T18:30:00Z".parse().unwrap(),
            )
        );
        let trades = catalog
            .trades()
            .identifiers(vec![GCZ26.to_string()])
            .execute()
            .unwrap();
        assert_eq!(trades.len(), 38);
        assert_eq!(
            (trades[0].ts_event, trades[0].price),
            (
                UnixNanos::from(1_794_493_800_001_418_191),
                Price::from("3908.10")
            )
        );
        let quotes = catalog
            .quotes()
            .identifiers(vec![GCZ26.to_string()])
            .execute()
            .unwrap();
        assert_eq!(quotes.len(), 636);
        let asked_of_databento: Vec<_> = databento
            .calls()
            .iter()
            .map(|call| {
                (
                    call.path.clone(),
                    call.param("schema").map(ToString::to_string),
                )
            })
            .collect();
        assert_eq!(
            asked_of_databento,
            [
                ("/v0/metadata.get_dataset_range".to_string(), None),
                (
                    "/v0/timeseries.get_range".to_string(),
                    Some("definition".to_string())
                ),
            ]
        );
        let asked_of_lse: Vec<_> = lse
            .calls()
            .iter()
            .map(|call| {
                (
                    call.path.clone(),
                    call.param("pair_id")
                        .or(call.param("symbol"))
                        .map(ToString::to_string),
                    call.param("data").map(ToString::to_string),
                    call.api_key.clone(),
                )
            })
            .collect();
        let call = |path: &str, instrument: &str, data: Option<&str>| {
            (
                path.to_string(),
                Some(instrument.to_string()),
                data.map(ToString::to_string),
                Some(CME_API_KEY.to_string()),
            )
        };
        assert_eq!(
            asked_of_lse,
            [
                call("/v3/pairs", "GCZ6", None),
                call("/v3/export", "4000000002", Some("trades")),
                call("/v3/export", "4000000002", Some("quotes")),
            ]
        );
    }

    /// A window past the end of Databento's `GLBX.MDP3`, captured at 09:31:40.093383 on 13 November
    /// 2026.
    #[rstest]
    fn a_cme_group_fill_past_databento_s_dataset_end_asks_its_definition_up_to_that_end() {
        let dir = tempfile::tempdir().unwrap();
        let lse = MockLse::start(vec![
            Reply::json(PAIRS_GCZ6),
            Reply::refusal(404, DATA_UNAVAILABLE),
        ]);
        let databento = MockDatabento::start();
        let requirements = DataRequirements {
            bar_types: vec![],
            ticks: vec![TickSeries {
                data: NautilusDataType::TradeTick,
                instrument_id: InstrumentId::from(GCZ26),
            }],
            custom: vec![],
            options: vec![],
            warmup: SignedDuration::ZERO,
        };

        fill_from(
            dir.path(),
            &lse,
            Some(&databento),
            &requirements,
            vec![],
            (
                "2026-11-13T09:00:00Z".parse().unwrap(),
                "2026-11-13T09:59:59.999999999Z".parse().unwrap(),
            ),
        )
        .unwrap();

        let calls = databento.calls();
        let definition = calls
            .iter()
            .find(|call| call.param("schema") == Some("definition"))
            .unwrap();

        let asked = |param: &str| {
            Timestamp::from_nanosecond(definition.param(param).unwrap().parse().unwrap()).unwrap()
        };
        assert_eq!(
            (asked("start"), asked("end")),
            (
                "2026-11-06T00:00:00Z".parse().unwrap(),
                "2026-11-13T09:31:40.093383Z".parse().unwrap()
            )
        );
        let catalog = ParquetDataCatalog::new(dir.path(), None, None, None, None);
        assert_eq!(
            catalog
                .instruments(Some(&[GCZ26.to_string()]), None, None)
                .unwrap()
                .len(),
            1
        );
    }

    /// A gap starting one nanosecond past UTC midnight before a weekend still asks Databento from
    /// UTC midnight across the preceding weekdays (`#155`).
    #[rstest]
    fn a_cme_group_fill_starting_off_utc_midnight_asks_databento_from_utc_midnight() {
        let dir = tempfile::tempdir().unwrap();
        let lse = MockLse::start(vec![
            Reply::json(PAIRS_GCZ6),
            Reply::refusal(404, DATA_UNAVAILABLE),
            Reply::refusal(404, DATA_UNAVAILABLE),
        ]);
        let databento = MockDatabento::start();
        let requirements = DataRequirements {
            bar_types: vec![],
            ticks: vec![TickSeries {
                data: NautilusDataType::TradeTick,
                instrument_id: InstrumentId::from(GCZ26),
            }],
            custom: vec![],
            options: vec![],
            warmup: SignedDuration::ZERO,
        };

        fill_from(
            dir.path(),
            &lse,
            Some(&databento),
            &requirements,
            vec![],
            (
                "2018-06-29T00:00:00.000000001Z".parse().unwrap(),
                "2018-06-30T23:59:59.999999999Z".parse().unwrap(),
            ),
        )
        .unwrap();

        let calls = databento.calls();
        let definition = calls
            .iter()
            .find(|call| call.param("schema") == Some("definition"))
            .unwrap();

        let asked = |param: &str| {
            Timestamp::from_nanosecond(definition.param(param).unwrap().parse().unwrap()).unwrap()
        };
        assert_eq!(
            (asked("start"), asked("end")),
            (
                "2018-06-25T00:00:00Z".parse().unwrap(),
                "2018-07-01T00:00:00Z".parse().unwrap()
            )
        );
    }

    /// The book depths and deltas of GCZ6 of 2026 over the captured second, as LSE's docs record
    /// them (the adapter's `test_data/`).
    #[rstest]
    fn a_cme_group_fill_takes_its_book_depths_and_deltas_from_lse() {
        let dir = tempfile::tempdir().unwrap();
        let lse = MockLse::start(vec![
            Reply::json(PAIRS_GCZ6),
            Reply::file(GCZ26_BOOK),
            Reply::file(GCZ26_ORDERS),
        ]);
        let databento = MockDatabento::start();
        let second: (Timestamp, Timestamp) = (
            "2026-11-12T14:30:00Z".parse().unwrap(),
            "2026-11-12T14:30:00.999999999Z".parse().unwrap(),
        );
        let requirements = DataRequirements {
            bar_types: vec![],
            ticks: [
                NautilusDataType::OrderBookDepth,
                NautilusDataType::OrderBookDelta,
            ]
            .map(|data| TickSeries {
                data,
                instrument_id: InstrumentId::from(GCZ26),
            })
            .to_vec(),
            custom: vec![],
            options: vec![],
            warmup: SignedDuration::ZERO,
        };

        fill_from(
            dir.path(),
            &lse,
            Some(&databento),
            &requirements,
            vec![],
            second,
        )
        .unwrap();

        let mut catalog = ParquetDataCatalog::new(dir.path(), None, None, None, None);
        let depths = catalog
            .order_book_depths()
            .identifiers(vec![GCZ26.to_string()])
            .execute()
            .unwrap();
        assert_eq!(depths.len(), 4);
        assert_eq!(
            (depths[0].bids[0].price, depths[0].asks[0].price),
            (Price::from("3908.10"), Price::from("3908.30"))
        );
        let deltas = catalog
            .order_book_deltas()
            .identifiers(vec![GCZ26.to_string()])
            .execute()
            .unwrap();
        assert_eq!(deltas.len(), 4);
        assert!(RecordFlag::F_LAST.matches(deltas[3].flags));
        let asked_of_lse: Vec<_> = lse
            .calls()
            .iter()
            .map(|call| call.param("data").map(ToString::to_string))
            .collect();
        assert_eq!(
            asked_of_lse,
            [None, Some("book".to_string()), Some("orders".to_string())]
        );
    }

    /// The captured minute of trades stands for the whole window, and the candles of 14:30 to 14:33
    /// stand for the bars, because LSE has none for 14:34.
    #[rstest]
    fn an_opra_fill_takes_its_definition_from_databento_and_its_trades_and_bars_from_lse() {
        let dir = tempfile::tempdir().unwrap();
        let lse = MockLse::start(vec![
            Reply::file(AAPL_CALL_TRADES),
            Reply::file(AAPL_CALL_MINUTES),
        ]);
        let databento = MockDatabento::start();
        let bar_type = format!("{AAPL_CALL}-1-MINUTE-LAST-EXTERNAL");
        let minutes = (november("12T14:30:00"), november("12T14:34:00"));
        let requirements = DataRequirements {
            bar_types: vec![BarType::from(bar_type.as_str())],
            ticks: vec![TickSeries {
                data: NautilusDataType::TradeTick,
                instrument_id: InstrumentId::from(AAPL_CALL),
            }],
            custom: vec![],
            options: vec![],
            warmup: SignedDuration::ZERO,
        };

        fill_from(
            dir.path(),
            &lse,
            Some(&databento),
            &requirements,
            vec![],
            minutes,
        )
        .unwrap();

        let mut catalog = ParquetDataCatalog::new(dir.path(), None, None, None, None);
        let [InstrumentAny::OptionContract(definition)] = &catalog
            .instruments(Some(&[AAPL_CALL.to_string()]), None, None)
            .unwrap()[..]
        else {
            panic!("not one option contract");
        };

        // Expiry is 16:00 New York, the close of its day, and Databento's record gives no
        // multiplier, so the multiplier is the standard contract's 100.
        assert_eq!(
            (
                definition.raw_symbol.as_str(),
                definition.underlying.as_str(),
                definition.option_kind,
                definition.strike_price,
                Timestamp::from(definition.expiration_ns),
                definition.price_increment,
                definition.multiplier,
            ),
            (
                "AAPL  261120C00355000",
                "AAPL",
                OptionKind::Call,
                Price::from("355.00"),
                november("20T21:00:00"),
                Price::from("0.01"),
                Quantity::from(100),
            )
        );
        let trades = catalog
            .trades()
            .identifiers(vec![AAPL_CALL.to_string()])
            .execute()
            .unwrap();
        assert_eq!(trades.len(), 23);
        assert_eq!(
            (trades[0].ts_event, trades[0].price, trades[0].size),
            (
                UnixNanos::from(november("12T14:30:00.816861166")),
                Price::from("6.70"),
                Quantity::from(1)
            )
        );
        let bars = catalog
            .bars()
            .identifiers(vec![bar_type])
            .execute()
            .unwrap();
        let closes: Vec<_> = bars.iter().map(|bar| (bar.ts_event, bar.close)).collect();
        assert_eq!(
            closes,
            [
                ("14:31:00", "6.22"),
                ("14:32:00", "6.57"),
                ("14:33:00", "6.15"),
                ("14:34:00", "6.40"),
            ]
            .map(|(time, close)| (
                UnixNanos::from(november(&format!("12T{time}"))),
                Price::from(close)
            ))
        );
        let asked_of_databento: Vec<_> = databento
            .calls()
            .iter()
            .map(|call| {
                (
                    call.path.clone(),
                    call.param("dataset").map(ToString::to_string),
                    call.param("symbols").map(ToString::to_string),
                )
            })
            .collect();
        assert_eq!(
            asked_of_databento,
            [
                (
                    "/v0/metadata.get_dataset_range".to_string(),
                    Some("OPRA.PILLAR".to_string()),
                    None
                ),
                (
                    "/v0/timeseries.get_range".to_string(),
                    Some("OPRA.PILLAR".to_string()),
                    Some("AAPL  261120C00355000".to_string())
                ),
            ]
        );
        let mut asked_of_lse: Vec<_> = lse
            .calls()
            .iter()
            .map(|call| {
                [
                    call.path.as_str(),
                    call.param("market").unwrap_or_default(),
                    call.param("symbol").unwrap_or_default(),
                    call.param("timeframe").unwrap_or_default(),
                    call.api_key.as_deref().unwrap_or_default(),
                ]
                .map(ToString::to_string)
            })
            .collect();
        asked_of_lse.sort();
        let export = |timeframe: &str| {
            [
                "/v3/export",
                "us_options",
                "AAPL  261120C00355000",
                timeframe,
                API_KEY,
            ]
            .map(ToString::to_string)
        };
        assert_eq!(asked_of_lse, [export("1m"), export("tick")]);
    }

    #[rstest]
    fn an_xnas_fill_takes_its_definition_from_databento_and_its_data_from_lse() {
        let dir = tempfile::tempdir().unwrap();
        let lse = MockLse::start(vec![
            Reply::file(NVDA_TRADES),
            Reply::file(NVDA_QUOTES),
            Reply::file(NVDA_BOOK),
            Reply::file(NVDA_ORDERS),
        ]);
        let databento = MockDatabento::start();
        let second = (november("12T14:30:00"), november("12T14:30:00.999999999"));
        let requirements = DataRequirements {
            bar_types: vec![],
            ticks: [
                NautilusDataType::TradeTick,
                NautilusDataType::QuoteTick,
                NautilusDataType::OrderBookDepth,
                NautilusDataType::OrderBookDelta,
            ]
            .map(|data| TickSeries {
                data,
                instrument_id: InstrumentId::from(NVDA),
            })
            .to_vec(),
            custom: vec![],
            options: vec![],
            warmup: SignedDuration::ZERO,
        };

        fill_from(
            dir.path(),
            &lse,
            Some(&databento),
            &requirements,
            vec![],
            second,
        )
        .unwrap();

        let mut catalog = ParquetDataCatalog::new(dir.path(), None, None, None, None);
        let [InstrumentAny::Equity(definition)] = &catalog
            .instruments(Some(&[NVDA.to_string()]), None, None)
            .unwrap()[..]
        else {
            panic!("not one equity");
        };
        assert_eq!(
            (
                definition.raw_symbol.as_str(),
                definition.price_precision,
                definition.price_increment,
                definition.lot_size,
            ),
            ("NVDA", 2, Price::from("0.01"), Some(Quantity::from(100)))
        );
        let trades = catalog
            .trades()
            .identifiers(vec![NVDA.to_string()])
            .execute()
            .unwrap();
        assert_eq!(
            trades
                .iter()
                .map(|trade| (trade.price, trade.size))
                .collect::<Vec<_>>(),
            [
                ("211.15", 100),
                ("211.15", 100),
                ("211.14", 200),
                ("211.17", 50)
            ]
            .map(|(price, size)| (Price::from(price), Quantity::from(size)))
        );
        let quotes = catalog
            .quotes()
            .identifiers(vec![NVDA.to_string()])
            .execute()
            .unwrap();
        assert_eq!(quotes.len(), 4);
        let depths = catalog
            .order_book_depths()
            .identifiers(vec![NVDA.to_string()])
            .execute()
            .unwrap();
        assert_eq!(depths.len(), 4);
        assert_eq!(
            (depths[0].bids[0].price, depths[0].asks[0].price),
            (Price::from("211.15"), Price::from("211.17"))
        );
        let deltas = catalog
            .order_book_deltas()
            .identifiers(vec![NVDA.to_string()])
            .execute()
            .unwrap();
        assert_eq!(deltas.len(), 4);
        assert!(RecordFlag::F_LAST.matches(deltas[3].flags));
        let asked_of_databento: Vec<_> = databento
            .calls()
            .iter()
            .map(|call| {
                (
                    call.path.clone(),
                    call.param("dataset").map(ToString::to_string),
                    call.param("symbols").map(ToString::to_string),
                )
            })
            .collect();
        assert_eq!(
            asked_of_databento,
            [
                (
                    "/v0/metadata.get_dataset_range".to_string(),
                    Some("XNAS.ITCH".to_string()),
                    None
                ),
                (
                    "/v0/timeseries.get_range".to_string(),
                    Some("XNAS.ITCH".to_string()),
                    Some("NVDA".to_string())
                ),
            ]
        );
        let mut asked_of_lse: Vec<_> = lse
            .calls()
            .iter()
            .map(|call| {
                [
                    call.path.as_str(),
                    call.param("market").unwrap_or_default(),
                    call.param("symbol").unwrap_or_default(),
                    call.param("data").unwrap_or_default(),
                    call.api_key.as_deref().unwrap_or_default(),
                ]
                .map(ToString::to_string)
            })
            .collect();
        asked_of_lse.sort();
        let export = |data: &str| {
            ["/v3/export", "nasdaq", "NVDA", data, NASDAQ_API_KEY].map(ToString::to_string)
        };
        assert_eq!(
            asked_of_lse,
            [
                export("book"),
                export("orders"),
                export("quotes"),
                export("trades")
            ]
        );
    }
}
