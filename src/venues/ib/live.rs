//! Interactive Brokers clients for the live node.
//!
//! This module provides `nautilus_interactive_brokers`' data and execution client factories and
//! configs, on the gateway for the account's trading mode (`IbGateway`). It also defines what the
//! data client streams (`streams`), how it is asked for an option series' definitions
//! (`option_definitions`), and the IB flags of the live command (`IbLiveArgs`).

use std::collections::HashMap;

use clap::Args;
use ibapi::contracts::{Contract, Currency, Exchange, SecurityType, Symbol};
use jiff::SignedDuration;
use lse::CmeGroupVenue;
use nautilus_core::Params;
use nautilus_interactive_brokers::{
    common::{
        contracts::ConfiguredContract,
        symbology::{Symbology, possible_exchanges_for_venue, symbol_mic_venue},
    },
    config::{
        InteractiveBrokersDataClientConfig, InteractiveBrokersExecutionClientConfig,
        InteractiveBrokersInstrumentProviderConfig,
    },
    data::convert::bar_type_to_ib_bar_size,
    factories::{InteractiveBrokersDataClientFactory, InteractiveBrokersExecutionClientFactory},
};
use nautilus_live::config::RoutingConfig;
use nautilus_model::{
    data::{BarSpecification, BarType, NautilusDataType},
    enums::{AggregationSource, BarAggregation, BookType, PriceType},
    identifiers::{InstrumentId, Venue, futures::parse_futures_symbol},
};
use serde_json::{Value, json};

use super::{
    BAR_PRICES, CURRENCY_PAIR_VENUES, FOREX_VENUE, IbAccount, IbGateway, data_client_config,
};
use crate::{
    live::node::{Clients, ExecClient},
    option_series::OptionSeries,
    strategy::requirements::{CatalogSeries, TickSeries},
    venues::BookFormat,
};

#[derive(Debug, Clone, Args)]
pub(crate) struct IbLiveArgs {
    /// The IB account traded, for example DU1234567 (paper); needed only for IB instruments.
    #[arg(long, env = "NAUTILUS_IB_ACCOUNT_ID")]
    pub(in crate::venues) account: Option<IbAccount>,
    /// IB client id of the node, the adapter default.
    #[arg(long, default_value_t = 1)]
    pub(in crate::venues) client_id: i32,
}

#[derive(Debug, Clone)]
pub(crate) struct IbClients {
    pub(super) data: InteractiveBrokersDataClientConfig,
    pub(super) exec: InteractiveBrokersExecutionClientConfig,
}

/// Checks `client_id`, starts or reuses `account`'s gateway and returns the client configs on it,
/// the data client writing option chains' contracts under `option_venues` (see `option_venues`)
/// and, for the rest, under their exchanges' MICs (`instrument_provider`).
///
/// # Errors
///
/// Returns an error if:
/// - The client id is a multiple of 1000, which IB reserves for the execution client (checked
///   before any gateway starts).
/// - The gateway does not start and log in.
pub(crate) async fn clients(
    account: &IbAccount,
    client_id: i32,
    instrument_ids: &[InstrumentId],
    option_venues: HashMap<String, String>,
) -> anyhow::Result<IbClients> {
    anyhow::ensure!(
        client_id % 1000 != 0,
        "client id {client_id} is a multiple of 1000, which the IB execution client rejects"
    );
    let gateway = IbGateway::of_account(account, client_id).await?;
    Ok(configs(&gateway, account, instrument_ids, option_venues))
}

// The data client is the one history uses (`data_client_config`), so its bars are those
// `fill-catalog` stores, quotes come tick by tick (`batch_quotes: false`, and the adapter falls
// back to `reqMktData` where IB refuses them), data and exec share `gateway`'s client id, so
// they use one connection, and data writes the contracts of option series' chains under the
// venues of `option_venues`.
fn configs(
    gateway: &IbGateway,
    account: &IbAccount,
    instrument_ids: &[InstrumentId],
    option_venues: HashMap<String, String>,
) -> IbClients {
    let instrument_provider = InteractiveBrokersInstrumentProviderConfig {
        load_ids: instrument_ids.iter().copied().collect(),
        ..super::instrument_provider()
    };
    IbClients {
        data: InteractiveBrokersDataClientConfig {
            batch_quotes: false,
            instrument_provider: InteractiveBrokersInstrumentProviderConfig {
                symbol_to_mic_venue: option_venues,
                ..instrument_provider.clone()
            },
            ..data_client_config(gateway.clone())
        },
        exec: InteractiveBrokersExecutionClientConfig {
            host: gateway.host.clone(),
            port: gateway.port,
            client_id: gateway.client_id,
            account_id: Some(account.to_string()),
            instrument_provider,
            ..Default::default()
        },
    }
}

impl IbClients {
    /// Returns the node clients for IB.
    ///
    /// - The data client is routed the venues in `data_venues` whose live data is IB's, or none if
    ///   there are none. It is never the default (see `live::node::Clients`).
    /// - The execution client is the default route for orders, since IB trades venues whose data is
    ///   LSE's.
    pub(crate) fn into_node_clients(self, data_venues: &[Venue]) -> Clients {
        Clients {
            data_factory: Box::new(InteractiveBrokersDataClientFactory::new()),
            data_config: Box::new(self.data),
            data_routing: RoutingConfig {
                default: false,
                venues: (!data_venues.is_empty())
                    .then(|| data_venues.iter().map(ToString::to_string).collect()),
            },
            exec: Some(ExecClient {
                factory: Box::new(InteractiveBrokersExecutionClientFactory::new()),
                config: Box::new(self.exec),
                routing: RoutingConfig::builder().default(true).build(),
            }),
        }
    }
}

/// Returns the params of the definitions request of `series`' contracts to Nautilus' IB data
/// client (`request_instruments`): the option chain of the series' underlying (`ib_contracts`,
/// `build_options_chain`) expiring within `window`, in whole days, and `force_instrument_update`,
/// so that the data engine asks the client rather than a catalog (`dispatch_instruments_request`).
///
/// A futures root (`GC.XCEC`) is IB's continuous future on the exchange of its CME Group venue,
/// which IB's adapter gives (`possible_exchanges_for_venue`), with a second contract asking for
/// the root's futures chain, unbounded, as the adapter answers an options chain without the
/// futures its options sit on. A dated future (`GCG27.XCEC`) is that future, and an `OPRA`
/// underlying a stock on SMART. See `README.md`.
///
/// # Errors
///
/// Returns an error if the underlying is on a CME Group venue and is no futures contract, or on
/// any venue but a CME Group venue and `OPRA`.
pub(crate) fn option_definitions(
    series: &OptionSeries,
    window: SignedDuration,
) -> anyhow::Result<Params> {
    let underlying = series.underlying();
    let cme_group = CmeGroupVenue::of(underlying.venue).is_some();
    let root = cme_group && series.cache_underlying().is_none();
    let contract = match underlying.venue.as_str() {
        _ if root => Contract {
            security_type: SecurityType::ContinuousFuture,
            symbol: Symbol::from(underlying.symbol.as_str()),
            exchange: Exchange::from(
                possible_exchanges_for_venue(underlying.venue.as_str())[0].as_str(),
            ),
            currency: Currency::from("USD"),
            ..Default::default()
        },
        _ if cme_group => {
            anyhow::ensure!(
                parse_futures_symbol(underlying.symbol.as_str()).is_some(),
                "{series}: {underlying} is no futures contract IB lists options on"
            );
            Symbology::new(InteractiveBrokersInstrumentProviderConfig::default().symbology_method)
                .contract(underlying, None)?
        }
        "OPRA" => Contract {
            security_type: SecurityType::Stock,
            symbol: Symbol::from(underlying.symbol.as_str()),
            exchange: Exchange::from("SMART"),
            currency: Currency::from("USD"),
            ..Default::default()
        },
        venue => anyhow::bail!("{series}: IB's client loads no options under {venue}"),
    };
    let futures = root.then(|| ConfiguredContract {
        build_futures_chain: Some(true),
        ..ConfiguredContract::from(contract.clone())
    });
    let chain = ConfiguredContract {
        build_options_chain: Some(true),
        min_expiry_days: Some(0),
        max_expiry_days: Some(u32::try_from(
            u64::try_from(window.as_hours())?.div_ceil(24),
        )?),
        ..ConfiguredContract::from(contract)
    };
    let contracts: Vec<Value> = std::iter::once(chain)
        .chain(futures)
        .map(|contract| contract.to_json_value())
        .collect();
    Ok(Params::new(
        [
            ("ib_contracts".to_string(), Value::Array(contracts)),
            ("force_instrument_update".to_string(), json!(true)),
        ]
        .into(),
    ))
}

/// The venue IB's adapter writes each option series' contracts under, by the IB symbol of their
/// underlying (`symbol_to_mic_venue`): the series' own, as Databento's decoder writes them, a root
/// chain's futures too. A CME Group series' is its exchange's MIC, the venue the adapter converts
/// the exchange to anyway (`convert_exchange_to_mic_venue`, see `instrument_provider`); the map
/// keeps its contracts from a shorter symbol's venue, which the adapter checks first.
///
/// The adapter writes every instrument the data client loads under the venue of the longest symbol
/// of the map that its symbol starts with (`symbol_mic_venue`). A series' contracts carry its own
/// symbol, the longest that theirs starts with, so series whose symbols only start alike each keep
/// their venue. The map holds one venue a symbol, so one symbol on two venues is refused, and so is
/// an instrument of `loaded`, the data client's `load_ids`, whose longest matching series' symbol
/// is on another venue (see `README.md`).
///
/// # Errors
///
/// Returns an error if two series have one IB symbol on different venues, or an instrument of
/// `loaded` has an IB symbol whose longest matching series' is on another venue, naming both.
pub fn option_venues(
    options: &[OptionSeries],
    loaded: &[InstrumentId],
) -> anyhow::Result<HashMap<String, String>> {
    let mut venues: Vec<(String, Venue, &OptionSeries)> = Vec::new();

    for series in options {
        let underlying = series.underlying();
        let symbol = parse_futures_symbol(underlying.symbol.as_str())
            .filter(|_| CmeGroupVenue::of(underlying.venue).is_some())
            .map_or(underlying.symbol.as_str(), |future| future.root)
            .to_string();

        if let Some((_, venue, of)) = venues
            .iter()
            .find(|(other, venue, _)| *venue != underlying.venue && *other == symbol)
        {
            anyhow::bail!(
                "{series} and {of}: IB's client config maps an IB symbol to one venue, so \
                 {symbol}'s options under {} and under {venue} cannot be told apart: read the two \
                 in separate runs",
                underlying.venue
            );
        }
        venues.push((symbol, underlying.venue, series));
    }

    let map: HashMap<String, String> = venues
        .iter()
        .map(|(symbol, venue, _)| (symbol.clone(), venue.to_string()))
        .collect();

    for &id in loaded {
        let symbol = ib_symbol(id)?;
        let contract = Contract {
            symbol: Symbol::from(symbol.as_str()),
            ..Default::default()
        };
        let written = symbol_mic_venue(&contract, &map);

        if let Some((of, venue, series)) = venues.iter().find(|(of, venue, _)| {
            written.as_deref() == Some(venue.as_str())
                && *venue != id.venue
                && symbol.starts_with(of.as_str())
        }) {
            anyhow::bail!(
                "{id} and {series}: IB's client writes every instrument it loads under the venue \
                 of the longest IB symbol its config maps that the instrument's starts with, so \
                 {id}, IB's {symbol}, would be written under {venue}, as {of}'s options are: trade \
                 or read the two in separate runs"
            );
        }
    }
    Ok(map)
}

/// The IB symbol of the contract IB's adapter loads for `id` (`Symbology::contract`), which its
/// `symbol_to_mic_venue` is matched against: a future's, which the contract names by its local
/// symbol alone, is its root.
fn ib_symbol(id: InstrumentId) -> anyhow::Result<String> {
    let contract =
        Symbology::new(InteractiveBrokersInstrumentProviderConfig::default().symbology_method)
            .contract(id, None)?;
    if !contract.symbol.as_str().is_empty() {
        return Ok(contract.symbol.as_str().to_string());
    }
    let local = contract.local_symbol.as_str();
    Ok(parse_futures_symbol(local)
        .map_or(local, |future| future.root)
        .to_string())
}

/// IB's book as Nautilus' IB data client streams it (`venues::book_format`).
///
/// - `L2_MBP` deltas, the rows of IB's market depth by position.
/// - On SMART depth the rows are by posting exchange, so an update can move a row to another price
///   (`subscribe_book_deltas`, `data/core.rs:1249`, `:1301-1306`; `data/streams.rs:1952-2027`).
/// - An `L3_MBO` subscription streams nothing (`core.rs:1262-1268`).
/// - There are no depth snapshots (`common/src/clients/data.rs:171-174`).
/// - A deltas subscription with no depth asks for 20 rows a side (`core.rs:1299`).
pub(in crate::venues) const BOOK: BookFormat = BookFormat {
    deltas: BookType::L2_MBP,
    depth: None,
};

/// The narrowest bars IB keeps up to date: "only ... with bar sizes 5 seconds or greater" (TWS API,
/// "Historical Bar Data"). Real-time bars are 5 seconds.
const KEPT_UP_TO_DATE: SignedDuration = SignedDuration::from_secs(5);

/// Checks that Nautilus' IB data client streams `source`, as a run subscribes to it.
///
/// The client streams:
/// - Quotes (`subscribe_quotes`, `data/core.rs:724`).
/// - Trades (`:979`), but not a currency pair's. The client logs those as unsupported
///   (`:1000-1006`, see `CURRENCY_PAIR_VENUES`).
/// - IB's own (`EXTERNAL`) time bars (`:1093`), priced at one of `BAR_PRICES`, a forex pair's LAST
///   bars aside:
///   - The size must be one IB has (`bar_type_to_ib_bar_size`), and not 1 second. The subscription
///     task fails any other size.
///   - 5 seconds is streamed as real-time bars (`:1166`).
///   - Other sizes are streamed as historical bars kept up to date (`data/streams.rs:817-821`,
///     `KEPT_UP_TO_DATE`).
/// - `L2_MBP` book deltas (`BOOK`).
///
/// The client streams no book depth. Nautilus' `DataClient` default logs "Handler not implemented"
/// (`common/src/clients/data.rs:171-174`).
///
/// # Errors
///
/// Returns an error if the client does not stream `source`, naming it and saying why.
pub(crate) fn streams(source: &CatalogSeries) -> anyhow::Result<()> {
    use NautilusDataType as D;

    match source {
        CatalogSeries::Bars(bar_type) => {
            anyhow::ensure!(
                bar_type.is_externally_aggregated()
                    && BAR_PRICES.contains(&bar_type.spec().price_type)
                    && streamed_size(bar_type),
                "IB streams its own (EXTERNAL) time bars of a size IB has and keeps up to date, \
                 {}, priced LAST, BID, ASK or MID, not {bar_type}",
                streamed_sizes(bar_type.instrument_id()).join(", ")
            );
            anyhow::ensure!(
                !(bar_type.spec().price_type == PriceType::Last
                    && bar_type.instrument_id().venue.as_str() == FOREX_VENUE),
                "IB has no TRADES bars of a forex pair, so it streams no {bar_type}: read its \
                 BID, ASK or MID bars"
            );
        }
        CatalogSeries::Ticks(TickSeries {
            data: D::QuoteTick | D::OrderBookDelta,
            ..
        }) => {}
        CatalogSeries::Ticks(TickSeries {
            data: D::TradeTick,
            instrument_id,
        }) => anyhow::ensure!(
            !CURRENCY_PAIR_VENUES.contains(&instrument_id.venue.as_str()),
            "Nautilus' IB client streams no trades of a currency pair, so IB streams no trades \
             of {instrument_id}: read its quotes"
        ),
        CatalogSeries::Ticks(TickSeries {
            data: D::OrderBookDepth,
            instrument_id,
        }) => anyhow::bail!(
            "Nautilus' IB client streams no book depth, so IB streams none of {instrument_id}: \
             read its book deltas"
        ),
        CatalogSeries::Ticks(ticks) => {
            anyhow::bail!(
                "Nautilus' IB client streams quotes, trades, bars and book deltas, not the {ticks}"
            )
        }
    }
    Ok(())
}

fn streamed_size(bar_type: &BarType) -> bool {
    bar_type_to_ib_bar_size(bar_type).is_ok() && bar_type.spec().timedelta() >= KEPT_UP_TO_DATE
}

// Lists each valid step up to 60 of each time aggregation, so a refusal offers the rule's sizes
fn streamed_sizes(instrument_id: InstrumentId) -> Vec<String> {
    use BarAggregation as A;
    [
        A::Millisecond,
        A::Second,
        A::Minute,
        A::Hour,
        A::Day,
        A::Week,
        A::Month,
        A::Year,
    ]
    .into_iter()
    .flat_map(|aggregation| {
        (1..=60).filter_map(move |step| {
            BarSpecification::new_checked(step, aggregation, PriceType::Last).ok()
        })
    })
    .filter(|&spec| {
        streamed_size(&BarType::new(
            instrument_id,
            spec,
            AggregationSource::External,
        ))
    })
    .map(|spec| format!("{}-{}", spec.step, spec.aggregation))
    .collect()
}

#[cfg(test)]
pub(in crate::venues) fn offline_clients(instrument_ids: &[InstrumentId]) -> IbClients {
    let gateway = IbGateway {
        host: "127.0.0.1".to_string(),
        port: 4002,
        client_id: 11,
    };
    configs(
        &gateway,
        &"DU1234567".parse().unwrap(),
        instrument_ids,
        HashMap::new(),
    )
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroUsize, path::Path};

    use jiff::Timestamp;
    use lse::common::symbol::LseInstrument;
    use nautilus_interactive_brokers::{
        common::contracts::parse_contract_from_json,
        providers::instruments::InteractiveBrokersInstrumentProvider,
    };
    use nautilus_model::instruments::{InstrumentAny, OptionContract};
    use rstest::rstest;

    use super::*;
    use crate::{
        option_series::OptionProduct,
        venues::{
            Broker,
            databento::{datasets, read_options},
            tests::created_oms_type,
        },
    };

    fn gateway() -> IbGateway {
        IbGateway {
            host: "127.0.0.1".to_string(),
            port: 4002,
            client_id: 11,
        }
    }

    fn paper() -> IbAccount {
        "DU1234567".parse().unwrap()
    }

    fn sxr8() -> InstrumentId {
        InstrumentId::from("SXR8.IBIS")
    }

    /// Pins that Nautilus' IB execution client keeps positions netting, whatever its config
    /// (`crates/adapters/interactive_brokers/src/factories.rs:182`).
    /// `Broker::oms_type` copies that setting.
    #[rstest]
    fn drift_the_execution_client_keeps_positions_as_the_broker_answers() {
        let clients = configs(&gateway(), &paper(), &[sxr8()], HashMap::new());

        let created = created_oms_type(clients.into_node_clients(&[]));

        assert_eq!(created, Broker::Ib.oms_type());
    }

    /// Nautilus makes the first data client on no venue the default and refuses another after it.
    #[rstest]
    fn the_data_client_is_routed_its_venues_and_the_execution_client_takes_every_order() {
        let ibis = || configs(&gateway(), &paper(), &[sxr8()], HashMap::new());

        let routed = ibis().into_node_clients(&[Venue::new("IBIS")]);
        let none = ibis().into_node_clients(&[]);

        assert_eq!(
            routed.data_routing,
            RoutingConfig {
                default: false,
                venues: Some(vec!["IBIS".to_string()])
            }
        );
        assert_eq!(none.data_routing, RoutingConfig::default());
        for clients in [routed, none] {
            assert_eq!(
                clients.exec.unwrap().routing,
                RoutingConfig::builder().default(true).build()
            );
        }
    }

    #[rstest]
    fn the_data_client_takes_the_full_session_and_tick_by_tick_quotes() {
        let data = configs(&gateway(), &paper(), &[sxr8()], HashMap::new()).data;
        assert!(!data.batch_quotes);
        assert!(!data.use_regular_trading_hours);
        assert_eq!(
            (data.host.as_str(), data.port, data.client_id),
            ("127.0.0.1", 4002, 11)
        );
        assert_eq!(data.instrument_provider.load_ids, [sxr8()].into());
    }

    #[rstest]
    fn the_exec_client_trades_the_account_on_the_same_connection() {
        let exec = configs(&gateway(), &paper(), &[sxr8()], HashMap::new()).exec;
        assert_eq!(exec.account_id.as_deref(), Some("DU1234567"));
        assert_eq!(
            (exec.host.as_str(), exec.port, exec.client_id),
            ("127.0.0.1", 4002, 11)
        );
        assert_eq!(exec.instrument_provider.load_ids, [sxr8()].into());
    }

    #[tokio::test]
    async fn rejects_a_client_id_ib_reserves_before_starting_the_gateway() {
        let Err(e) = clients(&paper(), 2000, &[sxr8()], HashMap::new()).await else {
            panic!("started");
        };
        assert!(e.to_string().contains("client id 2000"), "{e}");
    }

    fn options_on(underlying: &str, product: &str) -> OptionSeries {
        OptionSeries::new(
            NautilusDataType::TradeTick,
            InstrumentId::from(underlying),
            vec![OptionProduct::new(product).unwrap()],
            NonZeroUsize::MIN,
        )
        .unwrap()
    }

    /// The venue IB's data client writes a contract whose IB symbol is `symbol` under, by the
    /// adapter's own match of its config (`symbol_mic_venue`).
    fn written_under(data: &InteractiveBrokersDataClientConfig, symbol: &str) -> Option<String> {
        let contract = Contract {
            symbol: Symbol::from(symbol),
            ..Default::default()
        };
        symbol_mic_venue(&contract, &data.instrument_provider.symbol_to_mic_venue)
    }

    /// IB's adapter writes a contract under the venue of the longest symbol of its config's map
    /// that the contract's starts with (`symbol_mic_venue`), so series whose IB symbols start
    /// alike on different venues, GC on XCEC beside G and GCI on OPRA, each have their contracts
    /// written under their own venue.
    #[rstest]
    fn option_series_whose_ib_symbols_start_alike_are_each_written_under_their_venue() {
        let series = [
            options_on("GC.XCEC", "OG"),
            options_on("G.OPRA", "G"),
            options_on("GCI.OPRA", "GCI"),
        ];

        let data = configs(
            &gateway(),
            &paper(),
            &[],
            option_venues(&series, &[]).unwrap(),
        )
        .data;

        for (symbol, venue) in [("GC", "XCEC"), ("G", "OPRA"), ("GCI", "OPRA")] {
            assert_eq!(
                written_under(&data, symbol).as_deref(),
                Some(venue),
                "{symbol}"
            );
        }
    }

    /// An instrument whose IB symbol starts with series' on its own venue and on another, GCG27
    /// on XCEC beside GC's options on XCEC and G's on OPRA, is written under the longer's, its
    /// own.
    #[rstest]
    fn an_instrument_whose_longest_matching_series_is_on_its_venue_is_written_under_it() {
        let gcg27 = InstrumentId::from("GCG27.XCEC");
        let series = [options_on("GC.XCEC", "OG"), options_on("G.OPRA", "G")];

        let data = configs(
            &gateway(),
            &paper(),
            &[gcg27],
            option_venues(&series, &[gcg27]).unwrap(),
        )
        .data;

        assert_eq!(written_under(&data, "GC").as_deref(), Some("XCEC"));
    }

    /// The captured IB option definitions of `json`, each keyed as IB's data client keys a
    /// contract of a live run's chains of `GC.XCEC` and `AAPL.OPRA` (`configs`, `option_venues`):
    /// its contract, as the gateway gave it, put through Nautilus' provider
    /// (`resolve_instrument_id_for_contract`).
    ///
    /// The definitions are the adapter's instruments as its option chain loaded them on the paper
    /// gateway on 28 November 2026 (`load_contract_spec` with `build_options_chain`, GC on COMEX
    /// and AAPL on SMART), when helix mapped GC to GLBX, the id they were written under.
    fn ib_options(json: &str) -> Vec<OptionContract> {
        let venues = option_venues(
            &[options_on("GC.XCEC", "OG"), options_on("AAPL.OPRA", "AAPL")],
            &[],
        )
        .unwrap();
        let provider = InteractiveBrokersInstrumentProvider::new(
            configs(&gateway(), &paper(), &[], venues)
                .data
                .instrument_provider,
        )
        .unwrap();
        serde_json::from_str::<Vec<InstrumentAny>>(json)
            .unwrap()
            .into_iter()
            .map(|instrument| {
                let InstrumentAny::OptionContract(mut option) = instrument else {
                    panic!("not an option: {instrument:?}");
                };
                let contract = &option.info.as_ref().unwrap()["contract"];
                option.id = provider
                    .resolve_instrument_id_for_contract(
                        &parse_contract_from_json(contract).unwrap(),
                    )
                    .unwrap();
                option
            })
            .collect()
    }

    /// The option contracts of the DBN file `file` (`databento/test_data/`), as helix reads a
    /// fill's definition files (`databento::read_options`).
    fn dbn_options(file: &str) -> Vec<OptionContract> {
        let manifest = env!("CARGO_MANIFEST_DIR");
        read_options(
            &mut datasets().unwrap(),
            Path::new(&format!("{manifest}/src/venues/databento/test_data/{file}")),
        )
        .unwrap()
    }

    /// The captured definitions of `raw`, an option's symbol at its venue: IB's
    /// (`ib_options`) and Databento's, from `databento`.
    fn defined(raw: &str, databento: &str) -> (OptionContract, OptionContract) {
        let of = |options: Vec<OptionContract>| {
            options
                .into_iter()
                .find(|option| option.raw_symbol.as_str() == raw)
                .unwrap_or_else(|| panic!("no definition of {raw}"))
        };
        (
            of(ib_options(include_str!(
                "test_data/options_ogf27_c3700_aapl_261218c355.json"
            ))),
            of(dbn_options(databento)),
        )
    }

    /// The id LSE's client takes and gives back for `id`, which it streams and fills an option
    /// under (`LseInstrument`).
    fn lse_id(id: InstrumentId) -> InstrumentId {
        match LseInstrument::from_instrument_id(id, 2026).unwrap() {
            LseInstrument::CmeOption(option) => option.instrument_id(),
            LseInstrument::Opra(contract) => contract.instrument_id(),
            other => panic!("not an option: {other:?}"),
        }
    }

    /// An option has one id across its sources: IB's client loading its series' chain live,
    /// helix's fill reading its definition from a DBN file, and LSE's client streaming and filling
    /// it. A CME Group option is under its exchange's MIC, which Databento writes as its
    /// definition's exchange (`XCEC` for OG's), and an OPRA option under OPRA.
    #[rstest]
    #[case::og_s_3700_call_of_january(
        "OGF7 C3700",
        "definition_ogf7_c3700.dbn.zst",
        "OGF27 C3700.XCEC"
    )]
    #[case::aapl_s_355_call_of_december(
        "AAPL  261218C00355000",
        "definition_aapl_261218c355.dbn.zst",
        "AAPL  261218C00355000.OPRA"
    )]
    fn an_option_s_id_is_one_across_ib_its_dbn_definition_and_lse(
        #[case] raw: &str,
        #[case] databento: &str,
        #[case] id: &str,
    ) {
        let (ib, databento) = defined(raw, databento);

        let id = InstrumentId::from(id);
        assert_eq!([ib.id, databento.id], [id; 2]);
        assert_eq!(lse_id(id), id);
    }

    /// Both of IB's clients key a contract they load other than by its id, such as a chain's or a
    /// fill's of an unloaded contract, under its exchange's MIC (`convert_exchange_to_mic_venue`).
    #[rstest]
    #[case::cme("ES", "ESZ6", "202612", "CME", "ESZ26.XCME")]
    #[case::cbot("ZN", "ZNH7", "202703", "CBOT", "ZNH27.XCBT")]
    #[case::nymex("CL", "CLZ6", "202612", "NYMEX", "CLZ26.XNYM")]
    #[case::comex("GC", "GCZ6", "202612", "COMEX", "GCZ26.XCEC")]
    fn both_clients_key_a_cme_group_future_by_its_exchange_s_mic(
        #[case] symbol: &str,
        #[case] local: &str,
        #[case] month: &str,
        #[case] exchange: &str,
        #[case] id: &str,
    ) {
        let clients = configs(&gateway(), &paper(), &[], HashMap::new());
        let future = Contract {
            security_type: SecurityType::Future,
            symbol: Symbol::from(symbol),
            local_symbol: local.to_string(),
            last_trade_date_or_contract_month: month.to_string(),
            exchange: Exchange::from(exchange),
            currency: Currency::from("USD"),
            ..Default::default()
        };

        let keyed: Vec<InstrumentId> = [
            clients.data.instrument_provider,
            clients.exec.instrument_provider,
        ]
        .into_iter()
        .map(|config| {
            InteractiveBrokersInstrumentProvider::new(config)
                .unwrap()
                .resolve_instrument_id_for_contract(&future)
                .unwrap()
        })
        .collect();

        assert_eq!(keyed, [InstrumentId::from(id); 2]);
    }

    /// IB's adapter takes a CME Group MIC's exchange itself (`possible_exchanges_for_venue`), so an
    /// option series' chain is asked on its underlying's exchange: a calendar root's as IB's
    /// continuous future, a dated future's as that future.
    #[rstest]
    #[case::a_cme_future("ESH27.XCME", "ES", "FUT", "CME")]
    #[case::a_cbot_future("ZNH27.XCBT", "OZN", "FUT", "CBOT")]
    #[case::a_nymex_future("CLZ26.XNYM", "LO", "FUT", "NYMEX")]
    #[case::a_comex_future("GCG27.XCEC", "OG", "FUT", "COMEX")]
    #[case::a_comex_root("GC.XCEC", "OG", "CONTFUT", "COMEX")]
    fn a_cme_group_series_chain_is_asked_on_its_underlying_s_exchange(
        #[case] underlying: &str,
        #[case] product: &str,
        #[case] security_type: &str,
        #[case] exchange: &str,
    ) {
        let params = option_definitions(
            &options_on(underlying, product),
            SignedDuration::from_hours(24),
        )
        .unwrap();

        let chain = &params["ib_contracts"][0];
        assert_eq!(
            [&chain["secType"], &chain["exchange"]],
            [&json!(security_type), &json!(exchange)]
        );
    }

    /// Each series' IB symbol is mapped to its venue, a CME Group future's by its root, the symbol
    /// IB gives its chain's contracts.
    #[rstest]
    fn each_series_symbol_is_mapped_to_its_venue_a_future_s_by_its_root() {
        let venues = option_venues(
            &[
                options_on("GC.XCEC", "OG"),
                options_on("ESH27.XCME", "ES"),
                options_on("SPX.OPRA", "SPX"),
            ],
            &[],
        )
        .unwrap();

        assert_eq!(
            venues,
            HashMap::from(
                [("GC", "XCEC"), ("ES", "XCME"), ("SPX", "OPRA")]
                    .map(|(symbol, venue)| (symbol.to_string(), venue.to_string()))
            )
        );
    }

    /// Pins that the live definitions source of CME Group's and OPRA's options, Nautilus' IB
    /// adapter, and their history definitions source, its Databento decoder, give an option the id,
    /// strike, right, underlying and multiplier the option series reads, so that a live set is a
    /// backtest's. Their activations differ, IB's the expiry less 90 days, and neither is read;
    /// their expiries are pinned apart. Helix relies on it in `option_series::set_at` live.
    #[rstest]
    #[case::og_s_3700_call_of_january("OGF7 C3700", "definition_ogf7_c3700.dbn.zst")]
    #[case::aapl_s_355_call_of_december(
        "AAPL  261218C00355000",
        "definition_aapl_261218c355.dbn.zst"
    )]
    fn drift_ib_and_databento_define_an_option_alike(#[case] raw: &str, #[case] databento: &str) {
        let facts = |option: &OptionContract| {
            (
                option.id,
                option.strike_price,
                option.option_kind,
                option.underlying,
                option.multiplier,
            )
        };

        let (ib, databento) = defined(raw, databento);

        assert_eq!(facts(&ib), facts(&databento));
    }

    /// Pins the expiry each source gives an option: one instant on XCEC, and on OPRA IB's the
    /// close of AAPL's session on SMART, 16:15 New York, a quarter of an hour after Databento's,
    /// OPRA's last trade at 16:00 (`expiry_timestring_to_unix_nanos` takes a session's end where
    /// IB gives no last trade time). A live set of an OPRA series rotates that much after a
    /// backtest's; helix does not translate it (see `option_series`'s README).
    #[rstest]
    #[case::og_s_at_one_instant(
        "OGF7 C3700",
        "definition_ogf7_c3700.dbn.zst",
        SignedDuration::ZERO
    )]
    #[case::aapl_s_at_its_session_s_close_on_ib(
        "AAPL  261218C00355000",
        "definition_aapl_261218c355.dbn.zst",
        SignedDuration::from_mins(15)
    )]
    fn drift_ib_s_expiry_of_an_option_is_databento_s_or_its_session_s_close(
        #[case] raw: &str,
        #[case] databento: &str,
        #[case] later: SignedDuration,
    ) {
        let (ib, databento) = defined(raw, databento);

        assert_eq!(
            Timestamp::from(ib.expiration_ns)
                .duration_since(Timestamp::from(databento.expiration_ns)),
            later
        );
    }

    /// Pins that IB's expiry of a CME weekly option is the instant LSE's listing of it expires at,
    /// so that LSE's listing of a member of a live set, found by the expiry IB's definition gives
    /// (`lse::common::symbol::CmeOption::listing`), is the option's. IB's adapter takes a CME
    /// option's expiry from IB's contract details (`expiry_timestring_to_unix_nanos`); helix relies
    /// on it in the LSE client's lookup of every option it streams live. The definitions are of
    /// the paper gateway's GC chain on 28 November 2026, OG1Z6 P3200 and OG2Z6 P2900 expiring at
    /// 18:30 UTC on 4 and 11 December; LSE's listings its `cme_options` on GCG7 that day. Each of
    /// the chain's 346 OG1, OG2 and OG3 options LSE listed expired at the same instant.
    #[rstest]
    #[case::og1_s_3200_put("OG1Z26 P3200.XCEC", 7_000_496_571)]
    #[case::og2_s_2900_put("OG2Z26 P2900.XCEC", 7_026_674_491)]
    fn drift_ib_s_expiry_of_a_cme_weekly_is_lse_s_listing_s(#[case] id: &str, #[case] pair: u64) {
        let ib = ib_options(include_str!(
            "test_data/options_og1z26_p3200_og2z26_p2900.json"
        ));
        let listings: lse::http::models::LsePairs =
            serde_json::from_str(lse::testing::PAIRS_CME_OPTIONS_GCG7).unwrap();
        let expiry = ib
            .iter()
            .find(|option| option.id == InstrumentId::from(id))
            .map(|option| option.expiration_ns)
            .unwrap();

        let listed =
            lse::common::symbol::CmeOption::from_instrument_id(InstrumentId::from(id), 2026)
                .unwrap()
                .listing(&listings.pairs, Timestamp::from(expiry))
                .unwrap()
                .map(|listing| listing.pair_id);

        assert_eq!(listed, Some(pair));
    }
}
