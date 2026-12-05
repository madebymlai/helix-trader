//! The set rule over gold's options on XCEC and SPX's on OPRA.
//!
//! On XCEC, OG's January options (`OGF27`) expire on 28 December 2026 at 18:30 UTC, and its
//! February options (`OGG27`) on 26 January 2027. The Friday weekly OG1's January options expire
//! between them, on 8 January, and the weekly OG4's at OGF27's instant. Every definition is known
//! from 1 November 2026, 10:00, so from the refresh at midnight on 2 November, but OGG27's 3800
//! call, listed on 15 December at 09:00, which joins at midnight on 16 December.

use std::num::NonZeroUsize;

use jiff::{SignedDuration, Timestamp};
use nautilus_core::UnixNanos;
use nautilus_databento::loader::DatabentoDataLoader;
use nautilus_model::{
    data::NautilusDataType,
    enums::{AssetClass, OptionKind},
    identifiers::InstrumentId,
    instruments::{InstrumentAny, OptionContract},
    types::{Currency, Price, Quantity},
};
use rstest::rstest;

use super::*;

const OGF27: &str = "2026-12-28T18:30:00Z";
const OG1F27: &str = "2027-01-08T18:30:00Z";
const OGG27: &str = "2027-01-26T18:30:00Z";
const LISTED: &str = "2026-11-01T10:00:00Z";
const LATE: &str = "2026-12-15T09:00:00Z";

fn at(time: &str) -> Timestamp {
    time.parse().unwrap()
}

fn before(time: &str) -> Timestamp {
    at(time) - SignedDuration::from_nanos(1)
}

fn option(id: &str, underlying: &str, expiry: &str, known: &str) -> OptionContract {
    let id = InstrumentId::from(id);
    OptionContract::builder()
        .instrument_id(id)
        .raw_symbol(id.symbol)
        .asset_class(AssetClass::Commodity)
        .underlying(underlying.into())
        .option_kind(OptionKind::Call)
        .strike_price(Price::from("3700.0"))
        .strike_currency(Currency::USD())
        .quote_currency(Currency::USD())
        .settlement_currency(Currency::USD())
        .activation_ns(UnixNanos::default())
        .expiration_ns(UnixNanos::from(at(expiry)))
        .price_precision(1)
        .price_increment(Price::from("0.1"))
        .multiplier(Quantity::from(100))
        .lot_size(Quantity::from(1))
        .ts_event(UnixNanos::from(at(known)))
        .ts_init(UnixNanos::from(at(known)))
        .build()
        .unwrap()
}

fn gold() -> Vec<OptionContract> {
    vec![
        option("OGF27 C3700.XCEC", "GCG27", OGF27, LISTED),
        option("OGF27 P3700.XCEC", "GCG27", OGF27, LISTED),
        option("OG1F27 C3700.XCEC", "GCG27", OG1F27, LISTED),
        option("OG4F27 C3700.XCEC", "GCG27", OGF27, LISTED),
        option("OGG27 C3700.XCEC", "GCJ27", OGG27, LISTED),
        option("OGG27 C3800.XCEC", "GCJ27", OGG27, LATE),
    ]
}

fn series(underlying: &str, products: &[&str], expiries: usize) -> OptionSeries {
    OptionSeries::new(
        NautilusDataType::TradeTick,
        InstrumentId::from(underlying),
        products
            .iter()
            .map(|code| OptionProduct::new(code).unwrap())
            .collect(),
        NonZeroUsize::new(expiries).unwrap(),
    )
    .unwrap()
}

fn ids(ids: &[&str]) -> BTreeSet<InstrumentId> {
    ids.iter().map(|&id| InstrumentId::from(id)).collect()
}

#[rstest]
#[case::the_nearest_expiry(&["OG", "OG1"], 1, at("2026-12-10T00:00:00Z"), &["OGF27 C3700.XCEC", "OGF27 P3700.XCEC"])]
#[case::up_to_its_last_nanosecond(&["OG", "OG1"], 1, before(OGF27), &["OGF27 C3700.XCEC", "OGF27 P3700.XCEC"])]
#[case::the_next_once_an_expiry_passes(&["OG", "OG1"], 1, at(OGF27), &["OG1F27 C3700.XCEC"])]
#[case::a_weekly_expiring_between_two_monthlies(
    &["OG", "OG1"],
    2,
    at("2026-12-10T00:00:00Z"),
    &["OGF27 C3700.XCEC", "OGF27 P3700.XCEC", "OG1F27 C3700.XCEC"]
)]
#[case::the_products_listed_alone(&["OG"], 2, at("2026-12-10T00:00:00Z"), &["OGF27 C3700.XCEC", "OGF27 P3700.XCEC", "OGG27 C3700.XCEC"])]
#[case::a_strike_listed_waits_for_the_next_refresh(&["OG"], 2, at("2026-12-15T12:00:00Z"), &["OGF27 C3700.XCEC", "OGF27 P3700.XCEC", "OGG27 C3700.XCEC"])]
#[case::a_strike_listed_joins_at_the_refresh(
    &["OG"],
    2,
    at("2026-12-16T00:00:00Z"),
    &["OGF27 C3700.XCEC", "OGF27 P3700.XCEC", "OGG27 C3700.XCEC", "OGG27 C3800.XCEC"]
)]
#[case::two_products_expiring_at_one_instant_as_one_expiry(
    &["OG", "OG4"],
    1,
    at("2026-12-10T00:00:00Z"),
    &["OGF27 C3700.XCEC", "OGF27 P3700.XCEC", "OG4F27 C3700.XCEC"]
)]
#[case::every_expiry_when_fewer_are_listed_than_asked(
    &["OG", "OG1", "OG4"],
    5,
    at("2026-12-16T00:00:00Z"),
    &["OGF27 C3700.XCEC", "OGF27 P3700.XCEC", "OG1F27 C3700.XCEC", "OG4F27 C3700.XCEC", "OGG27 C3700.XCEC", "OGG27 C3800.XCEC"]
)]
#[case::nothing_before_the_first_refresh_after_the_listing(&["OG"], 1, at("2026-11-01T12:00:00Z"), &[])]
fn the_set_is_every_contract_of_the_nearest_expiries_known_at_the_last_refresh(
    #[case] products: &[&str],
    #[case] expiries: usize,
    #[case] time: Timestamp,
    #[case] members: &[&str],
) {
    let set = set_at(&series("GC.XCEC", products, expiries), &gold(), time);

    assert_eq!(*set.members(), ids(members));
}

/// OGF27 and OG1F27 are two expiries of options on GCG27 in USD.
#[rstest]
fn the_set_names_nautilus_option_series_of_its_expiries() {
    let set = set_at(
        &series("GC.XCEC", &["OG", "OG1"], 2),
        &gold(),
        at("2026-12-10T00:00:00Z"),
    );

    let series: Vec<(Ustr, Ustr, UnixNanos, InstrumentId)> = set
        .series()
        .iter()
        .map(|id| {
            (
                id.underlying,
                id.settlement_currency,
                id.expiration_ns,
                id.underlying_instrument_id,
            )
        })
        .collect();
    assert_eq!(
        series,
        [
            (
                Ustr::from("GCG27"),
                Ustr::from("USD"),
                UnixNanos::from(at(OGF27)),
                InstrumentId::from("GCG27.XCEC")
            ),
            (
                Ustr::from("GCG27"),
                Ustr::from("USD"),
                UnixNanos::from(at(OG1F27)),
                InstrumentId::from("GCG27.XCEC")
            ),
        ]
    );
}

#[rstest]
#[case::at_the_refresh_a_strike_joins_at(
    at("2026-12-10T00:00:00Z"),
    Some(at("2026-12-16T00:00:00Z"))
)]
#[case::at_an_expiry(at("2026-12-16T00:00:00Z"), Some(at(OGF27)))]
#[case::at_the_last_expiry(at(OGF27), Some(at(OGG27)))]
#[case::never_after_the_last_expiry(at(OGG27), None)]
fn the_set_changes_at_an_expiry_or_at_the_refresh_a_strike_joins_at(
    #[case] after: Timestamp,
    #[case] change: Option<Timestamp>,
) {
    assert_eq!(
        next_change(&series("GC.XCEC", &["OG"], 2), &gold(), after),
        change
    );
}

/// OGF27's day before OG1F27, then OGG27's from OG1F27's expiry, the late strike among them, as
/// it is known by then.
#[rstest]
fn each_contract_is_read_over_the_slice_it_is_in_the_set() {
    let slice = |id: &str, from: Timestamp, to: Timestamp| Slice {
        instrument_id: InstrumentId::from(id),
        from,
        to,
    };
    let (start, end) = (at("2026-12-10T00:00:00Z"), at("2027-01-12T00:00:00Z"));

    assert_eq!(
        slices(&series("GC.XCEC", &["OG", "OG1"], 1), &gold(), start, end),
        [
            slice("OGF27 C3700.XCEC", start, before(OGF27)),
            slice("OGF27 P3700.XCEC", start, before(OGF27)),
            slice("OG1F27 C3700.XCEC", at(OGF27), before(OG1F27)),
            slice("OGG27 C3700.XCEC", at(OG1F27), end),
            slice("OGG27 C3800.XCEC", at(OG1F27), end),
        ]
    );
}

fn spx() -> Vec<OptionContract> {
    vec![
        option(
            "SPX   261218C06000000.OPRA",
            "SPX",
            "2026-12-18T14:30:00Z",
            LISTED,
        ),
        option(
            "SPXW  261211C06000000.OPRA",
            "SPXW",
            "2026-12-11T21:00:00Z",
            LISTED,
        ),
        option(
            "AAPL  261211C00300000.OPRA",
            "AAPL",
            "2026-12-11T21:00:00Z",
            LISTED,
        ),
    ]
}

/// Databento's definitions of SPX's and SPXW's 6000 calls expiring at 21:00 UTC on 18 December
/// 2026, of 25 November (`venues/databento/test_data/`), as Nautilus' Databento decoder gives
/// them: SPX's on SPX, SPXW's on SPXW, its root, as Databento's OPRA record names the underlying.
fn spx_and_spxw_defined() -> Vec<InstrumentAny> {
    let manifest = env!("CARGO_MANIFEST_DIR");
    DatabentoDataLoader::new(Some(
        format!("{manifest}/src/venues/databento/publishers.json").into(),
    ))
    .unwrap()
    .load_instruments(
        std::path::Path::new(&format!(
            "{manifest}/src/venues/databento/test_data/definition_spx_spxw_261218c6000.dbn.zst"
        )),
        false,
        false,
        None,
    )
    .unwrap()
}

#[rstest]
#[case::spx_on_spx("SPX.OPRA", "SPX", "SPX   261218C06000000.OPRA")]
#[case::spxw_on_spxw("SPXW.OPRA", "SPXW", "SPXW  261218C06000000.OPRA")]
fn an_opra_root_s_options_are_on_the_underlying_nautilus_gives_them(
    #[case] underlying: &str,
    #[case] root: &str,
    #[case] contract: &str,
) {
    let read = series(underlying, &[root], 1)
        .defined(&spx_and_spxw_defined())
        .unwrap();

    let read: BTreeSet<InstrumentId> = read.iter().map(|contract| contract.id).collect();
    assert_eq!(read, ids(&[contract]));
}

#[rstest]
fn spxw_named_on_spx_is_refused_naming_spxw_its_underlying() {
    let spx = series("SPX.OPRA", &["SPX", "SPXW"], 1);

    let err = spx
        .defined(&spx_and_spxw_defined())
        .unwrap_err()
        .to_string();

    for named in [spx.to_string().as_str(), "SPXW.OPRA", "SPX.OPRA"] {
        assert!(err.contains(named), "{named}: {err}");
    }
}

fn defined(contracts: Vec<OptionContract>) -> Vec<InstrumentAny> {
    contracts
        .into_iter()
        .map(InstrumentAny::OptionContract)
        .collect()
}

#[rstest]
fn the_definitions_of_a_series_are_those_of_its_products_on_its_underlying() {
    let read = series("GC.XCEC", &["OG1", "OG4"], 1)
        .defined(&defined(gold()))
        .unwrap();

    let read: BTreeSet<InstrumentId> = read.iter().map(|contract| contract.id).collect();
    assert_eq!(read, ids(&["OG1F27 C3700.XCEC", "OG4F27 C3700.XCEC"]));
}

#[rstest]
#[case::a_product_no_definition_names(
    series("GC.XCEC", &["OG", "OGX"], 1),
    gold(),
    &["OGX", "XCEC"]
)]
#[case::a_cme_product_on_another_future(
    series("GC.XCEC", &["OG", "SO"], 1),
    [gold(), vec![option("SOF27 C30.XCEC", "SIH27", OGF27, LISTED)]].concat(),
    &["SO", "SIH27.XCEC", "GC.XCEC"]
)]
#[case::an_opra_root_on_another_underlying(
    series("AAPL.OPRA", &["AAPL", "SPXW"], 1),
    spx(),
    &["SPXW", "SPXW.OPRA", "AAPL.OPRA"]
)]
fn a_series_naming_a_product_not_on_its_underlying_is_refused_naming_it(
    #[case] series: OptionSeries,
    #[case] contracts: Vec<OptionContract>,
    #[case] named: &[&str],
) {
    let err = series.defined(&defined(contracts)).unwrap_err().to_string();

    assert!(err.contains(&series.to_string()), "{err}");
    for named in named {
        assert!(err.contains(named), "{err}");
    }
}

#[rstest]
#[case::no_product(&[], "products")]
#[case::a_product_twice(&["OG", "OG1", "OG"], "OG")]
fn a_series_listing_no_product_or_one_twice_is_refused(
    #[case] products: &[&str],
    #[case] named: &str,
) {
    let err = OptionSeries::new(
        NautilusDataType::TradeTick,
        InstrumentId::from("GC.XCEC"),
        products
            .iter()
            .map(|code| OptionProduct::new(code).unwrap())
            .collect(),
        NonZeroUsize::MIN,
    )
    .unwrap_err();

    assert!(err.contains(named) && err.contains("GC.XCEC"), "{err}");
}

#[rstest]
fn the_series_is_written_as_declared() {
    assert_eq!(
        series("GC.XCEC", &["OG", "OG1"], 2).to_string(),
        "TradeTick of the options on GC.XCEC of OG, OG1 at their 2 nearest expiries"
    );
}

#[rstest]
#[case::a_cme_product_code("OG1F27 C3700.XCEC", Some("OG1"))]
#[case::a_cme_weekday_weekly("G1MF27 P3650.XCEC", Some("G1M"))]
#[case::an_osi_root_padded("SPX   261218C06000000.OPRA", Some("SPX"))]
#[case::an_osi_root_of_six("ABCDEF261218C00010000.OPRA", Some("ABCDEF"))]
#[case::a_cbot_product_code("OZNH27 C112.XCBT", Some("OZN"))]
#[case::cme_globex_s_venue_of_no_row("OGF27 C3700.GLBX", None)]
fn a_contracts_product_is_read_from_its_venues_names(
    #[case] id: &str,
    #[case] product: Option<&str>,
) {
    let contract = option(id, "GCG27", OGF27, LISTED);

    assert_eq!(
        venues::option_product(&contract),
        product.map(|code| OptionProduct::new(code).unwrap())
    );
}

#[rstest]
fn a_product_code_with_whitespace_is_refused() {
    assert!(OptionProduct::new("OG 1").is_err());
    assert!(OptionProduct::new("").is_err());
}

/// A contract counts from its earliest definition, whichever a source stored first. A backtest's
/// cache holds that one: Nautilus registers a contract's definitions in `ts_init` order and keeps
/// the first of those alike but for their times (`BacktestEngine::add_instrument`).
#[rstest]
fn a_contract_defined_twice_is_read_once_as_its_earliest_definition() {
    let earlier = option("OGG27 C3800.XCEC", "GCJ27", OGG27, LISTED);
    let later = option("OGG27 C3800.XCEC", "GCJ27", OGG27, LATE);

    let read = series("GC.XCEC", &["OG"], 1)
        .defined(&defined(vec![later, earlier]))
        .unwrap();

    let read: Vec<(InstrumentId, UnixNanos)> = read
        .iter()
        .map(|contract| (contract.id, contract.ts_init))
        .collect();
    assert_eq!(
        read,
        [(
            InstrumentId::from("OGG27 C3800.XCEC"),
            UnixNanos::from(at(LISTED))
        )]
    );
}

/// OG's September and October options exercise into October's future, GCV26 (COMEX rule
/// 115101), a month GC's roll calendar never trades.
#[rstest]
fn a_roots_options_on_a_contract_of_any_month_are_read() {
    const JULY: &str = "2026-07-01T10:00:00Z";
    let october = vec![
        option("OGU26 C3700.XCEC", "GCV26", "2026-08-26T17:30:00Z", JULY),
        option("OGV26 P3700.XCEC", "GCV26", "2026-09-24T17:30:00Z", JULY),
        option("OGZ26 C3700.XCEC", "GCZ26", "2026-11-23T18:30:00Z", JULY),
    ];
    let series = series("GC.XCEC", &["OG"], 2);

    let read = series.defined(&defined(october.clone())).unwrap();

    let read: BTreeSet<InstrumentId> = read.iter().map(|contract| contract.id).collect();
    assert_eq!(
        read,
        ids(&["OGU26 C3700.XCEC", "OGV26 P3700.XCEC", "OGZ26 C3700.XCEC"])
    );
    assert_eq!(
        *set_at(&series, &october, at("2026-08-03T00:00:00Z")).members(),
        ids(&["OGU26 C3700.XCEC", "OGV26 P3700.XCEC"])
    );
}

/// The live rotator on a strategy whose clock the test moves, its data commands saved as the data
/// engine would take them. The contracts it reads are put in the cache as a definitions client's
/// answer puts them there, stamped when the client loaded them, as IB's adapter stamps them.
mod live {
    use std::{cell::RefCell, rc::Rc};

    use nautilus_common::{
        actor::{DataActor, DataActorNative},
        cache::Cache,
        clock::{Clock, VirtualClock},
        messages::data::{DataCommand, DataResponseEnvelope, RequestCommand},
        msgbus::{
            self, MessagingSwitchboard,
            stubs::{TypedIntoMessageSavingHandler, get_typed_into_message_saving_handler},
        },
        timer::{TimeEvent, TimeEventCallback},
    };
    use nautilus_core::UUID4;
    use nautilus_model::identifiers::{ClientId, StrategyId, TraderId, Venue};
    use nautilus_portfolio::portfolio::Portfolio;
    use nautilus_trading::{
        nautilus_strategy,
        strategy::{StrategyConfig, StrategyCore},
    };
    use serde_json::{Value, json};

    use super::*;

    #[derive(Debug)]
    struct Probe {
        core: StrategyCore,
    }

    nautilus_strategy!(Probe);

    impl DataActor for Probe {}

    struct Run {
        probe: Probe,
        clock: Rc<RefCell<VirtualClock>>,
        sent: TypedIntoMessageSavingHandler<DataCommand>,
    }

    impl Run {
        fn at(now: &str) -> Self {
            let (handler, sent) = get_typed_into_message_saving_handler::<DataCommand>(None);
            msgbus::register_data_command_endpoint(
                MessagingSwitchboard::data_engine_queue_execute(),
                handler,
            );
            let mut probe = Probe {
                core: StrategyCore::new(StrategyConfig {
                    strategy_id: Some(StrategyId::from("PROBE-001")),
                    order_id_tag: Some("001".to_string()),
                    ..Default::default()
                }),
            };
            let clock = Rc::new(RefCell::new(VirtualClock::new()));
            clock
                .borrow_mut()
                .advance_time(UnixNanos::from(super::at(now)), true);
            clock
                .borrow_mut()
                .register_default_handler(TimeEventCallback::from(|_: TimeEvent| {}));
            let cache = Rc::new(RefCell::new(Cache::default()));
            let portfolio = Rc::new(RefCell::new(Portfolio::new(
                clock.clone(),
                cache.clone(),
                None,
            )));
            probe
                .core
                .register(TraderId::from("HELIX-001"), clock.clone(), cache, portfolio)
                .unwrap();
            Self { probe, clock, sent }
        }

        /// Puts `contracts` in the cache, each loaded now, as a definitions client's answer does.
        fn answer(&self, contracts: &[OptionContract]) {
            let now = UnixNanos::from(self.probe.clock().utc_now());
            let cache = self.probe.cache_rc();
            for contract in contracts {
                cache
                    .borrow_mut()
                    .add_instrument(InstrumentAny::OptionContract(OptionContract {
                        ts_event: now,
                        ts_init: now,
                        ..contract.clone()
                    }))
                    .unwrap();
            }
        }

        /// Moves the clock to `time` an hour at a time, handing the rotator each alert on the way,
        /// and returns the rotations it made. An alert set while the clock moves fires at a later
        /// step, as the clock returns the alerts set before it moved alone.
        fn until(&mut self, rotator: &Rotator, time: &str) -> Vec<Rotation> {
            let end = super::at(time);
            let mut rotations = Vec::new();
            let mut now = self.probe.clock().utc_now();
            while now < end {
                now = (now + SignedDuration::from_hours(1)).min(end);
                let events = self
                    .clock
                    .borrow_mut()
                    .advance_time(UnixNanos::from(now), true);

                for event in events {
                    rotations.extend(rotator.on_time_event(&mut self.probe, &event).unwrap());
                }
            }
            rotations
        }

        /// The definitions requests sent: their venue, client and params.
        fn requests(&self) -> Vec<(Option<Venue>, Option<ClientId>, Value)> {
            self.sent
                .get_messages()
                .into_iter()
                .map(|command| match command {
                    DataCommand::Request(RequestCommand::Instruments(request)) => (
                        request.venue,
                        request.client_id,
                        serde_json::to_value(request.params.unwrap()).unwrap(),
                    ),
                    other => panic!("unexpected {other:?}"),
                })
                .collect()
        }

        fn request_ids(&self) -> Vec<UUID4> {
            self.sent
                .get_messages()
                .into_iter()
                .map(|command| match command {
                    DataCommand::Request(RequestCommand::Instruments(request)) => {
                        request.request_id
                    }
                    other => panic!("unexpected {other:?}"),
                })
                .collect()
        }
    }

    fn answered(id: UUID4, failure: Option<&str>) -> DataResponseEnvelope {
        DataResponseEnvelope::terminal(id, failure.map(ToString::to_string))
    }

    fn gold_but_the_late_strike() -> Vec<OptionContract> {
        gold()
            .into_iter()
            .filter(|contract| contract.id != InstrumentId::from("OGG27 C3800.XCEC"))
            .collect()
    }

    /// A January strike the client lists late, on the evening of 14 December.
    fn january_late_strike() -> OptionContract {
        option("OGF27 C3800.XCEC", "GCG27", OGF27, LATE)
    }

    /// Each series' chain is asked of IB's client, the broker of XCEC, as IB's adapter loads it
    /// (`venues::ib::option_definitions`): GC's continuous future on COMEX, its options over 105
    /// days, three of 35 for two expiries, and its futures chain unbounded, which the adapter
    /// answers with every future of the root, as it answers an options chain with no future; asked
    /// of the client rather than the catalog (`force_instrument_update`).
    #[rstest]
    fn a_live_rotator_asks_ib_s_client_for_each_series_chain_and_a_replayed_one_asks_nothing() {
        let gold = series("GC.XCEC", &["OG", "OG1"], 2);
        let mut run = Run::at("2026-12-14T12:00:00Z");

        let replayed = Rotator::replayed(vec![gold.clone()])
            .request(&mut run.probe)
            .unwrap();
        let live = Rotator::live(vec![gold]).request(&mut run.probe).unwrap();

        assert!(!replayed);
        assert!(live);
        let [(venue, client, params)] = <[_; 1]>::try_from(run.requests()).unwrap();
        assert_eq!(
            (venue, client),
            (Some(Venue::new("XCEC")), Some(ClientId::from("IB")))
        );
        let chain = &params["ib_contracts"][0];
        assert_eq!(
            [
                &chain["secType"],
                &chain["symbol"],
                &chain["exchange"],
                &chain["build_options_chain"],
                &chain["min_expiry_days"],
                &chain["max_expiry_days"],
                &params["force_instrument_update"],
            ],
            [
                &json!("CONTFUT"),
                &json!("GC"),
                &json!("COMEX"),
                &json!(true),
                &json!(0),
                &json!(105),
                &json!(true),
            ]
        );
        let futures = &params["ib_contracts"][1];
        assert_eq!(
            [
                &futures["secType"],
                &futures["symbol"],
                &futures["exchange"],
                &futures["build_futures_chain"],
                &futures["min_expiry_days"],
                &futures["max_expiry_days"],
            ],
            [
                &json!("CONTFUT"),
                &json!("GC"),
                &json!("COMEX"),
                &json!(true),
                &Value::Null,
                &Value::Null,
            ]
        );
        assert_eq!(params["ib_contracts"].as_array().unwrap().len(), 2);
    }

    #[rstest]
    fn the_start_waits_for_the_last_answer_and_a_failed_one_is_refused_naming_its_reason() {
        let rotator = Rotator::live(vec![
            series("GC.XCEC", &["OG"], 1),
            series("GC.XCEC", &["OG1"], 1),
        ]);
        let mut run = Run::at("2026-12-14T12:00:00Z");
        rotator.request(&mut run.probe).unwrap();
        let [first, second] = <[UUID4; 2]>::try_from(run.request_ids()).unwrap();
        run.answer(&gold());

        let other = rotator
            .answered(&mut run.probe, &answered(UUID4::new(), None))
            .unwrap();
        let one = rotator
            .answered(&mut run.probe, &answered(first, None))
            .unwrap();
        let failed = rotator
            .answered(
                &mut run.probe,
                &answered(second, Some("IB is not connected")),
            )
            .unwrap_err()
            .to_string();
        let both = Rotator::live(vec![series("GC.XCEC", &["OG"], 1)]);
        both.request(&mut run.probe).unwrap();
        let last = *run.request_ids().last().unwrap();

        assert!(!other && !one);
        let weeklies = series("GC.XCEC", &["OG1"], 1).to_string();
        assert!(
            failed.contains("IB is not connected") && failed.contains(&weeklies),
            "{failed}"
        );
        assert!(
            both.answered(&mut run.probe, &answered(last, None))
                .unwrap()
        );
    }

    /// The chain windows the requests asked IB's client for, in days.
    fn windows(run: &Run) -> Vec<Value> {
        run.requests()
            .into_iter()
            .map(|(_, _, params)| params["ib_contracts"][0]["max_expiry_days"].clone())
            .collect()
    }

    /// A start's answer within the chain's 70 days, for one expiry and the next, lists one OG
    /// expiry, as a product listing less often than monthly would: the rotator asks again over
    /// twice the window, whose answer lists the next one, 26 March 2027, so the start's set and
    /// the rotation at the front's expiry are a backtest's.
    #[rstest]
    fn a_live_start_widens_the_chain_until_it_lists_the_expiries_read_and_the_next() {
        let rotator = Rotator::live(vec![series("GC.XCEC", &["OG"], 1)]);
        let mut run = Run::at("2026-12-14T12:00:00Z");
        rotator.request(&mut run.probe).unwrap();
        run.answer(&[option("OGF27 C3700.XCEC", "GCG27", OGF27, LISTED)]);
        let first = *run.request_ids().last().unwrap();

        let narrow = rotator
            .answered(&mut run.probe, &answered(first, None))
            .unwrap();
        run.answer(&[option(
            "OGJ27 C3700.XCEC",
            "GCK27",
            "2027-03-26T17:30:00Z",
            LISTED,
        )]);
        let second = *run.request_ids().last().unwrap();
        let wide = rotator
            .answered(&mut run.probe, &answered(second, None))
            .unwrap();

        assert!(!narrow);
        assert!(wide);
        assert_eq!(windows(&run), [json!(70), json!(140)]);
    }

    /// The window widens up to 366 days, past which the start goes on with the expiries listed.
    #[rstest]
    fn a_live_start_widens_the_chain_up_to_a_year_then_reads_what_is_listed() {
        let rotator = Rotator::live(vec![series("GC.XCEC", &["OG"], 1)]);
        let mut run = Run::at("2026-12-14T12:00:00Z");
        rotator.request(&mut run.probe).unwrap();
        run.answer(&[option("OGF27 C3700.XCEC", "GCG27", OGF27, LISTED)]);
        let mut started = Vec::new();

        for _ in 0..4 {
            let last = *run.request_ids().last().unwrap();
            started.push(
                rotator
                    .answered(&mut run.probe, &answered(last, None))
                    .unwrap(),
            );
        }

        assert_eq!(started, [false, false, false, true]);
        assert_eq!(
            windows(&run),
            [json!(70), json!(140), json!(280), json!(366)]
        );
    }

    /// A refresh's answer listing too few expiries is asked again over a wider window, as a
    /// start's is.
    #[rstest]
    fn a_refresh_widens_the_chain_as_a_start_does() {
        let gold = series("GC.XCEC", &["OG"], 1);
        let rotator = Rotator::live(vec![gold]);
        let mut run = Run::at("2026-12-14T12:00:00Z");
        run.answer(&[
            option("OGF27 C3700.XCEC", "GCG27", OGF27, LISTED),
            option("OGG27 C3700.XCEC", "GCJ27", OGG27, LISTED),
        ]);
        rotator
            .start(&mut run.probe, at("2026-12-14T12:00:00Z"))
            .unwrap();
        run.until(&rotator, "2026-12-29T00:00:00Z");
        let refreshes = run.requests().len();
        let last = *run.request_ids().last().unwrap();

        rotator
            .answered(&mut run.probe, &answered(last, None))
            .unwrap();

        let windows = windows(&run);
        assert_eq!(windows.len(), refreshes + 1);
        assert_eq!(windows[refreshes - 1..], [json!(70), json!(140)]);
    }

    /// The client lists every contract at the start with no time of its listing, so each counts
    /// from the latest refresh: the late strike, listed at 09:00 that day, is in the set at a start
    /// at noon, where a backtest counts it from the next refresh.
    #[rstest]
    fn at_the_start_every_contract_the_client_lists_counts_from_the_latest_refresh() {
        let rotator = Rotator::live(vec![series("GC.XCEC", &["OG"], 2)]);
        let mut run = Run::at("2026-12-15T12:00:00Z");
        run.answer(&gold());

        let rotation = rotator
            .start(&mut run.probe, at("2026-12-15T12:00:00Z"))
            .unwrap();

        let [change] = <[SetChange; 1]>::try_from(rotation.changes.clone()).unwrap();
        assert_eq!(
            change.joined,
            ids(&[
                "OGF27 C3700.XCEC",
                "OGF27 P3700.XCEC",
                "OGG27 C3700.XCEC",
                "OGG27 C3800.XCEC"
            ])
        );
        let joined: Vec<InstrumentId> = rotation.joined().iter().map(|(_, id)| *id).collect();
        assert!(
            joined.contains(&InstrumentId::from("GCG27.XCEC"))
                && joined.contains(&InstrumentId::from("GCJ27.XCEC")),
            "{joined:?}"
        );
    }

    /// From a start on 14 December the rotator asks for the definitions 15 minutes before each
    /// midnight. A January strike the client lists in answer to the request before the 15th joins
    /// at that midnight, and OG's January options leave as they expire, as a backtest's set
    /// does over definitions known when the client listed them.
    #[rstest]
    fn a_strike_listed_before_a_refresh_joins_at_it_and_an_expiry_rotates_as_a_backtest_does() {
        let gold = series("GC.XCEC", &["OG"], 1);
        let rotator = Rotator::live(vec![gold.clone()]);
        let mut run = Run::at("2026-12-14T12:00:00Z");
        run.answer(&gold_but_the_late_strike());
        rotator
            .start(&mut run.probe, at("2026-12-14T12:00:00Z"))
            .unwrap();
        let mut rotations = run.until(&rotator, "2026-12-14T23:45:00Z");
        assert_eq!(run.requests().len(), 1, "the refresh's request at 23:45");
        run.answer(&[january_late_strike()]);
        let listed = UnixNanos::from(run.probe.clock().utc_now());

        rotations.extend(run.until(&rotator, "2026-12-29T00:00:00Z"));

        let changed: Vec<(Timestamp, BTreeSet<InstrumentId>, BTreeSet<InstrumentId>)> = rotations
            .iter()
            .flat_map(|rotation| {
                rotation
                    .changes
                    .iter()
                    .map(|change| (rotation.time, change.joined.clone(), change.left.clone()))
            })
            .collect();
        assert_eq!(
            changed,
            [
                (
                    at("2026-12-15T00:00:00Z"),
                    ids(&["OGF27 C3800.XCEC"]),
                    ids(&[])
                ),
                (
                    at(OGF27),
                    ids(&["OGG27 C3700.XCEC"]),
                    ids(&["OGF27 C3700.XCEC", "OGF27 P3700.XCEC", "OGF27 C3800.XCEC"])
                ),
            ]
        );
        let mut backtest = gold_but_the_late_strike();
        backtest.push(OptionContract {
            ts_init: listed,
            ..january_late_strike()
        });

        for rotation in &rotations {
            for change in &rotation.changes {
                assert_eq!(change.set, set_at(&gold, &backtest, rotation.time));
            }
        }
        assert_eq!(run.requests().len(), 15, "a request before each midnight");
    }

    /// A model strategy reading no option series has a live rotator of none, which asks for no
    /// definitions and sets no alert, of a refresh or of a change.
    #[rstest]
    fn a_live_rotator_of_no_series_asks_nothing_and_sets_no_alert() {
        let rotator = Rotator::live(vec![]);
        let mut run = Run::at("2026-12-14T12:00:00Z");

        let requested = rotator.request(&mut run.probe).unwrap();
        let rotation = rotator
            .start(&mut run.probe, at("2026-12-14T12:00:00Z"))
            .unwrap();

        assert!(!requested);
        assert!(rotation.changes.is_empty() && rotation.joined().is_empty());
        assert_eq!(run.probe.clock().timer_names(), Vec::<&str>::new());
        assert!(run.requests().is_empty());
    }

    /// A weekly is listed only some weeks: a product the client lists no contract of now is
    /// passed over until it is, but a series of which it lists none reads nothing and is refused.
    #[rstest]
    #[case::one_product_unlisted(&["OG", "OG2"], None)]
    #[case::every_product_unlisted(&["OG2", "OG3"], Some("no contract of its products"))]
    fn at_the_start_a_series_the_client_lists_none_of_is_refused(
        #[case] products: &[&str],
        #[case] refused: Option<&str>,
    ) {
        let named = series("GC.XCEC", products, 1);
        let rotator = Rotator::live(vec![named.clone()]);
        let mut run = Run::at("2026-12-14T12:00:00Z");
        run.answer(&gold());

        let started = rotator.start(&mut run.probe, at("2026-12-14T12:00:00Z"));

        match (started, refused) {
            (Ok(rotation), None) => assert_eq!(
                *rotation.changes[0].set.members(),
                ids(&["OGF27 C3700.XCEC", "OGF27 P3700.XCEC"])
            ),
            (Err(e), Some(refused)) => {
                let err = format!("{e:#}");
                assert!(
                    err.contains(&named.to_string()) && err.contains(refused),
                    "{err}"
                );
            }
            (started, refused) => panic!("{started:?} for {refused:?}"),
        }
    }
}
