//! The set rule over gold's options on GLBX and SPX's on OPRA.
//!
//! On GLBX, OG's January options (`OGF27`) expire on 28 December 2026 at 18:30 UTC, and its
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
        option("OGF27 C3700.GLBX", "GCG27", OGF27, LISTED),
        option("OGF27 P3700.GLBX", "GCG27", OGF27, LISTED),
        option("OG1F27 C3700.GLBX", "GCG27", OG1F27, LISTED),
        option("OG4F27 C3700.GLBX", "GCG27", OGF27, LISTED),
        option("OGG27 C3700.GLBX", "GCJ27", OGG27, LISTED),
        option("OGG27 C3800.GLBX", "GCJ27", OGG27, LATE),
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
#[case::the_nearest_expiry(&["OG", "OG1"], 1, at("2026-12-10T00:00:00Z"), &["OGF27 C3700.GLBX", "OGF27 P3700.GLBX"])]
#[case::up_to_its_last_nanosecond(&["OG", "OG1"], 1, before(OGF27), &["OGF27 C3700.GLBX", "OGF27 P3700.GLBX"])]
#[case::the_next_once_an_expiry_passes(&["OG", "OG1"], 1, at(OGF27), &["OG1F27 C3700.GLBX"])]
#[case::a_weekly_expiring_between_two_monthlies(
    &["OG", "OG1"],
    2,
    at("2026-12-10T00:00:00Z"),
    &["OGF27 C3700.GLBX", "OGF27 P3700.GLBX", "OG1F27 C3700.GLBX"]
)]
#[case::the_products_listed_alone(&["OG"], 2, at("2026-12-10T00:00:00Z"), &["OGF27 C3700.GLBX", "OGF27 P3700.GLBX", "OGG27 C3700.GLBX"])]
#[case::a_strike_listed_waits_for_the_next_refresh(&["OG"], 2, at("2026-12-15T12:00:00Z"), &["OGF27 C3700.GLBX", "OGF27 P3700.GLBX", "OGG27 C3700.GLBX"])]
#[case::a_strike_listed_joins_at_the_refresh(
    &["OG"],
    2,
    at("2026-12-16T00:00:00Z"),
    &["OGF27 C3700.GLBX", "OGF27 P3700.GLBX", "OGG27 C3700.GLBX", "OGG27 C3800.GLBX"]
)]
#[case::two_products_expiring_at_one_instant_as_one_expiry(
    &["OG", "OG4"],
    1,
    at("2026-12-10T00:00:00Z"),
    &["OGF27 C3700.GLBX", "OGF27 P3700.GLBX", "OG4F27 C3700.GLBX"]
)]
#[case::every_expiry_when_fewer_are_listed_than_asked(
    &["OG", "OG1", "OG4"],
    5,
    at("2026-12-16T00:00:00Z"),
    &["OGF27 C3700.GLBX", "OGF27 P3700.GLBX", "OG1F27 C3700.GLBX", "OG4F27 C3700.GLBX", "OGG27 C3700.GLBX", "OGG27 C3800.GLBX"]
)]
#[case::nothing_before_the_first_refresh_after_the_listing(&["OG"], 1, at("2026-11-01T12:00:00Z"), &[])]
fn the_set_is_every_contract_of_the_nearest_expiries_known_at_the_last_refresh(
    #[case] products: &[&str],
    #[case] expiries: usize,
    #[case] time: Timestamp,
    #[case] members: &[&str],
) {
    let set = set_at(&series("GC.GLBX", products, expiries), &gold(), time);

    assert_eq!(*set.members(), ids(members));
}

/// OGF27 and OG1F27 are two expiries of options on GCG27 in USD.
#[rstest]
fn the_set_names_nautilus_option_series_of_its_expiries() {
    let set = set_at(
        &series("GC.GLBX", &["OG", "OG1"], 2),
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
                InstrumentId::from("GCG27.GLBX")
            ),
            (
                Ustr::from("GCG27"),
                Ustr::from("USD"),
                UnixNanos::from(at(OG1F27)),
                InstrumentId::from("GCG27.GLBX")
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
        next_change(&series("GC.GLBX", &["OG"], 2), &gold(), after),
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
        slices(&series("GC.GLBX", &["OG", "OG1"], 1), &gold(), start, end),
        [
            slice("OGF27 C3700.GLBX", start, before(OGF27)),
            slice("OGF27 P3700.GLBX", start, before(OGF27)),
            slice("OG1F27 C3700.GLBX", at(OGF27), before(OG1F27)),
            slice("OGG27 C3700.GLBX", at(OG1F27), end),
            slice("OGG27 C3800.GLBX", at(OG1F27), end),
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
    let read = series("GC.GLBX", &["OG1", "OG4"], 1)
        .defined(&defined(gold()))
        .unwrap();

    let read: BTreeSet<InstrumentId> = read.iter().map(|contract| contract.id).collect();
    assert_eq!(read, ids(&["OG1F27 C3700.GLBX", "OG4F27 C3700.GLBX"]));
}

#[rstest]
#[case::a_product_no_definition_names(
    series("GC.GLBX", &["OG", "OGX"], 1),
    gold(),
    &["OGX", "GLBX"]
)]
#[case::a_cme_product_on_another_future(
    series("GC.GLBX", &["OG", "SO"], 1),
    [gold(), vec![option("SOF27 C30.GLBX", "SIH27", OGF27, LISTED)]].concat(),
    &["SO", "SIH27.GLBX", "GC.GLBX"]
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
        InstrumentId::from("GC.GLBX"),
        products
            .iter()
            .map(|code| OptionProduct::new(code).unwrap())
            .collect(),
        NonZeroUsize::MIN,
    )
    .unwrap_err();

    assert!(err.contains(named) && err.contains("GC.GLBX"), "{err}");
}

#[rstest]
fn the_series_is_written_as_declared() {
    assert_eq!(
        series("GC.GLBX", &["OG", "OG1"], 2).to_string(),
        "TradeTick of the options on GC.GLBX of OG, OG1 at their 2 nearest expiries"
    );
}

#[rstest]
#[case::a_cme_product_code("OG1F27 C3700.GLBX", Some("OG1"))]
#[case::a_cme_weekday_weekly("G1MF27 P3650.GLBX", Some("G1M"))]
#[case::an_osi_root_padded("SPX   261218C06000000.OPRA", Some("SPX"))]
#[case::an_osi_root_of_six("ABCDEF261218C00010000.OPRA", Some("ABCDEF"))]
#[case::no_option_venue("OGF27 C3700.XCME", None)]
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
    let earlier = option("OGG27 C3800.GLBX", "GCJ27", OGG27, LISTED);
    let later = option("OGG27 C3800.GLBX", "GCJ27", OGG27, LATE);

    let read = series("GC.GLBX", &["OG"], 1)
        .defined(&defined(vec![later, earlier]))
        .unwrap();

    let read: Vec<(InstrumentId, UnixNanos)> = read
        .iter()
        .map(|contract| (contract.id, contract.ts_init))
        .collect();
    assert_eq!(
        read,
        [(
            InstrumentId::from("OGG27 C3800.GLBX"),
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
        option("OGU26 C3700.GLBX", "GCV26", "2026-08-26T17:30:00Z", JULY),
        option("OGV26 P3700.GLBX", "GCV26", "2026-09-24T17:30:00Z", JULY),
        option("OGZ26 C3700.GLBX", "GCZ26", "2026-11-23T18:30:00Z", JULY),
    ];
    let series = series("GC.GLBX", &["OG"], 2);

    let read = series.defined(&defined(october.clone())).unwrap();

    let read: BTreeSet<InstrumentId> = read.iter().map(|contract| contract.id).collect();
    assert_eq!(
        read,
        ids(&["OGU26 C3700.GLBX", "OGV26 P3700.GLBX", "OGZ26 C3700.GLBX"])
    );
    assert_eq!(
        *set_at(&series, &october, at("2026-08-03T00:00:00Z")).members(),
        ids(&["OGU26 C3700.GLBX", "OGV26 P3700.GLBX"])
    );
}
