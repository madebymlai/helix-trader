//! Turns the broker's symbols into Nautilus instruments and gives them their identity.
//!
//! A symbol's instrument is `XAUUSD.<venue>`. It uses the symbol name cTrader lists
//! (`ProtoOALightSymbol.symbolName`) on the broker's configured venue. cTrader's `symbolId` differs
//! between servers, so the adapter looks it up by name on each connection and never stores it.
//!
//! A symbol becomes a `Cfd` when its quote asset is a currency Nautilus knows and either:
//! - its base asset is also a currency Nautilus knows (forex, metals such as XAU, crypto), or
//! - its cTrader asset class and symbol category classify it as an index CFD (cash or forward).
//!
//! cTrader products are cash-settled contracts for difference, which Nautilus' `Cfd` models
//! (`docs/concepts/instruments/cfd.md`). The mapping follows how Nautilus' IB adapter defines IB's
//! CFDs (`adapters/interactive_brokers/src/providers/parse.rs`):
//!
//! - For currency-backed symbols, `base_currency` is `Some(base)` and the asset class comes from
//!   its Nautilus currency type: FX for fiat, Commodity for a metal, Cryptocurrency for crypto.
//! - For index CFDs, `base_currency` is `None` and the asset class is `AssetClass::Index`,
//!   classified from cTrader's `ProtoOAAssetClass` and `ProtoOASymbolCategory`.
//! - Prices have `digits` decimals. cTrader's integer prices are in 1/100000.
//! - Sizes are in units of the base asset. Volumes are in cents of a unit.
//! - `stepVolume` / 100 is the size increment, and its decimals are the precision.
//! - `minVolume`, `maxVolume` and `lotSize` / 100 are the minimum, maximum and lot (XAUUSD: 100
//!   oz; US500: 1 CFD).
//! - Margins are the broker's own (`margin`). Initial and maintenance are both 1 / the symbol's
//!   leverage on the account. Nautilus' AX adapter takes its venue's margin rates the same way
//!   (`adapters/architect_ax/src/http/parse.rs`).
//! - Instruments are stamped at receipt, because a symbol carries no time.
//!
//! The adapter refuses spread-betting, test, equity, non-currency commodity, bond and unrecognized
//! symbols, naming the symbol and why.

use std::{collections::HashMap, str::FromStr};

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::NautilusDataType,
    enums::{AssetClass, CurrencyType},
    identifiers::{InstrumentId, Symbol, Venue},
    instruments::Cfd,
    types::{Currency, Price, Quantity},
};
use rust_decimal::Decimal;

use super::messages::{
    ProtoOaAsset, ProtoOaAssetClass, ProtoOaDynamicLeverage, ProtoOaLightSymbol, ProtoOaSymbol,
    ProtoOaSymbolCategory,
};
use crate::SERVED_DATA;

pub(crate) fn symbol_name(id: InstrumentId) -> &'static str {
    id.symbol.inner().as_str()
}

pub(crate) fn instrument_id(name: &str, venue: Venue) -> anyhow::Result<InstrumentId> {
    let symbol = Symbol::new_checked(name)
        .with_context(|| format!("the cTrader symbol name {name:?} is no Nautilus symbol"))?;
    Ok(InstrumentId::new(symbol, venue))
}

/// Returns the margin rate of the symbol `name`, for initial and maintenance alike.
///
/// The rate is 1 / the leverage the broker applies. That leverage is the lower of
/// `account_leverage` (`ProtoOATrader.leverageInCents`) and the symbol's dynamic leverage
/// `symbol_leverage`, if any (the one its `leverageId` names). cTrader's help ("Dynamic leverage")
/// says "the account leverage acts as an upper limit". Both are in cents of a ratio: 3000 is 1:30.
///
/// The symbol's leverage is its first tier, which covers the smallest positions. A position whose
/// USD value passes that tier gets the lower leverage of the next tiers on the excess. The broker's
/// margin is then above this rate. cTrader states no maintenance or stop-out rate for a symbol (the
/// stop-out level is the broker's), so maintenance is the initial rate.
pub(crate) fn margin(
    name: &str,
    venue: Venue,
    account_leverage: Option<u32>,
    symbol_leverage: Option<&ProtoOaDynamicLeverage>,
) -> anyhow::Result<Decimal> {
    let account = account_leverage
        .filter(|cents| *cents > 0)
        .with_context(|| format!("{name}: {venue} states no leverage of the account"))?;
    let applied = match symbol_leverage {
        None => i64::from(account),
        Some(leverage) => {
            let tier = leverage.tiers.first().with_context(|| {
                format!(
                    "{name}: {venue} leverage {} has no tier",
                    leverage.leverage_id
                )
            })?;
            anyhow::ensure!(
                tier.leverage > 0,
                "{name}: {venue} leverage {} is not positive",
                leverage.leverage_id
            );
            i64::from(account).min(i64::from(tier.leverage))
        }
    };
    Ok(Decimal::ONE_HUNDRED / Decimal::from(applied))
}

/// cTrader symbol categories joined to their asset classes, for classifying non-currency CFDs and
/// rejecting spread-betting and test categories.
#[derive(Debug, Default)]
pub(crate) struct Categories {
    asset_classes: HashMap<i64, String>,
    categories: HashMap<i64, ProtoOaSymbolCategory>,
}

impl Categories {
    pub(crate) fn new(
        classes: Vec<ProtoOaAssetClass>,
        categories: Vec<ProtoOaSymbolCategory>,
    ) -> Self {
        let asset_classes = classes
            .into_iter()
            .filter_map(|class| Some((class.id?, class.name?)))
            .collect();
        let categories = categories.into_iter().map(|cat| (cat.id, cat)).collect();
        Self {
            asset_classes,
            categories,
        }
    }

    fn resolve(&self, symbol_name: &str, category_id: Option<i64>) -> anyhow::Result<(&str, &str)> {
        let category_id =
            category_id.with_context(|| format!("{symbol_name} has no symbol category"))?;
        let category = self.categories.get(&category_id).with_context(|| {
            format!("{symbol_name}: the symbol category {category_id} is not listed")
        })?;
        let asset_class = self
            .asset_classes
            .get(&category.asset_class_id)
            .with_context(|| {
                format!(
                    "{symbol_name}: the asset class {} of category {} is not listed",
                    category.asset_class_id, category.name
                )
            })?;
        Ok((asset_class.as_str(), category.name.as_str()))
    }
}

/// Returns the `Cfd` of the symbol listed as `light`, from `symbol` and the margin rate `margin`.
pub(crate) fn cfd(
    light: &ProtoOaLightSymbol,
    symbol: &ProtoOaSymbol,
    venue: Venue,
    assets: &HashMap<i64, ProtoOaAsset>,
    categories: &Categories,
    margin: Decimal,
    ts_init: UnixNanos,
) -> anyhow::Result<Cfd> {
    let name = light
        .symbol_name
        .as_deref()
        .with_context(|| format!("cTrader symbol {} has no name", light.symbol_id))?;
    anyhow::ensure!(
        light.symbol_id == symbol.symbol_id,
        "{name}: the details are of symbol {}, not {}",
        symbol.symbol_id,
        light.symbol_id
    );
    let lookup_asset = |asset_id: Option<i64>, side: &str| -> anyhow::Result<&ProtoOaAsset> {
        let asset_id = asset_id.with_context(|| format!("{name} has no {side} asset"))?;
        assets
            .get(&asset_id)
            .with_context(|| format!("{name}: the {side} asset {asset_id} is not listed"))
    };
    let base_asset = lookup_asset(light.base_asset_id, "base")?;
    let quote_asset = lookup_asset(light.quote_asset_id, "quote")?;
    let quote_currency: Currency = quote_asset.name.parse().map_err(|_| {
        anyhow::anyhow!(
            "{name} is not served: its quote asset {} is no currency Nautilus knows",
            quote_asset.name
        )
    })?;

    let (asset_class_name, category_name) = categories.resolve(name, light.symbol_category_id)?;
    anyhow::ensure!(
        !is_spread_betting(name, asset_class_name, category_name),
        "{name} is not served: spread-betting contracts ({asset_class_name} / {category_name}) \
         are refused"
    );
    anyhow::ensure!(
        !asset_class_name.eq_ignore_ascii_case("TEST"),
        "{name} is not served: test symbols ({asset_class_name} / {category_name}) are refused"
    );

    let (asset_class, base_currency) = match base_asset.name.parse::<Currency>() {
        Ok(base) => (asset_class_of_currency(base), Some(base)),
        Err(_) => (
            index_asset_class(name, &base_asset.name, asset_class_name, category_name)?,
            None,
        ),
    };

    let price_precision = u8::try_from(symbol.digits)
        .ok()
        .filter(|digits| *digits <= 9)
        .with_context(|| format!("{name}: digits {} out of range", symbol.digits))?;
    let price_increment =
        Price::from_decimal_dp(Decimal::new(1, u32::from(price_precision)), price_precision)
            .with_context(|| format!("{name}: price increment"))?;

    let step = symbol
        .step_volume
        .filter(|cents| *cents > 0)
        .with_context(|| format!("{name}: no positive stepVolume"))?;
    let size_increment_units = units(step);
    let size_precision = u8::try_from(size_increment_units.scale())?;
    let quantity = |cents: Option<i64>, field: &str| -> anyhow::Result<Option<Quantity>> {
        let Some(cents) = cents else {
            return Ok(None);
        };
        anyhow::ensure!(cents > 0, "{name}: {field} {cents} is not positive");
        let value = units(cents);
        anyhow::ensure!(
            value.scale() <= u32::from(size_precision),
            "{name}: {field} of {value} units is finer than the step of {size_increment_units}"
        );
        Quantity::from_decimal_dp(value, size_precision)
            .map(Some)
            .with_context(|| format!("{name}: {field}"))
    };
    let size_increment =
        quantity(Some(step), "stepVolume")?.with_context(|| format!("{name}: no stepVolume"))?;

    let id = instrument_id(name, venue)?;
    Cfd::builder()
        .instrument_id(id)
        .raw_symbol(id.symbol)
        .asset_class(asset_class)
        .maybe_base_currency(base_currency)
        .quote_currency(quote_currency)
        .price_precision(price_precision)
        .size_precision(size_precision)
        .price_increment(price_increment)
        .size_increment(size_increment)
        .maybe_lot_size(quantity(symbol.lot_size, "lotSize")?)
        .maybe_min_quantity(quantity(symbol.min_volume, "minVolume")?)
        .maybe_max_quantity(quantity(symbol.max_volume, "maxVolume")?)
        .margin_init(margin)
        .margin_maint(margin)
        .ts_event(ts_init)
        .ts_init(ts_init)
        .build()
        .with_context(|| format!("building the instrument of {name}"))
}

fn asset_class_of_currency(base: Currency) -> AssetClass {
    match base.currency_type {
        CurrencyType::Fiat => AssetClass::FX,
        CurrencyType::CommodityBacked => AssetClass::Commodity,
        CurrencyType::Crypto => AssetClass::Cryptocurrency,
    }
}

fn is_spread_betting(name: &str, asset_class: &str, category: &str) -> bool {
    let is_sb_label = |label: &str| {
        label.eq_ignore_ascii_case("Spread Betting")
            || label.eq_ignore_ascii_case("Spread Betting EUR")
            || label.eq_ignore_ascii_case("SB")
            || label.eq_ignore_ascii_case("SBE")
    };
    name.ends_with("_SB")
        || name.ends_with("_SBE")
        || is_sb_label(asset_class)
        || is_sb_label(category)
}

fn index_asset_class(
    name: &str,
    base_asset: &str,
    asset_class: &str,
    category: &str,
) -> anyhow::Result<AssetClass> {
    let is_index = matches!(
        (asset_class, category),
        (
            "Indices"
                | "Indices (Spot)"
                | "Currency Index (Spot)"
                | "Commodities Indices (Spot)"
                | "Forwards - Indices",
            _
        ) | ("Forwards", "Indices")
    );
    anyhow::ensure!(
        is_index,
        "{name} is not served: its base asset {base_asset} in {asset_class} ({category}) is \
         neither a currency Nautilus knows nor an index CFD"
    );
    Ok(AssetClass::Index)
}

fn units(cents: i64) -> Decimal {
    Decimal::new(cents, 2).normalize()
}

pub(crate) fn assets_by_id(assets: Vec<ProtoOaAsset>) -> HashMap<i64, ProtoOaAsset> {
    assets.into_iter().map(|a| (a.asset_id, a)).collect()
}

pub(crate) fn ensure_on(id: InstrumentId, venue: Venue) -> anyhow::Result<()> {
    anyhow::ensure!(id.venue == venue, "{id} is not on {venue}");
    Ok(())
}

/// Returns the instruments the broker's data client loads to serve `series`.
///
/// # Errors
///
/// Returns an error if a series is not the quotes of an instrument on `venue`. The error names the
/// first such series, because the adapter serves nothing else (`SERVED_DATA`).
pub fn quoted(
    venue: Venue,
    series: &[(NautilusDataType, String)],
) -> anyhow::Result<Vec<InstrumentId>> {
    series
        .iter()
        .map(|(data_type, identifier)| {
            anyhow::ensure!(
                *data_type == SERVED_DATA,
                "{venue} serves quotes only, not the {data_type} of {identifier}"
            );
            let id = InstrumentId::from_str(identifier)
                .with_context(|| format!("{identifier} is no instrument id"))?;
            ensure_on(id, venue)?;
            Ok(id)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use nautilus_model::{enums::InstrumentClass, instruments::Instrument};
    use prost::Message as _;
    use rstest::rstest;

    use super::*;
    use crate::{
        common::messages::{
            ProtoOaAssetClassListRes, ProtoOaAssetListRes, ProtoOaDynamicLeverageTier,
            ProtoOaExpectedMarginRes, ProtoOaGetDynamicLeverageByIdRes, ProtoOaSymbolByIdRes,
            ProtoOaSymbolCategoryListRes, ProtoOaSymbolsListRes, ProtoOaTraderRes,
        },
        testing::{
            ASSET_CLASS_LIST_RES, ASSET_LIST_RES, DYNAMIC_LEVERAGE_EURUSD_RES,
            DYNAMIC_LEVERAGE_XAUUSD_RES, EXPECTED_MARGIN_EURUSD_RES, SYMBOL_BY_ID_RES,
            SYMBOL_CATEGORY_LIST_RES, SYMBOLS_LIST_RES, TRADER_RES, VENUE,
        },
    };

    fn venue() -> Venue {
        Venue::new(VENUE)
    }

    fn gold_quotes() -> (NautilusDataType, String) {
        (NautilusDataType::QuoteTick, format!("XAUUSD.{VENUE}"))
    }

    #[rstest]
    fn the_quotes_of_the_venue_s_instruments_are_those_it_loads() {
        let eurusd = (NautilusDataType::QuoteTick, format!("EURUSD.{VENUE}"));

        let ids = quoted(venue(), &[gold_quotes(), eurusd]).unwrap();

        assert_eq!(
            ids,
            [
                InstrumentId::from(format!("XAUUSD.{VENUE}").as_str()),
                InstrumentId::from(format!("EURUSD.{VENUE}").as_str()),
            ]
        );
    }

    #[rstest]
    #[case::bars(NautilusDataType::Bar)]
    #[case::book_deltas(NautilusDataType::OrderBookDelta)]
    #[case::book_depth(NautilusDataType::OrderBookDepth)]
    #[case::trades(NautilusDataType::TradeTick)]
    fn a_series_not_of_quotes_is_refused_naming_it(#[case] data_type: NautilusDataType) {
        let bars = format!("XAUUSD.{VENUE}-1-MINUTE-BID-EXTERNAL");
        let named = data_type.to_string();

        let err = quoted(venue(), &[gold_quotes(), (data_type, bars.clone())])
            .unwrap_err()
            .to_string();

        assert!(err.contains("serves quotes only"), "{err}");
        assert!(err.contains(&named) && err.contains(&bars), "{err}");
    }

    #[rstest]
    fn the_quotes_of_an_instrument_on_another_venue_are_refused_naming_it() {
        let elsewhere = (NautilusDataType::QuoteTick, "EUR/USD.IDEALPRO".to_owned());

        let err = quoted(venue(), &[elsewhere]).unwrap_err().to_string();

        assert!(err.contains("EUR/USD.IDEALPRO"), "{err}");
    }

    struct Fixtures {
        light: HashMap<String, ProtoOaLightSymbol>,
        details: HashMap<i64, ProtoOaSymbol>,
        assets: HashMap<i64, ProtoOaAsset>,
        categories: Categories,
    }

    fn fixtures() -> Fixtures {
        let list = ProtoOaSymbolsListRes::decode(SYMBOLS_LIST_RES).unwrap();
        let details = ProtoOaSymbolByIdRes::decode(SYMBOL_BY_ID_RES).unwrap();
        let assets = ProtoOaAssetListRes::decode(ASSET_LIST_RES).unwrap();
        let classes = ProtoOaAssetClassListRes::decode(ASSET_CLASS_LIST_RES).unwrap();
        let categories = ProtoOaSymbolCategoryListRes::decode(SYMBOL_CATEGORY_LIST_RES).unwrap();
        Fixtures {
            light: list
                .symbol
                .into_iter()
                .map(|s| (s.symbol_name.clone().unwrap(), s))
                .collect(),
            details: details
                .symbol
                .into_iter()
                .map(|s| (s.symbol_id, s))
                .collect(),
            assets: assets_by_id(assets.asset),
            categories: Categories::new(classes.asset_class, categories.symbol_category),
        }
    }

    fn instrument(fixtures: &Fixtures, name: &str) -> anyhow::Result<Cfd> {
        let light = &fixtures.light[name];
        cfd(
            light,
            &fixtures.details[&light.symbol_id],
            venue(),
            &fixtures.assets,
            &fixtures.categories,
            d("0.05"),
            UnixNanos::from(7),
        )
    }

    fn d(value: &str) -> Decimal {
        value.parse().unwrap()
    }

    /// Returns the demo account's leverage in cents: 1:30.
    fn account_leverage() -> Option<u32> {
        ProtoOaTraderRes::decode(TRADER_RES)
            .unwrap()
            .trader
            .leverage_in_cents
    }

    fn gold_leverage() -> ProtoOaDynamicLeverage {
        ProtoOaGetDynamicLeverageByIdRes::decode(DYNAMIC_LEVERAGE_XAUUSD_RES)
            .unwrap()
            .leverage
    }

    #[rstest]
    fn a_symbol_leverage_below_the_account_s_sets_the_margin() {
        let mut leverage = gold_leverage();
        leverage.tiers[0].leverage = 2_000;

        let margin = margin("XAUUSD", venue(), account_leverage(), Some(&leverage)).unwrap();

        assert_eq!(margin, d("0.05"));
    }

    /// Synthetic: gold's leverage has a second tier, 1:20 above 1,000,000 USD.
    #[rstest]
    fn the_first_tier_applies_whatever_the_tiers_above_it() {
        let mut leverage = gold_leverage();
        leverage.tiers.push(ProtoOaDynamicLeverageTier {
            volume: 1_000_000_000,
            leverage: 2_000,
        });

        let margin = margin("XAUUSD", venue(), Some(50_000), Some(&leverage)).unwrap();

        assert_eq!(margin, d("0.005"));
    }

    #[rstest]
    fn a_symbol_without_a_leverage_of_its_own_takes_the_account_s() {
        let margin = margin("XAUUSD", venue(), Some(2_000), None).unwrap();

        assert_eq!(margin, d("0.05"));
    }

    #[rstest]
    #[case::no_tier(account_leverage(), true, &["XAUUSD", "ACMEFX", "52543"])]
    #[case::no_account_leverage(None, false, &["XAUUSD", "ACMEFX"])]
    fn a_leverage_missing_is_refused_naming_the_symbol(
        #[case] account: Option<u32>,
        #[case] without_tiers: bool,
        #[case] facts: &[&str],
    ) {
        let mut leverage = gold_leverage();
        if without_tiers {
            leverage.tiers.clear();
        }

        let err = margin("XAUUSD", venue(), account, Some(&leverage))
            .unwrap_err()
            .to_string();

        for fact in facts {
            assert!(err.contains(fact), "{fact}: {err}");
        }
    }

    /// The broker's own estimate on the demo: 1,000 EUR of EURUSD locks 33.33 EUR.
    #[rstest]
    fn the_margin_of_1000_euros_is_the_broker_s_estimate() {
        let leverage = ProtoOaGetDynamicLeverageByIdRes::decode(DYNAMIC_LEVERAGE_EURUSD_RES)
            .unwrap()
            .leverage;
        let estimate = ProtoOaExpectedMarginRes::decode(EXPECTED_MARGIN_EURUSD_RES).unwrap();
        let broker = Decimal::new(
            estimate.margin[0].buy_margin,
            estimate.money_digits.unwrap(),
        );

        let margin = margin("EURUSD", venue(), account_leverage(), Some(&leverage)).unwrap();

        assert_eq!((Decimal::from(1000) * margin).round_dp(2), broker);
    }

    struct Expected {
        asset_class: AssetClass,
        base: Option<&'static str>,
        price_precision: u8,
        price_increment: &'static str,
        size_precision: u8,
        size_increment: &'static str,
        lot_size: &'static str,
        min_quantity: &'static str,
        max_quantity: &'static str,
    }

    #[rstest]
    #[case::xauusd("XAUUSD", Expected {
        asset_class: AssetClass::Commodity,
        base: Some("XAU"),
        price_precision: 2,
        price_increment: "0.01",
        size_precision: 0,
        size_increment: "1",
        lot_size: "100",
        min_quantity: "1",
        max_quantity: "10000",
    })]
    #[case::eurusd("EURUSD", Expected {
        asset_class: AssetClass::FX,
        base: Some("EUR"),
        price_precision: 5,
        price_increment: "0.00001",
        size_precision: 0,
        size_increment: "1000",
        lot_size: "100000",
        min_quantity: "1000",
        max_quantity: "100000000",
    })]
    #[case::us500("US500", Expected {
        asset_class: AssetClass::Index,
        base: None,
        price_precision: 2,
        price_increment: "0.01",
        size_precision: 1,
        size_increment: "0.1",
        lot_size: "1.0",
        min_quantity: "0.1",
        max_quantity: "250.0",
    })]
    fn a_captured_symbol_is_a_cfd_of_its_assets_in_its_units(
        #[case] name: &str,
        #[case] expected: Expected,
    ) {
        let cfd = instrument(&fixtures(), name).unwrap();

        assert_eq!(
            cfd.id,
            InstrumentId::from(format!("{name}.ACMEFX").as_str())
        );
        assert_eq!(cfd.raw_symbol, Symbol::new(name));
        assert_eq!(cfd.instrument_class(), InstrumentClass::Cfd);
        assert_eq!(cfd.asset_class, expected.asset_class);
        assert_eq!(cfd.base_currency, expected.base.map(Currency::from));
        assert_eq!(cfd.quote_currency, Currency::from("USD"));
        assert_eq!(cfd.price_precision, expected.price_precision);
        assert_eq!(cfd.price_increment, Price::from(expected.price_increment));
        assert_eq!(cfd.size_precision, expected.size_precision);
        assert_eq!(cfd.size_increment, Quantity::from(expected.size_increment));
        assert_eq!(cfd.lot_size, Some(Quantity::from(expected.lot_size)));
        assert_eq!(
            cfd.min_quantity,
            Some(Quantity::from(expected.min_quantity))
        );
        assert_eq!(
            cfd.max_quantity,
            Some(Quantity::from(expected.max_quantity))
        );
        assert_eq!(cfd.multiplier(), Quantity::from(1));
        assert_eq!(cfd.margin_init, d("0.05"));
        assert_eq!(cfd.margin_maint, d("0.05"));
        assert_eq!(
            (cfd.ts_event, cfd.ts_init),
            (UnixNanos::from(7), UnixNanos::from(7))
        );
    }

    #[rstest]
    fn a_crypto_base_makes_a_cryptocurrency_cfd() {
        let mut fixtures = fixtures();
        let base = fixtures.light["EURUSD"].base_asset_id.unwrap();
        fixtures.assets.get_mut(&base).unwrap().name = "BTC".to_owned();

        let btc = instrument(&fixtures, "EURUSD").unwrap();

        assert_eq!(btc.asset_class, AssetClass::Cryptocurrency);
        assert_eq!(btc.base_currency, Some(Currency::from("BTC")));
    }

    #[rstest]
    #[case::ic_indices("Indices", "Default Category")]
    #[case::pepperstone_spot_indices("Indices (Spot)", "Default Category")]
    #[case::pepperstone_currency_index("Currency Index (Spot)", "Default Category")]
    #[case::pepperstone_commodity_index("Commodities Indices (Spot)", "Default Category")]
    #[case::pepperstone_forwards_indices_class("Forwards - Indices", "Default Category")]
    #[case::pepperstone_forwards_indices_category("Forwards", "Indices")]
    fn an_index_category_makes_an_index_cfd_with_no_base_currency(
        #[case] class_name: &str,
        #[case] category_name: &str,
    ) {
        let mut fixtures = fixtures();
        fixtures.categories = Categories::new(
            vec![ProtoOaAssetClass {
                id: Some(3),
                name: Some(class_name.to_owned()),
                sorting_number: None,
            }],
            vec![ProtoOaSymbolCategory {
                id: 3,
                asset_class_id: 3,
                name: category_name.to_owned(),
                sorting_number: None,
            }],
        );

        let index = instrument(&fixtures, "US500").unwrap();

        assert_eq!(index.asset_class, AssetClass::Index);
        assert_eq!(index.base_currency, None);
    }

    #[rstest]
    #[case::us_equities("US500", "US Equities (CFDs)", "Default Category", &["US500", "US Equities (CFDs)"])]
    #[case::oil_cfd("US500", "Oil", "Default Category", &["US500", "Oil"])]
    #[case::forward_energy("US500", "Forwards", "Energies", &["US500", "Forwards", "Energies"])]
    #[case::test_class("US500", "TEST", "Future", &["US500", "TEST"])]
    #[case::spread_betting_category("US500", "Indices (Spot)", "Spread Betting", &["US500", "spread-betting"])]
    #[case::spread_betting_class("US500", "Spread Betting EUR", "Indices", &["US500", "spread-betting"])]
    #[case::spread_betting_sbe_category("US500", "Forwards", "SBE", &["US500", "spread-betting"])]
    #[case::spread_betting_suffix_in_forwards("US500-F_SB", "Forwards", "Indices", &["US500-F_SB", "spread-betting"])]
    fn an_unsupported_or_spread_betting_symbol_is_refused_naming_why(
        #[case] renamed: &str,
        #[case] class_name: &str,
        #[case] category_name: &str,
        #[case] facts: &[&str],
    ) {
        let mut fixtures = fixtures();
        fixtures.light.get_mut("US500").unwrap().symbol_name = Some(renamed.to_owned());
        fixtures.categories = Categories::new(
            vec![ProtoOaAssetClass {
                id: Some(3),
                name: Some(class_name.to_owned()),
                sorting_number: None,
            }],
            vec![ProtoOaSymbolCategory {
                id: 3,
                asset_class_id: 3,
                name: category_name.to_owned(),
                sorting_number: None,
            }],
        );

        let err = instrument(&fixtures, "US500").unwrap_err().to_string();

        for fact in facts {
            assert!(err.contains(fact), "{fact}: {err}");
        }
    }

    fn details<'a>(fixtures: &'a mut Fixtures, name: &str) -> &'a mut ProtoOaSymbol {
        let id = fixtures.light[name].symbol_id;
        fixtures.details.get_mut(&id).unwrap()
    }

    #[rstest]
    #[case::no_step_volume(
        "XAUUSD",
        |f: &mut Fixtures| details(f, "XAUUSD").step_volume = None,
        &["XAUUSD", "stepVolume"],
    )]
    #[case::a_minimum_finer_than_the_step(
        "XAUUSD",
        |f: &mut Fixtures| details(f, "XAUUSD").min_volume = Some(50),
        &["XAUUSD", "minVolume", "0.5", "1"],
    )]
    #[case::digits_out_of_range(
        "EURUSD",
        |f: &mut Fixtures| details(f, "EURUSD").digits = 12,
        &["EURUSD", "12"],
    )]
    #[case::an_unlisted_asset(
        "EURUSD",
        |f: &mut Fixtures| f.light.get_mut("EURUSD").unwrap().quote_asset_id = Some(999),
        &["EURUSD", "quote", "999"],
    )]
    #[case::an_unlisted_category(
        "US500",
        |f: &mut Fixtures| f.light.get_mut("US500").unwrap().symbol_category_id = Some(999),
        &["US500", "category", "999"],
    )]
    #[case::a_missing_category(
        "US500",
        |f: &mut Fixtures| f.light.get_mut("US500").unwrap().symbol_category_id = None,
        &["US500", "category"],
    )]
    fn a_symbol_whose_details_make_no_instrument_is_refused_naming_why(
        #[case] name: &str,
        #[case] mutate: fn(&mut Fixtures),
        #[case] facts: &[&str],
    ) {
        let mut fixtures = fixtures();
        mutate(&mut fixtures);

        let err = instrument(&fixtures, name).unwrap_err().to_string();

        for fact in facts {
            assert!(words(&err).contains(fact), "{fact}: {err}");
        }
    }

    fn words(err: &str) -> Vec<&str> {
        err.split(|c: char| !(c.is_ascii_alphanumeric() || c == '.'))
            .filter(|word| !word.is_empty())
            .collect()
    }

    #[rstest]
    fn details_of_another_symbol_are_refused() {
        let fixtures = fixtures();
        let eur = &fixtures.light["EURUSD"];
        let xau = &fixtures.details[&fixtures.light["XAUUSD"].symbol_id];

        let err = cfd(
            eur,
            xau,
            venue(),
            &fixtures.assets,
            &fixtures.categories,
            d("0.05"),
            UnixNanos::default(),
        )
        .unwrap_err()
        .to_string();

        let mut ids: Vec<&str> = err
            .split(|c: char| !c.is_ascii_digit())
            .filter(|n| !n.is_empty())
            .collect();
        ids.sort_unstable();
        assert!(err.contains("EURUSD"), "{err}");
        assert_eq!(ids, ["1", "41"], "{err}");
    }

    #[rstest]
    #[case::xauusd("XAUUSD")]
    #[case::eurusd("EURUSD")]
    fn a_symbol_name_and_its_instrument_id_on_the_venue_round_trip(#[case] name: &str) {
        let id = instrument_id(name, venue()).unwrap();

        assert_eq!(id, InstrumentId::from(format!("{name}.ACMEFX").as_str()));
        ensure_on(id, venue()).unwrap();
        assert_eq!(symbol_name(id), name);
    }
}
