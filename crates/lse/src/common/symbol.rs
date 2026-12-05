//! Converts between an instrument id and what it stands for at LSE (`LseInstrument`). The
//! conversion happens here only, in both directions.
//!
//! The instruments are:
//! - An `LSEDGE` id, and the LSE market and symbol of a derived series (`LseSymbol`), with the
//!   series' socket and name there.
//! - A CME Group id, under its exchange's MIC (`CmeGroupVenue`), and the CME contract LSE lists
//!   (`CmeContract`), or the CME option it lists (`CmeOption`).
//! - An `XNAS` id, and the ticker LSE lists a Nasdaq TotalView stock under and streams it by
//!   (`NasdaqStock`).
//! - An `OPRA` id, and the OSI symbol LSE lists a US option under (`OpraContract`), with the
//!   option's name on data-ws and its chain's root.
//!
//! A derived series is one instrument under `LSEDGE`. Its LSE market is the suffix of its symbol,
//! as with Bybit's product suffix (Nautilus' adapter guide, "Symbols and instrument identity"). LSE
//! lists one symbol in several markets (GOLD in five). LSE's market names have underscores and no
//! hyphens, so the last hyphen splits symbol from market: `GOLD-FUTURES.LSEDGE` is GOLD in
//! `futures`. The id writes the market in capitals. LSE's folder name is in lower case.
//!
//! Listings of an exchange market take Databento's ids, so none is an `LSEDGE` instrument. The
//! venues are the CME Group exchanges' MICs for CME Globex (`XCME`, `XCBT`, `XNYM`, `XCEC`), as
//! Nautilus' Databento and IB adapters key them, `XNAS` for Nasdaq stocks and `OPRA` for US
//! options. LSE names no contract's exchange, so a CME contract keeps the MIC of the id it is
//! asked by.
use std::fmt::Display;

use anyhow::Context;
use jiff::{Timestamp, ToSpan, civil::Date};
use nautilus_model::{
    enums::OptionKind,
    identifiers::{
        InstrumentId, Symbol,
        futures::{
            format_futures_symbol, futures_month, parse_futures_symbol, resolve_futures_year,
        },
        osi_option_symbol,
    },
    types::Price,
};
use rust_decimal::Decimal;

use super::{
    consts::{CmeGroupVenue, EXCHANGE_MARKETS, LSEDGE_VENUE, LseSocket, OPRA_VENUE, XNAS_VENUE},
    credential::LseProduct,
};
use crate::http::models::{LseOptionType, LsePair};

/// A series of an LSE derived market.
///
/// It holds the market, which is LSE's folder name, and the symbol as `/v3/pairs` lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LseSymbol {
    market: String,
    symbol: String,
}

impl LseSymbol {
    /// Creates `symbol` in LSE's derived market `market`.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The symbol is empty.
    /// - The market is empty.
    /// - The market holds anything but lower-case letters, digits and underscores.
    /// - The market is an exchange market's.
    pub fn new(market: &str, symbol: &str) -> anyhow::Result<Self> {
        anyhow::ensure!(!symbol.is_empty(), "an LSE symbol is not empty");
        anyhow::ensure!(
            !market.is_empty()
                && market
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_'),
            "{market:?} is not an LSE market's name: lower-case letters, digits and underscores"
        );
        anyhow::ensure!(
            !EXCHANGE_MARKETS.contains(&market),
            "{market} is an LSE exchange market: its listings are not LSEDGE series"
        );
        Ok(Self {
            market: market.to_owned(),
            symbol: symbol.to_owned(),
        })
    }

    /// Returns the series `id` stands for.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - `id` is not on `LSEDGE`.
    /// - Its symbol is not an LSE symbol followed by a hyphen and the market in capitals.
    pub fn from_instrument_id(id: InstrumentId) -> anyhow::Result<Self> {
        if id.venue != *LSEDGE_VENUE {
            anyhow::bail!("{id} is not an LSEDGE instrument");
        }
        let Some((symbol, market)) = id.symbol.as_str().rsplit_once('-') else {
            anyhow::bail!(
                "{id} names no LSE market: its symbol is an LSE symbol, a hyphen and its market"
            );
        };
        anyhow::ensure!(
            market.chars().all(|c| !c.is_ascii_lowercase()),
            "{id} names its LSE market in lower case: write it in capitals"
        );
        Self::new(&market.to_ascii_lowercase(), symbol)
            .map_err(|e| anyhow::anyhow!("{id} is not an LSEDGE series: {e}"))
    }

    /// Returns the market's name at LSE, which is its folder.
    #[must_use]
    pub fn market(&self) -> &str {
        &self.market
    }

    /// Returns the symbol, as LSE lists it.
    #[must_use]
    pub fn symbol(&self) -> &str {
        &self.symbol
    }

    /// Returns whether the series is an index. An index has no trades, and its ticks are values of
    /// no size.
    pub fn is_index(&self) -> bool {
        self.market == "indices"
    }

    /// Returns the socket the series streams on and its name there (LSE's socket documentation,
    /// "Symbols on each socket").
    ///
    /// On data-ws:
    /// - A US stock, commodity or forex pair keeps its symbol. A pair's underscore becomes a slash
    ///   (`EUR/USD`).
    /// - A future is suffixed `.F` (`GOLD.F`).
    /// - An index is suffixed `.IDX` (`SPX.IDX`).
    ///
    /// On london-ws:
    /// - A UK stock is suffixed `.L`.
    /// - A crypto pair is in dollars (`BTCUSDT` is `BTC/USD`).
    ///
    /// On tsx-ws, a Canadian stock is suffixed `.TO`. A UK or Canadian stock's dots become hyphens
    /// there, and a trailing dot is dropped (`BT.A` is `BT-A.L`, `BP.` is `BP.L`).
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The market streams on no socket.
    /// - A crypto symbol is not quoted in Tether.
    pub fn stream(&self) -> anyhow::Result<(LseSocket, String)> {
        let symbol = &self.symbol;
        Ok(match self.market.as_str() {
            "us_stocks" | "commodities" => (LseSocket::Data, symbol.clone()),
            "forex" => (LseSocket::Data, symbol.replace('_', "/")),
            "futures" => (LseSocket::Data, format!("{symbol}.F")),
            "indices" => (LseSocket::Data, format!("{symbol}.IDX")),
            "crypto" => {
                let Some(base) = symbol.strip_suffix("USDT") else {
                    anyhow::bail!(
                        "{symbol} in LSE's crypto is not quoted in Tether, as LSE's crypto \
                         symbols are (BTCUSDT): london-ws names no pair of it"
                    );
                };
                (LseSocket::London, format!("{base}/USD"))
            }
            "uk_stocks" => (LseSocket::London, format!("{}.L", hyphenated(symbol))),
            "ca_stocks" => (LseSocket::Tsx, format!("{}.TO", hyphenated(symbol))),
            market => anyhow::bail!("the series of LSE's {market} stream on no LSE socket"),
        })
    }
}

impl Display for LseSymbol {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} in LSE's {}", self.symbol, self.market)
    }
}

// A UK or Canadian stock's symbol before its socket suffix, with dots as hyphens and none trailing
fn hyphenated(symbol: &str) -> String {
    symbol.strip_suffix('.').unwrap_or(symbol).replace('.', "-")
}

/// What an instrument stands for at LSE.
///
/// Each venue asks by its own identifier and key:
/// - `LSEDGE`: a derived series, by symbol, with the LSE key.
/// - A CME Group venue: a CME Globex contract or option, by listing, with the CME key.
/// - `XNAS`: a Nasdaq TotalView stock, by ticker, with the Nasdaq key.
/// - `OPRA`: a US option, by OSI symbol, with the LSE key, which opens `us_options`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LseInstrument {
    Series(LseSymbol),
    Cme(CmeContract),
    CmeOption(CmeOption),
    Nasdaq(NasdaqStock),
    Opra(OpraContract),
}

impl LseInstrument {
    /// Returns what `id` stands for.
    ///
    /// A CME Group id is an option if its symbol carries a right and strike after a space, as
    /// Nautilus' Databento decoder writes one (`OGF27 C3700`), else a futures contract. A CME
    /// contract's two-digit year is resolved against `reference_year` (see
    /// `CmeContract::from_instrument_id`).
    ///
    /// # Errors
    ///
    /// Returns an error if `id` is on none of the venues, or not an instrument of its venue.
    pub fn from_instrument_id(id: InstrumentId, reference_year: i16) -> anyhow::Result<Self> {
        if id.venue == *LSEDGE_VENUE {
            LseSymbol::from_instrument_id(id).map(Self::Series)
        } else if CmeGroupVenue::of(id.venue).is_some() && id.symbol.as_str().contains(' ') {
            CmeOption::from_instrument_id(id, reference_year).map(Self::CmeOption)
        } else if CmeGroupVenue::of(id.venue).is_some() {
            CmeContract::from_instrument_id(id, reference_year).map(Self::Cme)
        } else if id.venue == *XNAS_VENUE {
            NasdaqStock::from_instrument_id(id).map(Self::Nasdaq)
        } else if id.venue == *OPRA_VENUE {
            OpraContract::from_instrument_id(id).map(Self::Opra)
        } else {
            anyhow::bail!(
                "{id} is on {}, which LSE does not serve: LSE serves LSEDGE, its own series, \
                 {}, CME Globex's exchanges, XNAS, Nasdaq TotalView, and OPRA, US options",
                id.venue,
                CmeGroupVenue::named()
            )
        }
    }

    pub const fn product(&self) -> LseProduct {
        match self {
            Self::Series(_) | Self::Opra(_) => LseProduct::Global,
            Self::Cme(_) | Self::CmeOption(_) => LseProduct::Cme,
            Self::Nasdaq(_) => LseProduct::Nasdaq,
        }
    }
}

/// A CME Globex contract under its exchange's MIC (`CmeGroupVenue`).
///
/// Its id uses Nautilus' default two-digit year (`FuturesYearDigits::Two`), as Databento's client
/// writes it. `ESZ26.XCME` is the E-mini S&P 500 of December 2026.
///
/// CME names a contract by product, month letter and the last digit of its year. Natural gas and,
/// from 2030, crude oil use two digits. A name therefore recurs after ten years: LSE lists ESZ6 of
/// 2016 and of 2026 under one name, and only a listing's `pair_id` names it (LSE's docs, "The
/// market: cme"). So a contract is asked by its listing's number, found among the listings of its
/// exchange names (`listing`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CmeContract {
    venue: CmeGroupVenue,
    root: String,
    month_code: char,
    /// The first day of the contract's month.
    month: Date,
}

impl CmeContract {
    /// Returns the contract `id` stands for.
    ///
    /// The two-digit year is resolved against `reference_year` as `resolve_futures_year` does:
    /// within 30 years before it and 69 after.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - `id` is not on a CME Group venue.
    /// - `id` is not a futures symbol with a two-digit year. A one-digit year would stand for
    ///   contracts ten years apart.
    pub fn from_instrument_id(id: InstrumentId, reference_year: i16) -> anyhow::Result<Self> {
        let venue = CmeGroupVenue::of(id.venue).with_context(|| {
            format!(
                "{id} is not a CME Globex contract, under its exchange's MIC, one of {}",
                CmeGroupVenue::named()
            )
        })?;
        let parsed = parse_futures_symbol(id.symbol.as_str())
            .filter(|parsed| {
                parsed.year_digits.len() == 2
                    && parsed
                        .root
                        .chars()
                        .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
            })
            .with_context(|| {
                format!(
                    "{id} is not a CME futures contract with a two-digit year, as ESZ26.XCME: \
                     a one-digit year names contracts ten years apart"
                )
            })?;
        let year = resolve_futures_year(parsed.year_digits, i32::from(reference_year))
            .and_then(|year| i16::try_from(year).ok())
            .with_context(|| format!("the year of {id}"))?;
        let month = futures_month(parsed.month_code)
            .and_then(|month| i8::try_from(month).ok())
            .with_context(|| format!("the month of {id}"))?;
        Ok(Self {
            venue,
            root: parsed.root.to_owned(),
            month_code: parsed.month_code,
            month: Date::new(year, month, 1).with_context(|| format!("the month of {id}"))?,
        })
    }

    #[must_use]
    pub fn instrument_id(&self) -> InstrumentId {
        InstrumentId::new(Symbol::from(self.name(2).as_str()), self.venue.venue())
    }

    /// Returns the exchange names the contract may go by at LSE, in lookup order.
    ///
    /// The order is the year's last digit, then its last two digits, as natural gas and, from 2030,
    /// crude oil use (LSE's docs, "The market: cme": "read a name from the catalogue instead of
    /// building it").
    #[must_use]
    pub fn exchange_names(&self) -> [String; 2] {
        [self.name(1), self.name(2)]
    }

    fn name(&self, year_digits: u8) -> String {
        format_futures_symbol(
            &self.root,
            self.month_code,
            i32::from(self.month.year()),
            year_digits,
        )
        .expect("a root, a month code and a year of 1 to 9999 make a name")
    }

    /// Returns the contract's listing among `pairs`, which are LSE's listings of one of its
    /// exchange names.
    ///
    /// The listing is the one whose name says the contract's month (`GC futures 2026-12`). For a
    /// listing named by its symbol alone, it is the one delisted from three months before the month
    /// to the month's end (crude oil of January expires in December, gold of December in
    /// December).
    ///
    /// # Errors
    ///
    /// Returns an error if more than one listing is the contract's. The error names them.
    pub fn listing<'a>(&self, pairs: &'a [LsePair]) -> anyhow::Result<Option<&'a LsePair>> {
        let listings: Vec<&LsePair> = pairs
            .iter()
            .filter(|pair| self.is_listed_as(pair))
            .collect();

        match listings[..] {
            [] => Ok(None),
            [listing] => Ok(Some(listing)),
            _ => anyhow::bail!(
                "LSE lists {} listings of {self}: {}",
                listings.len(),
                listings
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        }
    }

    fn is_listed_as(&self, pair: &LsePair) -> bool {
        match pair.name.as_deref().and_then(named_month) {
            Some(month) => month == self.month,
            None => pair.delisted_date.is_some_and(|delisted| {
                self.month - 3.months() <= delisted && delisted < self.month + 1.month()
            }),
        }
    }
}

/// A CME Globex option under its exchange's MIC, its id as Nautilus' Databento decoder writes it:
/// its product's code, month letter and two-digit year, then a space, its right and its strike
/// (`OGF27 C3700.XCEC`, OG's 3700 call of January 2027, on the future GCG27).
///
/// LSE's catalogue names it as CME does, by the year's last digit (`OGF7 C3700`), so its name, as
/// a future's, comes round every ten years. It is asked by its listing's number, found among LSE's
/// `cme_options` listings on its underlying future by its exchange name, its right and the instant
/// it expires (`listing`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CmeOption {
    /// The product's code, month and year, named as a contract is, under the option's venue.
    code: CmeContract,
    right: OptionKind,
    /// The strike as CME writes it in the name.
    strike: String,
}

impl CmeOption {
    /// Returns the option `id` stands for.
    ///
    /// The two-digit year is resolved against `reference_year` as a contract's is
    /// (`CmeContract::from_instrument_id`).
    ///
    /// # Errors
    ///
    /// Returns an error if `id` is not on a CME Group venue, or not a product code with a month
    /// and a two-digit year, a space, C or P and a strike of digits.
    pub fn from_instrument_id(id: InstrumentId, reference_year: i16) -> anyhow::Result<Self> {
        let refused = || {
            format!(
                "{id} is not a CME option as Nautilus' Databento decoder writes one, as \
                 OGF27 C3700.XCEC: its product, month and two-digit year, a space, C or P and its \
                 strike, under its exchange's MIC, one of {}",
                CmeGroupVenue::named()
            )
        };
        anyhow::ensure!(CmeGroupVenue::of(id.venue).is_some(), refused());
        let (code, suffix) = id.symbol.as_str().split_once(' ').with_context(refused)?;
        let right = match suffix.get(..1) {
            Some("C") => OptionKind::Call,
            Some("P") => OptionKind::Put,
            _ => anyhow::bail!(refused()),
        };
        let strike = &suffix[1..];
        anyhow::ensure!(
            !strike.is_empty() && strike.chars().all(|c| c.is_ascii_digit() || c == '.'),
            refused()
        );
        let code = CmeContract::from_instrument_id(
            InstrumentId::new(Symbol::from(code), id.venue),
            reference_year,
        )
        .with_context(refused)?;
        Ok(Self {
            code,
            right,
            strike: strike.to_owned(),
        })
    }

    #[must_use]
    pub fn instrument_id(&self) -> InstrumentId {
        InstrumentId::new(Symbol::from(self.name(2).as_str()), self.code.venue.venue())
    }

    /// Returns the exchange names the option may go by at LSE, in lookup order: its year's last
    /// digit, then its last two, as a contract's (`CmeContract::exchange_names`).
    #[must_use]
    pub fn exchange_names(&self) -> [String; 2] {
        [self.name(1), self.name(2)]
    }

    fn name(&self, year_digits: u8) -> String {
        let right = match self.right {
            OptionKind::Call => 'C',
            OptionKind::Put => 'P',
        };
        format!("{} {right}{}", self.code.name(year_digits), self.strike)
    }

    /// Returns the option's listing among `pairs`, LSE's `cme_options` listings on its underlying:
    /// the one under one of its exchange names, of its right, expiring at `expiry`, the instant its
    /// definition gives, the expiry telling apart the decades a name comes round in.
    ///
    /// # Errors
    ///
    /// Returns an error if more than one listing is the option's. The error names them.
    pub fn listing<'a>(
        &self,
        pairs: &'a [LsePair],
        expiry: Timestamp,
    ) -> anyhow::Result<Option<&'a LsePair>> {
        let right = match self.right {
            OptionKind::Call => LseOptionType::Call,
            OptionKind::Put => LseOptionType::Put,
        };
        let names = self.exchange_names();
        let listings: Vec<&LsePair> = pairs
            .iter()
            .filter(|pair| {
                names.contains(&pair.symbol)
                    && pair.option_type == Some(right)
                    && pair.expires_at == Some(expiry)
            })
            .collect();

        match listings[..] {
            [] => Ok(None),
            [listing] => Ok(Some(listing)),
            _ => anyhow::bail!(
                "LSE lists {} listings of {self} expiring at {expiry}: {}",
                listings.len(),
                listings
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        }
    }
}

impl Display for CmeOption {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.instrument_id())
    }
}

// The month a CME listing's name says, as in `GC futures 2026-12`
fn named_month(name: &str) -> Option<Date> {
    let (_, month) = name.rsplit_once(" futures ")?;
    Date::strptime("%Y-%m-%d", format!("{month}-01")).ok()
}

/// A Nasdaq TotalView stock under `XNAS`, which is Databento's venue for `XNAS.ITCH`.
/// `NVDA.XNAS` is NVIDIA's common stock.
///
/// Its symbol is the ticker with the class after a space (`BRK B.XNAS`). Nautilus' Databento
/// client writes it so, because a dot separates symbol and venue (`share_class_space`, on by
/// default). Its ticker at LSE is Nasdaq's, with the class after a dot, as in Databento's raw
/// `XNAS.ITCH` symbols ("CMS vs. Nasdaq symbology") and LSE's `nasdaq` listing (`BRK.B`,
/// captured). The stock is asked and streamed by that ticker.
///
/// LSE takes a renamed ticker for the days it was listed (LSE's docs, "Symbols"). Its catalogue
/// lists some tickers more than once, with a delisted listing beside a later one (`BRKH`,
/// captured). Databento's ids name a ticker, not a listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NasdaqStock {
    /// Nasdaq's ticker, with the class after a dot, as LSE lists it.
    ticker: String,
}

impl NasdaqStock {
    /// Returns the stock `id` stands for.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - `id` is not on `XNAS`.
    /// - Its symbol is not a ticker in capitals with its class after one space. Lower case, which
    ///   LSE would match, or a class after a dot would make a second id of one stock.
    pub fn from_instrument_id(id: InstrumentId) -> anyhow::Result<Self> {
        anyhow::ensure!(
            id.venue == *XNAS_VENUE,
            "{id} is not a Nasdaq TotalView stock, under XNAS"
        );
        let symbol = id.symbol.as_str();
        anyhow::ensure!(
            symbol.split(' ').all(|part| {
                !part.is_empty()
                    && !part
                        .chars()
                        .any(|c| c.is_ascii_lowercase() || c.is_whitespace() || c == '.')
            }),
            "{id} is not a Nasdaq ticker in capitals, its class after a space, as NVDA.XNAS or \
             BRK B.XNAS, as Nautilus' Databento client writes it"
        );
        Ok(Self {
            ticker: symbol.replace(' ', "."),
        })
    }

    #[must_use]
    pub fn instrument_id(&self) -> InstrumentId {
        InstrumentId::new(
            Symbol::from(self.ticker.replace('.', " ").as_str()),
            *XNAS_VENUE,
        )
    }

    /// Returns the stock's ticker as LSE lists and streams it.
    #[must_use]
    pub fn ticker(&self) -> &str {
        &self.ticker
    }
}

impl Display for NasdaqStock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.instrument_id())
    }
}

/// A US option contract under `OPRA`, which is Databento's venue for `OPRA.PILLAR`. Its symbol is
/// the OSI symbol as Databento writes it.
///
/// The OSI symbol is the root padded to six characters, then the expiry as YYMMDD, then C or P,
/// then the strike in thousandths to eight digits (Databento's OPRA specification, "Symbology").
/// `AAPL 261120C00355000.OPRA` is AAPL's 355 call of 20 November 2026. LSE lists the contract under
/// that symbol in `us_options` (LSE's docs, "Symbols": "The OCC symbol exactly as listed:
/// capitals, the root padded to six characters"), so the contract is asked by it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpraContract {
    osi: String,
}

impl OpraContract {
    /// Returns the contract `id` stands for.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - `id` is not on `OPRA`.
    /// - Its symbol is not a padded OSI symbol with its root in capitals, as `osi_option_symbol`
    ///   writes one, rather than unpadded as LSE's sockets write it.
    pub fn from_instrument_id(id: InstrumentId) -> anyhow::Result<Self> {
        anyhow::ensure!(
            id.venue == *OPRA_VENUE,
            "{id} is not a US option contract, under OPRA"
        );
        let osi = id.symbol.as_str();
        anyhow::ensure!(
            is_osi(osi),
            "{id} is not an OSI symbol under OPRA, as AAPL  261120C00355000.OPRA: its root in \
             capitals padded to six characters, its expiry's YYMMDD, C or P, and its strike in \
             thousandths to eight digits"
        );
        Ok(Self {
            osi: osi.to_owned(),
        })
    }

    #[must_use]
    pub fn instrument_id(&self) -> InstrumentId {
        InstrumentId::new(Symbol::from(self.osi.as_str()), *OPRA_VENUE)
    }

    /// Returns the contract's padded OSI symbol, as LSE lists it.
    #[must_use]
    pub fn osi(&self) -> &str {
        &self.osi
    }

    /// Returns data-ws and the contract's name there, in its root's chain (`root`).
    ///
    /// The name is the OSI symbol without spaces (LSE's socket documentation, "Option chains":
    /// `AAPL261120C00100000`).
    #[must_use]
    pub fn stream(&self) -> (LseSocket, String) {
        (LseSocket::Data, self.osi.replace(' ', ""))
    }

    /// Returns the unpadded root of the OSI symbol. It is the underlying whose chain LSE streams
    /// the contract in (`subscribe_options`).
    #[must_use]
    pub fn root(&self) -> &str {
        self.osi[..6].trim_end_matches(' ')
    }
}

impl Display for OpraContract {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.instrument_id())
    }
}

// Whether `symbol` is what `osi_option_symbol` writes from its parts, which are the root in
// capitals, the expiry's two-digit year in this century, C or P, and the strike in thousandths.
fn is_osi(symbol: &str) -> bool {
    let written = (|| {
        let (root, expiry) = (symbol.get(..6)?, symbol.get(6..12)?);
        let (kind, strike) = (symbol.get(12..13)?, symbol.get(13..)?);
        let root = root.trim_end_matches(' ');
        if !root
            .chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
        {
            return None;
        }
        let part = |range: std::ops::Range<usize>| expiry.get(range)?.parse::<i8>().ok();
        let expiry = Date::new(2000 + i16::from(part(0..2)?), part(2..4)?, part(4..6)?).ok()?;
        let kind = match kind {
            "C" => OptionKind::Call,
            "P" => OptionKind::Put,
            _ => return None,
        };
        let strike = Price::from_decimal_dp(Decimal::new(strike.parse().ok()?, 3), 3).ok()?;
        osi_option_symbol(root, expiry, kind, strike).ok()
    })();
    written.is_some_and(|written| written == symbol)
}

impl Display for CmeContract {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}, the {} futures of {}",
            self.instrument_id(),
            self.root,
            self.month.strftime("%Y-%m")
        )
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::{
        http::models::LsePairs,
        testing::{
            OGF27_EXPIRY, OGF27_P3500, PAIRS_CME_OPTIONS_GCG7, PAIRS_CME_OPTIONS_OGF7_P3500,
            PAIRS_ESZ6, PAIRS_ESZ26, PAIRS_GCZ4, PAIRS_NASDAQ_BRK, PAIRS_NASDAQ_NVDA, PAIRS_NGZ6,
            PAIRS_NGZ26,
        },
    };

    fn of(id: &str) -> anyhow::Result<LseSymbol> {
        LseSymbol::from_instrument_id(InstrumentId::from(id))
    }

    #[rstest]
    #[case::futures("GOLD-FUTURES.LSEDGE", "futures", "GOLD")]
    #[case::futures_of_digits("US10Y-FUTURES.LSEDGE", "futures", "US10Y")]
    #[case::hyphenated_symbol("BRK-B-US_STOCKS.LSEDGE", "us_stocks", "BRK-B")]
    #[case::underscored_symbol("EUR_USD-FOREX.LSEDGE", "forex", "EUR_USD")]
    #[case::slashed_symbol("XAU/USD-COMMODITIES.LSEDGE", "commodities", "XAU/USD")]
    #[case::underscored_market("RY-CA_STOCKS.LSEDGE", "ca_stocks", "RY")]
    fn an_lsedge_id_is_its_symbol_in_the_market_after_its_last_hyphen(
        #[case] id: &str,
        #[case] market: &str,
        #[case] symbol: &str,
    ) {
        let series = of(id).unwrap();

        assert_eq!((series.market(), series.symbol()), (market, symbol));
    }

    #[rstest]
    #[case::no_hyphen("GOLD.LSEDGE")]
    #[case::empty_symbol("-FUTURES.LSEDGE")]
    #[case::empty_market("GOLD-.LSEDGE")]
    #[case::lower_case_market("GOLD-futures.LSEDGE")]
    #[case::no_market_s_name("GOLD-FU+TURES.LSEDGE")]
    #[case::another_venue("GOLD-FUTURES.XCEC")]
    fn an_id_without_its_market_in_capitals_is_refused_naming_it(#[case] id: &str) {
        let err = of(id).unwrap_err().to_string();

        assert!(err.contains(id), "{err}");
    }

    /// LSE's socket documentation, "Symbols on each socket".
    #[rstest]
    #[case("GOLD-FUTURES.LSEDGE", "data-ws", "GOLD.F")]
    #[case("US10Y-FUTURES.LSEDGE", "data-ws", "US10Y.F")]
    #[case("AAPL-US_STOCKS.LSEDGE", "data-ws", "AAPL")]
    #[case("BRK.B-US_STOCKS.LSEDGE", "data-ws", "BRK.B")]
    #[case("EUR_USD-FOREX.LSEDGE", "data-ws", "EUR/USD")]
    #[case("XAU/USD-COMMODITIES.LSEDGE", "data-ws", "XAU/USD")]
    #[case("SPX-INDICES.LSEDGE", "data-ws", "SPX.IDX")]
    #[case("BTCUSDT-CRYPTO.LSEDGE", "london-ws", "BTC/USD")]
    #[case("VOD-UK_STOCKS.LSEDGE", "london-ws", "VOD.L")]
    #[case("BT.A-UK_STOCKS.LSEDGE", "london-ws", "BT-A.L")]
    #[case("BP.-UK_STOCKS.LSEDGE", "london-ws", "BP.L")]
    #[case("RY-CA_STOCKS.LSEDGE", "tsx-ws", "RY.TO")]
    #[case("BBD.B-CA_STOCKS.LSEDGE", "tsx-ws", "BBD-B.TO")]
    #[case("AP.UN-CA_STOCKS.LSEDGE", "tsx-ws", "AP-UN.TO")]
    fn a_series_of_each_derived_market_streams_on_its_socket_under_that_socket_s_name(
        #[case] id: &str,
        #[case] socket: &str,
        #[case] name: &str,
    ) {
        let (streamed_on, streamed) = of(id).unwrap().stream().unwrap();

        assert_eq!((streamed_on.name(), streamed.as_str()), (socket, name));
    }

    /// london-ws spells a pair in dollars, so a pair with any quote but Tether has no name there.
    #[rstest]
    fn a_crypto_series_not_quoted_in_tether_is_refused_naming_it() {
        let err = of("BTCEUR-CRYPTO.LSEDGE")
            .unwrap()
            .stream()
            .unwrap_err()
            .to_string();

        assert!(err.contains("BTCEUR"), "{err}");
    }

    /// LSE lists the London Stock Exchange as coming soon.
    #[rstest]
    fn a_series_of_a_market_streamed_on_no_socket_is_refused_naming_its_market() {
        let err = of("VOD-LONDON_STOCK_EXCHANGE.LSEDGE")
            .unwrap()
            .stream()
            .unwrap_err()
            .to_string();

        assert!(err.contains("london_stock_exchange"), "{err}");
    }

    #[rstest]
    #[case::cme("ESZ6-CME.LSEDGE", "cme")]
    #[case::nasdaq("NVDA-NASDAQ.LSEDGE", "nasdaq")]
    #[case::us_options("AAPL261120C00100000-US_OPTIONS.LSEDGE", "us_options")]
    #[case::opra("AAPL-OPRA.LSEDGE", "opra")]
    fn an_exchange_market_is_no_lsedge_series(#[case] id: &str, #[case] market: &str) {
        let err = of(id).unwrap_err().to_string();

        assert!(err.contains(id) && err.contains(market), "{err}");
    }

    fn cme(id: &str) -> anyhow::Result<CmeContract> {
        CmeContract::from_instrument_id(InstrumentId::from(id), 2026)
    }

    fn pairs(answer: &str) -> Vec<LsePair> {
        serde_json::from_str::<LsePairs>(answer).unwrap().pairs
    }

    fn listed(id: &str, answer: &str) -> Option<u64> {
        cme(id)
            .unwrap()
            .listing(&pairs(answer))
            .unwrap()
            .map(|pair| pair.pair_id)
    }

    #[rstest]
    #[case::es_of_2026("ESZ26.XCME", ["ESZ6", "ESZ26"])]
    #[case::es_of_2016("ESZ16.XCME", ["ESZ6", "ESZ16"])]
    #[case::natural_gas("NGZ26.XNYM", ["NGZ6", "NGZ26"])]
    #[case::crude_of_2030("CLZ30.XNYM", ["CLZ0", "CLZ30"])]
    #[case::sofr("SR3H27.XCME", ["SR3H7", "SR3H27"])]
    #[case::euro_fx("6EH27.XCME", ["6EH7", "6EH27"])]
    fn a_cme_group_contract_goes_by_its_year_s_last_digit_or_two_at_lse(
        #[case] id: &str,
        #[case] names: [&str; 2],
    ) {
        assert_eq!(cme(id).unwrap().exchange_names(), names.map(String::from));
    }

    /// Each CME Group exchange's contract keeps its MIC, as Nautilus' adapters key it.
    #[rstest]
    #[case::cme("ESZ26.XCME")]
    #[case::cbot("ZNH27.XCBT")]
    #[case::nymex("CLZ30.XNYM")]
    #[case::comex("GCZ16.XCEC")]
    #[case::cme_s_sofr("SR3H27.XCME")]
    #[case::cme_s_euro_fx("6EH27.XCME")]
    fn a_cme_group_contract_round_trips_through_its_instrument_id(#[case] id: &str) {
        assert_eq!(cme(id).unwrap().instrument_id(), InstrumentId::from(id));
    }

    #[rstest]
    #[case::one_digit_year("ESZ6.XCME")]
    #[case::four_digit_year("ESZ2026.XCME")]
    #[case::root("GC.XCEC")]
    #[case::continuous("GC.v.0.XCEC")]
    #[case::spread("ESU26-ESM27.XCME")]
    #[case::no_month("ES26.XCME")]
    #[case::ib_s_exchange("ESZ26.CME")]
    #[case::cme_globex("ESZ26.GLBX")]
    #[case::databento_s_spread_venue("ESU26-ESM27.CBCM")]
    fn an_id_that_is_no_cme_group_contract_with_a_two_digit_year_is_refused_naming_it(
        #[case] id: &str,
    ) {
        let err = cme(id).unwrap_err().to_string();

        assert!(err.contains(id), "{err}");
    }

    #[rstest]
    #[case::esz6_of_2026("ESZ26.XCME", PAIRS_ESZ6, 4_000_000_001)]
    #[case::esz6_of_2016("ESZ16.XCME", PAIRS_ESZ6, 4_000_658_762)]
    #[case::ngz26("NGZ26.XNYM", PAIRS_NGZ26, 4_000_000_128)]
    fn a_contract_resolves_to_its_own_year_s_listing(
        #[case] id: &str,
        #[case] answer: &str,
        #[case] pair_id: u64,
    ) {
        assert_eq!(listed(id, answer), Some(pair_id));
    }

    #[rstest]
    #[case::named_by_its_month("GCZ14.XCEC", 4_000_992_242)]
    #[case::named_by_its_symbol("GCZ24.XCEC", 4_000_402_563)]
    fn a_listing_named_by_its_symbol_alone_is_found_by_its_delisting(
        #[case] id: &str,
        #[case] pair_id: u64,
    ) {
        assert_eq!(listed(id, PAIRS_GCZ4), Some(pair_id));
    }

    #[rstest]
    fn a_listing_of_no_name_is_found_by_its_delisting() {
        let mut unnamed = pairs(PAIRS_GCZ4);
        unnamed[0].name = None;

        let listing = cme("GCZ24.XCEC").unwrap().listing(&unnamed).unwrap();

        assert_eq!(listing.map(|pair| pair.pair_id), Some(4_000_402_563));
    }

    #[rstest]
    #[case::ngz6_of_2016_alone("NGZ26.XNYM", PAIRS_NGZ6)]
    #[case::gcz4_of_past_decades("GCZ34.XCEC", PAIRS_GCZ4)]
    #[case::no_listing_at_all("ESZ26.XCME", PAIRS_ESZ26)]
    fn a_contract_none_of_a_name_s_listings_is_has_no_listing_there(
        #[case] id: &str,
        #[case] answer: &str,
    ) {
        assert_eq!(listed(id, answer), None);
    }

    #[rstest]
    fn two_listings_of_one_contract_are_refused_naming_both() {
        let mut twice = pairs(PAIRS_ESZ6);
        twice[1].name = twice[0].name.clone();

        let err = cme("ESZ26.XCME")
            .unwrap()
            .listing(&twice)
            .unwrap_err()
            .to_string();

        assert!(
            err.contains("4000000001") && err.contains("4000658762"),
            "{err}"
        );
    }

    fn cme_option(id: &str) -> anyhow::Result<CmeOption> {
        CmeOption::from_instrument_id(InstrumentId::from(id), 2026)
    }

    fn expiring(time: &str) -> Timestamp {
        time.parse().unwrap()
    }

    /// Nautilus' Databento decoder writes the two-digit year, LSE's catalogue names the option by
    /// the year's last digit (`OGF7 P3500`, captured).
    #[rstest]
    #[case::og_call("OGF27 C3700.XCEC", ["OGF7 C3700", "OGF27 C3700"])]
    #[case::og_put("OGF27 P3500.XCEC", ["OGF7 P3500", "OGF27 P3500"])]
    #[case::friday_weekly("OG1F27 P3650.XCEC", ["OG1F7 P3650", "OG1F27 P3650"])]
    #[case::monday_weekly("G1MG27 C3800.XCEC", ["G1MG7 C3800", "G1MG27 C3800"])]
    fn a_cme_group_option_goes_by_its_year_s_last_digit_or_two_at_lse(
        #[case] id: &str,
        #[case] names: [&str; 2],
    ) {
        assert_eq!(
            cme_option(id).unwrap().exchange_names(),
            names.map(String::from)
        );
    }

    #[rstest]
    #[case("OGF27 C3700.XCEC")]
    #[case("OG1F27 P3650.XCEC")]
    #[case("OZNH27 C112.XCBT")]
    fn a_cme_group_option_round_trips_through_its_instrument_id(#[case] id: &str) {
        assert_eq!(
            cme_option(id).unwrap().instrument_id(),
            InstrumentId::from(id)
        );
    }

    #[rstest]
    #[case::an_option("OGF27 C3700.XCEC", true)]
    #[case::a_future("GCZ26.XCEC", false)]
    #[case::a_future_of_another_exchange("ESZ26.XCME", false)]
    fn a_cme_group_id_is_an_option_by_its_right_and_strike(#[case] id: &str, #[case] option: bool) {
        let instrument = LseInstrument::from_instrument_id(InstrumentId::from(id), 2026).unwrap();

        assert_eq!(
            matches!(instrument, LseInstrument::CmeOption(_)),
            option,
            "{instrument:?}"
        );
        assert_eq!(instrument.product(), LseProduct::Cme);
    }

    #[rstest]
    #[case::one_digit_year("OGF7 C3700.XCEC")]
    #[case::neither_call_nor_put("OGF27 X3700.XCEC")]
    #[case::no_strike("OGF27 C.XCEC")]
    #[case::a_strike_not_a_number("OGF27 CABC.XCEC")]
    #[case::no_future("OG C3700.XCEC")]
    #[case::cme_globex("OGF27 C3700.GLBX")]
    #[case::ib_s_exchange("OGF27 C3700.COMEX")]
    fn an_id_that_is_no_cme_group_option_as_nautilus_writes_one_is_refused_naming_it(
        #[case] id: &str,
    ) {
        let err = cme_option(id).unwrap_err().to_string();

        assert!(err.contains(id), "{err}");
    }

    fn option_listed(id: &str, expiry: &str) -> Option<u64> {
        cme_option(id)
            .unwrap()
            .listing(&pairs(PAIRS_CME_OPTIONS_OGF7_P3500), expiring(expiry))
            .unwrap()
            .map(|pair| pair.pair_id)
    }

    #[rstest]
    fn an_option_resolves_to_the_listing_of_its_right_and_expiry() {
        assert_eq!(
            option_listed(OGF27_P3500, OGF27_EXPIRY),
            Some(7_000_498_055)
        );
    }

    /// OGF7 P3500 of December 2016 expired on 27 December 2016, a decade before its namesake.
    #[rstest]
    #[case::another_expiry(OGF27_P3500, "2016-12-27T18:30:00Z")]
    #[case::the_other_right("OGF27 C3500.XCEC", OGF27_EXPIRY)]
    fn an_option_none_of_a_name_s_listings_is_has_no_listing_there(
        #[case] id: &str,
        #[case] expiry: &str,
    ) {
        assert_eq!(option_listed(id, expiry), None);
    }

    /// Among LSE's listings on GCG7, an option is the one of its name, right and expiry: LSE lists
    /// OGG7 C2100 of 2017 and of 2027 under one name, and of OGF7's puts expiring on 28 December
    /// 2026 only the 3500, not the 3700's.
    #[rstest]
    #[case::of_2027("OGG27 C2100.XCEC", "2027-01-26T18:30:00Z", Some(7_026_563_275))]
    #[case::of_2017("OGG17 C2100.XCEC", "2017-01-26T18:30:00Z", Some(7_021_932_716))]
    #[case::the_call_beside_the_put("OGF27 C3500.XCEC", OGF27_EXPIRY, Some(7_000_497_425))]
    #[case::another_strike_s_name("OGF27 P3700.XCEC", OGF27_EXPIRY, None)]
    fn an_option_on_an_underlying_is_the_listing_of_its_name_right_and_expiry(
        #[case] id: &str,
        #[case] expiry: &str,
        #[case] listed: Option<u64>,
    ) {
        let found = cme_option(id)
            .unwrap()
            .listing(&pairs(PAIRS_CME_OPTIONS_GCG7), expiring(expiry))
            .unwrap()
            .map(|pair| pair.pair_id);

        assert_eq!(found, listed);
    }

    #[rstest]
    fn two_listings_of_one_option_are_refused_naming_both() {
        let mut twice = pairs(PAIRS_CME_OPTIONS_OGF7_P3500);
        let mut other = twice[0].clone();
        other.pair_id = 7_000_000_001;
        twice.push(other);

        let err = cme_option(OGF27_P3500)
            .unwrap()
            .listing(&twice, expiring(OGF27_EXPIRY))
            .unwrap_err()
            .to_string();

        assert!(
            err.contains("7000498055") && err.contains("7000000001"),
            "{err}"
        );
    }

    /// Databento's OPRA specification, "Symbology".
    #[rstest]
    #[case::aapl_call("AAPL  261120C00355000.OPRA", "AAPL  261120C00355000")]
    #[case::spy_put("SPY   240319P00511000.OPRA", "SPY   240319P00511000")]
    #[case::one_letter_root("F     261218C00012500.OPRA", "F     261218C00012500")]
    #[case::six_letter_root("GOOGL1270115P00150000.OPRA", "GOOGL1270115P00150000")]
    #[case::weekly_root("SPXW  261120P05900000.OPRA", "SPXW  261120P05900000")]
    fn an_opra_contract_is_the_osi_symbol_lse_lists_and_back(#[case] id: &str, #[case] osi: &str) {
        let contract = OpraContract::from_instrument_id(InstrumentId::from(id)).unwrap();

        assert_eq!(contract.osi(), osi);
        assert_eq!(contract.instrument_id(), InstrumentId::from(id));
    }

    #[rstest]
    #[case::unpadded("AAPL261120C00355000.OPRA")]
    #[case::lower_case_root("aapl  261120C00355000.OPRA")]
    #[case::no_such_day("AAPL  261131C00355000.OPRA")]
    #[case::neither_call_nor_put("AAPL  261120X00355000.OPRA")]
    #[case::short_strike("AAPL  261120C0035500.OPRA")]
    #[case::stock("AAPL.OPRA")]
    #[case::another_venue("AAPL  261120C00355000.XCBO")]
    fn an_id_that_is_no_osi_symbol_under_opra_is_refused_naming_it(#[case] id: &str) {
        let err = OpraContract::from_instrument_id(InstrumentId::from(id))
            .unwrap_err()
            .to_string();

        assert!(err.contains(id), "{id}: {err}");
    }

    /// LSE's socket documentation, "Option chains": "the OSI form without spaces".
    #[rstest]
    #[case::aapl_call("AAPL  261120C00355000.OPRA", "AAPL261120C00355000", "AAPL")]
    #[case::one_letter_root("F     261218C00012500.OPRA", "F261218C00012500", "F")]
    #[case::six_letter_root("GOOGL1270115P00150000.OPRA", "GOOGL1270115P00150000", "GOOGL1")]
    fn an_opra_contract_streams_on_data_ws_unpadded_in_its_root_s_chain(
        #[case] id: &str,
        #[case] name: &str,
        #[case] root: &str,
    ) {
        let contract = OpraContract::from_instrument_id(InstrumentId::from(id)).unwrap();

        assert_eq!(contract.stream(), (LseSocket::Data, name.to_string()));
        assert_eq!(contract.root(), root);
    }

    /// Databento's raw `XNAS.ITCH` symbols are Nasdaq's tickers, with the class after a dot
    /// ("CMS vs. Nasdaq symbology": `BRK.B`).
    #[rstest]
    #[case::common_stock("NVDA.XNAS", "NVDA", PAIRS_NASDAQ_NVDA)]
    #[case::class_b("BRK B.XNAS", "BRK.B", PAIRS_NASDAQ_BRK)]
    fn an_xnas_stock_is_its_ticker_at_lse_and_back(
        #[case] id: &str,
        #[case] ticker: &str,
        #[case] answer: &str,
    ) {
        let stock = NasdaqStock::from_instrument_id(InstrumentId::from(id)).unwrap();
        let listed: serde_json::Value = serde_json::from_str(answer).unwrap();

        assert_eq!(stock.ticker(), ticker);
        assert!(
            listed["pairs"]
                .as_array()
                .unwrap()
                .iter()
                .any(|pair| pair["symbol"] == stock.ticker())
        );
        assert_eq!(stock.instrument_id(), InstrumentId::from(id));
    }

    #[rstest]
    #[case::lower_case("nvda.XNAS")]
    #[case::dotted_class("BRK.B.XNAS")]
    #[case::two_spaces("BRK  B.XNAS")]
    #[case::another_venue("NVDA.XNYS")]
    fn an_id_that_is_no_nasdaq_ticker_under_xnas_is_refused_naming_it(#[case] id: &str) {
        let err = NasdaqStock::from_instrument_id(InstrumentId::from(id))
            .unwrap_err()
            .to_string();

        assert!(err.contains(id), "{id}: {err}");
    }

    #[rstest]
    #[case::series("GOLD-FUTURES.LSEDGE", LseProduct::Global)]
    #[case::cme_contract("GCZ26.XCEC", LseProduct::Cme)]
    #[case::nasdaq_stock("NVDA.XNAS", LseProduct::Nasdaq)]
    #[case::us_option("AAPL  261120C00355000.OPRA", LseProduct::Global)]
    fn each_venue_s_instruments_are_asked_with_its_product_s_key(
        #[case] id: &str,
        #[case] product: LseProduct,
    ) {
        let instrument = LseInstrument::from_instrument_id(InstrumentId::from(id), 2026).unwrap();

        assert_eq!(instrument.product(), product);
    }

    #[rstest]
    fn an_instrument_of_a_venue_lse_does_not_serve_is_refused_naming_it() {
        let err = LseInstrument::from_instrument_id(InstrumentId::from("XAUUSD.ICMARKETS"), 2026)
            .unwrap_err()
            .to_string();

        assert!(err.contains("XAUUSD.ICMARKETS"), "{err}");
    }
}
