//! Option series: the contracts of an option underlying's products a strategy reads at each moment.
//!
//! A strategy's config names an option underlying on its venue (`GC.GLBX`, `SPX.OPRA`), the option
//! products to read on it (CME product codes, OPRA roots) and how many of the nearest expiries to
//! read across them (`OptionSeries`). The set rule (`set_at`) turns that into the contracts read at
//! a time, from the definitions known then. The rotator (`Rotator`) tells a strategy each time the
//! set changes, the roller's counterpart (`rolls::Roller`).
//!
//! Nothing here names a venue. The form of a contract's name, so which product it belongs to, is a
//! fact of the venue's routing row (`venues::option_product`).

mod rotator;

use std::{collections::BTreeSet, fmt::Display, num::NonZeroUsize};

use jiff::{SignedDuration, Timestamp, civil, tz::TimeZone};
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::NautilusDataType,
    identifiers::{InstrumentId, OptionSeriesId, Symbol},
    instruments::{InstrumentAny, OptionContract},
};
pub use rotator::{DEFINITIONS_LEAD, Rotation, Rotator, SetChange, first_window};
use ustr::Ustr;

use crate::{rolls, venues};

/// The time of day, in UTC, at which the definitions are refreshed.
///
/// A contract counts from the first refresh at or after its definition is known (`set_at`), so a
/// strike listed mid-life joins at the next one, in a backtest as live. Midnight UTC is the start
/// of a dataset's day and of an LSE export's, so a day replays on one set, expiries aside.
pub const REFRESH: civil::Time = civil::Time::midnight();

/// An option product on a venue, by the code the venue names its contracts with: a CME product
/// code (`OG`, `OG1`, `G1M`) or an OPRA root (`SPX`, `SPXW`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OptionProduct(Ustr);

impl OptionProduct {
    /// Returns the product of `code`.
    ///
    /// # Errors
    ///
    /// Returns an error if `code` is empty or holds whitespace, which no product code does.
    pub fn new(code: &str) -> Result<Self, String> {
        if code.is_empty() || code.chars().any(char::is_whitespace) {
            return Err(format!(
                "{code:?} is no option product: a product is a code without whitespace, such as \
                 OG or SPXW"
            ));
        }
        Ok(Self(Ustr::from(code)))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

impl Display for OptionProduct {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// An option series a strategy reads: one data kind of the contracts of `products` on
/// `underlying`, at its `expiries` nearest expiries.
///
/// In `[data] series` it is written `{ data = "trades", option_underlying = "GC.GLBX", products =
/// ["OG", "OG1"], expiries = 2 }`. The underlying is named under its venue: a futures root of the
/// roll calendar (`GC.GLBX`), whose options sit on its dated contracts, or any other underlying
/// (`SPX.OPRA`), whose options sit on it. An option's underlying is the one its definition names,
/// as Nautilus' decoder writes it: Databento's OPRA records name an OPRA root's own (SPXW's options
/// are on `SPXW.OPRA`, not on SPX). It is built only through `new`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OptionSeries {
    data: NautilusDataType,
    underlying: InstrumentId,
    products: Vec<OptionProduct>,
    expiries: NonZeroUsize,
}

impl OptionSeries {
    /// Returns the series of `data` of the contracts of `products` on `underlying`, at its
    /// `expiries` nearest expiries.
    ///
    /// # Errors
    ///
    /// Returns an error if `products` is empty or lists a product twice.
    pub fn new(
        data: NautilusDataType,
        underlying: InstrumentId,
        products: Vec<OptionProduct>,
        expiries: NonZeroUsize,
    ) -> Result<Self, String> {
        if products.is_empty() {
            return Err(format!(
                "the options of {underlying} need products, a non-empty list of the option \
                 products read on it"
            ));
        }

        if let Some((i, product)) = products
            .iter()
            .enumerate()
            .find(|&(i, product)| products[..i].contains(product))
        {
            return Err(format!(
                "the options of {underlying} list the product {product} twice, at products[{i}]"
            ));
        }
        Ok(Self {
            data,
            underlying,
            products,
            expiries,
        })
    }

    /// The data kind read of each contract.
    #[must_use]
    pub const fn data(&self) -> &NautilusDataType {
        &self.data
    }

    /// The option underlying, under its venue.
    #[must_use]
    pub const fn underlying(&self) -> InstrumentId {
        self.underlying
    }

    #[must_use]
    pub fn products(&self) -> &[OptionProduct] {
        &self.products
    }

    /// The number of nearest expiries read, counted across the products.
    #[must_use]
    pub const fn expiries(&self) -> NonZeroUsize {
        self.expiries
    }

    /// Returns whether `contract` is an option of one of the series' products on its underlying.
    ///
    /// The contract's underlying, on the contract's venue, is the series' underlying itself or,
    /// when that is a futures root of the roll calendar, a dated contract of it in any month
    /// (`rolls::dated_root_of`), whether the root rolls through that month or not: OG's September
    /// and October options exercise into October's future, which GC never rolls through.
    #[must_use]
    pub fn reads(&self, contract: &OptionContract) -> bool {
        contract.id.venue == self.underlying.venue
            && venues::option_product(contract)
                .is_some_and(|product| self.products.contains(&product))
            && self.on_underlying(contract)
    }

    fn on_underlying(&self, contract: &OptionContract) -> bool {
        let underlying = underlying_of(contract);
        underlying == self.underlying || rolls::dated_root_of(underlying) == Some(self.underlying)
    }

    /// Returns the dated future `contract` sits on, on its venue, if the series is on a futures
    /// root: the series reads that future in its data kind beside its members, so Nautilus' cache
    /// holds the underlying's price that `GreeksCalculator` values a member from (its mid, else
    /// its last trade). A series on any other underlying (`SPX.OPRA`) reads no underlying.
    #[must_use]
    pub fn future_of(&self, contract: &OptionContract) -> Option<InstrumentId> {
        self.cache_underlying()
            .is_none()
            .then(|| underlying_of(contract))
    }

    /// The underlying the cache is asked for by (`Cache::instruments`): the series' own, or none
    /// for a futures root, whose options sit on its dated contracts, each an underlying of its own.
    #[must_use]
    pub fn cache_underlying(&self) -> Option<Ustr> {
        // A root rolls at any time, after the epoch too
        rolls::Transition::after(self.underlying, Timestamp::UNIX_EPOCH)
            .is_none()
            .then(|| self.underlying.symbol.inner())
    }

    /// Returns the products of the series of which `defined`, the definitions a source holds,
    /// holds no contract on the venue.
    ///
    /// # Errors
    ///
    /// Returns an error if a product's options are on another underlying, naming both and the
    /// series.
    pub fn unlisted(&self, defined: &[InstrumentAny]) -> anyhow::Result<Vec<OptionProduct>> {
        let on_venue = self.on_venue(defined);
        let mut unlisted = Vec::new();
        for product in &self.products {
            let of_product: Vec<&&OptionContract> = on_venue
                .iter()
                .filter(|contract| venues::option_product(contract) == Some(*product))
                .collect();

            if of_product.is_empty() {
                unlisted.push(*product);
                continue;
            }

            if let Some(other) = of_product
                .iter()
                .find(|contract| !self.on_underlying(contract))
            {
                anyhow::bail!(
                    "{self}: the product {product} is an option on {}, as its contract {} is, not \
                     on {}",
                    underlying_of(other),
                    other.id,
                    self.underlying
                );
            }
        }
        Ok(unlisted)
    }

    fn on_venue<'a>(&self, defined: &'a [InstrumentAny]) -> Vec<&'a OptionContract> {
        defined
            .iter()
            .filter_map(|instrument| match instrument {
                InstrumentAny::OptionContract(contract)
                    if contract.id.venue == self.underlying.venue =>
                {
                    Some(contract)
                }
                _ => None,
            })
            .collect()
    }

    /// Returns the contracts of the series among `defined`, the definitions a source holds.
    ///
    /// A contract defined more than once is returned once, as its earliest definition, whichever
    /// order `defined` lists them in, so the set rule counts it from when it was first known. A
    /// backtest's cache holds that one: Nautilus registers a catalog's definitions of a contract in
    /// `ts_init` order and keeps the first of those alike but for their times
    /// (`BacktestEngine::add_instrument`), so the run counts the contract from it as here.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - A product has no definition on the venue: no definitions source knows it.
    /// - A product's options are on another underlying, naming both.
    ///
    /// The error names the series.
    pub fn defined(&self, defined: &[InstrumentAny]) -> anyhow::Result<Vec<OptionContract>> {
        if let Some(product) = self.unlisted(defined)?.first() {
            anyhow::bail!(
                "{self}: no definition of the product {product} is known on {}, so it names no \
                 option product there",
                self.underlying.venue
            );
        }
        let on_venue = self.on_venue(defined);
        let mut read: Vec<OptionContract> = Vec::new();
        for contract in on_venue.into_iter().filter(|contract| self.reads(contract)) {
            match read.iter_mut().find(|of| of.id == contract.id) {
                Some(of) if contract.ts_init < of.ts_init => *of = contract.clone(),
                Some(_) => {}
                None => read.push(contract.clone()),
            }
        }
        Ok(read)
    }
}

/// Writes the series as declared, `TradeTick of the options on GC.GLBX of OG, OG1 at their 2
/// nearest expiries`.
impl Display for OptionSeries {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let products: Vec<&str> = self.products.iter().map(OptionProduct::as_str).collect();
        write!(
            f,
            "{} of the options on {} of {} at their {} nearest expiries",
            self.data,
            self.underlying,
            products.join(", "),
            self.expiries
        )
    }
}

/// The id of `contract`'s underlying, on the contract's venue.
fn underlying_of(contract: &OptionContract) -> InstrumentId {
    InstrumentId::new(Symbol::new(contract.underlying), contract.id.venue)
}

/// The contracts a series reads at a time, the option series (Nautilus' identity of one expiry of
/// an underlying's options) they make up, and the dated futures they sit on, which a series on a
/// futures root reads too (`OptionSeries::future_of`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OptionSet {
    series: BTreeSet<OptionSeriesId>,
    members: BTreeSet<InstrumentId>,
    underlyings: BTreeSet<InstrumentId>,
}

impl OptionSet {
    /// The option series of the set, each an expiry of one underlying.
    #[must_use]
    pub const fn series(&self) -> &BTreeSet<OptionSeriesId> {
        &self.series
    }

    /// The contracts of the set.
    #[must_use]
    pub const fn members(&self) -> &BTreeSet<InstrumentId> {
        &self.members
    }

    /// The dated futures the members sit on, of a series on a futures root; none of another.
    #[must_use]
    pub const fn underlyings(&self) -> &BTreeSet<InstrumentId> {
        &self.underlyings
    }
}

/// Returns the set `series` reads at `time` among `contracts`.
///
/// It is the members of the `expiries` nearest option series expiring after `time`, across the
/// series' products, of the contracts it reads (`OptionSeries::reads`), and the futures they sit
/// on (`OptionSeries::future_of`). Option series expiring at
/// one instant count as one expiry, whichever products and underlyings they are of. A contract
/// counts from the first refresh at or after its definition is known (`REFRESH`), its `ts_init`.
/// With fewer expiries known, the set holds them all.
#[must_use]
pub fn set_at(series: &OptionSeries, contracts: &[OptionContract], time: Timestamp) -> OptionSet {
    let at = UnixNanos::from(time);
    let refreshed = UnixNanos::from(latest_refresh(time));
    let counted: Vec<&OptionContract> = contracts
        .iter()
        .filter(|contract| {
            series.reads(contract) && contract.expiration_ns > at && contract.ts_init <= refreshed
        })
        .collect();
    let expiries: BTreeSet<UnixNanos> = counted
        .iter()
        .map(|contract| contract.expiration_ns)
        .collect();
    let nearest: Vec<UnixNanos> = expiries.into_iter().take(series.expiries.get()).collect();
    let mut set = OptionSet::default();
    for contract in counted
        .into_iter()
        .filter(|contract| nearest.contains(&contract.expiration_ns))
    {
        set.series.insert(series_id(contract));
        set.members.insert(contract.id);
        set.underlyings.extend(series.future_of(contract));
    }
    set
}

/// Returns the first time after `after` at which the set `series` reads among `contracts` changes,
/// if any.
///
/// The set changes only at a contract's expiry or at the refresh its definition joins at.
#[must_use]
pub fn next_change(
    series: &OptionSeries,
    contracts: &[OptionContract],
    after: Timestamp,
) -> Option<Timestamp> {
    let mut times: Vec<Timestamp> = contracts
        .iter()
        .filter(|contract| series.reads(contract))
        .flat_map(|contract| {
            [
                Timestamp::from(contract.expiration_ns),
                first_refresh(Timestamp::from(contract.ts_init)),
            ]
        })
        .filter(|&time| time > after)
        .collect();
    times.sort_unstable();
    times.dedup();
    let current = set_at(series, contracts, after);
    times
        .into_iter()
        .find(|&time| set_at(series, contracts, time) != current)
}

/// The part of a span where one contract is in a series' set, both ends included.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Slice {
    pub instrument_id: InstrumentId,
    pub from: Timestamp,
    pub to: Timestamp,
}

/// Returns the slices of `[start, end]` in which each contract is in the set `series` reads among
/// `contracts`, in order of their start, then of the contract.
///
/// A contract's slice ends 1 ns before the change it leaves at, and the last at the end of the
/// span. A contract leaving and joining again has a slice for each stay.
#[must_use]
pub fn slices(
    series: &OptionSeries,
    contracts: &[OptionContract],
    start: Timestamp,
    end: Timestamp,
) -> Vec<Slice> {
    let mut open: Vec<(InstrumentId, Timestamp)> = set_at(series, contracts, start)
        .members
        .into_iter()
        .map(|id| (id, start))
        .collect();
    let mut slices = Vec::new();
    let mut time = start;
    while let Some(change) = next_change(series, contracts, time)
        && change <= end
    {
        let members = set_at(series, contracts, change).members;
        let to = change - SignedDuration::from_nanos(1);
        open.retain(|&(id, from)| {
            let stays = members.contains(&id);
            if !stays {
                slices.push(Slice {
                    instrument_id: id,
                    from,
                    to,
                });
            }
            stays
        });

        for id in members {
            if !open.iter().any(|&(of, _)| of == id) {
                open.push((id, change));
            }
        }
        time = change;
    }
    slices.extend(open.into_iter().map(|(instrument_id, from)| Slice {
        instrument_id,
        from,
        to: end,
    }));
    slices.sort_by_key(|slice| (slice.from, slice.instrument_id));
    slices
}

/// Nautilus' option series of `contract`: its venue, underlying, settlement currency and expiry.
fn series_id(contract: &OptionContract) -> OptionSeriesId {
    OptionSeriesId::new(
        contract.id.venue,
        contract.underlying,
        contract.settlement_currency.code,
        contract.expiration_ns,
        underlying_of(contract),
    )
}

/// The latest refresh at or before `time`.
fn latest_refresh(time: Timestamp) -> Timestamp {
    let refresh = refresh_on(time.to_zoned(TimeZone::UTC).date());
    if refresh <= time {
        refresh
    } else {
        refresh - SignedDuration::from_hours(24)
    }
}

/// The first refresh at or after `time`.
fn first_refresh(time: Timestamp) -> Timestamp {
    let refresh = refresh_on(time.to_zoned(TimeZone::UTC).date());
    if refresh >= time {
        refresh
    } else {
        refresh + SignedDuration::from_hours(24)
    }
}

fn refresh_on(date: civil::Date) -> Timestamp {
    date.to_datetime(REFRESH)
        .to_zoned(TimeZone::UTC)
        .expect("a UTC date and time is a zoned time")
        .timestamp()
}

#[cfg(test)]
mod tests;
