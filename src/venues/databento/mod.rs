//! Fills Databento definitions for three kinds of instruments:
//! - `GLBX`: CME Globex (`GLBX.MDP3`).
//! - `XNAS`: Nasdaq TotalView (`XNAS.ITCH`).
//! - `OPRA`: US options (`OPRA.PILLAR`).
//!
//! Nautilus' `DatabentoDataClient` fills them through the node (see `catalog::NodeFill`). Their
//! history comes from LSE (`lse`).
//!
//! This module does what Nautilus' client does not: it asks each definition only up to the end of
//! its dataset, because Databento refuses a request past that end, and it writes the definitions of
//! an option product, which Nautilus' client does not answer
//! (`DatabentoHistory::write_option_definitions`). See `README.md`.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
};

use anyhow::Context;
use jiff::{SignedDuration, Timestamp, tz::TimeZone};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_databento::{
    common::Credential,
    data::DatabentoDataClientConfig,
    factories::DatabentoDataClientFactory,
    historical::{DatabentoHistoricalClient, DatasetRange, RangeQueryParams},
    loader::DatabentoDataLoader,
};
use nautilus_model::{
    identifiers::{InstrumentId, Symbol, Venue},
    instruments::{Instrument, InstrumentAny, NautilusInstrumentType},
};
use nautilus_persistence::{
    backend::parquet::catalog::ParquetDataCatalog,
    catalog::{traits::CatalogReader, types::CatalogInstrumentQuery},
};

use super::{DefinitionsSource, Row};
use crate::{
    catalog::{FillData, FillRequest, NodeClient},
    option_series::{OptionProduct, OptionSeries},
};

#[cfg(test)]
pub(super) mod testing;

/// The path to Nautilus' `crates/adapters/databento/publishers.json` at the pinned commit.
const PUBLISHERS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/src/venues/databento/publishers.json"
);

/// Databento's historical API, for the definitions of `GLBX`, `XNAS` and `OPRA` instruments.
#[derive(Debug)]
pub struct DatabentoHistory {
    metadata: DatabentoHistoricalClient,
    datasets: DatabentoDataLoader,
    config: DatabentoDataClientConfig,
}

impl DatabentoHistory {
    /// Builds the clients with `api_key`.
    ///
    /// # Errors
    ///
    /// Returns an error if Databento's client cannot be built, from a malformed key or an
    /// unreadable map of publishers.
    pub fn new(api_key: &str) -> anyhow::Result<Self> {
        let metadata = DatabentoHistoricalClient::new(
            Credential::new(api_key),
            PathBuf::from(PUBLISHERS),
            get_atomic_clock_realtime(),
            false,
        )
        .context("building Databento's client")?;
        Ok(Self {
            metadata,
            datasets: datasets()?,
            config: config(api_key),
        })
    }

    #[cfg(test)]
    pub(super) fn with_base_url(api_key: &str, base_url: &str) -> anyhow::Result<Self> {
        let metadata = DatabentoHistoricalClient::new_with_base_url(
            Credential::new(api_key),
            PathBuf::from(PUBLISHERS),
            get_atomic_clock_realtime(),
            false,
            base_url,
        )?;
        let mut config = config(api_key);
        config.historical_base_url = Some(base_url.to_owned());
        Ok(Self {
            metadata,
            datasets: datasets()?,
            config,
        })
    }

    /// Returns `requests` (see `catalog::missing`), each limited to its dataset's end (see
    /// `within`).
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - A request is not a definition of an instrument that Databento defines in its row of the
    ///   routing table (checked before any request).
    /// - A metadata request fails.
    pub async fn within_datasets(
        &self,
        requests: &[FillRequest],
    ) -> anyhow::Result<Vec<FillRequest>> {
        let mut datasets = Vec::new();

        for request in requests {
            let venue = request.data.instrument_id().venue;
            anyhow::ensure!(
                matches!(request.data, FillData::Instrument(_))
                    && Row::of(venue).definitions == DefinitionsSource::Databento,
                "Databento gives the definitions of GLBX, XNAS and OPRA instruments here, not \
                 {request}"
            );
            let dataset = self
                .datasets
                .get_dataset_for_venue(&venue)
                .with_context(|| format!("Databento has no dataset of {venue}"))?;
            datasets.push(dataset.to_string());
        }

        let mut ends: BTreeMap<String, Timestamp> = BTreeMap::new();
        let mut within_ends = Vec::new();

        for (request, dataset) in requests.iter().zip(datasets) {
            let end = match ends.get(&dataset) {
                Some(&end) => end,
                None => {
                    let end = self.end_of_dataset(&dataset).await?;
                    ends.insert(dataset, end);
                    end
                }
            };
            within_ends.push(within(*request, end));
        }
        Ok(within_ends)
    }

    /// Returns the exclusive end of the dataset Databento defines `venue`'s instruments in.
    ///
    /// # Errors
    ///
    /// Returns an error if Databento does not give `venue`'s definitions in its row of the routing
    /// table, or the metadata request fails.
    async fn available_end(&self, venue: Venue) -> anyhow::Result<Timestamp> {
        anyhow::ensure!(
            Row::of(venue).definitions == DefinitionsSource::Databento,
            "Databento gives the definitions of GLBX, XNAS and OPRA instruments here, not of \
             {venue}'s options"
        );
        let dataset = self
            .datasets
            .get_dataset_for_venue(&venue)
            .with_context(|| format!("Databento has no dataset of {venue}"))?;
        self.end_of_dataset(dataset).await
    }

    async fn end_of_dataset(&self, dataset: &str) -> anyhow::Result<Timestamp> {
        let available = self
            .metadata
            .get_dataset_range(dataset)
            .await
            .with_context(|| format!("requesting the range of {dataset}"))?;
        end_of(dataset, &available)
    }

    /// Writes into `catalog` the first definition Databento gives over `[start, end]`, and before
    /// it as `definitions_from` says, of each option contract of the products of `options`, unless
    /// the catalog holds one as early.
    ///
    /// Each product is asked by its parent symbol in Databento's parent symbology (`OG.OPT` of
    /// `GLBX.MDP3`, `SPXW.OPT` of `OPRA.PILLAR`), a UTC day an ask, within its dataset's end
    /// (`within`). A venue's products are asked together of the days before the window, back to
    /// the first a session defines contracts on or a week (`definitions_from`), then each over the
    /// window's days to the end of the last, so a contract listed before the window is first
    /// defined in that session's definitions, a strike listed mid-life at its listing. A day is
    /// asked once, a day cut short by the dataset's end not at all, and a UTC day the catalog holds
    /// a definition of the product stamped in is not asked again: a day that defines contracts but
    /// none earlier than stored writes the first of them, stamped that day, as its record. A
    /// definition earlier than every one the catalog holds of its contract is written beside them,
    /// as when a later window was filled first: Nautilus' catalog keeps a contract's definitions
    /// by `ts_init`, and the set counts the contract from its earliest (`OptionSeries::defined`).
    /// Instruments of a product other than option contracts, such as its user-defined spreads,
    /// are not written.
    ///
    /// Temporary until Nautilus' Databento client answers an instrument request of a parent
    /// symbol with its contracts, helix-trader#93: its `request_instrument` asks Databento by the
    /// parent symbol, then keeps the instruments whose id is the one asked, none of a parent's,
    /// failing with `Instrument not found` (`crates/adapters/databento/src/data.rs`,
    /// `requested_instrument`). Each contract's own definition is then answered from the catalog
    /// in the node fill, as every definition is.
    ///
    /// # Errors
    ///
    /// Returns an error if a series' venue's definitions are not Databento's, a request fails, or
    /// the catalog cannot be read or written.
    pub async fn write_option_definitions(
        &self,
        catalog: &mut ParquetDataCatalog,
        options: &[OptionSeries],
        start: Timestamp,
        end: Timestamp,
    ) -> anyhow::Result<()> {
        let mut venues: BTreeMap<Venue, Vec<OptionProduct>> = BTreeMap::new();

        for series in options {
            let products = venues.entry(series.underlying().venue).or_default();
            for product in series.products() {
                if !products.contains(product) {
                    products.push(*product);
                }
            }
        }
        let mut earliest: BTreeMap<InstrumentId, UnixNanos> = BTreeMap::new();
        let mut stamped = BTreeSet::new();

        for stored in CatalogReader::instruments(
            catalog,
            &CatalogInstrumentQuery::new()
                .with_instrument_type(Some(NautilusInstrumentType::OptionContract)),
        )
        .context("reading the option definitions of the catalog")?
        {
            let known = earliest.entry(stored.id()).or_insert(stored.ts_init());
            *known = (*known).min(stored.ts_init());
            if let InstrumentAny::OptionContract(contract) = &stored
                && let Some(product) = super::option_product(contract)
            {
                stamped.insert((
                    parent_of(product, contract.id.venue),
                    day_of(stored.ts_init()),
                ));
            }
        }
        let mut definitions = Definitions {
            catalog,
            earliest,
            stamped,
            asked: Vec::new(),
        };

        for (venue, products) in venues {
            let available_end = self.available_end(venue).await?;
            let parents: Vec<InstrumentId> = products
                .iter()
                .map(|&product| parent_of(product, venue))
                .collect();
            definitions_from(start, venue, &products, async |day| {
                let mut defined = false;

                for &parent in &parents {
                    let to = day + SignedDuration::from_hours(24) - SignedDuration::from_nanos(1);
                    let request = within(
                        FillRequest {
                            data: FillData::Instrument(parent),
                            from: day,
                            to,
                        },
                        available_end,
                    );
                    defined |= self.write_defined(&mut definitions, request).await?;
                }
                Ok(defined)
            })
            .await?;
            let after = last_weekday_before(start) + SignedDuration::from_hours(24);

            for &parent in &parents {
                for (from, to) in days(after, day_of(end.into()) + DAY - NANO) {
                    let request = FillRequest {
                        data: FillData::Instrument(parent),
                        from,
                        to,
                    };
                    self.write_defined(&mut definitions, within(request, available_end))
                        .await?;
                }
            }
        }
        Ok(())
    }

    /// Writes the option contracts Databento defines over `request`, a parent symbol's, that are
    /// defined earlier than every one the catalog holds of them, and returns whether it defined any
    /// option contract. A request asked before is answered as it was, and one short of a whole UTC
    /// day, cut by the dataset's end, is not asked, as if it defined none.
    async fn write_defined(
        &self,
        definitions: &mut Definitions<'_>,
        request: FillRequest,
    ) -> anyhow::Result<bool> {
        if let Some(&(_, defined)) = definitions.asked.iter().find(|(of, _)| *of == request) {
            return Ok(defined);
        }
        let parent = request.data.instrument_id();
        // A day cut short by the dataset's end is asked once whole: written now, its definitions
        // would mark it, and a contract first defined in it counts from the next midnight anyway
        if request.to.duration_since(request.from) != DAY - NANO {
            definitions.asked.push((request, false));
            return Ok(false);
        }

        if definitions.stamped.contains(&(parent, request.from)) {
            definitions.asked.push((request, true));
            return Ok(true);
        }
        let dataset = self
            .datasets
            .get_dataset_for_venue(&parent.venue)
            .with_context(|| format!("Databento has no dataset of {}", parent.venue))?;
        let answered = self
            .metadata
            .get_range_instruments(RangeQueryParams {
                dataset: dataset.to_string(),
                symbols: vec![parent.symbol.to_string()],
                start: request.from.into(),
                // Databento's end is exclusive
                end: Some((request.to + SignedDuration::from_nanos(1)).into()),
                limit: None,
                price_precision: None,
            })
            .await
            .with_context(|| format!("requesting {request} of {dataset}"))?;
        let mut first = None;
        let mut earlier: BTreeMap<InstrumentId, InstrumentAny> = BTreeMap::new();

        for instrument in answered {
            if let InstrumentAny::OptionContract(_) = instrument {
                first.get_or_insert_with(|| instrument.clone());

                if definitions
                    .earliest
                    .get(&instrument.id())
                    .is_none_or(|&known| instrument.ts_init() < known)
                {
                    definitions
                        .earliest
                        .insert(instrument.id(), instrument.ts_init());
                    earlier.insert(instrument.id(), instrument);
                }
            }
        }
        let defined = first.is_some();
        // A day defining nothing new is marked by one of its definitions, read as asked
        if earlier.is_empty()
            && let Some(first) = first
        {
            earlier.insert(first.id(), first);
        }
        log::info!(
            "{request}: {} contracts defined earlier than stored before",
            earlier.len()
        );
        definitions
            .catalog
            .write_instruments(earlier.into_values().collect())
            .with_context(|| format!("writing the contracts of {request}"))?;
        definitions.asked.push((request, defined));
        Ok(defined)
    }

    /// Returns the node's data client.
    ///
    /// The client is on no venue, so only requests that name it reach it (see `NodeFill::add`). It
    /// opens no live feed. Only a subscription would.
    #[must_use]
    pub fn node_client(&self) -> NodeClient {
        NodeClient {
            factory: Box::new(DatabentoDataClientFactory::new()),
            config: Box::new(self.config.clone()),
        }
    }
}

/// The weekdays before a window that a fill asks at most for a day Databento defines contracts on
/// (`definitions_from`): a week, longer than the four weekdays US stock and option exchanges
/// closed after 11 September 2001.
const WEEKDAYS_BEFORE: usize = 5;

/// Returns the start of the option definitions asked of `products` on `venue` for a window from
/// `start`: midnight UTC of the last weekday before `start`'s UTC day on which Databento defines a
/// contract of them, back to `WEEKDAYS_BEFORE` weekdays, else the earliest of those.
///
/// `defines` asks Databento for the definitions of the products on a day, a midnight UTC, and
/// tells whether it gave any. It is asked of the last weekday before `start`'s day, then of each
/// weekday before it while it gives none, up to `WEEKDAYS_BEFORE` days.
///
/// Databento defines every listed contract each day its venue holds a session: GLBX.MDP3 in its
/// snapshot at midnight UTC, OPRA.PILLAR as OPRA's session opens (06:30 UTC on 25 November 2026,
/// its captured SPX and SPXW definitions). A contract counts from the first refresh at or after
/// its definition (`option_series::REFRESH`, midnight UTC), so the window's own days would define
/// a contract listed before it too late: on OPRA always, on GLBX from a start past midnight, and
/// on both from a weekend or a holiday, which have no session. A session's definitions before the
/// start's day count such a contract from the window's start. A day is told a session's by its
/// definitions alone, helix keeping no calendar of holidays, and the products of a venue are asked
/// together: one product may have no contract listed on a session's day, as OG5's fifth-Friday
/// options between the months that have five Fridays. With no definition on any of the days, none
/// of the products had a contract listed then that the window could miss, so the window's days
/// follow as ever, the set holding none of them until one is defined.
///
/// # Errors
///
/// Returns an error if `defines` fails.
pub async fn definitions_from(
    start: Timestamp,
    venue: Venue,
    products: &[OptionProduct],
    mut defines: impl AsyncFnMut(Timestamp) -> anyhow::Result<bool>,
) -> anyhow::Result<Timestamp> {
    let mut day = last_weekday_before(start);

    for asked in 1..=WEEKDAYS_BEFORE {
        if defines(day).await? || asked == WEEKDAYS_BEFORE {
            break;
        }
        day = weekday_before(day);
    }
    log::info!(
        "asking the option definitions of {} on {venue} from {day}",
        products
            .iter()
            .map(OptionProduct::as_str)
            .collect::<Vec<_>>()
            .join(", ")
    );
    Ok(day)
}

/// Midnight UTC of the last weekday before `start`'s UTC day.
fn last_weekday_before(start: Timestamp) -> Timestamp {
    weekday_before(
        start
            .to_zoned(TimeZone::UTC)
            .start_of_day()
            .expect("a fill's days are within jiff's range")
            .timestamp(),
    )
}

/// Midnight UTC of the last weekday before `day`, a midnight UTC.
fn weekday_before(day: Timestamp) -> Timestamp {
    let mut day = day.to_zoned(TimeZone::UTC);

    loop {
        day = day
            .yesterday()
            .expect("a fill's days are within jiff's range");

        if day.weekday().to_monday_one_offset() <= 5 {
            return day.timestamp();
        }
    }
}

/// What a fill has written of the option definitions: the catalog, the earliest `ts_init` each
/// contract is defined at in it, and each request asked with whether it defined any contract.
struct Definitions<'a> {
    catalog: &'a mut ParquetDataCatalog,
    earliest: BTreeMap<InstrumentId, UnixNanos>,
    /// Each product's parent and UTC day the catalog holds a definition stamped in.
    stamped: BTreeSet<(InstrumentId, Timestamp)>,
    asked: Vec<(FillRequest, bool)>,
}

const DAY: SignedDuration = SignedDuration::from_hours(24);
const NANO: SignedDuration = SignedDuration::from_nanos(1);

/// The parent symbol `product`'s options are asked of Databento by on `venue` (`OG.OPT`).
fn parent_of(product: OptionProduct, venue: Venue) -> InstrumentId {
    InstrumentId::new(Symbol::from(format!("{product}.OPT").as_str()), venue)
}

/// Midnight UTC of `time`'s day.
fn day_of(time: UnixNanos) -> Timestamp {
    Timestamp::from(time)
        .to_zoned(TimeZone::UTC)
        .start_of_day()
        .expect("a definition's day is within jiff's range")
        .timestamp()
}

// `GLBX` instruments sit on `GLBX`, not on their exchanges' MICs, as IB maps them
fn config(api_key: &str) -> DatabentoDataClientConfig {
    DatabentoDataClientConfig::new(api_key, PathBuf::from(PUBLISHERS), false, true)
}

/// Returns Nautilus' map from venues to the datasets its client asks:
/// - `XNAS` to `XNAS.ITCH`, the venue's first publisher.
/// - `OPRA` to `OPRA.PILLAR`, the venue of its consolidated publisher.
/// - `GLBX` to `GLBX.MDP3`, a default Nautilus adds.
///
/// # Errors
///
/// Returns an error if the map of publishers is unreadable.
fn datasets() -> anyhow::Result<DatabentoDataLoader> {
    DatabentoDataLoader::new(Some(PathBuf::from(PUBLISHERS)))
        .context("reading Databento's publishers")
}

/// Returns the exclusive end of `range`.
///
/// Nautilus' client gives the end as the `Display` of Databento's `time::OffsetDateTime`, such as
/// `2023-07-20 0:00:00.12 +00:00:00`, where:
/// - The hour is unpadded.
/// - The fraction runs to its last nonzero digit, with at least one digit.
/// - The offset runs to the second.
fn end_of(dataset: &str, range: &DatasetRange) -> anyhow::Result<Timestamp> {
    Timestamp::strptime("%Y-%m-%d %H:%M:%S%.f %::z", &range.end)
        .with_context(|| format!("reading the end of {dataset}, {}", range.end))
}

/// Limits `request` to end before `available_end`, which is exclusive.
///
/// Returns the request unchanged if it ends before `available_end`, else asks up to it and keeps at
/// least the last whole UTC day before it.
///
/// Databento snapshots every active definition at each UTC midnight, Monday to Friday, for
/// publishers that do not send them daily. Its docs say: "any request for definitions for a
/// 24-hour period beginning at UTC midnight is guaranteed to include definitions for all
/// instruments active during that time period" (Databento's docs, "Instrument definitions",
/// "Snapshots"). A definition holds
/// over its contract's life.
/// The UTC days of `[start, end]`, each cut to it.
fn days(start: Timestamp, end: Timestamp) -> Vec<(Timestamp, Timestamp)> {
    let mut days = Vec::new();
    let mut from = start;
    while from <= end {
        let midnight = from
            .to_zoned(TimeZone::UTC)
            .start_of_day()
            .and_then(|midnight| midnight.tomorrow())
            .expect("a fill's days are within jiff's range")
            .timestamp();
        let to = (midnight - SignedDuration::from_nanos(1)).min(end);
        days.push((from, to));
        from = midnight;
    }
    days
}

fn within(request: FillRequest, available_end: Timestamp) -> FillRequest {
    if request.to < available_end {
        return request;
    }

    // Nautilus' client asks up to an instant past a closed window's end
    let to = available_end - SignedDuration::from_nanos(1);
    let last_day = available_end
        .to_zoned(TimeZone::UTC)
        .start_of_day()
        .and_then(|midnight| midnight.yesterday())
        .expect("a dataset's days are within jiff's range")
        .timestamp();
    FillRequest {
        from: request.from.min(last_day),
        to,
        ..request
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use nautilus_model::{
        data::NautilusDataType,
        identifiers::{InstrumentId, Venue},
        instruments::OptionContract,
    };
    use rstest::rstest;

    use super::*;
    use crate::option_series;

    fn ts(s: &str) -> Timestamp {
        s.parse().unwrap()
    }

    fn definition(from: &str, to: &str) -> FillRequest {
        FillRequest {
            data: FillData::Instrument(InstrumentId::from("GCZ26.GLBX")),
            from: ts(from),
            to: ts(to),
        }
    }

    #[rstest]
    #[case::within_a_day(
        ("2026-11-25T06:00:00Z", "2026-11-25T18:00:00Z"),
        &[("2026-11-25T06:00:00Z", "2026-11-25T18:00:00Z")]
    )]
    #[case::across_a_midnight(
        ("2026-11-25T06:00:00Z", "2026-11-26T12:00:00Z"),
        &[
            ("2026-11-25T06:00:00Z", "2026-11-25T23:59:59.999999999Z"),
            ("2026-11-26T00:00:00Z", "2026-11-26T12:00:00Z"),
        ]
    )]
    #[case::of_whole_days(
        ("2026-11-25T00:00:00Z", "2026-11-26T23:59:59.999999999Z"),
        &[
            ("2026-11-25T00:00:00Z", "2026-11-25T23:59:59.999999999Z"),
            ("2026-11-26T00:00:00Z", "2026-11-26T23:59:59.999999999Z"),
        ]
    )]
    fn a_window_is_asked_a_utc_day_at_a_time(
        #[case] (start, end): (&str, &str),
        #[case] asked: &[(&str, &str)],
    ) {
        let asked: Vec<(Timestamp, Timestamp)> =
            asked.iter().map(|&(from, to)| (ts(from), ts(to))).collect();
        assert_eq!(days(ts(start), ts(end)), asked);
    }

    /// GLBX.MDP3's end is as captured on 13 November 2026.
    #[rstest]
    #[case::before_the_end(
        ("2026-11-12T00:00:00Z", "2026-11-12T23:59:59.999999999Z"),
        ("2026-11-12T00:00:00Z", "2026-11-12T23:59:59.999999999Z")
    )]
    #[case::past_the_end_from_the_last_whole_day(
        ("2026-11-12T00:00:00Z", "2026-11-13T23:59:59.999999999Z"),
        ("2026-11-12T00:00:00Z", UP_TO_END)
    )]
    #[case::past_the_end_from_within_the_last_whole_day(
        ("2026-11-12T12:00:00Z", "2026-11-13T23:59:59.999999999Z"),
        ("2026-11-12T00:00:00Z", UP_TO_END)
    )]
    #[case::around_the_end(
        ("2026-11-13T09:00:00Z", "2026-11-13T09:59:59.999999999Z"),
        ("2026-11-12T00:00:00Z", UP_TO_END)
    )]
    #[case::starting_past_the_end(
        ("2026-11-13T12:00:00Z", "2026-11-13T12:59:59.999999999Z"),
        ("2026-11-12T00:00:00Z", UP_TO_END)
    )]
    fn a_definition_is_asked_within_its_dataset_s_end(
        #[case] (from, to): (&str, &str),
        #[case] (within_from, within_to): (&str, &str),
    ) {
        let end = ts("2026-11-13T09:31:40.093383Z");
        assert_eq!(
            within(definition(from, to), end),
            definition(within_from, within_to)
        );
    }

    const UP_TO_END: &str = "2026-11-13T09:31:40.093382999Z";

    #[rstest]
    #[case::of_a_tenth_of_a_second("2023-07-20 0:00:00.0 +00:00:00", "2023-07-20T00:00:00Z")]
    #[case::of_hundredths("2023-07-20 0:00:00.12 +00:00:00", "2023-07-20T00:00:00.12Z")]
    #[case::of_nanoseconds(
        "2023-07-20 12:34:56.123456789 +00:00:00",
        "2023-07-20T12:34:56.123456789Z"
    )]
    #[case::of_one_nanosecond(
        "2026-07-14 3:33:20.000000001 +00:00:00",
        "2026-07-14T03:33:20.000000001Z"
    )]
    fn the_dataset_end_nautilus_gives_reads_as_its_instant(
        #[case] end: &str,
        #[case] instant: &str,
    ) {
        let range = DatasetRange {
            start: String::new(),
            end: end.to_string(),
        };
        assert_eq!(end_of("GLBX.MDP3", &range).unwrap(), ts(instant));
    }

    /// Databento's definition of `id` in `captured` (`test_data/`), as Nautilus' decoder gives it.
    fn captured(file: &str, id: &str) -> OptionContract {
        let manifest = env!("CARGO_MANIFEST_DIR");
        datasets()
            .unwrap()
            .load_instruments(
                std::path::Path::new(&format!("{manifest}/src/venues/databento/test_data/{file}")),
                false,
                false,
                None,
            )
            .unwrap()
            .into_iter()
            .find_map(|instrument| match instrument {
                InstrumentAny::OptionContract(contract)
                    if contract.id == InstrumentId::from(id) =>
                {
                    Some(contract)
                }
                _ => None,
            })
            .unwrap()
    }

    /// Whether Databento defines `venue`'s listed contracts on `day`, a midnight UTC: on every
    /// weekday, but on a day the venue holds no session. OPRA held none on Thanksgiving, 26
    /// November 2026, while CME's Globex opened for part of it.
    fn defines_on(venue: Venue, day: Timestamp) -> bool {
        let date = day.to_zoned(TimeZone::UTC).date();
        let closed = venue == Venue::from("OPRA") && date == jiff::civil::date(2026, 11, 26);
        date.weekday().to_monday_one_offset() <= 5 && !closed
    }

    /// `contract` as Databento first defines it in an ask from `from`, at the time of day it was
    /// captured at: GLBX.MDP3 in its snapshot at midnight UTC, OPRA.PILLAR as OPRA's session
    /// opens (06:30 UTC), on each day it defines its venue's contracts (`defines_on`).
    fn first_defined_from(contract: &OptionContract, from: Timestamp) -> OptionContract {
        let captured = Timestamp::from(contract.ts_init).to_zoned(TimeZone::UTC);
        let mut day = from.to_zoned(TimeZone::UTC).start_of_day().unwrap();
        let stamp = loop {
            let stamp = day
                .date()
                .to_datetime(captured.time())
                .to_zoned(TimeZone::UTC)
                .unwrap()
                .timestamp();
            if defines_on(contract.id.venue, day.timestamp()) && stamp >= from {
                break stamp;
            }
            day = day.tomorrow().unwrap();
        };
        let mut defined = contract.clone();
        defined.ts_event = stamp.into();
        defined.ts_init = stamp.into();
        defined
    }

    /// Returns where the definitions are asked from for a window from `start` of `contract`'s
    /// product on its venue, Databento answering as `defines_on` says, and the days asked.
    async fn asked_from(
        contract: &OptionContract,
        product: &str,
        start: Timestamp,
    ) -> (Timestamp, Vec<Timestamp>) {
        let venue = contract.id.venue;
        let mut asked = Vec::new();
        let from = definitions_from(
            start,
            venue,
            &[OptionProduct::new(product).unwrap()],
            async |day| {
                asked.push(day);
                Ok(defines_on(venue, day))
            },
        )
        .await
        .unwrap();
        (from, asked)
    }

    /// A contract listed before a window counts from its start, whatever its venue's stamp and
    /// the window's start: OPRA's definitions are stamped as its session opens, a start past
    /// midnight misses GLBX's snapshot that day, a weekend has no snapshot, and OPRA defines
    /// nothing on Thanksgiving. 25 November 2026 is a Wednesday.
    #[rstest]
    #[case::opra_from_a_midnight(OPRA_SPX, "2026-11-26T00:00:00Z")]
    #[case::opra_from_mid_day(OPRA_SPX, "2026-11-26T12:00:00Z")]
    #[case::opra_after_thanksgiving(OPRA_SPX, "2026-11-27T00:00:00Z")]
    #[case::opra_after_thanksgiving_from_mid_day(OPRA_SPX, "2026-11-27T12:00:00Z")]
    #[case::opra_from_a_weekend(OPRA_SPX, "2026-11-29T00:00:00Z")]
    #[case::opra_from_a_monday(OPRA_SPX, "2026-11-30T00:00:00Z")]
    #[case::glbx_from_a_midnight(GLBX_OG3, "2026-11-25T00:00:00Z")]
    #[case::glbx_from_mid_day(GLBX_OG3, "2026-11-25T12:00:00Z")]
    #[case::glbx_after_thanksgiving(GLBX_OG3, "2026-11-27T00:00:00Z")]
    #[case::glbx_from_a_weekend(GLBX_OG3, "2026-11-28T12:00:00Z")]
    #[tokio::test]
    async fn a_contract_listed_before_a_window_is_defined_in_time_for_its_start(
        #[case] (file, id, underlying, product): (&str, &str, &str, &str),
        #[case] start: &str,
    ) {
        let start = ts(start);
        let series = OptionSeries::new(
            NautilusDataType::TradeTick,
            InstrumentId::from(underlying),
            vec![OptionProduct::new(product).unwrap()],
            NonZeroUsize::MIN,
        )
        .unwrap();
        let contract = captured(file, id);
        let (from, _) = asked_from(&contract, product, start).await;
        let defined = first_defined_from(&contract, from);

        let set = option_series::set_at(&series, &[defined], start);

        assert_eq!(
            set.members().iter().copied().collect::<Vec<_>>(),
            [InstrumentId::from(id)]
        );
    }

    /// Each day is asked once, from the last weekday before the window back to the first that
    /// Databento defines contracts on: Thanksgiving on OPRA, then the day before.
    #[rstest]
    #[case::opra_after_thanksgiving(
        OPRA_SPX,
        "2026-11-27T00:00:00Z",
        &["2026-11-26T00:00:00Z", "2026-11-25T00:00:00Z"]
    )]
    #[case::glbx_after_thanksgiving(GLBX_OG3, "2026-11-27T00:00:00Z", &["2026-11-26T00:00:00Z"])]
    #[case::opra_from_a_monday(OPRA_SPX, "2026-11-30T00:00:00Z", &["2026-11-27T00:00:00Z"])]
    #[tokio::test]
    async fn the_definitions_are_asked_back_to_the_first_day_databento_defines_contracts_on(
        #[case] (file, id, _, product): (&str, &str, &str, &str),
        #[case] start: &str,
        #[case] days: &[&str],
    ) {
        let (from, asked) = asked_from(&captured(file, id), product, ts(start)).await;

        let days: Vec<Timestamp> = days.iter().map(|day| ts(day)).collect();
        assert_eq!(asked, days);
        assert_eq!(Some(&from), days.last());
    }

    /// With no definition on a week of weekdays before the window, none of the products had a
    /// contract listed that the window could miss, so the fill goes on to the window's days, each
    /// day asked once. It is a valid series, as OG5's alone between the months with five Fridays.
    #[tokio::test]
    async fn a_week_of_weekdays_with_no_definition_before_the_window_is_asked_once_then_the_window()
    {
        let products = [
            OptionProduct::new("SPX").unwrap(),
            OptionProduct::new("SPXW").unwrap(),
        ];
        let mut asked = Vec::new();

        let from = definitions_from(
            ts("2026-11-30T00:00:00Z"),
            Venue::from("OPRA"),
            &products,
            async |day| {
                asked.push(day);
                Ok(false)
            },
        )
        .await
        .unwrap();

        let days: Vec<Timestamp> = [
            "2026-11-27T00:00:00Z",
            "2026-11-26T00:00:00Z",
            "2026-11-25T00:00:00Z",
            "2026-11-24T00:00:00Z",
            "2026-11-23T00:00:00Z",
        ]
        .iter()
        .map(|day| ts(day))
        .collect();
        assert_eq!(asked, days);
        assert_eq!(from, ts("2026-11-23T00:00:00Z"));
    }

    const OPRA_SPX: (&str, &str, &str, &str) = (
        "definition_spx_spxw_261218c6000.dbn.zst",
        "SPX   261218C06000000.OPRA",
        "SPX.OPRA",
        "SPX",
    );
    const GLBX_OG3: (&str, &str, &str, &str) = (
        "definition_og3z6_c3700_p3700.dbn.zst",
        "OG3Z26 C3700.GLBX",
        "GC.GLBX",
        "OG3",
    );

    /// GLBX's history comes from LSE, and IB defines XCEC's instruments.
    #[rstest]
    #[case::a_series_of_glbx(
        FillData::Trades(InstrumentId::from("GCZ26.GLBX")),
        "the trades of GCZ26.GLBX"
    )]
    #[case::a_series_of_another_venue(
        FillData::Trades(InstrumentId::from("GCZ26.XCEC")),
        "GCZ26.XCEC"
    )]
    #[case::a_definition_of_another_venue(
        FillData::Instrument(InstrumentId::from("GCZ26.XCEC")),
        "GCZ26.XCEC"
    )]
    #[tokio::test]
    async fn a_request_databento_does_not_serve_is_refused_before_any_request(
        #[case] data: FillData,
        #[case] named: &str,
    ) {
        let history = DatabentoHistory::new(&format!("db-{}", "0".repeat(29))).unwrap();
        let request = FillRequest {
            data,
            from: ts("2026-10-26T00:00:00Z"),
            to: ts("2026-10-26T12:00:00Z"),
        };

        let err = history.within_datasets(&[request]).await.unwrap_err();

        assert!(err.to_string().contains(named), "{err}");
    }
}
