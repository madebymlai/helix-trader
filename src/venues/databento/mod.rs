//! Fills Databento definitions for three kinds of instruments:
//! - CME Group's, on CME Globex (`GLBX.MDP3`), each under its exchange's MIC (`XCME`, `XCBT`,
//!   `XNYM`, `XCEC`), as IB's and LSE's clients key them (`EXCHANGE_AS_VENUE`).
//! - `XNAS`: Nasdaq TotalView (`XNAS.ITCH`).
//! - `OPRA`: US options (`OPRA.PILLAR`).
//!
//! Nautilus' `DatabentoDataClient` fills them through the node (see `catalog::NodeFill`). Their
//! history comes from LSE (`lse`).
//!
//! This module does what Nautilus' client does not: it asks each definition only up to the end of
//! its dataset, because Databento refuses a request past that end, and it writes the definitions of
//! an option product, which Nautilus' client does not answer, from the DBN files Databento's client
//! writes, as Nautilus' Databento guide loads history (`DatabentoHistory::write_option_definitions`).
//! See `README.md`.

use std::{
    collections::{BTreeMap, BTreeSet},
    hash::{Hash, Hasher},
    path::{Path, PathBuf},
};

use anyhow::Context;
use databento::{HistoricalClient, dbn::Schema, historical::timeseries::GetRangeToFileParams};
use jiff::{SignedDuration, Timestamp, tz::TimeZone};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_databento::{
    common::{Credential, get_date_time_range},
    data::DatabentoDataClientConfig,
    factories::DatabentoDataClientFactory,
    historical::{DatabentoHistoricalClient, DatasetRange},
    loader::DatabentoDataLoader,
    symbology::infer_symbology_type,
    types::Dataset,
};
use nautilus_model::{
    identifiers::{InstrumentId, Symbol, Venue},
    instruments::{InstrumentAny, NautilusInstrumentType, OptionContract},
};
use nautilus_network::retry::{RetryConfig, RetryManager};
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

/// Databento's historical API, for the definitions of CME Group, `XNAS` and `OPRA` instruments.
#[derive(Debug)]
pub struct DatabentoHistory {
    metadata: DatabentoHistoricalClient,
    /// Databento's own client, which writes an option product's definitions into DBN files
    /// (`DefinitionFiles`), as Nautilus' Databento guide downloads history.
    downloads: HistoricalClient,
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
        let downloads = HistoricalClient::builder()
            .key(api_key)
            .and_then(|builder| builder.build())
            .context("building Databento's client")?;
        Ok(Self {
            metadata,
            downloads,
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
        let downloads = HistoricalClient::builder()
            .base_url(base_url.parse()?)
            .key(api_key)?
            .build()?;
        let mut config = config(api_key);
        config.historical_base_url = Some(base_url.to_owned());
        Ok(Self {
            metadata,
            downloads,
            datasets: datasets()?,
            config,
        })
    }

    /// Returns `requests` (see `catalog::missing`), each aligned to Databento's daily definition
    /// snapshots within its dataset's available range (see `within`).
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
                "Databento gives the definitions of CME Group, XNAS and OPRA instruments here, not \
                 {request}"
            );
            let dataset = self
                .datasets
                .get_dataset_for_venue(&venue)
                .with_context(|| format!("Databento has no dataset of {venue}"))?;
            datasets.push(dataset.to_string());
        }

        let mut ranges: BTreeMap<String, (Timestamp, Timestamp)> = BTreeMap::new();
        let mut adjusted = Vec::new();

        for (request, dataset) in requests.iter().zip(datasets) {
            let (start, end) = match ranges.get(&dataset) {
                Some(&range) => range,
                None => {
                    let range = self.range_of_dataset(&dataset).await?;
                    ranges.insert(dataset, range);
                    range
                }
            };
            adjusted.push(within(*request, start, end));
        }
        Ok(adjusted)
    }

    /// Returns the dataset Databento defines `venue`'s instruments in, with its exclusive end.
    ///
    /// # Errors
    ///
    /// Returns an error if Databento has no dataset of `venue`, or the metadata request fails.
    async fn available_end(&self, venue: Venue) -> anyhow::Result<(Dataset, Timestamp)> {
        let dataset = *self
            .datasets
            .get_dataset_for_venue(&venue)
            .with_context(|| format!("Databento has no dataset of {venue}"))?;
        let (_, end) = self.range_of_dataset(&dataset).await?;
        Ok((dataset, end))
    }

    async fn range_of_dataset(&self, dataset: &str) -> anyhow::Result<(Timestamp, Timestamp)> {
        let available = self
            .metadata
            .get_dataset_range(dataset)
            .await
            .with_context(|| format!("requesting the range of {dataset}"))?;
        range_of(dataset, &available)
    }

    /// Writes into `catalog` the first definition Databento gives, from `definitions_from` to the
    /// end of `end`'s UTC day, of each option contract of the products of `options`, unless the
    /// catalog holds one as early. A product's other instruments, such as its user-defined spreads,
    /// are not written.
    ///
    /// Each product is asked by its parent symbol (`OG.OPT`, `SPXW.OPT`) a UTC day at a time, within
    /// its dataset's end (`within`), as Nautilus' Databento guide loads history: Databento's client
    /// writes each day's answer into a DBN file of `files`, and Nautilus' `DatabentoDataLoader`
    /// decodes it. A day whose file exists is not asked again. `README.md` says why.
    ///
    /// # Errors
    ///
    /// Returns an error if a request fails, a file cannot be written or decoded, or the catalog
    /// cannot be read or written.
    pub async fn write_option_definitions(
        &self,
        catalog: &mut ParquetDataCatalog,
        files: &DefinitionFiles,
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
        let mut definitions = Definitions {
            files,
            loader: datasets()?,
            read: Vec::new(),
            listings: Listings::default(),
        };

        // First pass: each contract's listings, from its definitions in order of time
        for (venue, products) in venues {
            let (dataset, available_end) = self.available_end(venue).await?;
            let parents: Vec<InstrumentId> = products
                .iter()
                .map(|&product| parent_of(product, venue))
                .collect();
            let mut asked = Vec::new();
            definitions_from(start, venue, &products, async |day| {
                asked.push(day);
                let mut defined = false;

                for &parent in &parents {
                    defined |= !self
                        .read_defined(&mut definitions, dataset, parent, day, available_end)
                        .await?
                        .is_empty();
                }
                Ok(defined)
            })
            .await?;

            // A product's days the lookback asked, from the earliest, then the window's
            asked.reverse();
            let after = last_weekday_before(start) + DAY;
            let window = days(after, day_of(end.into()) + DAY - NANO);

            for &parent in &parents {
                for day in asked
                    .iter()
                    .copied()
                    .chain(window.iter().map(|&(day, _)| day))
                {
                    let contracts = self
                        .read_defined(&mut definitions, dataset, parent, day, available_end)
                        .await?;

                    if !contracts.is_empty() {
                        let file = definitions.read.len();
                        definitions
                            .read
                            .push(definitions.files.of(dataset, parent, day));

                        for contract in &contracts {
                            definitions.listings.read(contract, file);
                        }
                    }
                }
            }
        }
        let stored = stored_terms(catalog, definitions.listings.contracts())?;
        let first = definitions.listings.first_definitions(&stored)?;
        log::info!(
            "{} option contracts defined earlier than stored before",
            first.len()
        );

        // Second pass: the definitions to write, from the files that hold them
        let mut by_file: BTreeMap<usize, BTreeSet<(InstrumentId, UnixNanos)>> = BTreeMap::new();
        for (id, defined) in first {
            by_file
                .entry(defined.file)
                .or_default()
                .insert((id, defined.at));
        }
        let mut batch = Vec::new();

        for (file, mut wanted) in by_file {
            let path = &definitions.read[file];

            for contract in read_options(&mut definitions.loader, path)? {
                if wanted.remove(&(contract.id, contract.ts_init)) {
                    batch.push(InstrumentAny::OptionContract(contract));
                }
            }
            anyhow::ensure!(
                wanted.is_empty(),
                "{} no longer holds the definitions read from it: {wanted:?}",
                path.display()
            );

            if batch.len() >= WRITE_BATCH {
                catalog
                    .write_instruments(std::mem::take(&mut batch))
                    .context("writing the option definitions")?;
            }
        }

        if !batch.is_empty() {
            catalog
                .write_instruments(batch)
                .context("writing the option definitions")?;
        }
        Ok(())
    }

    /// Returns the option contracts `parent` defines in `dataset` over the UTC day from `day`, a
    /// midnight, in the order Databento sent them. The day is read from its file, asked of
    /// Databento first if there is none. A day cut short by `available_end` is not asked, as if
    /// it defined none.
    async fn read_defined(
        &self,
        definitions: &mut Definitions<'_>,
        dataset: Dataset,
        parent: InstrumentId,
        day: Timestamp,
        available_end: Timestamp,
    ) -> anyhow::Result<Vec<OptionContract>> {
        // A day cut short by the dataset's end is asked once whole: its file would hold it cut, and
        // a contract first defined in it counts from the next midnight anyway.
        if day + DAY > available_end {
            return Ok(Vec::new());
        }
        let request = FillRequest {
            data: FillData::Instrument(parent),
            from: day,
            to: day + DAY - NANO,
        };
        let path = definitions.files.of(dataset, parent, day);

        if !path.exists() {
            self.download(dataset, &request, &path).await?;
        }
        let contracts = read_options(&mut definitions.loader, &path)?;
        log::info!("{request}: {} option definitions", contracts.len());
        Ok(contracts)
    }

    /// Writes Databento's answer to `request`, a parent symbol's definitions over a whole UTC day,
    /// into `path`, through a partial file renamed once complete, so that an interrupted download
    /// leaves no file to read as asked. A `transient` failure is asked again, as Nautilus' adapters
    /// retry (`RetryManager`).
    async fn download(
        &self,
        dataset: Dataset,
        request: &FillRequest,
        path: &Path,
    ) -> anyhow::Result<()> {
        let directory = path
            .parent()
            .expect("a definition file sits in its product's directory");
        std::fs::create_dir_all(directory)
            .with_context(|| format!("creating {}", directory.display()))?;
        let partial = path.with_extension("zst.partial");
        let symbol = request.data.instrument_id().symbol;
        let params = GetRangeToFileParams::builder()
            .dataset(dataset)
            .symbols(vec![symbol.as_str()])
            .stype_in(infer_symbology_type(symbol.as_str()))
            .schema(Schema::Definition)
            // Databento's end is exclusive
            .date_time_range(get_date_time_range(
                request.from.into(),
                (request.to + NANO).into(),
            )?)
            .path(partial.clone())
            .build();
        let params = &params;
        RetryManager::new(RetryConfig {
            // Databento's gateway ends a request at its own minute
            operation_timeout_ms: None,
            ..RetryConfig::default()
        })
        .invocation(
            "timeseries.get_range_to_file",
            || {
                let mut downloads = self.downloads.clone();
                async move {
                    downloads
                        .timeseries()
                        .get_range_to_file(params)
                        .await
                        .map(|_| ())
                }
            },
            transient,
            |retry| databento::Error::Internal(retry.to_string()),
        )
        .execute()
        .await
        .with_context(|| format!("requesting {request} of {dataset}"))?;
        std::fs::rename(&partial, path)
            .with_context(|| format!("moving {} to {}", partial.display(), path.display()))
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
/// (`definitions_from`), a week (`README.md` says why).
const WEEKDAYS_BEFORE: usize = 5;

/// Returns the start of the option definitions asked of `products` on `venue` for a window from
/// `start`: midnight UTC of the last weekday before `start`'s UTC day on which Databento defines a
/// contract of them, back to `WEEKDAYS_BEFORE` weekdays, else the earliest of those.
///
/// `defines` asks Databento for the products' definitions on a day, a midnight UTC, and tells
/// whether it gave any. The products are asked together, as one may have no contract listed on a
/// session's day. `README.md` says why the days before the window are asked.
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

/// Midnight UTC of `time`'s UTC day.
fn utc_midnight(time: Timestamp) -> Timestamp {
    time.to_zoned(TimeZone::UTC)
        .start_of_day()
        .expect("a fill's days are within jiff's range")
        .timestamp()
}

/// Midnight UTC of the last weekday before `start`'s UTC day.
fn last_weekday_before(start: Timestamp) -> Timestamp {
    weekday_before(utc_midnight(start))
}

/// Midnight UTC `count` weekdays before `day`, a midnight UTC.
fn weekdays_before(mut day: Timestamp, count: usize) -> Timestamp {
    for _ in 0..count {
        day = weekday_before(day);
    }
    day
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

/// Whether Databento's client may succeed asking again after `error`: a server's refusal (5xx), such
/// as its gateway's timeout (504), or a request that timed out or found no connection. A request
/// is no order, so asking it again sends nothing twice.
fn transient(error: &databento::Error) -> bool {
    match error {
        databento::Error::Api(refusal) => refusal.status_code.is_server_error(),
        databento::Error::Http(failure) => failure.is_timeout() || failure.is_connect(),
        _ => false,
    }
}

/// The DBN files of option products' definitions, one per product and UTC day, that Databento's
/// client writes and Nautilus' `DatabentoDataLoader` reads, under `databento/` in a catalog's
/// directory. A day's file is the record that the day was asked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DefinitionFiles(PathBuf);

impl DefinitionFiles {
    /// The definition files of the catalog in `catalog_dir`.
    #[must_use]
    pub fn of_catalog(catalog_dir: &Path) -> Self {
        Self(catalog_dir.join("databento"))
    }

    /// The file of `parent`'s definitions in `dataset` over the UTC day from `day`, a midnight:
    /// `<dataset>/<parent symbol>/<date>.definition.dbn.zst`.
    fn of(&self, dataset: Dataset, parent: InstrumentId, day: Timestamp) -> PathBuf {
        self.0
            .join(dataset.as_str())
            .join(parent.symbol.as_str())
            .join(format!(
                "{}.definition.dbn.zst",
                day.to_zoned(TimeZone::UTC).date()
            ))
    }
}

/// What a fill reads of the option definitions: the definition files, the loader decoding them,
/// the files read that define option contracts, and each contract's listings read from them.
struct Definitions<'a> {
    files: &'a DefinitionFiles,
    loader: DatabentoDataLoader,
    read: Vec<PathBuf>,
    listings: Listings,
}

/// The option definitions a fill writes at once (`ParquetDataCatalog::write_instruments`).
const WRITE_BATCH: usize = 10_000;

/// The contracts the catalog queries for their stored definitions at once.
const STORED_QUERY: usize = 5_000;

/// Returns the terms and `ts_init` of the earliest stored definition of each of `contracts` the
/// catalog holds, asking the catalog for a few thousand contracts at a time.
///
/// # Errors
///
/// Returns an error if the catalog cannot be read.
fn stored_terms(
    catalog: &mut ParquetDataCatalog,
    contracts: impl Iterator<Item = InstrumentId>,
) -> anyhow::Result<BTreeMap<InstrumentId, (Terms, UnixNanos)>> {
    let contracts: Vec<String> = contracts.map(|id| id.to_string()).collect();
    let mut stored: BTreeMap<InstrumentId, (Terms, UnixNanos)> = BTreeMap::new();

    for chunk in contracts.chunks(STORED_QUERY) {
        for instrument in CatalogReader::instruments(
            catalog,
            &CatalogInstrumentQuery::new()
                .with_instrument_type(Some(NautilusInstrumentType::OptionContract))
                .with_instrument_ids(Some(chunk.to_vec())),
        )
        .context("reading the option definitions of the catalog")?
        {
            if let InstrumentAny::OptionContract(contract) = instrument
                && stored
                    .get(&contract.id)
                    .is_none_or(|&(_, at)| contract.ts_init < at)
            {
                stored.insert(contract.id, (Terms::of(&contract), contract.ts_init));
            }
        }
    }
    Ok(stored)
}

/// A contract's terms: equal for two definitions alike but for their times.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Terms(u64);

impl Terms {
    fn of(contract: &OptionContract) -> Self {
        let mut untimed = contract.clone();
        untimed.ts_event = UnixNanos::default();
        untimed.ts_init = UnixNanos::default();
        let mut hasher = std::hash::DefaultHasher::new();
        format!("{untimed:?}").hash(&mut hasher);
        Self(hasher.finish())
    }
}

/// A definition read: its terms, its `ts_init`, and the file it was read from, by index.
#[derive(Debug, Clone, Copy)]
struct Defined {
    terms: Terms,
    at: UnixNanos,
    file: usize,
}

/// The listings of each option contract a fill reads, in order of time (`README.md`, "Relisted
/// contracts"), each kept as its definitions' terms and times alone.
///
/// Nautilus names a contract by its raw symbol, so a listing the exchange ends early and the
/// relisting of its symbol as a new instrument, under other terms, are one contract. Databento ends
/// a listing with a definition expiring before it was sent. A contract is kept as the first
/// definition of its latest listing: a definition alike but for its times defines it again, and
/// one with other terms while its listing is not ended changes nothing.
#[derive(Debug, Default)]
struct Listings(BTreeMap<InstrumentId, Listing>);

#[derive(Debug)]
struct Listing {
    /// The first definition of the latest listing.
    first: Defined,
    /// When Databento ended that listing, if it did.
    ended_at: Option<UnixNanos>,
    /// The terms of a listing ended before the latest one, if any.
    ended: Option<Terms>,
}

impl Listings {
    /// Reads `contract`'s definition from the file read at index `file`, later than every one
    /// read of it before.
    fn read(&mut self, contract: &OptionContract, file: usize) {
        let defined = Defined {
            terms: Terms::of(contract),
            at: contract.ts_init,
            file,
        };
        let ended = contract.expiration_ns <= contract.ts_init;

        match self.0.get_mut(&contract.id) {
            None if ended => {}
            None => {
                self.0.insert(
                    contract.id,
                    Listing {
                        first: defined,
                        ended_at: None,
                        ended: None,
                    },
                );
            }
            Some(listing) if ended => {
                listing.ended_at.get_or_insert(contract.ts_init);
            }
            Some(listing) if listing.first.terms == defined.terms => {}
            Some(listing) if listing.ended_at.is_some() => {
                listing.ended = Some(listing.first.terms);
                listing.first = defined;
                listing.ended_at = None;
            }
            Some(listing) => {
                log::warn!(
                    "{}: kept as first defined at {}, though defined at {} with other terms",
                    contract.id,
                    listing.first.at,
                    contract.ts_init
                );
            }
        }
    }

    /// The contracts read.
    fn contracts(&self) -> impl Iterator<Item = InstrumentId> + '_ {
        self.0.keys().copied()
    }

    /// Returns the definitions to write beside `stored`, the terms and `ts_init` of each
    /// contract's earliest stored definition: the first definition of each contract read, unless
    /// one stored is alike as early, or stored is a relisting later than the listing read ended.
    ///
    /// # Errors
    ///
    /// Returns an error if a contract stored as a listing that the definitions read show ended and
    /// relisted, as Nautilus' catalog cannot delete a definition.
    fn first_definitions(
        self,
        stored: &BTreeMap<InstrumentId, (Terms, UnixNanos)>,
    ) -> anyhow::Result<Vec<(InstrumentId, Defined)>> {
        let mut first = Vec::new();

        for (id, listing) in self.0 {
            let Some(&(terms, at)) = stored.get(&id) else {
                first.push((id, listing.first));
                continue;
            };

            if terms == listing.first.terms {
                if listing.first.at < at {
                    first.push((id, listing.first));
                }
            } else if listing.ended == Some(terms) {
                anyhow::bail!(
                    "{id} is stored as a listing CME ended and relisted at {}: Nautilus' catalog \
                     cannot delete its definition, so remove the contract's directory under the \
                     catalog's option_contract/ and fill again",
                    listing.first.at
                );
            } else if listing.ended_at.is_none_or(|ended_at| at < ended_at) {
                log::warn!(
                    "{id}: kept as stored at {at}, though defined at {} with other terms",
                    listing.first.at
                );
            }
        }
        Ok(first)
    }
}

const DAY: SignedDuration = SignedDuration::from_hours(24);
const NANO: SignedDuration = SignedDuration::from_nanos(1);

/// The parent symbol `product`'s options are asked of Databento by on `venue` (`OG.OPT`).
fn parent_of(product: OptionProduct, venue: Venue) -> InstrumentId {
    InstrumentId::new(Symbol::from(format!("{product}.OPT").as_str()), venue)
}

/// Midnight UTC of `time`'s day.
fn day_of(time: UnixNanos) -> Timestamp {
    utc_midnight(Timestamp::from(time))
}

/// Whether Nautilus' Databento client and loader key a `GLBX.MDP3` instrument by the MIC of its
/// definition's exchange (`use_exchange_as_venue`), `GCZ26.XCEC` rather than `GCZ26.XCEC`, as
/// IB's client (`convert_exchange_to_mic_venue`) and LSE's key it.
const EXCHANGE_AS_VENUE: bool = true;

fn config(api_key: &str) -> DatabentoDataClientConfig {
    DatabentoDataClientConfig::new(api_key, PathBuf::from(PUBLISHERS), EXCHANGE_AS_VENUE, true)
}

/// Returns Nautilus' map from venues to the datasets its client asks:
/// - `XNAS` to `XNAS.ITCH`, the venue's first publisher.
/// - `OPRA` to `OPRA.PILLAR`, the venue of its consolidated publisher.
/// - CME Group's MICs (`XCME`, `XCBT`, `XNYM`, `XCEC`) to `GLBX.MDP3`, defaults Nautilus adds
///   (`apply_default_venue_dataset_mappings`).
///
/// # Errors
///
/// Returns an error if the map of publishers is unreadable.
pub(crate) fn datasets() -> anyhow::Result<DatabentoDataLoader> {
    DatabentoDataLoader::new(Some(PathBuf::from(PUBLISHERS)))
        .context("reading Databento's publishers")
}

/// Returns the option contracts the DBN file at `path` defines, in its order, each under the venue
/// Nautilus' Databento client gives it (`EXCHANGE_AS_VENUE`).
///
/// # Errors
///
/// Returns an error if the file cannot be read or a record decoded.
pub(crate) fn read_options(
    loader: &mut DatabentoDataLoader,
    path: &Path,
) -> anyhow::Result<Vec<OptionContract>> {
    let mut contracts = Vec::new();

    for instrument in loader
        .read_definition_records(path, EXCHANGE_AS_VENUE, None)
        .with_context(|| format!("reading {}", path.display()))?
    {
        if let InstrumentAny::OptionContract(contract) =
            instrument.with_context(|| format!("decoding {}", path.display()))?
        {
            contracts.push(contract);
        }
    }
    Ok(contracts)
}

/// Returns the half-open `[start, end)` range of `dataset`.
///
/// Nautilus' client gives each bound as the `Display` of Databento's `time::OffsetDateTime`, such
/// as `2023-07-20 0:00:00.12 +00:00:00`, where:
/// - The hour is unpadded.
/// - The fraction runs to its last nonzero digit, with at least one digit.
/// - The offset runs to the second.
fn range_of(dataset: &str, range: &DatasetRange) -> anyhow::Result<(Timestamp, Timestamp)> {
    const FORMAT: &str = "%Y-%m-%d %H:%M:%S%.f %::z";
    let start = Timestamp::strptime(FORMAT, &range.start)
        .with_context(|| format!("reading the start of {dataset}, {}", range.start))?;
    let end = Timestamp::strptime(FORMAT, &range.end)
        .with_context(|| format!("reading the end of {dataset}, {}", range.end))?;
    Ok((start, end))
}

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

/// Aligns `request` to Databento's daily definition snapshots within `[available_start, available_end)`.
///
/// Databento snapshots active definitions at UTC midnight Monday to Friday (and at session open on
/// `OPRA.PILLAR`, skipping exchange holidays), while Nautilus' `request_instrument` passes an
/// explicit `start` verbatim and returns the latest record in the window. A gap starting after
/// midnight (such as `+1 ns` after a stored midnight-ending chunk), an intraday sliver, a weekend
/// or holiday gap, or a window clamped to `available_end` can otherwise contain no snapshot and
/// fail with `Instrument not found`.
///
/// Extending `to` to the end of its UTC day (clamped before `available_end`) and anchoring `from`
/// at UTC midnight at least `WEEKDAYS_BEFORE` weekdays before `to`'s UTC day (clamped to
/// `available_start`) guarantees a snapshot across weekends, exchange holidays, and morning
/// session releases while keeping earlier `from` bounds intact.
fn within(
    request: FillRequest,
    available_start: Timestamp,
    available_end: Timestamp,
) -> FillRequest {
    // Nautilus' client asks up to an instant past a closed window's end
    let to = (utc_midnight(request.to) + DAY - NANO).min(available_end - NANO);
    let lookback = weekdays_before(utc_midnight(to), WEEKDAYS_BEFORE);
    let from = utc_midnight(request.from)
        .min(lookback)
        .max(available_start)
        .min(to);
    FillRequest {
        from,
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
            data: FillData::Instrument(InstrumentId::from("GCZ26.XCEC")),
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

    /// GLBX.MDP3's range is as captured on 13 November 2026 (Friday).
    #[rstest]
    #[case::one_nanosecond_past_midnight_into_a_weekend(
        ("2018-06-29T00:00:00.000000001Z", "2018-06-30T23:59:59.999999999Z"),
        ("2018-06-25T00:00:00Z", "2018-06-30T23:59:59.999999999Z")
    )]
    #[case::wide_span_starting_off_midnight_floors_without_widening(
        ("2018-06-01T00:00:00.000000001Z", "2018-06-30T23:59:59.999999999Z"),
        ("2018-06-01T00:00:00Z", "2018-06-30T23:59:59.999999999Z")
    )]
    #[case::intraday_sliver_covers_prior_weekdays_and_full_utc_day(
        ("2026-11-12T00:00:00.000000001Z", "2026-11-12T03:00:00Z"),
        ("2026-11-05T00:00:00Z", "2026-11-12T23:59:59.999999999Z")
    )]
    #[case::weekend_only_gap_reaches_back_five_weekdays(
        ("2026-11-07T00:00:00Z", "2026-11-08T23:59:59.999999999Z"),
        ("2026-11-02T00:00:00Z", "2026-11-08T23:59:59.999999999Z")
    )]
    #[case::single_holiday_day_reaches_back_five_weekdays(
        ("2026-11-12T00:00:00Z", "2026-11-12T23:59:59.999999999Z"),
        ("2026-11-05T00:00:00Z", "2026-11-12T23:59:59.999999999Z")
    )]
    #[case::past_the_end_from_earlier_than_lookback(
        ("2026-11-01T12:00:00Z", "2026-11-13T23:59:59.999999999Z"),
        ("2026-11-01T00:00:00Z", UP_TO_END)
    )]
    #[case::past_the_end_from_within_the_last_week(
        ("2026-11-12T12:00:00Z", "2026-11-13T23:59:59.999999999Z"),
        ("2026-11-06T00:00:00Z", UP_TO_END)
    )]
    #[case::around_the_end(
        ("2026-11-13T09:00:00Z", "2026-11-13T09:59:59.999999999Z"),
        ("2026-11-06T00:00:00Z", UP_TO_END)
    )]
    #[case::starting_past_the_end(
        ("2026-11-13T12:00:00Z", "2026-11-13T12:59:59.999999999Z"),
        ("2026-11-06T00:00:00Z", UP_TO_END)
    )]
    #[case::near_the_dataset_start_clamps_to_available_start(
        ("2010-06-07T00:00:00.000000001Z", "2010-06-07T23:59:59.999999999Z"),
        ("2010-06-06T00:00:00Z", "2010-06-07T23:59:59.999999999Z")
    )]
    fn a_definition_is_asked_from_utc_midnight_within_its_dataset_s_range(
        #[case] (from, to): (&str, &str),
        #[case] (within_from, within_to): (&str, &str),
    ) {
        let start = ts("2010-06-06T00:00:00Z");
        let end = ts("2026-11-13T09:31:40.093383Z");
        assert_eq!(
            within(definition(from, to), start, end),
            definition(within_from, within_to)
        );
    }

    #[rstest]
    fn a_definition_clamped_to_a_sunday_end_reaches_back_five_weekdays() {
        let start = ts("2010-06-06T00:00:00Z");
        let sunday_end = ts("2026-12-06T09:31:40.093383Z");
        assert_eq!(
            within(
                definition("2026-12-05T00:00:00Z", "2026-12-06T23:59:59.999999999Z"),
                start,
                sunday_end
            ),
            definition("2026-11-30T00:00:00Z", "2026-12-06T09:31:40.093382999Z")
        );
    }

    const UP_TO_END: &str = "2026-11-13T09:31:40.093382999Z";

    #[rstest]
    #[case::of_a_tenth_of_a_second(
        ("2010-06-06 0:00:00.0 +00:00:00", "2023-07-20 0:00:00.0 +00:00:00"),
        ("2010-06-06T00:00:00Z", "2023-07-20T00:00:00Z")
    )]
    #[case::of_hundredths(
        ("2018-05-01 0:00:00.0 +00:00:00", "2023-07-20 0:00:00.12 +00:00:00"),
        ("2018-05-01T00:00:00Z", "2023-07-20T00:00:00.12Z")
    )]
    #[case::of_nanoseconds(
        ("2013-04-01 0:00:00.0 +00:00:00", "2023-07-20 12:34:56.123456789 +00:00:00"),
        ("2013-04-01T00:00:00Z", "2023-07-20T12:34:56.123456789Z")
    )]
    #[case::of_one_nanosecond(
        ("2010-06-06 0:00:00.0 +00:00:00", "2026-07-14 3:33:20.000000001 +00:00:00"),
        ("2010-06-06T00:00:00Z", "2026-07-14T03:33:20.000000001Z")
    )]
    fn the_dataset_range_nautilus_gives_reads_as_its_instants(
        #[case] (start, end): (&str, &str),
        #[case] (expected_start, expected_end): (&str, &str),
    ) {
        let range = DatasetRange {
            start: start.to_string(),
            end: end.to_string(),
        };
        assert_eq!(
            range_of("GLBX.MDP3", &range).unwrap(),
            (ts(expected_start), ts(expected_end))
        );
    }

    /// Databento's definition of `id` in `captured` (`test_data/`), as Nautilus' decoder gives it.
    fn captured(file: &str, id: &str) -> OptionContract {
        let manifest = env!("CARGO_MANIFEST_DIR");
        read_options(
            &mut datasets().unwrap(),
            Path::new(&format!("{manifest}/src/venues/databento/test_data/{file}")),
        )
        .unwrap()
        .into_iter()
        .find(|contract| contract.id == InstrumentId::from(id))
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
    /// midnight misses GLBX.MDP3's snapshot that day, a weekend has no snapshot, and OPRA defines
    /// nothing on Thanksgiving. 25 November 2026 is a Wednesday.
    #[rstest]
    #[case::opra_from_a_midnight(OPRA_SPX, "2026-11-26T00:00:00Z")]
    #[case::opra_from_mid_day(OPRA_SPX, "2026-11-26T12:00:00Z")]
    #[case::opra_after_thanksgiving(OPRA_SPX, "2026-11-27T00:00:00Z")]
    #[case::opra_after_thanksgiving_from_mid_day(OPRA_SPX, "2026-11-27T12:00:00Z")]
    #[case::opra_from_a_weekend(OPRA_SPX, "2026-11-29T00:00:00Z")]
    #[case::opra_from_a_monday(OPRA_SPX, "2026-11-30T00:00:00Z")]
    #[case::xcec_from_a_midnight(XCEC_OG3, "2026-11-25T00:00:00Z")]
    #[case::xcec_from_mid_day(XCEC_OG3, "2026-11-25T12:00:00Z")]
    #[case::xcec_after_thanksgiving(XCEC_OG3, "2026-11-27T00:00:00Z")]
    #[case::xcec_from_a_weekend(XCEC_OG3, "2026-11-28T12:00:00Z")]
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
    #[case::xcec_after_thanksgiving(XCEC_OG3, "2026-11-27T00:00:00Z", &["2026-11-26T00:00:00Z"])]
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

    /// Databento's definitions of `OGF7 C2725` from 25 February to 2 March 2025, as Nautilus'
    /// decoder gives them: CME listed it on GCM7 at 23:35 on the 25th, ended that listing at 21:10
    /// on the 26th by moving its expiration to 20:30 that day, which the next snapshots repeat, and
    /// relisted it on GCG7 as another instrument, defined first at 12:02 on 2 March.
    fn relisted() -> Vec<OptionContract> {
        let manifest = env!("CARGO_MANIFEST_DIR");
        read_options(
            &mut datasets().unwrap(),
            Path::new(&format!(
                "{manifest}/src/venues/databento/test_data/definition_ogf7_c2725_relisted.dbn.zst"
            )),
        )
        .unwrap()
    }

    const ENDED_LISTING: &str = "2025-02-25T23:35:27.34758185Z";
    const RELISTING: &str = "2025-03-02T12:02:21.903562592Z";

    fn first_definitions(
        read: impl IntoIterator<Item = OptionContract>,
        stored: &[OptionContract],
    ) -> anyhow::Result<Vec<(String, Timestamp)>> {
        let read: Vec<OptionContract> = read.into_iter().collect();
        let mut listings = Listings::default();
        for contract in &read {
            listings.read(contract, 0);
        }
        let stored = stored
            .iter()
            .map(|contract| (contract.id, (Terms::of(contract), contract.ts_init)))
            .collect();
        Ok(listings
            .first_definitions(&stored)?
            .into_iter()
            .map(|(id, defined)| {
                let contract = read
                    .iter()
                    .find(|contract| contract.id == id && contract.ts_init == defined.at)
                    .unwrap();
                (
                    contract.underlying.to_string(),
                    Timestamp::from(contract.ts_init),
                )
            })
            .collect())
    }

    fn defined_at(contracts: &[OptionContract], at: &str) -> OptionContract {
        contracts
            .iter()
            .find(|contract| Timestamp::from(contract.ts_init) == ts(at))
            .unwrap()
            .clone()
    }

    /// A listing CME ended gives way to its relisting, which the contract counts from.
    #[rstest]
    fn a_relisting_replaces_the_listing_cme_ended() {
        let written = first_definitions(relisted(), &[]).unwrap();

        assert_eq!(written, [("GCG27".to_string(), ts(RELISTING))]);
    }

    /// Before CME ends it, a listing is the contract's first definition, as it was then.
    #[rstest]
    fn a_listing_read_before_its_end_is_the_contract_s_first_definition() {
        let before_its_end = relisted()
            .into_iter()
            .filter(|contract| Timestamp::from(contract.ts_init) < ts("2025-02-26T21:00:00Z"));

        let written = first_definitions(before_its_end, &[]).unwrap();

        assert_eq!(written, [("GCM27".to_string(), ts(ENDED_LISTING))]);
    }

    /// Nautilus' catalog cannot delete a definition, so a stored listing that CME ended and
    /// relisted fails the fill, naming the contract.
    #[rstest]
    fn a_stored_listing_cme_ended_and_relisted_fails_the_fill_naming_it() {
        let contracts = relisted();
        let stored = defined_at(&contracts, ENDED_LISTING);

        let err = first_definitions(contracts, &[stored]).unwrap_err();

        assert!(err.to_string().contains("OGF27 C2725.XCEC"), "{err}");
    }

    /// A fill of the days before a stored relisting reads the listing CME ended, and stores none
    /// of it.
    #[rstest]
    fn a_stored_relisting_is_kept_over_the_ended_listing_read_before_it() {
        let contracts = relisted();
        let stored = defined_at(&contracts, RELISTING);
        let before_the_relisting = contracts
            .into_iter()
            .filter(|contract| Timestamp::from(contract.ts_init) < ts("2025-03-01T00:00:00Z"));

        let written = first_definitions(before_the_relisting, &[stored]).unwrap();

        assert_eq!(written, []);
    }

    /// A definition alike but for its times and earlier than the stored one is written beside it.
    #[rstest]
    fn an_earlier_definition_of_a_stored_listing_is_written_beside_it() {
        let contracts = relisted();
        let stored = defined_at(&contracts, "2025-02-26T00:00:00Z");

        let written = first_definitions(contracts.into_iter().take(1), &[stored]).unwrap();

        assert_eq!(written, [("GCM27".to_string(), ts(ENDED_LISTING))]);
    }

    const OPRA_SPX: (&str, &str, &str, &str) = (
        "definition_spx_spxw_261218c6000.dbn.zst",
        "SPX   261218C06000000.OPRA",
        "SPX.OPRA",
        "SPX",
    );
    const XCEC_OG3: (&str, &str, &str, &str) = (
        "definition_og3z6_c3700_p3700.dbn.zst",
        "OG3Z26 C3700.XCEC",
        "GC.XCEC",
        "OG3",
    );

    /// A CME Group venue's history comes from LSE, and IB defines the instruments of a venue
    /// without a row, CME Globex's `GLBX` among them.
    #[rstest]
    #[case::a_series_of_a_cme_group_venue(
        FillData::Trades(InstrumentId::from("GCZ26.XCEC")),
        "the trades of GCZ26.XCEC"
    )]
    #[case::a_series_of_another_venue(
        FillData::Trades(InstrumentId::from("GCZ26.COMEX")),
        "GCZ26.COMEX"
    )]
    #[case::a_definition_of_cme_globex(
        FillData::Instrument(InstrumentId::from("GCZ26.GLBX")),
        "GCZ26.GLBX"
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

    /// Pins that Nautilus' Databento loader maps each CME Group MIC to `GLBX.MDP3`
    /// (`apply_default_venue_dataset_mappings`, `loader.rs`), which publishers.json lists under
    /// `GLBX` alone. Helix sets no `venue_dataset_map`: `within_datasets`, `available_end` and
    /// Databento's client find a CME Group venue's dataset by it.
    #[rstest]
    #[case::cme("ESZ26.XCME")]
    #[case::cbot("ZNH27.XCBT")]
    #[case::nymex("CLZ26.XNYM")]
    #[case::comex("GCZ26.XCEC")]
    #[tokio::test]
    async fn drift_a_definition_on_a_cme_group_venue_is_asked_of_cme_globex_s_dataset(
        #[case] id: &str,
    ) {
        let databento = testing::MockDatabento::start();
        let history =
            DatabentoHistory::with_base_url(&format!("db-{}", "0".repeat(29)), databento.url())
                .unwrap();
        let request = FillRequest {
            data: FillData::Instrument(InstrumentId::from(id)),
            from: ts("2026-10-26T00:00:00Z"),
            to: ts("2026-10-26T12:00:00Z"),
        };

        history.within_datasets(&[request]).await.unwrap();

        let datasets: Vec<Option<String>> = databento
            .calls()
            .iter()
            .map(|call| call.param("dataset").map(ToString::to_string))
            .collect();
        assert_eq!(datasets, [Some("GLBX.MDP3".to_string())]);
    }
}
