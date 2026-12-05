//! Tests fill-catalog's fill through a Nautilus node, at its seam.
//!
//! A `NodeFill` fills what the catalog lacks (`catalog::missing`). Its node holds fake data clients
//! that answer as Databento's does: a completed `DataResponseEnvelope`, or `RequestFailed` on an
//! error. Each client is asked by the requests naming it. The data engine writes each answer back.
//! The tests read the catalog, what each client was asked and by which name, and what the fill
//! returns.
//!
//! The venue holds GCZ26 (`GCZ26.XCEC`) data over a weekend, from Friday 17 October 2025 to
//! Tuesday 21 October. Its book has a snapshot at 10:00 on Friday, Monday and Tuesday, and none on
//! the weekend. It has one delta on Monday at 10:00, one minute bar closing on Friday at 10:00 and
//! one funding rate on Friday at 08:00. A fill asks the definition first, then a window of one
//! `DAY` a request, each starting 1 ns after the one before.
//!
//! The tests are hermetic: no venue. Each test runs its nodes on its own thread, as Nautilus'
//! message bus is thread-local.
//!
//! ```sh
//! cargo test --test node_fill
//! ```

use std::{
    any::Any,
    cell::RefCell,
    path::Path,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use helix_trader::{
    catalog::{FillData, FillRequest, NodeClient, NodeFill, Windows, missing},
    strategy::requirements::{CatalogSeries, DataRequirements, SeriesSlice, TickSeries},
};
use jiff::{SignedDuration, Timestamp};
use nautilus_common::{
    cache::CacheView,
    clients::DataClient,
    clock::Clock,
    factories::{ClientConfig, DataClientFactory},
    live::{clock::LiveClock, get_runtime, runner::get_data_event_sender, sender::EventSender},
    messages::{
        DataEvent, DataResponse,
        data::{
            BarsResponse, BookDeltasResponse, BookDepthResponse, DataRequestFailed,
            DataResponseEnvelope, FundingRatesResponse, InstrumentResponse, RequestBars,
            RequestBookDeltas, RequestBookDepth, RequestFundingRates, RequestInstrument,
            RequestTrades, TradesResponse,
        },
    },
};
use nautilus_core::{UnixNanos, datetime::datetime_to_unix_nanos};
use nautilus_model::{
    data::{
        Bar, BarType, BookOrder, FundingRateUpdate, NautilusDataType, OrderBookDelta,
        OrderBookDepth, TradeTick, stubs::stub_depth10,
    },
    enums::{AggressorSide, BookAction, OrderSide, RecordFlag},
    identifiers::{ClientId, InstrumentId, TradeId, Venue},
    instruments::{Instrument, InstrumentAny, stubs::futures_contract_es},
    types::{Price, Quantity},
};
use nautilus_persistence::backend::parquet::catalog::ParquetDataCatalog;
use rstest::rstest;

const GCZ26: &str = "GCZ26.XCEC";

const FRI: &str = "2025-10-17T00:00:00Z";
const SAT: &str = "2025-10-18T00:00:00Z";
const SUN: &str = "2025-10-19T00:00:00Z";
const MON: &str = "2025-10-20T00:00:00Z";
const TUE: &str = "2025-10-21T00:00:00Z";
const WED: &str = "2025-10-22T00:00:00Z";

const DAY: SignedDuration = SignedDuration::from_hours(24);

fn december() -> InstrumentId {
    InstrumentId::from(GCZ26)
}

fn ts(s: &str) -> Timestamp {
    s.parse().unwrap()
}

fn ns(s: &str) -> u64 {
    UnixNanos::from(ts(s)).as_u64()
}

/// Returns 1 ns before `s`.
fn before(s: &str) -> u64 {
    ns(s) - 1
}

/// Returns 1 ns after `s`.
fn after(s: &str) -> u64 {
    ns(s) + 1
}

fn end_before(s: &str) -> Timestamp {
    ts(s) - SignedDuration::from_nanos(1)
}

fn definition(id: InstrumentId) -> InstrumentAny {
    let mut contract = futures_contract_es(None, None);
    contract.id = id;
    InstrumentAny::FuturesContract(contract)
}

fn depth(at: &str) -> OrderBookDepth {
    let mut depth = stub_depth10();
    depth.instrument_id = InstrumentId::from(GCZ26);
    depth.ts_event = ts(at).into();
    depth.ts_init = ts(at).into();
    depth
}

/// Returns a bid of one contract at 4000.00, added to GCZ26's book at `at`, as the last delta of
/// its event.
fn delta(at: &str) -> OrderBookDelta {
    OrderBookDelta::new(
        InstrumentId::from(GCZ26),
        BookAction::Add,
        BookOrder::new(OrderSide::Buy, Price::from("4000.00"), Quantity::from(1), 1),
        RecordFlag::F_LAST as u8,
        1,
        ts(at).into(),
        ts(at).into(),
    )
}

fn trade(id: InstrumentId, at: Timestamp) -> TradeTick {
    TradeTick::new(
        id,
        Price::from("4000.00"),
        Quantity::from(1),
        AggressorSide::Buy,
        TradeId::new("1"),
        at.into(),
        at.into(),
    )
}

/// Returns the book of GCZ26 the venue has.
fn book() -> Vec<OrderBookDepth> {
    vec![
        depth("2025-10-17T10:00:00Z"),
        depth("2025-10-20T10:00:00Z"),
        depth("2025-10-21T10:00:00Z"),
    ]
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Answer {
    /// A completed envelope.
    Data,
    /// A completed envelope 50 ms later, as Databento's client answers over HTTP.
    Later,
    /// `RequestFailed` with the rows received, as Databento's client sends on an error.
    Failed,
    /// A completed envelope with a failure reason, as IC's client sends.
    FailureEnvelope,
    /// Refuses the request (`Err`).
    Refused,
    /// Answers a request for GCZ26 with trades of GCQ26. The engine cannot write those rows back.
    OtherContract,
    /// `Data` for a window starting before this time, and `Failed` from it on.
    FailedFrom(u64),
}

#[derive(Debug)]
struct FakeVenue {
    book: Vec<OrderBookDepth>,
    answer: Answer,
    /// Each request: what, from, to (ns).
    asked: Vec<(FillData, u64, u64)>,
    /// The client each request named.
    named: Vec<Option<ClientId>>,
    /// Requests not yet answered, and the most at once.
    in_flight: Arc<AtomicUsize>,
    most_in_flight: usize,
}

impl FakeVenue {
    fn new(answer: Answer) -> Rc<RefCell<Self>> {
        Rc::new(RefCell::new(Self {
            book: book(),
            answer,
            asked: vec![],
            named: vec![],
            in_flight: Arc::default(),
            most_in_flight: 0,
        }))
    }
}

#[derive(Debug)]
struct FakeConfig;

impl ClientConfig for FakeConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[derive(Debug)]
struct FakeFactory(Rc<RefCell<FakeVenue>>, &'static str);

impl DataClientFactory for FakeFactory {
    fn create(
        &self,
        name: &str,
        _config: &dyn ClientConfig,
        _cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        Ok(Box::new(FakeClient {
            id: ClientId::from(name),
            venue: Rc::clone(&self.0),
            sender: get_data_event_sender(),
            connected: false,
        }))
    }

    fn name(&self) -> &str {
        self.1
    }

    fn config_type(&self) -> &'static str {
        "FakeConfig"
    }
}

/// A data client on no venue, as Databento's is.
struct FakeClient {
    id: ClientId,
    venue: Rc<RefCell<FakeVenue>>,
    sender: EventSender<DataEvent>,
    connected: bool,
}

impl FakeClient {
    /// Records the request, then answers it with `response` as the venue says.
    fn answer(
        &self,
        data: FillData,
        (request_id, client_id): (nautilus_core::UUID4, Option<ClientId>),
        (start, end): (u64, u64),
        response: DataResponse,
    ) -> anyhow::Result<()> {
        let mut venue = self.venue.borrow_mut();
        venue.asked.push((data, start, end));
        venue.named.push(client_id);
        let in_flight = venue.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        venue.most_in_flight = venue.most_in_flight.max(in_flight);
        let done = Arc::clone(&venue.in_flight);
        let envelope = |response| DataResponseEnvelope::new(response, true, None);
        let answer = match venue.answer {
            Answer::FailedFrom(from) if start >= from => Answer::Failed,
            Answer::FailedFrom(_) => Answer::Data,
            answer => answer,
        };
        let event = match answer {
            Answer::Data | Answer::OtherContract => DataEvent::ResponseEnvelope(envelope(response)),
            Answer::Later => {
                let sender = self.sender.clone();
                let event = DataEvent::ResponseEnvelope(envelope(response));

                get_runtime().spawn(async move {
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    done.fetch_sub(1, Ordering::SeqCst);
                    sender.send(event).unwrap();
                });
                return Ok(());
            }
            Answer::Failed => DataEvent::RequestFailed(DataRequestFailed {
                request_id,
                reason: "venue cut the history".to_string(),
                response: Some(response),
            }),
            Answer::FailureEnvelope => DataEvent::ResponseEnvelope(
                envelope(response).with_failure("venue cut the history".to_string()),
            ),
            Answer::Refused => anyhow::bail!("venue refused the request"),
            Answer::FailedFrom(_) => unreachable!("resolved above"),
        };
        done.fetch_sub(1, Ordering::SeqCst);
        self.sender.send(event)?;
        Ok(())
    }
}

fn window(start: Option<Timestamp>, end: Option<Timestamp>) -> (u64, u64) {
    (
        datetime_to_unix_nanos(start).unwrap().as_u64(),
        datetime_to_unix_nanos(end).unwrap().as_u64(),
    )
}

#[async_trait::async_trait(?Send)]
impl DataClient for FakeClient {
    fn client_id(&self) -> ClientId {
        self.id
    }
    fn venue(&self) -> Option<Venue> {
        None
    }
    fn start(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
    fn stop(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
    fn reset(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
    fn dispose(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
    fn is_connected(&self) -> bool {
        self.connected
    }
    fn is_disconnected(&self) -> bool {
        !self.connected
    }
    async fn connect(&mut self) -> anyhow::Result<()> {
        self.connected = true;
        Ok(())
    }
    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.connected = false;
        Ok(())
    }

    /// The definition, at once, whatever the venue's answer to data.
    fn request_instrument(&self, request: RequestInstrument) -> anyhow::Result<()> {
        let (start, end) = window(request.start, request.end);
        {
            let mut venue = self.venue.borrow_mut();
            venue.asked.push((
                FillData::Instrument(request.single_instrument_id()?),
                start,
                end,
            ));
            venue.named.push(request.client_id);
        }
        let response = InstrumentResponse::new(
            request.request_id,
            self.id,
            request.single_instrument_id()?,
            definition(request.single_instrument_id()?),
            Some(UnixNanos::from(start)),
            Some(UnixNanos::from(end)),
            UnixNanos::from(end),
            request.params,
        );
        let envelope =
            DataResponseEnvelope::new(DataResponse::Instrument(Box::new(response)), true, None);
        self.sender.send(DataEvent::ResponseEnvelope(envelope))?;
        Ok(())
    }

    fn request_book_depth(&self, request: RequestBookDepth) -> anyhow::Result<()> {
        let (start, end) = window(request.start, request.end);
        let rows: Vec<OrderBookDepth> = self
            .venue
            .borrow()
            .book
            .iter()
            .filter(|d| (start..=end).contains(&d.ts_init.as_u64()))
            .cloned()
            .collect();
        let response = DataResponse::BookDepth(BookDepthResponse::new(
            request.request_id,
            self.id,
            request.single_instrument_id()?,
            rows,
            Some(UnixNanos::from(start)),
            Some(UnixNanos::from(end)),
            UnixNanos::from(end),
            request.params.clone(),
        ));
        self.answer(
            FillData::Depth(request.single_instrument_id()?),
            (request.request_id, request.client_id),
            (start, end),
            response,
        )
    }

    fn request_book_deltas(&self, request: RequestBookDeltas) -> anyhow::Result<()> {
        let (start, end) = window(request.start, request.end);
        let rows: Vec<OrderBookDelta> = [delta("2025-10-20T10:00:00Z")]
            .into_iter()
            .filter(|d| (start..=end).contains(&d.ts_init.as_u64()))
            .collect();
        let response = DataResponse::BookDeltas(BookDeltasResponse::new(
            request.request_id,
            self.id,
            request.single_instrument_id()?,
            rows,
            Some(UnixNanos::from(start)),
            Some(UnixNanos::from(end)),
            UnixNanos::from(end),
            request.params.clone(),
        ));
        self.answer(
            FillData::Deltas(request.single_instrument_id()?),
            (request.request_id, request.client_id),
            (start, end),
            response,
        )
    }

    fn request_trades(&self, request: RequestTrades) -> anyhow::Result<()> {
        let (start, end) = window(request.start, request.end);
        let id = request.single_instrument_id()?;
        let of = if self.venue.borrow().answer == Answer::OtherContract {
            InstrumentId::from("GCQ26.XCEC")
        } else {
            id
        };
        let response = DataResponse::Trades(TradesResponse::new(
            request.request_id,
            self.id,
            request.instrument_ids.clone(),
            vec![trade(of, Timestamp::from(UnixNanos::from(start)))],
            Some(UnixNanos::from(start)),
            Some(UnixNanos::from(end)),
            UnixNanos::from(end),
            request.params.clone(),
        ));
        self.answer(
            FillData::Trades(id),
            (request.request_id, request.client_id),
            (start, end),
            response,
        )
    }

    fn request_bars(&self, request: RequestBars) -> anyhow::Result<()> {
        let (start, end) = window(request.start, request.end);
        let bar_type = request.single_bar_type()?;
        let rows: Vec<Bar> = [bar("2025-10-17T10:00:00Z")]
            .into_iter()
            .filter(|b| (start..=end).contains(&b.ts_init.as_u64()))
            .collect();
        let response = DataResponse::Bars(BarsResponse::new(
            request.request_id,
            self.id,
            bar_type,
            rows,
            Some(UnixNanos::from(start)),
            Some(UnixNanos::from(end)),
            UnixNanos::from(end),
            request.params.clone(),
        ));
        self.answer(
            FillData::Bars(bar_type),
            (request.request_id, request.client_id),
            (start, end),
            response,
        )
    }

    fn request_funding_rates(&self, request: RequestFundingRates) -> anyhow::Result<()> {
        let (start, end) = window(request.start, request.end);
        let rows: Vec<FundingRateUpdate> = [funding("2025-10-17T08:00:00Z")]
            .into_iter()
            .filter(|f| (start..=end).contains(&f.ts_init.as_u64()))
            .collect();
        let response = DataResponse::FundingRates(FundingRatesResponse::new(
            request.request_id,
            self.id,
            request.single_instrument_id()?,
            rows,
            Some(UnixNanos::from(start)),
            Some(UnixNanos::from(end)),
            UnixNanos::from(end),
            request.params.clone(),
        ));
        self.answer(
            FillData::Funding(request.single_instrument_id()?),
            (request.request_id, request.client_id),
            (start, end),
            response,
        )
    }
}

fn reading(data: NautilusDataType) -> DataRequirements {
    DataRequirements {
        bar_types: vec![],
        ticks: vec![TickSeries {
            data,
            instrument_id: InstrumentId::from(GCZ26),
        }],
        custom: vec![],
        options: vec![],
        warmup: SignedDuration::ZERO,
    }
}

/// Fills through the node of `requirements` over `[start, end]` into `dir`, asking the fake `venue`
/// for what the catalog lacks, in `windows`.
fn fill(
    dir: &Path,
    venue: &Rc<RefCell<FakeVenue>>,
    requirements: &DataRequirements,
    (start, end): (Timestamp, Timestamp),
    windows: Windows,
) -> anyhow::Result<()> {
    fill_slices(dir, venue, &requirements.slices(start, end), windows)
}

/// As `fill`, for `slices`.
fn fill_slices(
    dir: &Path,
    venue: &Rc<RefCell<FakeVenue>>,
    slices: &[SeriesSlice],
    windows: Windows,
) -> anyhow::Result<()> {
    let catalog = ParquetDataCatalog::new(dir, None, None, None, None);
    let requests = missing(&catalog, slices)?;
    let mut node = NodeFill::new();
    node.add(fake_client(venue, "FAKE"), &requests, |_| windows);
    run(node, dir)
}

/// Runs `node` into `dir`, and fails the test unless it ends within a minute, as `NodeFill` sets no
/// deadline of its own.
fn run(node: NodeFill, dir: &Path) -> anyhow::Result<()> {
    let _turn = helix_trader::live::node::turn();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let fill = node.run(dir, || Rc::new(RefCell::new(LiveClock::default())));
            tokio::time::timeout(Duration::from_secs(60), fill).await
        })
        .expect("the fill ends within a minute")
}

fn fake_client(venue: &Rc<RefCell<FakeVenue>>, name: &'static str) -> NodeClient {
    NodeClient {
        factory: Box::new(FakeFactory(Rc::clone(venue), name)),
        config: Box::new(FakeConfig),
    }
}

fn depth_intervals(dir: &Path) -> Vec<(u64, u64)> {
    ParquetDataCatalog::new(dir, None, None, None, None)
        .get_intervals(&NautilusDataType::OrderBookDepth.into(), Some(GCZ26))
        .unwrap()
}

fn depth_lacking(dir: &Path, (from, to): (&str, &str)) -> Vec<(u64, u64)> {
    ParquetDataCatalog::new(dir, None, None, None, None)
        .get_missing_intervals_for_request(
            ns(from),
            ns(to),
            &NautilusDataType::OrderBookDepth.into(),
            Some(GCZ26),
        )
        .unwrap()
}

fn stored_book(dir: &Path) -> Vec<u64> {
    let mut catalog = ParquetDataCatalog::new(dir, None, None, None, None);
    catalog
        .order_book_depths()
        .identifiers(vec![GCZ26.to_string()])
        .execute()
        .unwrap()
        .iter()
        .map(|d| d.ts_init.as_u64())
        .collect()
}

/// GC rolls from August to December at midnight. The explicit December trades start an hour
/// earlier, so its history is needed once for both hours.
#[rstest]
fn a_root_and_explicit_contract_ask_each_contract_once_over_its_required_window() {
    let dir = tempfile::tempdir().unwrap();
    let venue = FakeVenue::new(Answer::Data);
    let mut requirements = reading(NautilusDataType::TradeTick);
    requirements.ticks.insert(
        0,
        TickSeries {
            data: NautilusDataType::TradeTick,
            instrument_id: InstrumentId::from("GC.XCEC"),
        },
    );
    let august = InstrumentId::from("GCQ26.XCEC");
    let december = InstrumentId::from(GCZ26);
    let from = "2026-07-28T23:00:00Z";
    let roll = "2026-07-29T00:00:00Z";
    let to = "2026-07-29T01:00:00Z";

    fill(
        dir.path(),
        &venue,
        &requirements,
        (ts(from), ts(to)),
        Windows::Every(DAY),
    )
    .unwrap();

    assert_eq!(
        venue.borrow().asked,
        [
            (FillData::Instrument(august), ns(from), before(roll)),
            (FillData::Trades(august), ns(from), before(roll)),
            (FillData::Instrument(december), ns(from), ns(to)),
            (FillData::Trades(december), ns(from), ns(to)),
        ]
    );
}

#[rstest]
fn each_day_is_asked_and_written_back_and_a_wider_fill_asks_only_the_new_day() {
    let dir = tempfile::tempdir().unwrap();
    let venue = FakeVenue::new(Answer::Data);
    let book_of = reading(NautilusDataType::OrderBookDepth);

    fill(
        dir.path(),
        &venue,
        &book_of,
        (ts(FRI), end_before(TUE)),
        Windows::Every(DAY),
    )
    .unwrap();
    fill(
        dir.path(),
        &venue,
        &book_of,
        (ts(FRI), ts(WED)),
        Windows::Every(DAY),
    )
    .unwrap();
    let asked_twice = venue.borrow().asked.len();
    fill(
        dir.path(),
        &venue,
        &book_of,
        (ts(FRI), ts(WED)),
        Windows::Every(DAY),
    )
    .unwrap();

    // The weekend is asked once and answered empty. The second fill asks only for what Tuesday
    // adds, the third for nothing.
    assert_eq!(
        venue.borrow().asked,
        [
            (FillData::Instrument(december()), ns(FRI), before(TUE)),
            (FillData::Depth(december()), ns(FRI), ns(SAT)),
            (FillData::Depth(december()), after(SAT), ns(SUN)),
            (FillData::Depth(december()), after(SUN), ns(MON)),
            (FillData::Depth(december()), after(MON), before(TUE)),
            // The definition stored, the catalog answers it
            (FillData::Depth(december()), ns(TUE), ns(WED)),
        ]
    );
    assert_eq!(asked_twice, 6);

    // The empty weekend is covered too
    assert_eq!(depth_lacking(dir.path(), (FRI, WED)), []);
    assert_eq!(
        stored_book(dir.path()),
        book()
            .iter()
            .map(|d| d.ts_init.as_u64())
            .collect::<Vec<_>>()
    );
    let catalog = ParquetDataCatalog::new(dir.path(), None, None, None, None);
    let stored = catalog
        .instruments(Some(&[GCZ26.to_string()]), None, None)
        .unwrap();
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].id(), InstrumentId::from(GCZ26));
}

/// Growing windows of a day: Friday's holds data, so Saturday is a day long, and empty, so the
/// next is two days, Sunday and Monday, whose data brings Tuesday back to a day. Each window is
/// written back, the empty weekend's beside Friday's.
#[rstest]
fn growing_windows_double_over_an_empty_stretch_and_start_again_after_data() {
    let dir = tempfile::tempdir().unwrap();
    let venue = FakeVenue::new(Answer::Data);

    fill(
        dir.path(),
        &venue,
        &reading(NautilusDataType::OrderBookDepth),
        (ts(FRI), end_before(WED)),
        Windows::Growing {
            first: DAY,
            longest: DAY * 4,
        },
    )
    .unwrap();

    assert_eq!(
        venue.borrow().asked,
        [
            (FillData::Instrument(december()), ns(FRI), before(WED)),
            (FillData::Depth(december()), ns(FRI), ns(SAT)),
            (FillData::Depth(december()), after(SAT), ns(SUN)),
            (FillData::Depth(december()), after(SUN), ns(TUE)),
            (FillData::Depth(december()), after(TUE), before(WED)),
        ]
    );
    assert_eq!(depth_lacking(dir.path(), (FRI, TUE)), []);
    assert_eq!(
        stored_book(dir.path()),
        book()
            .iter()
            .map(|d| d.ts_init.as_u64())
            .collect::<Vec<_>>()
    );
}

/// The book is stored over Friday to Monday, but for 0.2 s before Friday's midnight, the sliver a
/// live node's daily promotions leave between their files. The venue holds nothing in it.
#[rstest]
fn a_sliver_between_stored_files_is_asked_once_and_closed_by_its_write_back() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = ParquetDataCatalog::new(dir.path(), None, None, None, None);
    catalog
        .write_to_parquet(
            &[depth("2025-10-17T10:00:00Z")],
            Some(ts(FRI).into()),
            Some(ts("2025-10-17T23:59:59.5Z").into()),
            None,
        )
        .unwrap();
    catalog
        .write_to_parquet(
            &[depth("2025-10-20T10:00:00Z")],
            Some(ts("2025-10-17T23:59:59.7Z").into()),
            Some(end_before(TUE).into()),
            None,
        )
        .unwrap();
    let venue = FakeVenue::new(Answer::Data);
    let book_of = reading(NautilusDataType::OrderBookDepth);

    for _ in 0..2 {
        fill(
            dir.path(),
            &venue,
            &book_of,
            (ts(FRI), end_before(TUE)),
            Windows::Every(DAY),
        )
        .unwrap();
    }

    // Only the first fill asks
    let sliver = (
        ns("2025-10-17T23:59:59.500000001Z"),
        ns("2025-10-17T23:59:59.699999999Z"),
    );
    assert_eq!(
        venue.borrow().asked,
        [
            (FillData::Instrument(december()), sliver.0, sliver.1),
            (FillData::Depth(december()), sliver.0, sliver.1),
        ]
    );
}

#[rstest]
fn a_slow_client_is_asked_one_window_at_a_time_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let venue = FakeVenue::new(Answer::Later);
    let three_hours = SignedDuration::from_hours(3);
    let morning = (
        ts("2025-10-17T00:00:00Z"),
        end_before("2025-10-17T12:00:00Z"),
    );

    fill(
        dir.path(),
        &venue,
        &reading(NautilusDataType::OrderBookDepth),
        morning,
        Windows::Every(three_hours),
    )
    .unwrap();

    let windows: Vec<(u64, u64)> = venue.borrow().asked[1..]
        .iter()
        .map(|&(_, from, to)| (from, to))
        .collect();
    assert_eq!(
        windows,
        [
            (ns("2025-10-17T00:00:00Z"), ns("2025-10-17T03:00:00Z")),
            (after("2025-10-17T03:00:00Z"), ns("2025-10-17T06:00:00Z")),
            (after("2025-10-17T06:00:00Z"), ns("2025-10-17T09:00:00Z")),
            (
                after("2025-10-17T09:00:00Z"),
                before("2025-10-17T12:00:00Z")
            ),
        ]
    );
    assert_eq!(venue.borrow().most_in_flight, 1);
}

/// The venue holds only Tuesday's snapshot, so every window but the last is empty.
///
/// With no stored data beside them the empty windows record nothing, so the next fill asks again.
#[rstest]
fn a_run_of_empty_windows_does_not_end_the_fill() {
    let dir = tempfile::tempdir().unwrap();
    let venue = FakeVenue::new(Answer::Data);
    venue.borrow_mut().book = vec![depth("2025-10-21T10:00:00Z")];

    fill(
        dir.path(),
        &venue,
        &reading(NautilusDataType::OrderBookDepth),
        (ts(FRI), end_before(WED)),
        Windows::Every(DAY),
    )
    .unwrap();

    let windows: Vec<(u64, u64)> = venue.borrow().asked[1..]
        .iter()
        .map(|&(_, from, to)| (from, to))
        .collect();
    assert_eq!(
        windows,
        [
            (ns(FRI), ns(SAT)),
            (after(SAT), ns(SUN)),
            (after(SUN), ns(MON)),
            (after(MON), ns(TUE)),
            (after(TUE), before(WED)),
        ]
    );
    assert_eq!(stored_book(dir.path()), [ns("2025-10-21T10:00:00Z")]);
    assert_eq!(
        depth_lacking(dir.path(), (FRI, "2025-10-21T23:59:59.999999999Z")),
        [(ns(FRI), ns(TUE))]
    );
}

#[rstest]
fn a_window_failing_keeps_those_before_it_and_the_next_fill_asks_only_from_it() {
    let dir = tempfile::tempdir().unwrap();
    let venue = FakeVenue::new(Answer::FailedFrom(ns(SUN)));
    let book_of = reading(NautilusDataType::OrderBookDepth);
    let window = (ts(FRI), end_before(TUE));

    let err = fill(dir.path(), &venue, &book_of, window, Windows::Every(DAY))
        .unwrap_err()
        .to_string();

    assert!(err.contains("venue cut the history"), "{err}");

    // The definition and three windows, Monday's never asked
    assert_eq!(venue.borrow().asked.len(), 4);
    assert_eq!(stored_book(dir.path()), [ns("2025-10-17T10:00:00Z")]);
    assert_eq!(
        depth_lacking(dir.path(), (FRI, "2025-10-20T23:59:59.999999999Z")),
        [(after(SUN), before(TUE))]
    );

    venue.borrow_mut().answer = Answer::Data;
    venue.borrow_mut().asked.clear();
    fill(dir.path(), &venue, &book_of, window, Windows::Every(DAY)).unwrap();

    assert_eq!(
        venue.borrow().asked,
        [
            (FillData::Depth(december()), after(SUN), ns(MON) + 1),
            (FillData::Depth(december()), ns(MON) + 2, before(TUE)),
        ]
    );
    assert_eq!(
        stored_book(dir.path()),
        [ns("2025-10-17T10:00:00Z"), ns("2025-10-20T10:00:00Z")]
    );
    assert_eq!(
        depth_lacking(dir.path(), (FRI, "2025-10-20T23:59:59.999999999Z")),
        []
    );
}

/// The error names the venue's reason, whether the venue fails the request or answers it with a
/// failure envelope. When the client refuses the request, it names Nautilus' reason instead.
#[rstest]
#[case::failed(Answer::Failed, "failed: venue cut the history")]
#[case::failure_envelope(Answer::FailureEnvelope, "failed: venue cut the history")]
#[case::refused(Answer::Refused, "failed: ")]
fn a_failed_request_fails_the_fill_naming_it_and_writes_nothing(
    #[case] answer: Answer,
    #[case] failure: &str,
) {
    let friday_on = "the book depths of GCZ26.XCEC over \
                     [2025-10-17T00:00:00Z, 2025-10-18T23:59:59.999999999Z]";
    let dir = tempfile::tempdir().unwrap();
    let venue = FakeVenue::new(answer);

    let err = fill(
        dir.path(),
        &venue,
        &reading(NautilusDataType::OrderBookDepth),
        (ts(FRI), end_before(SUN)),
        Windows::Every(DAY),
    )
    .unwrap_err()
    .to_string();

    assert!(err.contains(&format!("{friday_on} {failure}")), "{err}");

    // The second window is never asked
    assert_eq!(venue.borrow().asked.len(), 2);
    assert_eq!(depth_intervals(dir.path()), []);
}

/// GCZ26's definition is asked of one client and its book of another, both on no venue and with no
/// route, as two sources of one venue share a fill's node.
#[rstest]
fn each_request_is_answered_by_the_client_it_names() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = ParquetDataCatalog::new(dir.path(), None, None, None, None);
    let definitions = FakeVenue::new(Answer::Data);
    let history = FakeVenue::new(Answer::Data);
    let slices = reading(NautilusDataType::OrderBookDepth).slices(ts(FRI), end_before(SUN));
    let (definition, book): (Vec<FillRequest>, Vec<FillRequest>) = missing(&catalog, &slices)
        .unwrap()
        .into_iter()
        .partition(|request| matches!(request.data, FillData::Instrument(_)));
    let mut node = NodeFill::new();
    node.add(
        fake_client(&definitions, "DEFINITIONS"),
        &definition,
        |_| Windows::Every(DAY),
    );
    node.add(fake_client(&history, "HISTORY"), &book, |_| {
        Windows::Every(DAY)
    });

    run(node, dir.path()).unwrap();

    assert_eq!(
        definitions.borrow().asked,
        [(FillData::Instrument(december()), ns(FRI), before(SUN))]
    );
    assert_eq!(
        definitions.borrow().named,
        [Some(ClientId::from("DEFINITIONS"))]
    );
    assert_eq!(
        history.borrow().asked,
        [
            (FillData::Depth(december()), ns(FRI), ns(SAT)),
            (FillData::Depth(december()), after(SAT), before(SUN)),
        ]
    );
    assert_eq!(history.borrow().named, [Some(ClientId::from("HISTORY")); 2]);
    assert_eq!(stored_book(dir.path()), [ns("2025-10-17T10:00:00Z")]);
}

#[rstest]
fn rows_the_engine_does_not_write_back_fail_the_fill_naming_the_request() {
    let dir = tempfile::tempdir().unwrap();
    let venue = FakeVenue::new(Answer::OtherContract);

    let err = fill(
        dir.path(),
        &venue,
        &reading(NautilusDataType::TradeTick),
        (ts(FRI), end_before(SAT)),
        Windows::Every(DAY),
    )
    .unwrap_err()
    .to_string();

    assert!(
        err.contains("the trades of GCZ26.XCEC over [2025-10-17T00:00:00Z"),
        "{err}"
    );
    assert!(err.contains("write-back failed"), "{err}");
}

#[rstest]
fn book_deltas_are_asked_a_day_a_request_and_written_back() {
    let dir = tempfile::tempdir().unwrap();
    let venue = FakeVenue::new(Answer::Data);

    fill(
        dir.path(),
        &venue,
        &reading(NautilusDataType::OrderBookDelta),
        (ts(MON), end_before(WED)),
        Windows::Every(DAY),
    )
    .unwrap();

    assert_eq!(
        venue.borrow().asked,
        [
            (FillData::Instrument(december()), ns(MON), before(WED)),
            (FillData::Deltas(december()), ns(MON), ns(TUE)),
            (FillData::Deltas(december()), after(TUE), before(WED)),
        ]
    );
    let mut catalog = ParquetDataCatalog::new(dir.path(), None, None, None, None);
    let stored: Vec<OrderBookDelta> = catalog
        .order_book_deltas()
        .identifiers(vec![GCZ26.to_string()])
        .execute()
        .unwrap();
    assert_eq!(stored, [delta("2025-10-20T10:00:00Z")]);
}

const BARS: &str = "GCZ26.XCEC-1-MINUTE-LAST-EXTERNAL";

/// Returns GCZ26's minute bar closing at `close`, stamped at its close as Databento's client stamps
/// bars by default (`bars_timestamp_on_close`).
fn bar(close: &str) -> Bar {
    let price = Price::from("4000.00");
    Bar::new(
        BarType::from(BARS),
        price,
        price,
        price,
        price,
        Quantity::from(1),
        ts(close).into(),
        ts(close).into(),
    )
}

fn funding(at: &str) -> FundingRateUpdate {
    FundingRateUpdate::new(
        InstrumentId::from(GCZ26),
        "0.0001".parse().unwrap(),
        Some(480),
        None,
        ts(at).into(),
        ts(at).into(),
    )
}

#[rstest]
fn bars_and_funding_are_asked_a_day_a_request_and_written_back_under_their_series() {
    let dir = tempfile::tempdir().unwrap();
    let venue = FakeVenue::new(Answer::Data);
    let (from, to) = (ts(FRI), end_before(SUN));
    let slices = [
        SeriesSlice {
            series: CatalogSeries::Ticks(TickSeries {
                data: NautilusDataType::FundingRateUpdate,
                instrument_id: InstrumentId::from(GCZ26),
            }),
            from,
            to,
        },
        SeriesSlice {
            series: CatalogSeries::Bars(BarType::from(BARS)),
            from,
            to,
        },
    ];

    fill_slices(dir.path(), &venue, &slices, Windows::Every(DAY)).unwrap();

    let bars = FillData::Bars(BarType::from(BARS));
    assert_eq!(
        venue.borrow().asked,
        [
            (FillData::Instrument(december()), ns(FRI), before(SUN)),
            (FillData::Funding(december()), ns(FRI), ns(SAT)),
            (FillData::Funding(december()), after(SAT), before(SUN)),
            (bars, ns(FRI), ns(SAT)),
            (bars, after(SAT), before(SUN)),
        ]
    );
    let mut catalog = ParquetDataCatalog::new(dir.path(), None, None, None, None);
    let stored_bars = catalog
        .bars()
        .identifiers(vec![BARS.to_string()])
        .execute()
        .unwrap();
    assert_eq!(stored_bars, [bar("2025-10-17T10:00:00Z")]);
    let stored_funding = catalog
        .funding_rates()
        .identifiers(vec![GCZ26.to_string()])
        .execute()
        .unwrap();
    assert_eq!(stored_funding, [funding("2025-10-17T08:00:00Z")]);

    for (data_type, identifier) in [
        (NautilusDataType::Bar, BARS),
        (NautilusDataType::FundingRateUpdate, GCZ26),
    ] {
        let lacking = catalog
            .get_missing_intervals_for_request(
                ns(FRI),
                before(SUN),
                &data_type.clone().into(),
                Some(identifier),
            )
            .unwrap();
        assert_eq!(lacking, [], "{data_type}");
    }
}
