//! The data client for the live node: Nautilus' `DataClient` on a cTrader session.
//!
//! On connect, the client authenticates, loads its instruments (as `CTraderSession` does) and sends
//! them to the node. Quote subscriptions become spot subscriptions, and the spot events become
//! quotes (see `spots`). The session sends the subscriptions again after a reconnect.
//!
//! Quote requests are answered from the tick history, merged as a fill merges it, up to the
//! request's end or now. Nautilus builds bars from the quotes. An instrument request asks cTrader
//! anew. The instruments loaded at connect only serve to read the spot events and the tick
//! history.

use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use anyhow::Context;
use async_trait::async_trait;
use jiff::Timestamp;
use nautilus_common::{
    clients::{DataClient, execute_instrument_subscriptions},
    live::{dst::time::Duration, runner::get_data_event_sender, sender::EventSender},
    messages::{
        DataEvent, DataResponse,
        data::{
            DataRequestFailed, DataResponseEnvelope, InstrumentResponse, QuotesResponse,
            RequestInstrument, RequestQuotes, SubscribeQuotes, UnsubscribeQuotes,
        },
    },
};
use nautilus_core::{
    datetime::datetime_to_unix_nanos,
    time::{AtomicTime, get_atomic_clock_realtime},
};
use nautilus_live::{
    SocketControl,
    task::{TaskGroup, TaskRef},
};
use nautilus_model::{
    data::Data,
    identifiers::{ClientId, InstrumentId, Venue},
    instruments::Instrument,
};

use self::spots::SpotQuotes;
use super::{
    config::{CTraderConnection, CTraderCredential},
    session::{CTraderSession, CTraderSymbol},
};

mod spots;

/// The socket's label in Nautilus' socket state events and reconnect commands.
///
/// The execution client has its own label.
const SOCKET_ENDPOINT: &str = "ctrader-open-api-data";

const TASK_GRACE: Duration = Duration::from_secs(1);
const TASK_FORCE: Duration = Duration::from_secs(2);

#[derive(Debug)]
pub(super) struct CTraderDataClient {
    client_id: ClientId,
    url: String,
    venue: Venue,
    credential: CTraderCredential,
    instrument_ids: Vec<InstrumentId>,
    socket: SocketControl,
    session: Option<Session>,
    session_tasks: TaskGroup,
    command_tasks: TaskGroup,
    data_sender: EventSender<DataEvent>,
    clock: &'static AtomicTime,
}

#[derive(Debug)]
struct Session {
    ctrader: Arc<CTraderSession>,
    symbols: HashMap<InstrumentId, CTraderSymbol>,
    quotes: Arc<Mutex<SpotQuotes>>,
    spot_task: TaskRef,
}

impl Session {
    fn is_ready(&self) -> bool {
        self.ctrader.is_ready() && self.spot_task.is_active()
    }

    fn is_recovering(&self) -> bool {
        self.ctrader.is_recovering() && self.spot_task.is_active()
    }
}

impl CTraderDataClient {
    /// Returns a client on the environment of `connection`.
    ///
    /// The client loads `instrument_ids`, which are ids on its venue, at connect.
    ///
    /// # Panics
    ///
    /// Panics if the node's data event sender is not set on this thread, as it is when the node's
    /// factory creates the client.
    #[must_use]
    pub(super) fn new(
        client_id: ClientId,
        connection: &CTraderConnection,
        instrument_ids: Vec<InstrumentId>,
    ) -> Self {
        let url = connection.environment.url().to_owned();
        Self::with_endpoint(
            client_id,
            url,
            connection.venue,
            connection.credential.clone(),
            instrument_ids,
            get_atomic_clock_realtime(),
        )
    }

    pub(super) fn with_endpoint(
        client_id: ClientId,
        url: String,
        venue: Venue,
        credential: CTraderCredential,
        instrument_ids: Vec<InstrumentId>,
        clock: &'static AtomicTime,
    ) -> Self {
        Self {
            client_id,
            url,
            venue,
            credential,
            instrument_ids,
            socket: SocketControl::new(client_id, Some(venue), SOCKET_ENDPOINT),
            session: None,
            session_tasks: TaskGroup::new(),
            command_tasks: TaskGroup::new(),
            data_sender: get_data_event_sender(),
            clock,
        }
    }

    fn session(&self) -> anyhow::Result<&Session> {
        self.session
            .as_ref()
            .with_context(|| format!("{} is not connected", self.client_id))
    }

    async fn open_session(&self) -> anyhow::Result<Session> {
        let (session, mut spots) = CTraderSession::connect_to(
            &self.url,
            self.venue,
            self.credential.clone(),
            Some(self.socket.clone()),
        )
        .await?;
        let loaded = async {
            let symbols = session.symbols(&self.instrument_ids).await?;
            let instruments: Vec<_> = symbols
                .iter()
                .map(|s| (s.instrument.clone(), s.symbol_id))
                .collect();
            Ok::<_, anyhow::Error>((symbols, SpotQuotes::new(&instruments)?))
        }
        .await;
        let (symbols, quotes) = match loaded {
            Ok(loaded) => loaded,
            Err(e) => {
                session.disconnect().await;
                return Err(e);
            }
        };

        for symbol in &symbols {
            send(
                &self.data_sender,
                DataEvent::Data(symbol.instrument.clone().into()),
            );
        }
        let quotes = Arc::new(Mutex::new(quotes));
        let stream = Arc::clone(&quotes);
        let sender = self.data_sender.clone();
        let (clock, venue) = (self.clock, self.venue);
        let cancelled = self.session_tasks.cancellation_token();
        let spot_task = match self
            .session_tasks
            .spawn_named("ctrader-spot-events", async move {
                loop {
                    let spot = tokio::select! {
                        biased;
                        () = cancelled.cancelled() => return,
                        spot = spots.recv() => match spot {
                            Some(spot) => spot,
                            None => return,
                        },
                    };
                    let mut quotes = lock(&stream);
                    match quotes.spot(&spot, clock.get_time_ns()) {
                        Ok(Some(quote)) => send(&sender, DataEvent::Data(Data::Quote(quote))),
                        Ok(None) => {}
                        Err(e) => log::warn!("{venue} spot event skipped: {e:#}"),
                    }
                }
            }) {
            Ok(task) => task,
            Err(e) => {
                session.disconnect().await;
                return Err(e.into());
            }
        };
        Ok(Session {
            ctrader: Arc::new(session),
            symbols: symbols
                .into_iter()
                .map(|s| (s.instrument.id(), s))
                .collect(),
            quotes,
            spot_task,
        })
    }

    fn spawn_command<F>(&self, description: &'static str, future: F)
    where
        F: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        let cancelled = self.command_tasks.cancellation_token();
        let future = async move {
            tokio::select! {
                biased;
                () = cancelled.cancelled() => {}
                result = future => {
                    if let Err(e) = result {
                        log::error!("{description} failed: {e:#}");
                    }
                }
            }
        };

        if let Err(e) = self.command_tasks.spawn(future) {
            log::warn!("{description} skipped after shutdown began: {e}");
        }
    }

    fn begin_shutdown(&self) {
        self.session_tasks.begin_shutdown();
        self.command_tasks.begin_shutdown();
        if let Some(session) = &self.session {
            session.ctrader.begin_shutdown();
        }
    }

    /// Drains the tasks, then closes the session, so that a token renewal in flight at `stop` is
    /// saved.
    async fn teardown(&mut self) -> anyhow::Result<()> {
        self.begin_shutdown();
        let (session, command) = tokio::join!(
            self.session_tasks.finish_shutdown(TASK_GRACE, TASK_FORCE),
            self.command_tasks.finish_shutdown(TASK_GRACE, TASK_FORCE),
        );

        if let Some(open) = self.session.take() {
            // The tasks are done, so this is the last handle
            if let Ok(session) = Arc::try_unwrap(open.ctrader) {
                session.disconnect().await;
            }
        }
        session.map_err(|e| anyhow::anyhow!("stopping the {} spot task: {e}", self.venue))?;
        command.map_err(|e| anyhow::anyhow!("stopping the {} request tasks: {e}", self.venue))?;
        Ok(())
    }
}

#[async_trait(?Send)]
impl DataClient for CTraderDataClient {
    fn client_id(&self) -> ClientId {
        self.client_id
    }

    fn venue(&self) -> Option<Venue> {
        Some(self.venue)
    }

    fn start(&mut self) -> anyhow::Result<()> {
        log::debug!("Starting {}", self.client_id);
        Ok(())
    }

    /// Begins the shutdown. `disconnect` or the next `connect` finishes it.
    fn stop(&mut self) -> anyhow::Result<()> {
        log::debug!("Stopping {}", self.client_id);
        self.begin_shutdown();
        Ok(())
    }

    fn reset(&mut self) -> anyhow::Result<()> {
        self.stop()
    }

    fn dispose(&mut self) -> anyhow::Result<()> {
        self.stop()
    }

    fn is_connected(&self) -> bool {
        self.session_tasks.is_open()
            && self.command_tasks.is_open()
            && !self.data_sender.is_closed()
            && self.session.as_ref().is_some_and(Session::is_ready)
    }

    fn is_disconnected(&self) -> bool {
        !self.is_connected()
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        if self.is_connected() {
            return Ok(());
        }
        anyhow::ensure!(
            !self.data_sender.is_closed(),
            "{} data event receiver is closed",
            self.client_id
        );

        if self.session_tasks.is_open()
            && self.command_tasks.is_open()
            && let Some(ctrader) = self
                .session
                .as_ref()
                .filter(|s| s.is_recovering())
                .map(|s| Arc::clone(&s.ctrader))
        {
            ctrader
                .wait_until_ready(CTraderSession::CONNECT_TIMEOUT)
                .await?;
            anyhow::ensure!(
                self.is_connected(),
                "{} lost readiness while recovering",
                self.client_id
            );
            return Ok(());
        }
        log::info!("Connecting {}", self.client_id);

        if self.session.is_some() || !self.session_tasks.is_open() || !self.command_tasks.is_open()
        {
            self.teardown().await?;
            self.session_tasks
                .start_generation()
                .map_err(|e| anyhow::anyhow!("reopening the {} spot task: {e}", self.venue))?;
            self.command_tasks
                .start_generation()
                .map_err(|e| anyhow::anyhow!("reopening the {} request tasks: {e}", self.venue))?;
        }
        self.session = Some(self.open_session().await?);

        if !self.is_connected() {
            if let Err(cleanup) = self.teardown().await {
                log::warn!(
                    "{} cleanup after failed connect: {cleanup:#}",
                    self.client_id
                );
            }
            anyhow::bail!("{} lost readiness during connect", self.client_id);
        }
        log::info!("Connected {}", self.client_id);
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        log::info!("Disconnecting {}", self.client_id);
        let finished = self.teardown().await;
        log::info!("Disconnected {}", self.client_id);
        finished
    }

    fn subscribe_quotes(&mut self, cmd: SubscribeQuotes) -> anyhow::Result<()> {
        let session = self.session()?;
        execute_instrument_subscriptions(&cmd.instrument_ids, |id| {
            let symbol_id = lock(&session.quotes).subscribe(id)?;
            session.ctrader.subscribe_spots(symbol_id)
        })
    }

    fn unsubscribe_quotes(&mut self, cmd: &UnsubscribeQuotes) -> anyhow::Result<()> {
        let session = self.session()?;
        execute_instrument_subscriptions(&cmd.instrument_ids, |id| {
            let symbol_id = lock(&session.quotes).unsubscribe(id)?;
            session.ctrader.unsubscribe_spots(symbol_id)
        })
    }

    /// Answers with the instrument as cTrader defines it now, in one completed response envelope.
    ///
    /// The data engine writes it to the catalog if asked (`update_catalog`) and no instrument with
    /// its id is stored. A request cTrader does not answer fails (`DataRequestFailed`). An
    /// instrument request fetches from the provider (Nautilus' `adapters.md`, "Data client").
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The client is not connected.
    /// - The request is for more than one instrument.
    fn request_instrument(&self, request: RequestInstrument) -> anyhow::Result<()> {
        let session = self.session()?;
        let id = request.single_instrument_id()?;
        let ctrader = Arc::clone(&session.ctrader);
        let sender = self.data_sender.clone();
        let client_id = request.client_id.unwrap_or(self.client_id);
        let clock = self.clock;
        self.spawn_command("instrument request", async move {
            let fetched = ctrader.instruments(&[id]).await;
            let event = match fetched.map(|mut instruments| instruments.remove(0)) {
                Ok(instrument) => {
                    let response = InstrumentResponse::new(
                        request.request_id,
                        client_id,
                        id,
                        instrument,
                        datetime_to_unix_nanos(request.start),
                        datetime_to_unix_nanos(request.end),
                        clock.get_time_ns(),
                        request.params,
                    );
                    let response = DataResponse::Instrument(Box::new(response));
                    DataEvent::ResponseEnvelope(DataResponseEnvelope::new(response, true, None))
                }
                Err(e) => {
                    log::warn!("the instrument {id} not fetched: {e:#}");
                    DataEvent::RequestFailed(DataRequestFailed {
                        request_id: request.request_id,
                        reason: format!("{e:#}"),
                        response: None,
                    })
                }
            };
            send(&sender, event);
            Ok(())
        });
        Ok(())
    }

    /// Answers with the quotes over `[start, end]` from the tick history, in one completed
    /// response envelope.
    ///
    /// `end` is now if none is given. The answer holds the newest `limit` quotes if `limit` is
    /// given. The data engine writes the envelope back to the catalog if asked (`update_catalog`).
    /// A failure that cuts the history short becomes the envelope's failure reason, and the quotes
    /// fetched before it are kept.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The request is for more than one instrument.
    /// - The instrument is not loaded.
    /// - The request has no start.
    fn request_quotes(&self, request: RequestQuotes) -> anyhow::Result<()> {
        let session = self.session()?;
        let id = request.single_instrument_id()?;
        let symbol = session
            .symbols
            .get(&id)
            .cloned()
            .with_context(|| format!("{id} is not an instrument the data client loaded"))?;
        let start = request
            .start
            .with_context(|| format!("a request of the quotes of {id} needs a start"))?;
        let end = request
            .end
            .unwrap_or_else(|| Timestamp::from(self.clock.get_time_ns()));
        let ctrader = Arc::clone(&session.ctrader);
        let sender = self.data_sender.clone();
        let client_id = request.client_id.unwrap_or(self.client_id);
        let clock = self.clock;
        self.spawn_command("quotes request", async move {
            let (mut ticks, failure) = match ctrader.quote_ticks(&symbol, start, end).await {
                Ok(fetched) => (fetched.quotes, fetched.failure),
                Err(e) => {
                    log::warn!("the quotes of {id} not fetched: {e:#}");
                    (Vec::new(), Some(e))
                }
            };

            if let Some(limit) = request.limit {
                let excess = ticks.len().saturating_sub(limit.get());
                ticks.drain(..excess);
            }
            let response = QuotesResponse::new(
                request.request_id,
                client_id,
                id,
                ticks,
                datetime_to_unix_nanos(request.start),
                datetime_to_unix_nanos(request.end),
                clock.get_time_ns(),
                request.params,
            );
            let envelope = DataResponseEnvelope::new(DataResponse::Quotes(response), true, None);
            let envelope = match failure {
                Some(e) => envelope.with_failure(format!("{e:#}")),
                None => envelope,
            };
            send(&sender, DataEvent::ResponseEnvelope(envelope));
            Ok(())
        });
        Ok(())
    }
}

/// Returns the spot quotes, locked.
///
/// A panic elsewhere leaves them consistent, because each change is one step.
fn lock(quotes: &Mutex<SpotQuotes>) -> MutexGuard<'_, SpotQuotes> {
    quotes.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Sends `event` to the node.
///
/// A closed channel means the node is stopping.
fn send(sender: &EventSender<DataEvent>, event: DataEvent) {
    if let Err(e) = sender.send(event) {
        log::warn!("data event not sent: {e}");
    }
}

#[cfg(test)]
mod tests {
    use std::{
        cell::RefCell,
        num::NonZeroUsize,
        rc::Rc,
        sync::atomic::{AtomicBool, Ordering},
    };

    use nautilus_common::{
        cache::Cache,
        clock::VirtualClock,
        live::runner::replace_data_event_sender,
        messages::data::RequestCommand,
        msgbus::{self, MessageBus, TypedHandler},
    };
    use nautilus_core::{Params, UUID4, UnixNanos};
    use nautilus_data::{client::DataClientAdapter, engine::DataEngine};
    use nautilus_model::{
        data::QuoteTick,
        identifiers::TraderId,
        instruments::{Instrument, InstrumentAny},
        types::{Price, Quantity},
    };
    use nautilus_persistence::backend::parquet::catalog::ParquetDataCatalog;
    use prost::Message as _;

    use super::*;
    use crate::{
        common::messages::{
            Payload, ProtoMessage, ProtoOaAccountAuthReq, ProtoOaAccountDisconnectEvent,
            ProtoOaApplicationAuthReq, ProtoOaAssetClassListReq, ProtoOaAssetClassListRes,
            ProtoOaAssetListReq, ProtoOaAssetListRes, ProtoOaErrorRes,
            ProtoOaGetDynamicLeverageByIdReq, ProtoOaGetTickDataReq, ProtoOaRefreshTokenReq,
            ProtoOaSpotEvent, ProtoOaSubscribeSpotsReq, ProtoOaSymbolByIdReq, ProtoOaSymbolByIdRes,
            ProtoOaSymbolCategoryListReq, ProtoOaSymbolCategoryListRes, ProtoOaSymbolsListReq,
            ProtoOaSymbolsListRes, ProtoOaTraderReq, ProtoOaTraderRes, ProtoOaUnsubscribeSpotsReq,
            ProtoOaUnsubscribeSpotsRes,
        },
        session::ticks::Tick,
        testing::{
            self, ACCOUNT_ID, APPLICATION_AUTH_REFUSED, ASSET_CLASS_LIST_RES, ASSET_LIST_RES,
            Action, CLIENT, Received, SPOT_EVENT_EURUSD_FIRST, SPOT_EVENT_XAUUSD_FIRST,
            SYMBOL_BY_ID_RES, SYMBOL_CATEGORY_LIST_RES, SYMBOLS_LIST_RES, TRADER_RES,
            UNSUBSCRIBE_SPOTS_RES, VENUE, accept_auth, dynamic_leverage_answer, event, replay,
            reply, spots_answer, tick_answer,
        },
    };

    const XAUUSD: &str = "XAUUSD.ACMEFX";
    const EURUSD: &str = "EURUSD.ACMEFX";

    const XAUUSD_SYMBOL_ID: i64 = 41;

    fn first_spot(symbol_id: i64) -> Action {
        let payload = if symbol_id == XAUUSD_SYMBOL_ID {
            SPOT_EVENT_XAUUSD_FIRST
        } else {
            SPOT_EVENT_EURUSD_FIRST
        };
        Action::Send(
            ProtoMessage {
                payload_type: ProtoOaSpotEvent::TYPE,
                payload: Some(payload.to_vec()),
                client_msg_id: None,
            }
            .encode_to_vec(),
        )
    }

    /// Serves the captured assets, symbols, details, spot subscriptions and first spot events,
    /// and XAUUSD ticks `bids` and `asks` (oldest first).
    fn peer(bids: Vec<Tick>, asks: Vec<Tick>) -> impl FnMut(usize, &ProtoMessage) -> Vec<Action> {
        move |_, request| {
            if let Some(actions) = accept_auth(request) {
                return actions;
            }
            let payload = request.payload.as_deref().unwrap_or_default();
            match request.payload_type {
                t if t == ProtoOaAssetListReq::TYPE => {
                    vec![replay::<ProtoOaAssetListRes>(request, ASSET_LIST_RES)]
                }
                t if t == ProtoOaAssetClassListReq::TYPE => {
                    vec![replay::<ProtoOaAssetClassListRes>(
                        request,
                        ASSET_CLASS_LIST_RES,
                    )]
                }
                t if t == ProtoOaSymbolCategoryListReq::TYPE => {
                    vec![replay::<ProtoOaSymbolCategoryListRes>(
                        request,
                        SYMBOL_CATEGORY_LIST_RES,
                    )]
                }
                t if t == ProtoOaSymbolsListReq::TYPE => {
                    vec![replay::<ProtoOaSymbolsListRes>(request, SYMBOLS_LIST_RES)]
                }
                t if t == ProtoOaSymbolByIdReq::TYPE => {
                    vec![replay::<ProtoOaSymbolByIdRes>(request, SYMBOL_BY_ID_RES)]
                }
                t if t == ProtoOaTraderReq::TYPE => {
                    vec![replay::<ProtoOaTraderRes>(request, TRADER_RES)]
                }
                t if t == ProtoOaGetDynamicLeverageByIdReq::TYPE => {
                    vec![dynamic_leverage_answer(request)]
                }
                t if t == ProtoOaGetTickDataReq::TYPE => {
                    let asked = ProtoOaGetTickDataReq::decode(payload).unwrap();
                    vec![reply(request, &tick_answer(&asked, &bids, &asks, 10_000))]
                }
                t if t == ProtoOaSubscribeSpotsReq::TYPE => {
                    let asked = ProtoOaSubscribeSpotsReq::decode(payload).unwrap();
                    let mut actions = vec![spots_answer(request)];
                    actions.extend(asked.symbol_id.iter().map(|&id| first_spot(id)));
                    actions
                }
                t if t == ProtoOaUnsubscribeSpotsReq::TYPE => {
                    vec![replay::<ProtoOaUnsubscribeSpotsRes>(
                        request,
                        UNSUBSCRIBE_SPOTS_RES,
                    )]
                }
                other => panic!("unexpected request {other}"),
            }
        }
    }

    type Events = tokio::sync::mpsc::UnboundedReceiver<DataEvent>;

    /// Returns the node's data events, the frames received and the token file's directory.
    async fn connected(
        script: impl FnMut(usize, &ProtoMessage) -> Vec<Action> + Send + 'static,
    ) -> (CTraderDataClient, Events, Received, tempfile::TempDir) {
        connected_at(script, get_atomic_clock_realtime()).await
    }

    async fn connected_at(
        script: impl FnMut(usize, &ProtoMessage) -> Vec<Action> + Send + 'static,
        clock: &'static AtomicTime,
    ) -> (CTraderDataClient, Events, Received, tempfile::TempDir) {
        let (url, received) = testing::start(script);
        let (tx, events) = tokio::sync::mpsc::unbounded_channel();
        replace_data_event_sender(tx);
        let (credential, tokens) = testing::credential();
        let mut client = CTraderDataClient::with_endpoint(
            ClientId::from(CLIENT),
            url,
            Venue::new(VENUE),
            credential,
            vec![InstrumentId::from(XAUUSD), InstrumentId::from(EURUSD)],
            clock,
        );
        client.connect().await.unwrap();
        (client, events, received, tokens)
    }

    async fn next_event(events: &mut Events) -> DataEvent {
        tokio::time::timeout(Duration::from_secs(10), events.recv())
            .await
            .expect("no data event within 10 s")
            .expect("the data events ended")
    }

    async fn next_quote(events: &mut Events) -> QuoteTick {
        match next_event(events).await {
            DataEvent::Data(Data::Quote(quote)) => quote,
            other => panic!("not a quote: {other:?}"),
        }
    }

    async fn next_quotes_response(events: &mut Events) -> QuotesResponse {
        let envelope = next_envelope(events).await;
        assert_eq!(envelope.failure_reason(), None);
        quotes_of(&envelope)
    }

    async fn next_envelope(events: &mut Events) -> DataResponseEnvelope {
        let DataEvent::ResponseEnvelope(envelope) = next_event(events).await else {
            panic!("not a response envelope");
        };
        assert!(envelope.completed());
        envelope
    }

    fn quotes_of(envelope: &DataResponseEnvelope) -> QuotesResponse {
        match envelope.response() {
            Some(DataResponse::Quotes(response)) => response.clone(),
            other => panic!("not a quotes response: {other:?}"),
        }
    }

    async fn skip_instruments(events: &mut Events) {
        for _ in 0..2 {
            assert!(matches!(
                next_event(events).await,
                DataEvent::Data(Data::Instrument(_))
            ));
        }
    }

    fn subscribe(id: &str) -> SubscribeQuotes {
        SubscribeQuotes::new(
            InstrumentId::from(id),
            None,
            Some(Venue::new(VENUE)),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        )
    }

    fn received_of<M: Payload>(received: &Received) -> Vec<M> {
        received
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, f)| f.payload_type == M::TYPE)
            .map(|(_, f)| M::decode(f.payload.as_deref().unwrap_or_default()).unwrap())
            .collect()
    }

    #[tokio::test]
    async fn connecting_sends_the_instruments_to_the_node_on_the_venue() {
        let (mut client, mut events, _, _tokens) = connected(peer(vec![], vec![])).await;

        let mut ids = Vec::new();

        for _ in 0..2 {
            let DataEvent::Data(Data::Instrument(instrument)) = next_event(&mut events).await
            else {
                panic!("not an instrument");
            };
            ids.push(instrument.id());
        }

        assert_eq!(
            ids,
            [InstrumentId::from(XAUUSD), InstrumentId::from(EURUSD)]
        );
        assert!(client.is_connected());
        assert_eq!(client.venue(), Some(Venue::new(VENUE)));
        assert_eq!(client.client_id(), ClientId::from(CLIENT));
        client.disconnect().await.unwrap();
        assert!(client.is_disconnected());
    }

    /// The client's clock stopped 210 ms after the captured spot event.
    #[tokio::test]
    async fn subscribed_quotes_come_from_the_spot_events_at_their_time() {
        let received_at = UnixNanos::new(1_793_017_476_000_000_000);
        let clock = Box::leak(Box::new(AtomicTime::new(false, received_at)));
        let (mut client, mut events, received, _tokens) =
            connected_at(peer(vec![], vec![]), clock).await;
        skip_instruments(&mut events).await;

        client.subscribe_quotes(subscribe(XAUUSD)).unwrap();

        let quote = next_quote(&mut events).await;

        // Size is XAUUSD's maximum order, 10,000 oz, like the history's quotes
        assert_eq!(quote.instrument_id, InstrumentId::from(XAUUSD));
        assert_eq!(quote.bid_price, Price::from("4017.96"));
        assert_eq!(quote.ask_price, Price::from("4018.01"));
        assert_eq!(quote.ts_event, UnixNanos::new(1_793_017_475_790_000_000));
        assert_eq!(quote.ts_init, received_at);
        assert_eq!(quote.bid_size, Quantity::from(10_000));
        assert_eq!(quote.ask_size, Quantity::from(10_000));
        let asked: Vec<ProtoOaSubscribeSpotsReq> = received_of(&received);
        assert_eq!(asked.len(), 1);
        assert_eq!(asked[0].symbol_id, [XAUUSD_SYMBOL_ID]);
        assert_eq!(asked[0].subscribe_to_spot_timestamp, Some(true));
        client.disconnect().await.unwrap();
    }

    #[tokio::test]
    async fn an_unsubscription_ends_the_spot_subscription() {
        let (mut client, mut events, received, _tokens) = connected(peer(vec![], vec![])).await;
        skip_instruments(&mut events).await;
        client.subscribe_quotes(subscribe(XAUUSD)).unwrap();
        next_quote(&mut events).await;

        client
            .unsubscribe_quotes(&UnsubscribeQuotes::new(
                InstrumentId::from(XAUUSD),
                None,
                Some(Venue::new(VENUE)),
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            ))
            .unwrap();

        testing::wait_until(&received, |frames| {
            frames
                .iter()
                .any(|(_, f)| f.payload_type == ProtoOaUnsubscribeSpotsReq::TYPE)
        })
        .await;
        let asked: Vec<ProtoOaUnsubscribeSpotsReq> = received_of(&received);
        assert_eq!(asked[0].symbol_id, [XAUUSD_SYMBOL_ID]);
        client.disconnect().await.unwrap();
    }

    fn at(s: &str) -> Timestamp {
        s.parse().unwrap()
    }

    fn tick(at_ms: i64, price: i64) -> Tick {
        Tick { ms: at_ms, price }
    }

    fn request(start: Option<Timestamp>, end: Timestamp, limit: Option<usize>) -> RequestQuotes {
        RequestQuotes::new(
            InstrumentId::from(XAUUSD),
            start,
            Some(end),
            limit.and_then(NonZeroUsize::new),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
        )
    }

    fn prices(quotes: &[QuoteTick]) -> Vec<(u64, String, String)> {
        quotes
            .iter()
            .map(|q| {
                (
                    q.ts_event.as_u64() / 1_000_000,
                    q.bid_price.to_string(),
                    q.ask_price.to_string(),
                )
            })
            .collect()
    }

    fn quote(ms: i64, bid: &str, ask: &str) -> (u64, String, String) {
        (ms.try_into().unwrap(), bid.to_owned(), ask.to_owned())
    }

    fn window_ticks() -> (i64, Vec<Tick>, Vec<Tick>) {
        let s = at("2026-10-01T00:00:00Z").as_millisecond();
        let bids = vec![
            tick(s - 60_000, 400_000_000),
            tick(s + 1_000, 400_010_000),
            tick(s + 3_000, 400_020_000),
        ];
        let asks = vec![tick(s - 30_000, 400_050_000), tick(s + 2_000, 400_060_000)];
        (s, bids, asks)
    }

    #[tokio::test]
    async fn a_quote_request_is_answered_from_the_tick_history_of_its_window() {
        let (s, bids, asks) = window_ticks();
        let (mut client, mut events, _, _tokens) = connected(peer(bids, asks)).await;
        skip_instruments(&mut events).await;
        let asked = request(
            Some(at("2026-10-01T00:00:00Z")),
            at("2026-10-01T01:00:00Z"),
            None,
        );
        let request_id = asked.request_id;

        client.request_quotes(asked).unwrap();

        let response = next_quotes_response(&mut events).await;
        assert_eq!(response.correlation_id, request_id);
        assert_eq!(response.instrument_ids, [InstrumentId::from(XAUUSD)]);
        assert_eq!(
            prices(&response.data),
            [
                quote(s + 1_000, "4000.10", "4000.50"),
                quote(s + 2_000, "4000.10", "4000.60"),
                quote(s + 3_000, "4000.20", "4000.60"),
            ]
        );
        client.disconnect().await.unwrap();
    }

    #[tokio::test]
    async fn a_limit_keeps_the_newest_quotes() {
        let (s, bids, asks) = window_ticks();
        let (mut client, mut events, _, _tokens) = connected(peer(bids, asks)).await;
        skip_instruments(&mut events).await;

        client
            .request_quotes(request(
                Some(at("2026-10-01T00:00:00Z")),
                at("2026-10-01T01:00:00Z"),
                Some(1),
            ))
            .unwrap();

        let response = next_quotes_response(&mut events).await;
        assert_eq!(
            prices(&response.data),
            [quote(s + 3_000, "4000.20", "4000.60")]
        );
        client.disconnect().await.unwrap();
    }

    #[tokio::test]
    async fn a_failed_page_answers_the_quotes_before_it_with_the_failure() {
        let s = at("2026-10-01T00:00:00Z").as_millisecond();
        let bids: Vec<Tick> = (1..=4)
            .map(|k| tick(s + k * 1_000, 400_000_000 + k * 1_000))
            .collect();
        let asks = vec![tick(s - 30_000, 400_050_000), tick(s + 2_000, 400_060_000)];
        let script = move |_, request: &ProtoMessage| {
            if let Some(actions) = accept_auth(request) {
                return actions;
            }

            if request.payload_type == ProtoOaGetTickDataReq::TYPE {
                let asked =
                    ProtoOaGetTickDataReq::decode(request.payload.as_deref().unwrap()).unwrap();

                if asked.from_timestamp == Some(s) && asked.to_timestamp == Some(s + 2_001) {
                    let refused = ProtoOaErrorRes {
                        error_code: "REQUEST_FREQUENCY_EXCEEDED".to_owned(),
                        ..Default::default()
                    };
                    return vec![reply(request, &refused)];
                }
                return vec![reply(request, &tick_answer(&asked, &bids, &asks, 2))];
            }
            peer(vec![], vec![])(0, request)
        };
        let (mut client, mut events, _, _tokens) = connected(script).await;
        skip_instruments(&mut events).await;

        client
            .request_quotes(request(
                Some(at("2026-10-01T00:00:00Z")),
                at("2026-10-01T01:00:00Z"),
                None,
            ))
            .unwrap();

        let envelope = next_envelope(&mut events).await;
        let reason = envelope.failure_reason().expect("no failure reason");
        assert!(reason.contains("REQUEST_FREQUENCY_EXCEEDED"), "{reason}");

        assert_eq!(
            prices(&quotes_of(&envelope).data),
            [
                quote(s + 3_000, "4000.03", "4000.60"),
                quote(s + 4_000, "4000.04", "4000.60"),
            ]
        );
        client.disconnect().await.unwrap();
    }

    fn engine_with(client: CTraderDataClient, dir: &std::path::Path, now: &str) -> DataEngine {
        MessageBus::new(TraderId::from("TRADER-001"), UUID4::new(), None, None)
            .register_message_bus();
        let mut clock = VirtualClock::new();
        clock.advance_time(UnixNanos::from(at(now)), true);
        let mut engine = DataEngine::new(
            Rc::new(RefCell::new(clock)),
            Rc::new(RefCell::new(Cache::default())),
            None,
        );
        let catalog = ParquetDataCatalog::new(dir, None, None, None, None);
        engine.register_catalog(Box::new(catalog), None);
        let client_id = ClientId::from(CLIENT);
        let venue = Venue::new(VENUE);
        engine.register_client(
            DataClientAdapter::new(client_id, Some(venue), false, false, Box::new(client)),
            Some(venue),
        );
        engine
    }

    /// Returns the quotes in the client's answer.
    async fn write_back_request(
        engine: &mut DataEngine,
        events: &mut Events,
        start: &str,
        end: &str,
    ) -> Vec<QuoteTick> {
        let mut asked = request(Some(at(start)), at(end), None);
        asked.params = Some(Params::new(
            [("update_catalog".to_string(), serde_json::json!(true))].into(),
        ));
        let answers: Rc<RefCell<Vec<DataResponseEnvelope>>> = Rc::default();
        let saved = Rc::clone(&answers);
        msgbus::register_response_handler(
            &asked.request_id,
            TypedHandler::from(move |envelope: &DataResponseEnvelope| {
                saved.borrow_mut().push(envelope.clone());
            }),
        );
        engine
            .execute_request(RequestCommand::Quotes(asked))
            .unwrap();
        let envelope = next_envelope(events).await;
        engine.response_envelope(envelope);
        let answers = answers.borrow();
        let [answer] = answers.as_slice() else {
            panic!("{} answers", answers.len())
        };
        assert_eq!(answer.failure_reason(), None);
        quotes_of(answer).data.to_vec()
    }

    #[tokio::test]
    async fn an_answer_written_back_serves_a_later_request_which_asks_the_broker_for_the_gap_only()
    {
        let s = at("2026-10-01T00:00:00Z").as_millisecond();
        let (minute, hour) = (60_000, 3_600_000);
        let bids = vec![
            tick(s + 1_000, 400_010_000),
            tick(s + hour - 1_000, 400_020_000),
            tick(s + hour, 400_030_000),
            tick(s + hour + 30 * minute, 400_040_000),
        ];
        let asks = vec![
            tick(s - 30_000, 400_050_000),
            tick(s + 2_000, 400_060_000),
            tick(s + hour + 30 * minute + 1_000, 400_070_000),
        ];
        let (client, mut events, received, _tokens) = connected(peer(bids, asks)).await;
        skip_instruments(&mut events).await;
        let dir = tempfile::tempdir().unwrap();
        let mut engine = engine_with(client, dir.path(), "2026-10-01T03:00:00Z");

        let first = write_back_request(
            &mut engine,
            &mut events,
            "2026-10-01T00:00:00Z",
            "2026-10-01T01:00:00Z",
        )
        .await;
        let asked_first: Vec<ProtoOaGetTickDataReq> = received_of(&received);

        let second = write_back_request(
            &mut engine,
            &mut events,
            "2026-10-01T00:30:00Z",
            "2026-10-01T02:00:00Z",
        )
        .await;

        assert_eq!(
            prices(&first),
            [
                quote(s + 1_000, "4000.10", "4000.50"),
                quote(s + 2_000, "4000.10", "4000.60"),
                quote(s + hour - 1_000, "4000.20", "4000.60"),
                quote(s + hour, "4000.30", "4000.60"),
            ]
        );

        assert_eq!(
            prices(&second),
            [
                quote(s + hour - 1_000, "4000.20", "4000.60"),
                quote(s + hour, "4000.30", "4000.60"),
                quote(s + hour + 30 * minute, "4000.40", "4000.60"),
                quote(s + hour + 30 * minute + 1_000, "4000.40", "4000.70"),
            ]
        );

        let mut catalog = ParquetDataCatalog::new(dir.path(), None, None, None, None);
        let stored = catalog
            .quotes()
            .identifiers(vec![XAUUSD.to_string()])
            .execute()
            .unwrap();
        let written = [&first[..], &second[2..]].concat();
        assert_eq!(prices(&stored), prices(&written));

        let all: Vec<ProtoOaGetTickDataReq> = received_of(&received);
        let mut windows: Vec<(i64, i64)> = all[asked_first.len()..]
            .iter()
            .map(|r| (r.from_timestamp.unwrap(), r.to_timestamp.unwrap()))
            .collect();
        windows.sort_unstable();
        let gap = (s + hour + 1, s + 2 * hour + 1);
        let before = (gap.0 - 7 * 24 * hour, gap.0);
        assert_eq!(windows, [before, before, gap, gap]);
    }

    fn instrument_request(id: &str) -> RequestInstrument {
        RequestInstrument::new(
            InstrumentId::from(id),
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
        )
    }

    fn instrument_of(envelope: &DataResponseEnvelope) -> InstrumentAny {
        match envelope.response() {
            Some(DataResponse::Instrument(response)) => response.data.clone(),
            other => panic!("not an instrument response: {other:?}"),
        }
    }

    /// Nautilus' regression for a fresh instrument request (`adapters.md`, "Data client").
    #[tokio::test]
    async fn an_instrument_request_answers_ctraders_definition_of_the_moment() {
        let changed = Arc::new(AtomicBool::new(false));
        let since = Arc::clone(&changed);
        let mut answer = peer(vec![], vec![]);
        let script = move |connection, request: &ProtoMessage| {
            if since.load(Ordering::SeqCst) && request.payload_type == ProtoOaSymbolByIdReq::TYPE {
                let mut details = ProtoOaSymbolByIdRes::decode(SYMBOL_BY_ID_RES).unwrap();
                for symbol in &mut details.symbol {
                    if symbol.symbol_id == XAUUSD_SYMBOL_ID {
                        symbol.digits = 3;
                    }
                }
                return vec![reply(request, &details)];
            }
            answer(connection, request)
        };
        let (mut client, mut events, received, _tokens) = connected(script).await;
        skip_instruments(&mut events).await;

        client
            .request_instrument(instrument_request(XAUUSD))
            .unwrap();
        let before = instrument_of(&next_envelope(&mut events).await);
        changed.store(true, Ordering::SeqCst);
        client
            .request_instrument(instrument_request(XAUUSD))
            .unwrap();
        let after = instrument_of(&next_envelope(&mut events).await);

        assert_eq!(before.id(), InstrumentId::from(XAUUSD));
        assert_eq!(before.price_precision(), 2);
        assert_eq!(after.id(), InstrumentId::from(XAUUSD));
        assert_eq!(after.price_precision(), 3);

        let asked: Vec<ProtoOaSymbolByIdReq> = received_of(&received);
        assert_eq!(asked.len(), 3);
        client.disconnect().await.unwrap();
    }

    #[tokio::test]
    async fn an_instrument_request_ctrader_cannot_answer_fails() {
        let (mut client, mut events, _, _tokens) = connected(peer(vec![], vec![])).await;
        skip_instruments(&mut events).await;
        let request = instrument_request("GBPJPY.ACMEFX");
        let request_id = request.request_id;

        client.request_instrument(request).unwrap();

        let DataEvent::RequestFailed(failed) = next_event(&mut events).await else {
            panic!("not a failed request");
        };
        assert_eq!(failed.request_id, request_id);
        assert!(failed.reason.contains("GBPJPY"), "{}", failed.reason);
        assert!(failed.response.is_none());
        client.disconnect().await.unwrap();
    }

    #[tokio::test]
    async fn an_instrument_request_is_answered_with_ctraders_instrument_written_back() {
        let (client, mut events, _, _tokens) = connected(peer(vec![], vec![])).await;
        skip_instruments(&mut events).await;
        let dir = tempfile::tempdir().unwrap();
        let mut engine = engine_with(client, dir.path(), "2026-10-01T03:00:00Z");
        let request = RequestInstrument::new(
            InstrumentId::from(XAUUSD),
            Some(at("2026-10-01T00:00:00Z")),
            Some(at("2026-10-01T01:00:00Z")),
            None,
            UUID4::new(),
            UnixNanos::default(),
            Some(Params::new(
                [("update_catalog".to_string(), serde_json::json!(true))].into(),
            )),
        );

        engine
            .execute_request(RequestCommand::Instrument(request))
            .unwrap();
        let envelope = next_envelope(&mut events).await;
        engine.response_envelope(envelope.clone());

        let Some(DataResponse::Instrument(answer)) = envelope.response() else {
            panic!("not an instrument response");
        };
        assert_eq!(answer.data.id(), InstrumentId::from(XAUUSD));
        let catalog = ParquetDataCatalog::new(dir.path(), None, None, None, None);
        let stored = catalog
            .instruments(Some(&[XAUUSD.to_string()]), None, None)
            .unwrap();
        let [stored] = stored.as_slice() else {
            panic!("{stored:?}");
        };
        assert_eq!(stored.id(), InstrumentId::from(XAUUSD));
        assert_eq!(stored.price_precision(), 2);
    }

    #[tokio::test]
    async fn after_a_reconnect_the_quotes_are_subscribed_again_and_flow() {
        let mut answer = peer(vec![], vec![]);
        let script = move |connection, request: &ProtoMessage| {
            let mut actions = answer(connection, request);
            if connection == 0 && request.payload_type == ProtoOaSubscribeSpotsReq::TYPE {
                actions.push(Action::Close);
            }
            actions
        };
        let (mut client, mut events, received, _tokens) = connected(script).await;
        skip_instruments(&mut events).await;

        client.subscribe_quotes(subscribe(XAUUSD)).unwrap();

        let before = next_quote(&mut events).await;
        let after = next_quote(&mut events).await;
        assert_eq!(before.instrument_id, InstrumentId::from(XAUUSD));
        assert_eq!(after.instrument_id, InstrumentId::from(XAUUSD));
        let again: Vec<Vec<i64>> = received
            .lock()
            .unwrap()
            .iter()
            .filter(|(c, f)| *c == 1 && f.payload_type == ProtoOaSubscribeSpotsReq::TYPE)
            .map(|(_, f)| {
                ProtoOaSubscribeSpotsReq::decode(f.payload.as_deref().unwrap())
                    .unwrap()
                    .symbol_id
            })
            .collect();
        assert_eq!(again, [vec![XAUUSD_SYMBOL_ID]]);
        client.disconnect().await.unwrap();
    }

    #[tokio::test]
    async fn a_token_renewal_in_flight_at_stop_is_saved_by_the_disconnect() {
        let (open, gate) = std::sync::mpsc::channel::<()>();
        let mut answer = peer(vec![], vec![]);
        let (url, received) = testing::start(move |connection, request| {
            if request.payload_type == ProtoOaRefreshTokenReq::TYPE {
                // Opened by the test, or closed by its end
                let _ = gate.recv();
                return vec![testing::renewal_answer(request)];
            }
            answer(connection, request)
        });
        let (tx, _events) = tokio::sync::mpsc::unbounded_channel();
        replace_data_event_sender(tx);
        let (credential, _dir) = testing::credential();
        let mut client = CTraderDataClient::with_endpoint(
            ClientId::from(CLIENT),
            url,
            Venue::new(VENUE),
            credential.clone(),
            vec![InstrumentId::from(XAUUSD)],
            get_atomic_clock_realtime(),
        );
        client.connect().await.unwrap();
        client.session().unwrap().ctrader.renew_token();
        testing::wait_until(&received, |frames| {
            frames
                .iter()
                .any(|(_, f)| f.payload_type == ProtoOaRefreshTokenReq::TYPE)
        })
        .await;

        client.stop().unwrap();
        let (disconnected, ()) = tokio::join!(client.disconnect(), async {
            open.send(()).unwrap();
        });
        disconnected.unwrap();

        assert_eq!(
            testing::stored_access_token(&credential),
            testing::renewed_access(1)
        );
        assert!(client.is_disconnected());
    }

    /// Nothing is asked of cTrader: the disconnect writes every frame queued before it.
    #[tokio::test]
    async fn a_quote_request_without_a_start_is_refused() {
        let (mut client, _events, received, _tokens) = connected(peer(vec![], vec![])).await;

        let err = client
            .request_quotes(request(None, at("2026-10-01T01:00:00Z"), None))
            .unwrap_err();
        client.disconnect().await.unwrap();

        assert!(err.to_string().contains(XAUUSD), "{err}");
        assert!(received_of::<ProtoOaGetTickDataReq>(&received).is_empty());
    }

    #[tokio::test]
    async fn quotes_of_an_instrument_not_loaded_are_refused() {
        let (mut client, _events, received, _tokens) = connected(peer(vec![], vec![])).await;

        let err = client
            .subscribe_quotes(subscribe("GBPUSD.ACMEFX"))
            .unwrap_err();
        client.disconnect().await.unwrap();

        assert!(format!("{err:#}").contains("GBPUSD.ACMEFX"), "{err:#}");
        assert!(received_of::<ProtoOaSubscribeSpotsReq>(&received).is_empty());
    }

    #[tokio::test]
    async fn connect_rolls_back_if_session_loses_readiness_before_connect_returns() {
        let drop_first = Arc::new(AtomicBool::new(true));
        let drop_peer = Arc::clone(&drop_first);
        let auth_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let release_rx = Mutex::new(Some(release_rx));
        let mut answer = peer(vec![], vec![]);
        let (url, _received) = testing::start(move |connection, request| {
            if connection == 0 && drop_peer.load(Ordering::Acquire) {
                if request.payload_type == ProtoOaGetDynamicLeverageByIdReq::TYPE {
                    // Send AccountDisconnectEvent before the final leverage reply so the
                    // handler invalidates auth before `symbols()` resolves.
                    let mut actions = vec![event(
                        &ProtoOaAccountDisconnectEvent {
                            ctid_trader_account_id: ACCOUNT_ID,
                            ..Default::default()
                        },
                        None,
                    )];
                    actions.extend(answer(connection, request));
                    return actions;
                }

                if request.payload_type == ProtoOaAccountAuthReq::TYPE
                    && auth_count.fetch_add(1, Ordering::AcqRel) > 0
                {
                    if let Some(rx) = release_rx.lock().unwrap().take() {
                        let _ = rx.recv();
                    }
                    return vec![Action::Close];
                }
            }
            answer(connection, request)
        });
        let (tx, _events) = tokio::sync::mpsc::unbounded_channel();
        replace_data_event_sender(tx);
        let (credential, _tokens) = testing::credential();
        let mut client = CTraderDataClient::with_endpoint(
            ClientId::from(CLIENT),
            url,
            Venue::new(VENUE),
            credential,
            vec![InstrumentId::from(XAUUSD)],
            get_atomic_clock_realtime(),
        );

        let err = client
            .connect()
            .await
            .expect_err("connect succeeded after session lost readiness");
        assert!(
            client.is_disconnected(),
            "connect left client connected: {err:#}"
        );

        let _ = release_tx.send(());
        drop_first.store(false, Ordering::Release);
        client.connect().await.unwrap();
        assert!(client.is_connected());
        client.disconnect().await.unwrap();
    }

    #[tokio::test]
    async fn repeated_connect_waits_for_recovering_session_then_retry_succeeds() {
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let release_rx = Mutex::new(Some(release_rx));
        let mut answer = peer(vec![], vec![]);
        let script = move |connection, request: &ProtoMessage| {
            if connection == 0 && request.payload_type == ProtoOaSubscribeSpotsReq::TYPE {
                return vec![Action::Close];
            }

            if connection == 1
                && request.payload_type == ProtoOaAccountAuthReq::TYPE
                && let Some(rx) = release_rx.lock().unwrap().take()
            {
                let _ = rx.recv();
            }
            answer(connection, request)
        };
        let (mut client, mut events, received, _tokens) = connected(script).await;
        skip_instruments(&mut events).await;

        client.subscribe_quotes(subscribe(XAUUSD)).unwrap();
        testing::wait_until(&received, |frames| {
            frames
                .iter()
                .any(|(c, f)| *c == 1 && f.payload_type == ProtoOaAccountAuthReq::TYPE)
        })
        .await;

        assert!(
            client.is_disconnected(),
            "client reported connected while session was recovering"
        );

        // Repeated connect times out while recovery is stalled
        tokio::time::pause();
        let timed_out = client.connect().await;
        tokio::time::resume();
        assert!(
            timed_out.is_err(),
            "repeated connect succeeded while session was still recovering"
        );
        assert!(client.is_disconnected());

        // Once recovery completes, a later connect retry waits for it and becomes ready without
        // opening connection 2.
        {
            let retry = client.connect();
            tokio::pin!(retry);
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(
                retry.as_mut().poll(&mut cx).is_pending(),
                "retry did not wait on recovering session"
            );
            release_tx.send(()).unwrap();
            retry.await.unwrap();
        }
        assert!(client.is_connected());
        assert!(
            received.lock().unwrap().iter().all(|(c, _)| *c <= 1),
            "retry tore down recovering session instead of waiting on connection 1"
        );
        client.disconnect().await.unwrap();
    }

    #[tokio::test]
    async fn connect_rebuilds_after_terminal_session_failure() {
        let mut answer = peer(vec![], vec![]);
        let script = move |connection, request: &ProtoMessage| {
            if connection == 0 && request.payload_type == ProtoOaSubscribeSpotsReq::TYPE {
                return vec![Action::Close];
            }

            if connection == 1 && request.payload_type == ProtoOaApplicationAuthReq::TYPE {
                return vec![replay::<ProtoOaErrorRes>(request, APPLICATION_AUTH_REFUSED)];
            }
            answer(connection, request)
        };
        let (mut client, mut events, received, _tokens) = connected(script).await;
        skip_instruments(&mut events).await;

        client.subscribe_quotes(subscribe(XAUUSD)).unwrap();
        testing::wait_until(&received, |frames| {
            frames
                .iter()
                .any(|(c, f)| *c == 1 && f.payload_type == ProtoOaApplicationAuthReq::TYPE)
        })
        .await;
        nautilus_common::testing::wait_until_async(
            || {
                let failed = client.is_disconnected()
                    && client.session.as_ref().is_none_or(|s| !s.is_recovering());
                async move { failed }
            },
            Duration::from_secs(5),
        )
        .await;

        client.connect().await.unwrap();
        assert!(client.is_connected());
        assert!(
            received.lock().unwrap().iter().any(|(c, _)| *c == 2),
            "retry did not rebuild session after terminal auth failure"
        );
        client.disconnect().await.unwrap();
    }
}
