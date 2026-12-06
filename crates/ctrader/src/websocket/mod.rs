//! The cTrader Open API connection. It has an outer client and a handler task that owns Nautilus'
//! `WebSocketClient` (see `handler`).
//!
//! The outer client starts the handler with `SetClient` and waits for the session to authenticate.
//! Authentication is the application, then the account, tracked by Nautilus' `AuthTracker`
//! registered with the transport. The client then sends requests as commands and awaits each
//! response.
//!
//! The handler sends the binary heartbeat and correlates responses by `clientMsgId`. After a
//! reconnect, it authenticates each new session before it serves waiting requests. When cTrader
//! ends the client's session, the handler asks the transport to reconnect
//! (`WebSocketClient::request_reconnect`). Requests in flight at a reconnect fail, because their
//! session is gone.
//!
//! Nautilus reports the socket's state. Given the client's `SocketControl`, the transport tells
//! the node when the socket becomes available and when it is lost (`SocketStateChanged`, under the
//! client's endpoint label). The node's reconnect replaces the transport, as a drop does. A
//! disconnect deregisters it (`live.md`, "Socket transport state").
//!
//! Nautilus' `TaskSlot` holds the handler task. `begin_shutdown` tells it to close, and
//! `disconnect` joins it (`finish_task`). A token renewal in flight is answered and saved first.
//! Time goes through Nautilus' simulation seams (`nautilus_common::live::dst`,
//! `nautilus_core::time`).
//!
//! Nautilus' `SubscriptionState` tracks the spot subscriptions (topics `spot:<symbolId>`). They
//! are sent again after each reconnect (`reset_after_reconnect`).
//!
//! Trade requests go out under the `clientMsgId` their caller chose (`trade`). The caller learns
//! whether the frame was sent. The outcome comes on the trade events (`trade_events`) with that
//! `clientMsgId`, like every execution event and order error of the account.
//!
//! Historical requests wait for a slot of Nautilus' `RateLimiter`, keyed `HISTORICAL_KEY`. The
//! quota is one request every 250 ms, without burst. That stays under cTrader's limit of 5 in any
//! second, even after an idle spell. (A burst of 5 then the refill could send 9 within one
//! second.) One every 200 ms got `BLOCKED_PAYLOAD_TYPE` ("You are being rate limited") on the
//! demo.
//!
//! The caller waits before its command goes to the handler, as Nautilus' `HttpClient` does.
//! Waiting on the transport's keyed quota would hold the handler's loop, and with it trade
//! requests, answers and the heartbeat.
//!
//! A slot counts only while the session is authenticated (`AuthTracker`, invalidated while the
//! handler authenticates the account again on the same connection). The handler holds the requests
//! meanwhile and sends them together once authenticated, faster than the limit.
//!
//! The transport's own heartbeat is off. cTrader counts its `ProtoHeartbeatEvent`, which the
//! transport cannot send (it sends Ping frames or text). The transport's dead-peer timeout is on,
//! against the heartbeats cTrader sends (`DEAD_PEER_TIMEOUT_SECS`).

mod handler;

use std::{
    fmt::Debug,
    sync::{
        Arc,
        atomic::{AtomicU8, AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::Context;
use nautilus_common::live::dst::time::{self, Instant};
use nautilus_live::{
    SocketControl,
    task::{TaskJoinOutcome, TaskSlot, finish_task},
};
use nautilus_network::{
    Message,
    mode::ConnectionMode,
    ratelimiter::{RateLimiter, clock::MonotonicClock, quota::Quota},
    websocket::{
        AuthTracker, EpochMessageHandler, SubscriptionState, WebSocketClient, WebSocketConfig,
        auth::AuthState, split_topic,
    },
};
use ustr::Ustr;

use self::handler::{CTraderWsHandler, HandlerCommand, LOCK_RETRY};
use super::{
    common::messages::{
        CTraderError, Payload, ProtoOaExecutionEvent, ProtoOaOrderErrorEvent, ProtoOaSpotEvent,
        is_historical, open,
    },
    config::CTraderCredential,
};

pub(crate) const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);

/// The time of three heartbeats, after which the transport reconnects (`heartbeat_timeout_secs`).
///
/// cTrader's proxy sends a heartbeat every 30 s on a silent authenticated connection
/// (`ProtoHeartbeatEvent`'s doc gives the event, and Spotware's support on its forum gives the
/// interval). Without this timeout, a silent peer with its TCP connection open would hold the
/// session until requests time out.
const DEAD_PEER_TIMEOUT_SECS: u64 = 90;

pub(crate) const AUTH_TIMEOUT: Duration = Duration::from_secs(30);

const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

const HISTORICAL_KEY: &str = "historical";

// cTrader allows 5 historical requests a second
const HISTORICAL_PERIOD: Duration = Duration::from_millis(250);

/// Allows time for the answer of a token renewal in flight, up to `AUTH_TIMEOUT`.
const DISCONNECT_TIMEOUT: Duration = Duration::from_secs(40);

const ABORT_TIMEOUT: Duration = Duration::from_secs(2);

// Topics are `spot:<symbolId>`
const SPOT_CHANNEL: &str = "spot";

const TOPIC_DELIMITER: char = ':';

fn spot_topic(symbol_id: i64) -> String {
    format!("{SPOT_CHANNEL}{TOPIC_DELIMITER}{symbol_id}")
}

fn spot_subscribed(subscriptions: &SubscriptionState, symbol_id: i64) -> bool {
    subscriptions.is_subscribed(
        &Ustr::from(SPOT_CHANNEL),
        &Ustr::from(&symbol_id.to_string()),
    )
}

fn spot_symbol(topic: &str) -> i64 {
    split_topic(topic, TOPIC_DELIMITER)
        .1
        .and_then(|symbol| symbol.parse().ok())
        .expect("a spot topic holds a symbol id")
}

/// The spot events of the subscribed symbols.
pub type SpotEvents = tokio::sync::mpsc::UnboundedReceiver<ProtoOaSpotEvent>;

pub(crate) type TradeEvents = tokio::sync::mpsc::UnboundedReceiver<TradeEvent>;

/// A trade event and its `clientMsgId`.
///
/// The `clientMsgId` is the trade request's when the event answers one.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TradeEvent {
    pub(crate) client_msg_id: Option<String>,
    pub(crate) message: TradeMessage,
}

#[derive(Debug, Clone, PartialEq)]
#[expect(
    clippy::large_enum_variant,
    reason = "each event goes through the channel once, to the one listener"
)]
pub(crate) enum TradeMessage {
    /// An order accepted, filled, replaced, cancelled, expired or rejected, or a position changed.
    Execution(ProtoOaExecutionEvent),
    OrderError(ProtoOaOrderErrorEvent),
    /// An error answer to a trade request (`ProtoOAErrorRes`, or the proxy's `ProtoErrorRes`).
    Refused {
        code: String,
        description: Option<String>,
    },
}

/// Reports a trade request's send: `Ok` once the frame is written, an error if it never was.
pub(crate) type TradeSent = tokio::sync::oneshot::Receiver<Result<(), CTraderError>>;

pub(super) struct CTraderWebSocketClient {
    cmd_tx: tokio::sync::mpsc::UnboundedSender<HandlerCommand>,
    handler: TaskSlot<()>,
    connection_mode: Arc<AtomicU8>,
    connection_epoch: Arc<AtomicU64>,
    ready_epoch: Arc<AtomicU64>,
    subscriptions: SubscriptionState,
    auth: AuthTracker,
    historical: RateLimiter<Ustr, MonotonicClock>,
    /// Set if a node's client owns the session.
    socket: Option<SocketControl>,
}

impl Debug for CTraderWebSocketClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(CTraderWebSocketClient))
            .field("confirmed_spots", &self.subscriptions.len())
            .finish_non_exhaustive()
    }
}

impl CTraderWebSocketClient {
    /// Connects to `url` and authenticates with the token file's pair.
    ///
    /// The pair is seeded from `credential` the first time, and renewed first if due. `socket`
    /// belongs to a node's client. It reports the socket's state and takes the node's reconnect.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The token file cannot be read or written.
    /// - The connection fails.
    /// - An authentication or the renewal is refused, naming its code, never a credential.
    /// - No answer comes within `AUTH_TIMEOUT`.
    pub(super) async fn connect(
        url: &str,
        credential: CTraderCredential,
        socket: Option<SocketControl>,
    ) -> anyhow::Result<(Self, SpotEvents)> {
        // While another session renews the pair, this one awaits the new pair
        let tokens = loop {
            if let Some(tokens) = credential.tokens().try_load()? {
                break tokens;
            }
            time::sleep(LOCK_RETRY).await;
        };
        let (raw_tx, raw_rx) = tokio::sync::mpsc::unbounded_channel::<(u64, Message)>();
        let message_handler: EpochMessageHandler = Arc::new(move |epoch, message| {
            // The receiver is gone only once the handler has stopped
            let _ = raw_tx.send((epoch, message));
        });
        let config = WebSocketConfig::builder()
            .url(url.to_owned())
            .heartbeat_timeout_secs(DEAD_PEER_TIMEOUT_SECS)
            .build()
            .context("the cTrader WebSocket config")?;
        let historical = Quota::with_period(HISTORICAL_PERIOD)
            .context("the historical request period is zero")?;
        let historical =
            RateLimiter::new_with_quota(None, vec![(Ustr::from(HISTORICAL_KEY), historical)]);
        let client = WebSocketClient::epoch_builder()
            .config(config)
            .epoch_handler(message_handler)
            .maybe_state_sink(socket.as_ref().map(SocketControl::sink))
            .connect()
            .await
            .with_context(|| format!("connecting to cTrader at {url}"))?;
        let reconnect = client.reconnect_handle();
        let connection_mode = client.connection_mode_atomic();
        let connection_epoch = client.connection_epoch_atomic();
        let ready_epoch = Arc::new(AtomicU64::new(u64::MAX));

        // The transport invalidates the authentication when the connection drops and fails it once
        // closed, while its reconnect buffer waits for it, and the handler's frames, which are
        // bound to their connection, never go through it.
        let auth = AuthTracker::new();
        client.set_auth_tracker(auth.clone(), true);
        let subscriptions = SubscriptionState::new(TOPIC_DELIMITER);
        let authenticated = auth.begin();
        let (cmd_tx, cmd_rx) = tokio::sync::mpsc::unbounded_channel();
        cmd_tx
            .send(HandlerCommand::SetClient(client))
            .ok()
            .context("the cTrader handler is gone")?;
        let (spot_tx, spot_rx) = tokio::sync::mpsc::unbounded_channel();
        let handler = CTraderWsHandler::new(
            credential,
            tokens,
            auth.clone(),
            Arc::clone(&ready_epoch),
            subscriptions.clone(),
            cmd_rx,
            raw_rx,
            spot_tx,
        );
        let mut handler_task = TaskSlot::new();
        handler_task
            .spawn(handler.run())
            .map_err(|e| anyhow::anyhow!("starting the cTrader handler: {e}"))?;

        if let Some(socket) = &socket {
            socket.register(move || reconnect.request_reconnect());
        }
        let connected = Self {
            cmd_tx,
            handler: handler_task,
            connection_mode,
            connection_epoch,
            ready_epoch,
            subscriptions,
            auth: auth.clone(),
            historical,
            socket,
        };

        let deadline = Instant::now() + AUTH_TIMEOUT;

        match auth
            .wait_for_result::<String>(AUTH_TIMEOUT, authenticated)
            .await
        {
            Ok(()) => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if let Err(e) = connected.wait_until_ready(remaining).await {
                    connected.disconnect().await;
                    return Err(e.context("cTrader session lost readiness during connect"));
                }
                Ok((connected, spot_rx))
            }
            Err(reason) => {
                connected.disconnect().await;
                anyhow::bail!("authenticating on cTrader: {reason}")
            }
        }
    }

    fn is_handler_alive(&self) -> bool {
        !self.cmd_tx.is_closed() && self.handler.as_ref().is_some_and(|h| !h.is_finished())
    }

    /// Returns whether the handler is running, the transport is active, and the current connection
    /// epoch is authenticated.
    pub(crate) fn is_ready(&self) -> bool {
        self.is_handler_alive()
            && ConnectionMode::from_atomic(&self.connection_mode).is_active()
            && self.auth.is_authenticated()
            && self.ready_epoch.load(Ordering::Acquire)
                == self.connection_epoch.load(Ordering::Acquire)
    }

    /// Returns whether the session is live and recovering (reconnecting, renewing its token, or
    /// authenticating again).
    pub(crate) fn is_recovering(&self) -> bool {
        if !self.is_handler_alive() || self.is_ready() {
            return false;
        }
        let mode = ConnectionMode::from_atomic(&self.connection_mode);
        !mode.is_disconnect() && !mode.is_closed() && self.auth.auth_state() != AuthState::Failed
    }

    /// Waits for a recovering session to become ready within `timeout`.
    ///
    /// # Errors
    ///
    /// Returns an error if the session stops recovering (fails or closes) or does not become ready
    /// within `timeout`.
    pub(crate) async fn wait_until_ready(&self, timeout: Duration) -> anyhow::Result<()> {
        let deadline = Instant::now() + timeout;

        loop {
            if self.is_ready() {
                return Ok(());
            }

            if !self.is_recovering() {
                anyhow::bail!("cTrader session stopped while recovering");
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                anyhow::bail!("cTrader session did not recover within {timeout:?}");
            }

            if self.auth.is_authenticated() {
                // Transport transitioned to reconnect or a newer epoch before the handler
                // invalidated auth; recheck briefly.
                time::sleep(remaining.min(Duration::from_millis(10))).await;
            } else {
                let _ = self.auth.wait_for_authenticated(remaining).await;
            }
        }
    }

    /// Sends `request` and awaits its response.
    ///
    /// A historical request goes out once its slot comes.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The answer is an error response, which it passes on.
    /// - The session cannot serve requests.
    /// - The connection is lost first.
    /// - No response comes within `REQUEST_TIMEOUT`.
    pub(super) async fn request<Req: Payload, Res: Payload>(
        &self,
        request: &Req,
    ) -> Result<Res, CTraderError> {
        let answered = async {
            if is_historical(Req::TYPE) {
                self.historical_slot().await;
            }
            let (reply, response) = tokio::sync::oneshot::channel();
            self.cmd_tx
                .send(HandlerCommand::Request {
                    payload_type: Req::TYPE,
                    payload: request.encode_to_vec(),
                    reply,
                })
                .map_err(|_| CTraderError::ConnectionLost)?;
            response.await.map_err(|_| CTraderError::ConnectionLost)?
        };
        let envelope = time::timeout(REQUEST_TIMEOUT, answered)
            .await
            .map_err(|_| CTraderError::Timeout)??;
        open(&envelope)
    }

    /// Takes a historical slot.
    ///
    /// A slot taken while the session authenticates again is spent. A failed session takes none.
    async fn historical_slot(&self) {
        let keys = [Ustr::from(HISTORICAL_KEY)];
        while self.auth.wait_for_authenticated(REQUEST_TIMEOUT).await {
            self.historical.await_keys_ready(Some(&keys)).await;

            if self.auth.is_authenticated() {
                return;
            }
        }
    }

    /// Subscribes to the spot events of `symbol_id`, with timestamps, for the rest of the session.
    ///
    /// cTrader's answer comes after this returns. A refusal is logged and marks the subscription
    /// failed, kept for the next connection.
    ///
    /// # Errors
    ///
    /// Returns an error if the connection is closed.
    pub(super) fn subscribe_spots(&self, symbol_id: i64) -> Result<(), CTraderError> {
        self.cmd_tx
            .send(HandlerCommand::SubscribeSpots(symbol_id))
            .map_err(|_| CTraderError::ConnectionLost)
    }

    /// Ends the spot subscription of `symbol_id`, if any.
    ///
    /// cTrader may still send a few spot events.
    ///
    /// # Errors
    ///
    /// Returns an error if the connection is closed.
    pub(super) fn unsubscribe_spots(&self, symbol_id: i64) -> Result<(), CTraderError> {
        self.cmd_tx
            .send(HandlerCommand::UnsubscribeSpots(symbol_id))
            .map_err(|_| CTraderError::ConnectionLost)
    }

    /// Sends `request` under `client_msg_id` once the session is ready.
    pub(super) fn trade<Req: Payload>(&self, request: &Req, client_msg_id: String) -> TradeSent {
        let (sent, sending) = tokio::sync::oneshot::channel();
        let command = HandlerCommand::Trade {
            payload_type: Req::TYPE,
            payload: request.encode_to_vec(),
            client_msg_id,
            sent,
        };

        if let Err(tokio::sync::mpsc::error::SendError(HandlerCommand::Trade { sent, .. })) =
            self.cmd_tx.send(command)
        {
            let _ = sent.send(Err(CTraderError::ConnectionLost));
        }
        sending
    }

    ///
    /// # Errors
    ///
    /// Returns an error if the connection is closed.
    pub(super) fn trade_events(&self) -> Result<TradeEvents, CTraderError> {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        self.cmd_tx
            .send(HandlerCommand::TradeEvents(tx))
            .map_err(|_| CTraderError::ConnectionLost)?;
        Ok(rx)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn renew_token(&self) {
        let _ = self.cmd_tx.send(HandlerCommand::RenewToken);
    }

    /// Asks the handler to close once a token renewal in flight is saved or `AUTH_TIMEOUT` has
    /// passed.
    pub(super) fn begin_shutdown(&self) {
        // The handler is gone once it has stopped
        let _ = self.cmd_tx.send(HandlerCommand::Disconnect);
    }

    /// Joins the handler within `DISCONNECT_TIMEOUT`, then aborts it.
    pub(super) async fn disconnect(mut self) {
        self.begin_shutdown();

        match finish_task(&mut self.handler, DISCONNECT_TIMEOUT, ABORT_TIMEOUT).await {
            None | Some(TaskJoinOutcome::Completed(())) => {}
            Some(TaskJoinOutcome::Aborted) => {
                log::warn!("the cTrader handler did not stop in time: aborted");
            }
            Some(TaskJoinOutcome::Failed(e)) => log::error!("the cTrader handler failed: {e}"),
            Some(TaskJoinOutcome::Incomplete) => {
                log::error!("the cTrader handler did not stop after its abort");
            }
        }

        if let Some(socket) = &self.socket {
            socket.deregister();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use jiff::Timestamp;
    use nautilus_common::testing::wait_until_async;
    use prost::Message as _;
    use rstest::rstest;

    use super::*;
    use crate::{
        common::{
            messages::{
                ProtoHeartbeatEvent, ProtoMessage, ProtoOaAccountAuthReq,
                ProtoOaAccountDisconnectEvent, ProtoOaApplicationAuthReq,
                ProtoOaClientDisconnectEvent, ProtoOaErrorRes, ProtoOaGetTickDataReq,
                ProtoOaGetTickDataRes, ProtoOaQuoteType, ProtoOaRefreshTokenReq,
                ProtoOaRefreshTokenRes, ProtoOaSpotEvent, ProtoOaSubscribeSpotsReq,
                ProtoOaSubscribeSpotsRes, ProtoOaSymbol, ProtoOaSymbolByIdReq,
                ProtoOaSymbolByIdRes, ProtoOaUnsubscribeSpotsReq, ProtoOaUnsubscribeSpotsRes,
            },
            token::{RENEW_BEFORE, TokenStore},
        },
        testing::{
            self, ACCESS_TOKEN, ACCOUNT_AUTH_TOKEN_INVALID, ACCOUNT_ID, APPLICATION_AUTH_REFUSED,
            Action, EXPIRES_IN, REFRESH_TOKEN, Received, SYMBOL_BY_ID_UNKNOWN, SharedVenue,
            TokenVenue, accept_auth, credential_expiring, renewed_access, replay, reply,
            token_peer,
        },
    };

    const PLAYGROUND: [&str; 5] = [
        "openapi.ctrader.com",
        "ACME_ACCESS_TOKEN",
        "ACME_REFRESH_TOKEN",
        "acme.env",
        "the ACME guide",
    ];

    async fn connect(
        url: &str,
        credential: CTraderCredential,
    ) -> anyhow::Result<CTraderWebSocketClient> {
        let (client, _) = CTraderWebSocketClient::connect(url, credential, None).await?;
        Ok(client)
    }

    fn decode<M: Payload>(frame: &ProtoMessage) -> M {
        assert_eq!(frame.payload_type, M::TYPE);
        M::decode(frame.payload.as_deref().unwrap_or_default()).unwrap()
    }

    fn symbols_peer(connection: usize, request: &ProtoMessage) -> Vec<Action> {
        let _ = connection;

        if let Some(actions) = accept_auth(request) {
            return actions;
        }
        let asked: ProtoOaSymbolByIdReq = decode(request);
        vec![reply(request, &symbols(&asked.symbol_id))]
    }

    fn symbols(ids: &[i64]) -> ProtoOaSymbolByIdRes {
        ProtoOaSymbolByIdRes {
            ctid_trader_account_id: ACCOUNT_ID,
            symbol: ids
                .iter()
                .map(|&symbol_id| ProtoOaSymbol {
                    symbol_id,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }

    fn symbol_request(id: i64) -> ProtoOaSymbolByIdReq {
        ProtoOaSymbolByIdReq {
            ctid_trader_account_id: ACCOUNT_ID,
            symbol_id: vec![id],
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn the_session_authenticates_the_application_then_the_account() {
        let (url, received) = testing::start(symbols_peer);

        let (credential, _tokens) = testing::credential();
        let client = connect(&url, credential).await.unwrap();

        let frames = received.lock().unwrap().clone();
        assert_eq!(frames.len(), 2, "{frames:?}");
        let application: ProtoOaApplicationAuthReq = decode(&frames[0].1);
        assert_eq!(application.client_id, "12345_clientIdValue");
        assert_eq!(application.client_secret, "clientSecretValue");
        let account: ProtoOaAccountAuthReq = decode(&frames[1].1);
        assert_eq!(account.ctid_trader_account_id, ACCOUNT_ID);
        assert_eq!(account.access_token, "accessTokenValue");
        assert_ne!(frames[0].1.client_msg_id, frames[1].1.client_msg_id);
        client.disconnect().await;
    }

    #[tokio::test]
    async fn the_heartbeat_is_a_binary_heartbeat_event() {
        let (url, received) = testing::start(symbols_peer);
        let (credential, _tokens) = testing::credential();
        let client = connect(&url, credential).await.unwrap();
        let heartbeats = || {
            received
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, f)| f.payload_type == ProtoHeartbeatEvent::TYPE)
                .count()
        };

        wait_until_async(|| async { heartbeats() >= 2 }, 3 * HEARTBEAT_INTERVAL).await;

        let frames = received.lock().unwrap().clone();

        let heartbeat = frames
            .iter()
            .map(|(_, f)| f)
            .find(|f| f.payload_type == 51)
            .unwrap();
        assert_eq!(heartbeat.client_msg_id, None);
        assert_eq!(
            decode::<ProtoHeartbeatEvent>(heartbeat),
            ProtoHeartbeatEvent::default()
        );
        client.disconnect().await;
    }

    #[tokio::test]
    async fn each_request_gets_its_own_response_whatever_their_order() {
        let held = Arc::new(Mutex::new(None::<ProtoMessage>));
        let (url, _) = testing::start(move |_, request| {
            if let Some(actions) = accept_auth(request) {
                return actions;
            }
            let mut held = held.lock().unwrap();
            let Some(first) = held.take() else {
                *held = Some(request.clone());
                return vec![];
            };
            let answer =
                |r: &ProtoMessage| reply(r, &symbols(&decode::<ProtoOaSymbolByIdReq>(r).symbol_id));
            vec![answer(request), answer(&first)]
        });
        let (credential, _tokens) = testing::credential();
        let client = connect(&url, credential).await.unwrap();

        let (first, second) = (symbol_request(1), symbol_request(2));
        let (one, two) = tokio::join!(
            client.request::<_, ProtoOaSymbolByIdRes>(&first),
            client.request::<_, ProtoOaSymbolByIdRes>(&second),
        );

        assert_eq!(one.unwrap(), symbols(&[1]));
        assert_eq!(two.unwrap(), symbols(&[2]));
        client.disconnect().await;
    }

    #[tokio::test]
    async fn a_venue_error_answers_its_request() {
        let (url, _) = testing::start(|_, request| {
            accept_auth(request)
                .unwrap_or_else(|| vec![replay::<ProtoOaErrorRes>(request, SYMBOL_BY_ID_UNKNOWN)])
        });
        let (credential, _tokens) = testing::credential();
        let client = connect(&url, credential).await.unwrap();

        let error = client
            .request::<_, ProtoOaSymbolByIdRes>(&symbol_request(987_654_321))
            .await
            .unwrap_err();

        assert_eq!(
            error,
            CTraderError::Venue {
                code: "SYMBOL_NOT_FOUND".to_owned(),
                description: Some("No symbols with requested ID".to_owned()),
            }
        );
        client.disconnect().await;
    }

    #[tokio::test]
    async fn a_token_refused_even_renewed_fails_naming_the_code_and_the_playground() {
        let (url, received) = testing::start(|_, request| match request.payload_type {
            t if t == ProtoOaAccountAuthReq::TYPE => vec![replay::<ProtoOaErrorRes>(
                request,
                ACCOUNT_AUTH_TOKEN_INVALID,
            )],
            t if t == ProtoOaRefreshTokenReq::TYPE => {
                let renewed = ProtoOaRefreshTokenRes {
                    access_token: "renewedAccessValue".to_owned(),
                    token_type: "bearer".to_owned(),
                    expires_in: EXPIRES_IN,
                    refresh_token: "renewedRefreshValue".to_owned(),
                    ..Default::default()
                };
                vec![reply(request, &renewed)]
            }
            _ => accept_auth(request).unwrap_or_default(),
        });

        let (credential, _tokens) = testing::credential();
        let err = connect(&url, credential).await.unwrap_err();

        let err = format!("{err:#} {err:?}");
        for fact in ["account", "CH_ACCESS_TOKEN_INVALID"]
            .iter()
            .chain(&PLAYGROUND)
        {
            assert!(err.contains(fact), "{fact}: {err}");
        }

        for secret in [
            ACCESS_TOKEN,
            REFRESH_TOKEN,
            "renewedAccessValue",
            "renewedRefreshValue",
            "clientSecretValue",
            "12345_clientIdValue",
            "1000001",
        ] {
            assert!(!err.contains(secret), "{err}");
        }
        assert_eq!(
            payload_types(&received, 0),
            [2100, 2102, 2173, 2102],
            "renewed once"
        );
    }

    #[tokio::test]
    async fn a_refused_application_fails_before_any_account_auth() {
        let (url, received) = testing::start(|_, request| {
            vec![replay::<ProtoOaErrorRes>(request, APPLICATION_AUTH_REFUSED)]
        });

        let (credential, _tokens) = testing::credential();
        let err = connect(&url, credential).await.unwrap_err();

        let err = format!("{err:#}");
        for fact in [
            "CH_CLIENT_AUTH_FAILURE",
            "ACME_CLIENT_ID",
            "ACME_CLIENT_SECRET",
        ] {
            assert!(err.contains(fact), "{fact}: {err}");
        }
        let frames = received.lock().unwrap().clone();
        assert!(
            frames
                .iter()
                .all(|(_, f)| f.payload_type == ProtoOaApplicationAuthReq::TYPE),
            "{frames:?}"
        );
    }

    #[tokio::test]
    async fn malformed_and_unknown_frames_are_skipped() {
        let (url, _) = testing::start(|_, request| {
            accept_auth(request).unwrap_or_else(|| {
                let unknown = ProtoMessage {
                    payload_type: 9999,
                    payload: Some(vec![1, 2, 3]),
                    client_msg_id: None,
                };
                let asked: ProtoOaSymbolByIdReq = decode(request);
                vec![
                    Action::Send(vec![0xff, 0xff, 0xff]),
                    Action::Send(unknown.encode_to_vec()),
                    reply(request, &symbols(&asked.symbol_id)),
                ]
            })
        });
        let (credential, _tokens) = testing::credential();
        let client = connect(&url, credential).await.unwrap();

        let response = client
            .request::<_, ProtoOaSymbolByIdRes>(&symbol_request(7))
            .await;

        assert_eq!(response, Ok(symbols(&[7])));
        client.disconnect().await;
    }

    #[tokio::test]
    async fn after_a_reconnect_the_session_authenticates_again() {
        let (url, received) = testing::start(|connection, request| {
            let actions = accept_auth(request);
            match (connection, actions) {
                (0, Some(mut actions)) if request.payload_type == ProtoOaAccountAuthReq::TYPE => {
                    actions.push(Action::Close);
                    actions
                }
                (_, Some(actions)) => actions,
                (_, None) => symbols_peer(connection, request),
            }
        });
        let (credential, _tokens) = testing::credential();
        let client = connect(&url, credential).await.unwrap();
        testing::wait_until(&received, |frames| {
            frames
                .iter()
                .any(|(c, f)| *c == 1 && f.payload_type == ProtoOaAccountAuthReq::TYPE)
        })
        .await;

        let response = client
            .request::<_, ProtoOaSymbolByIdRes>(&symbol_request(3))
            .await;

        assert_eq!(response, Ok(symbols(&[3])));
        let frames = received.lock().unwrap().clone();
        let second: Vec<u32> = frames
            .iter()
            .filter(|(c, f)| *c == 1 && f.payload_type != ProtoHeartbeatEvent::TYPE)
            .map(|(_, f)| f.payload_type)
            .collect();
        assert_eq!(second, [2100, 2102, 2116]);
        client.disconnect().await;
    }

    fn tick_request() -> ProtoOaGetTickDataReq {
        ProtoOaGetTickDataReq {
            ctid_trader_account_id: ACCOUNT_ID,
            symbol_id: 41,
            r#type: ProtoOaQuoteType::Bid as i32,
            from_timestamp: Some(0),
            to_timestamp: Some(1),
            ..Default::default()
        }
    }

    /// Seven requests take six gaps wider than 200 ms (one every 200 ms was refused on the demo).
    /// That is above 1.2 s, with a margin for round trips.
    const SEVEN_HISTORICAL: Duration = Duration::from_millis(1250);

    #[tokio::test]
    async fn tick_requests_reach_ctrader_at_most_five_a_second() {
        let (url, _) = testing::start(|_, request| {
            if let Some(actions) = accept_auth(request) {
                return actions;
            }
            vec![reply(request, &ProtoOaGetTickDataRes::default())]
        });
        let (credential, _tokens) = testing::credential();
        let client = connect(&url, credential).await.unwrap();
        let request = tick_request();
        let start = std::time::Instant::now();

        let answers = futures::future::join_all(
            (0..7).map(|_| client.request::<_, ProtoOaGetTickDataRes>(&request)),
        )
        .await;

        let elapsed = start.elapsed();
        assert!(answers.iter().all(Result::is_ok), "{answers:?}");
        assert!(
            elapsed >= SEVEN_HISTORICAL,
            "7 tick requests in {elapsed:?}"
        );
        client.disconnect().await;
    }

    #[tokio::test]
    async fn other_requests_are_not_held_to_the_historical_limit() {
        let (url, _) = testing::start(symbols_peer);
        let (credential, _tokens) = testing::credential();
        let client = connect(&url, credential).await.unwrap();
        let requests: Vec<_> = (0..7).map(symbol_request).collect();
        let start = std::time::Instant::now();

        let answers = futures::future::join_all(
            requests
                .iter()
                .map(|request| client.request::<_, ProtoOaSymbolByIdRes>(request)),
        )
        .await;

        let elapsed = start.elapsed();
        assert!(answers.iter().all(Result::is_ok), "{answers:?}");
        assert!(
            elapsed < SEVEN_HISTORICAL,
            "7 symbol requests in {elapsed:?}"
        );
        client.disconnect().await;
    }

    #[tokio::test]
    async fn tick_requests_held_by_a_renewal_reach_ctrader_at_most_five_a_second() {
        let arrivals = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&arrivals);
        let peer = token_peer(TokenVenue::new(), move |_, request| {
            log.lock().unwrap().push(std::time::Instant::now());
            vec![reply(request, &ProtoOaGetTickDataRes::default())]
        });
        let (url, _) = testing::start(slow_renewal(Duration::from_millis(1100), peer));
        let (credential, _tokens) = testing::credential();
        let client = connect(&url, credential).await.unwrap();
        let request = tick_request();

        let answers = {
            let mut ticks = std::pin::pin!(futures::future::join_all(
                (0..7).map(|_| client.request::<_, ProtoOaGetTickDataRes>(&request)),
            ));

            assert!(futures::poll!(ticks.as_mut()).is_pending());
            client.renew_token();
            ticks.await
        };

        assert!(answers.iter().all(Result::is_ok), "{answers:?}");
        let arrivals = arrivals.lock().unwrap().clone();
        assert_eq!(arrivals.len(), 7);
        for six in arrivals.windows(6) {
            let span = six[5] - six[0];
            assert!(
                span >= Duration::from_millis(900),
                "6 tick requests within {span:?}"
            );
        }
        client.disconnect().await;
    }

    #[tokio::test]
    async fn a_trade_request_does_not_wait_behind_a_tick_request_held_at_the_limit() {
        use crate::common::messages::ProtoOaNewOrderReq;
        let (url, received) = testing::start(|_, request| {
            if let Some(actions) = accept_auth(request) {
                return actions;
            }

            if request.payload_type == ProtoOaGetTickDataReq::TYPE {
                return vec![reply(request, &ProtoOaGetTickDataRes::default())];
            }
            Vec::new()
        });
        let (credential, _tokens) = testing::credential();
        let client = connect(&url, credential).await.unwrap();
        let request = tick_request();
        let order = ProtoOaNewOrderReq {
            ctid_trader_account_id: ACCOUNT_ID,
            volume: 100,
            ..Default::default()
        };

        let (sent, answers) = {
            let mut ticks = std::pin::pin!(futures::future::join_all(
                (0..2).map(|_| client.request::<_, ProtoOaGetTickDataRes>(&request)),
            ));

            assert!(futures::poll!(ticks.as_mut()).is_pending());
            let sent = client.trade(&order, "N:O-1".to_owned()).await;
            (sent, ticks.await)
        };

        assert_eq!(sent, Ok(Ok(())));
        assert!(answers.iter().all(Result::is_ok), "{answers:?}");
        let tick = ProtoOaGetTickDataReq::TYPE;
        assert_eq!(
            payload_types(&received, 0)[2..],
            [tick, ProtoOaNewOrderReq::TYPE, tick]
        );
        client.disconnect().await;
    }

    /// Connection 0 answers the first request after the auth with a synthetic end of the client's
    /// session, and keeps the socket open.
    fn ending_peer(connection: usize, request: &ProtoMessage) -> Vec<Action> {
        if connection > 0 {
            return symbols_peer(connection, request);
        }
        accept_auth(request).unwrap_or_else(|| {
            let event = ProtoOaClientDisconnectEvent {
                reason: Some("Server maintenance".to_owned()),
                ..Default::default()
            };
            vec![Action::Send(crate::common::messages::frame(&event, None))]
        })
    }

    #[tokio::test]
    async fn once_ctrader_ends_the_session_the_client_reconnects_and_authenticates_again() {
        let (url, received) = testing::start(ending_peer);
        let (credential, _tokens) = testing::credential();
        let client = connect(&url, credential).await.unwrap();

        let in_flight = client
            .request::<_, ProtoOaSymbolByIdRes>(&symbol_request(1))
            .await;
        let next = client
            .request::<_, ProtoOaSymbolByIdRes>(&symbol_request(2))
            .await;

        assert_eq!(in_flight, Err(CTraderError::ConnectionLost));
        assert_eq!(next, Ok(symbols(&[2])));
        assert_eq!(
            payload_types(&received, 1),
            [
                ProtoOaApplicationAuthReq::TYPE,
                ProtoOaAccountAuthReq::TYPE,
                ProtoOaSymbolByIdReq::TYPE
            ]
        );
        client.disconnect().await;
    }

    /// The order's events carry the request's `clientMsgId`, as on the demo (2026-10-26).
    #[tokio::test]
    async fn a_trade_request_goes_under_its_id_and_its_answers_come_as_trade_events() {
        use crate::common::messages::{
            ProtoOaExecutionEvent, ProtoOaExecutionType, ProtoOaNewOrderReq, ProtoOaOrderErrorEvent,
        };
        let accepted = ProtoOaExecutionEvent {
            ctid_trader_account_id: ACCOUNT_ID,
            execution_type: ProtoOaExecutionType::OrderAccepted as i32,
            ..Default::default()
        };
        let error = ProtoOaOrderErrorEvent {
            ctid_trader_account_id: ACCOUNT_ID,
            error_code: "TRADING_BAD_VOLUME".to_owned(),
            ..Default::default()
        };
        let (answer, other) = (accepted.clone(), error.clone());
        let (url, received) = testing::start(move |_, request| {
            accept_auth(request).unwrap_or_else(|| {
                vec![
                    reply(request, &answer),
                    Action::Send(crate::common::messages::frame(&other, None)),
                ]
            })
        });
        let (credential, _tokens) = testing::credential();
        let client = connect(&url, credential).await.unwrap();
        let mut trades = client.trade_events().unwrap();
        let order = ProtoOaNewOrderReq {
            ctid_trader_account_id: ACCOUNT_ID,
            volume: 100,
            ..Default::default()
        };

        let sent = client.trade(&order, "N:O-1".to_owned()).await;

        assert_eq!(sent, Ok(Ok(())));
        let first = tokio::time::timeout(Duration::from_secs(10), trades.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            first,
            TradeEvent {
                client_msg_id: Some("N:O-1".to_owned()),
                message: TradeMessage::Execution(accepted),
            }
        );
        let frames = received.lock().unwrap().clone();
        let request = frames
            .iter()
            .map(|(_, f)| f)
            .find(|f| f.payload_type == ProtoOaNewOrderReq::TYPE)
            .unwrap();
        assert_eq!(request.client_msg_id.as_deref(), Some("N:O-1"));
        assert_eq!(decode::<ProtoOaNewOrderReq>(request), order);
        let event = tokio::time::timeout(Duration::from_secs(10), trades.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            event,
            TradeEvent {
                client_msg_id: None,
                message: TradeMessage::OrderError(error),
            }
        );
        client.disconnect().await;
    }

    #[tokio::test]
    async fn a_trade_request_once_ctrader_ended_the_session_goes_out_on_the_next_one() {
        let (url, received) = testing::start(ending_peer);
        let (credential, _tokens) = testing::credential();
        let client = connect(&url, credential).await.unwrap();
        let _ = client
            .request::<_, ProtoOaSymbolByIdRes>(&symbol_request(1))
            .await;

        let sent = client
            .trade(
                &crate::common::messages::ProtoOaCancelOrderReq::default(),
                "X:O-1".to_owned(),
            )
            .await;

        assert!(matches!(sent, Ok(Ok(()))), "{sent:?}");
        testing::wait_until(&received, |frames| {
            frames.iter().any(|(c, f)| {
                *c == 1
                    && f.payload_type == crate::common::messages::ProtoOaCancelOrderReq::TYPE
                    && f.client_msg_id.as_deref() == Some("X:O-1")
            })
        })
        .await;
        client.disconnect().await;
    }

    #[tokio::test]
    async fn a_trade_request_during_a_reconnect_goes_out_once_authenticated_again() {
        use crate::common::messages::ProtoOaNewOrderReq;
        let (seen, mut reconnecting) = tokio::sync::mpsc::unbounded_channel();
        let (url, received) = testing::start_delayed(
            move |connection| {
                if connection == 0 {
                    return Duration::ZERO;
                }
                let _ = seen.send(());
                Duration::from_millis(1500)
            },
            |connection, request| {
                if let Some(actions) = accept_auth(request) {
                    return actions;
                }

                if connection == 0 {
                    return vec![Action::Close];
                }
                Vec::new()
            },
        );
        let (credential, _tokens) = testing::credential();
        let client = connect(&url, credential).await.unwrap();
        let order = ProtoOaNewOrderReq {
            ctid_trader_account_id: ACCOUNT_ID,
            volume: 100,
            ..Default::default()
        };

        let first = symbol_request(1);

        let (lost, sent) = {
            let mut lost = std::pin::pin!(client.request::<_, ProtoOaSymbolByIdRes>(&first));
            assert!(futures::poll!(lost.as_mut()).is_pending());
            tokio::time::timeout(Duration::from_secs(10), reconnecting.recv())
                .await
                .expect("no reconnect within 10 s");
            let sent = client.trade(&order, "N:O-1".to_owned()).await;
            (lost.await, sent)
        };

        assert_eq!(lost, Err(CTraderError::ConnectionLost));
        assert_eq!(sent, Ok(Ok(())));
        testing::wait_until(&received, |frames| {
            frames
                .iter()
                .any(|(c, f)| *c == 1 && f.payload_type == ProtoOaNewOrderReq::TYPE)
        })
        .await;
        assert_eq!(
            payload_types(&received, 1),
            [
                ProtoOaApplicationAuthReq::TYPE,
                ProtoOaAccountAuthReq::TYPE,
                ProtoOaNewOrderReq::TYPE
            ]
        );
        client.disconnect().await;
    }

    fn spot_event(symbol_id: i64) -> ProtoOaSpotEvent {
        ProtoOaSpotEvent {
            ctid_trader_account_id: ACCOUNT_ID,
            symbol_id,
            bid: Some(412_847_000),
            ask: Some(412_852_000),
            timestamp: Some(1_792_591_204_967),
            ..Default::default()
        }
    }

    fn spots_peer(connection: usize, request: &ProtoMessage) -> Vec<Action> {
        let _ = connection;

        if let Some(actions) = accept_auth(request) {
            return actions;
        }

        match request.payload_type {
            t if t == ProtoOaSubscribeSpotsReq::TYPE => {
                let asked: ProtoOaSubscribeSpotsReq = decode(request);
                let answered = ProtoOaSubscribeSpotsRes {
                    ctid_trader_account_id: asked.ctid_trader_account_id,
                    subscribed_symbol_id: asked.symbol_id.clone(),
                    ..Default::default()
                };
                let mut actions = vec![reply(request, &answered)];
                actions.extend(asked.symbol_id.iter().map(|&id| {
                    Action::Send(crate::common::messages::frame(&spot_event(id), None))
                }));
                actions
            }
            t if t == ProtoOaUnsubscribeSpotsReq::TYPE => {
                let asked: ProtoOaUnsubscribeSpotsReq = decode(request);
                let res = ProtoOaUnsubscribeSpotsRes {
                    ctid_trader_account_id: asked.ctid_trader_account_id,
                    ..Default::default()
                };
                vec![reply(request, &res)]
            }
            other => panic!("unexpected request {other}"),
        }
    }

    fn spot_subscriptions(received: &Received, connection: usize) -> Vec<ProtoOaSubscribeSpotsReq> {
        received
            .lock()
            .unwrap()
            .iter()
            .filter(|(c, f)| *c == connection && f.payload_type == ProtoOaSubscribeSpotsReq::TYPE)
            .map(|(_, f)| decode(f))
            .collect()
    }

    async fn next_spot(spots: &mut SpotEvents) -> ProtoOaSpotEvent {
        tokio::time::timeout(Duration::from_secs(10), spots.recv())
            .await
            .expect("no spot event within 10 s")
            .expect("the spot events ended")
    }

    #[tokio::test]
    async fn a_spot_subscription_asks_for_timestamps_and_its_spot_events_come_through() {
        let (url, received) = testing::start(spots_peer);
        let (credential, _tokens) = testing::credential();
        let (client, mut spots) = CTraderWebSocketClient::connect(&url, credential, None)
            .await
            .unwrap();

        client.subscribe_spots(41).unwrap();

        assert_eq!(next_spot(&mut spots).await, spot_event(41));
        let asked = spot_subscriptions(&received, 0);
        assert_eq!(asked.len(), 1);
        assert_eq!(asked[0].ctid_trader_account_id, ACCOUNT_ID);
        assert_eq!(asked[0].symbol_id, [41]);
        assert_eq!(asked[0].subscribe_to_spot_timestamp, Some(true));
        client.disconnect().await;
    }

    #[tokio::test]
    async fn a_symbol_subscribed_twice_is_asked_for_once() {
        let (url, received) = testing::start(spots_peer);
        let (credential, _tokens) = testing::credential();
        let (client, mut spots) = CTraderWebSocketClient::connect(&url, credential, None)
            .await
            .unwrap();

        client.subscribe_spots(41).unwrap();
        client.subscribe_spots(41).unwrap();
        client.subscribe_spots(1).unwrap();
        next_spot(&mut spots).await;
        next_spot(&mut spots).await;

        let asked: Vec<Vec<i64>> = spot_subscriptions(&received, 0)
            .into_iter()
            .map(|r| r.symbol_id)
            .collect();
        assert_eq!(asked, [vec![41], vec![1]]);
        client.disconnect().await;
    }

    /// Gives a synthetic refusal of a symbol cTrader does not list, on the first connection only.
    #[tokio::test]
    async fn a_refused_spot_subscription_is_sent_again_on_the_next_connection() {
        let (url, received) = testing::start(|connection, request| {
            if request.payload_type != ProtoOaSubscribeSpotsReq::TYPE || connection > 0 {
                return spots_peer(connection, request);
            }
            let asked: ProtoOaSubscribeSpotsReq = decode(request);
            if asked.symbol_id == [41] {
                let error = ProtoOaErrorRes {
                    error_code: "SYMBOL_NOT_FOUND".to_owned(),
                    ..Default::default()
                };
                return vec![reply(request, &error)];
            }
            let mut actions = spots_peer(connection, request);
            actions.push(Action::Close);
            actions
        });
        let (credential, _tokens) = testing::credential();
        let (client, mut spots) = CTraderWebSocketClient::connect(&url, credential, None)
            .await
            .unwrap();

        client.subscribe_spots(41).unwrap();
        client.subscribe_spots(1).unwrap();
        assert_eq!(next_spot(&mut spots).await, spot_event(1));
        testing::wait_until(&received, |_| !spot_subscriptions(&received, 1).is_empty()).await;

        let again: Vec<Vec<i64>> = spot_subscriptions(&received, 1)
            .into_iter()
            .map(|r| r.symbol_id)
            .collect();
        assert_eq!(again, [vec![1, 41]]);
        client.disconnect().await;
    }

    /// Gives a synthetic answer to symbol 41's subscription that does not list it in
    /// `subscribedSymbolId`, as the demo lists each symbol.
    #[tokio::test]
    async fn a_symbol_the_answer_does_not_list_as_subscribed_is_not_confirmed() {
        let (url, _received) = testing::start(|connection, request| {
            if request.payload_type == ProtoOaSubscribeSpotsReq::TYPE {
                let asked: ProtoOaSubscribeSpotsReq = decode(request);
                if asked.symbol_id == [41] {
                    let answer = ProtoOaSubscribeSpotsRes {
                        ctid_trader_account_id: asked.ctid_trader_account_id,
                        ..Default::default()
                    };
                    return vec![reply(request, &answer)];
                }
            }
            spots_peer(connection, request)
        });
        let (credential, _tokens) = testing::credential();
        let (client, mut spots) = CTraderWebSocketClient::connect(&url, credential, None)
            .await
            .unwrap();

        client.subscribe_spots(41).unwrap();
        client.subscribe_spots(1).unwrap();

        assert_eq!(next_spot(&mut spots).await, spot_event(1));

        assert_eq!(
            client.subscriptions.pending_subscribe_topics(),
            [spot_topic(41)]
        );
        assert!(spot_subscribed(&client.subscriptions, 1));
        client.disconnect().await;
    }

    fn closing_peer(
        close_on: u32,
    ) -> impl FnMut(usize, &ProtoMessage) -> Vec<Action> + Send + 'static {
        move |connection, request| {
            let mut actions = spots_peer(connection, request);
            if connection == 0 && request.payload_type == close_on {
                actions.push(Action::Close);
            }
            actions
        }
    }

    #[tokio::test]
    async fn after_a_reconnect_the_spot_subscriptions_are_sent_again() {
        let (url, received) = testing::start(closing_peer(ProtoOaSubscribeSpotsReq::TYPE));
        let (credential, _tokens) = testing::credential();
        let (client, mut spots) = CTraderWebSocketClient::connect(&url, credential, None)
            .await
            .unwrap();

        client.subscribe_spots(41).unwrap();

        assert_eq!(next_spot(&mut spots).await, spot_event(41));
        assert_eq!(next_spot(&mut spots).await, spot_event(41));
        let again = spot_subscriptions(&received, 1);
        assert_eq!(again.len(), 1);
        assert_eq!(again[0].symbol_id, [41]);
        assert_eq!(again[0].subscribe_to_spot_timestamp, Some(true));
        let frames = received.lock().unwrap().clone();
        let second: Vec<u32> = frames
            .iter()
            .filter(|(c, f)| *c == 1 && f.payload_type != ProtoHeartbeatEvent::TYPE)
            .map(|(_, f)| f.payload_type)
            .collect();
        assert_eq!(second, [2100, 2102, 2127]);
        client.disconnect().await;
    }

    #[tokio::test]
    async fn an_unsubscribed_symbol_is_not_subscribed_again_after_a_reconnect() {
        let (url, received) = testing::start(closing_peer(ProtoOaUnsubscribeSpotsReq::TYPE));
        let (credential, _tokens) = testing::credential();
        let (client, mut spots) = CTraderWebSocketClient::connect(&url, credential, None)
            .await
            .unwrap();
        client.subscribe_spots(41).unwrap();
        client.subscribe_spots(1).unwrap();
        next_spot(&mut spots).await;
        next_spot(&mut spots).await;

        client.unsubscribe_spots(41).unwrap();

        assert_eq!(next_spot(&mut spots).await, spot_event(1));
        let unsubscribed: Vec<ProtoOaUnsubscribeSpotsReq> = received
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, f)| f.payload_type == ProtoOaUnsubscribeSpotsReq::TYPE)
            .map(|(_, f)| decode(f))
            .collect();
        assert_eq!(unsubscribed.len(), 1);
        assert_eq!(unsubscribed[0].symbol_id, [41]);
        let again: Vec<Vec<i64>> = spot_subscriptions(&received, 1)
            .into_iter()
            .map(|r| r.symbol_id)
            .collect();
        assert_eq!(again, [vec![1]]);
        client.disconnect().await;
    }

    #[tokio::test]
    async fn a_spot_subscription_during_a_reconnect_goes_out_once_authenticated_again() {
        let (seen, mut reconnecting) = tokio::sync::mpsc::unbounded_channel();
        let (url, received) = testing::start_delayed(
            move |connection| {
                if connection == 0 {
                    return Duration::ZERO;
                }
                let _ = seen.send(());
                Duration::from_millis(1500)
            },
            closing_peer(ProtoOaSubscribeSpotsReq::TYPE),
        );
        let (credential, _tokens) = testing::credential();
        let (client, mut spots) = CTraderWebSocketClient::connect(&url, credential, None)
            .await
            .unwrap();
        client.subscribe_spots(1).unwrap();
        assert_eq!(next_spot(&mut spots).await, spot_event(1));
        tokio::time::timeout(Duration::from_secs(10), reconnecting.recv())
            .await
            .expect("no reconnect within 10 s");

        client.subscribe_spots(41).unwrap();

        let mut events = [
            next_spot(&mut spots).await.symbol_id,
            next_spot(&mut spots).await.symbol_id,
        ];
        events.sort_unstable();
        assert_eq!(events, [1, 41]);
        assert_eq!(
            payload_types(&received, 1),
            [
                ProtoOaApplicationAuthReq::TYPE,
                ProtoOaAccountAuthReq::TYPE,
                ProtoOaSubscribeSpotsReq::TYPE
            ]
        );
        let mut again = spot_subscriptions(&received, 1).remove(0).symbol_id;
        again.sort_unstable();
        assert_eq!(again, [1, 41]);
        assert_eq!(spot_subscriptions(&received, 0).len(), 1);
        client.disconnect().await;
    }

    fn payload_types(received: &Received, connection: usize) -> Vec<u32> {
        received
            .lock()
            .unwrap()
            .iter()
            .filter(|(c, f)| *c == connection && f.payload_type != ProtoHeartbeatEvent::TYPE)
            .map(|(_, f)| f.payload_type)
            .collect()
    }

    fn account_auths(received: &Received, connection: usize) -> Vec<String> {
        received
            .lock()
            .unwrap()
            .iter()
            .filter(|(c, f)| *c == connection && f.payload_type == ProtoOaAccountAuthReq::TYPE)
            .map(|(_, f)| decode::<ProtoOaAccountAuthReq>(f).access_token)
            .collect()
    }

    fn renewals(received: &Received) -> Vec<String> {
        received
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, f)| f.payload_type == ProtoOaRefreshTokenReq::TYPE)
            .map(|(_, f)| decode::<ProtoOaRefreshTokenReq>(f).refresh_token)
            .collect()
    }

    fn stored(tokens: &TokenStore) -> (String, String, Option<Timestamp>) {
        let pair = tokens.read().unwrap();
        (
            pair.access_token.expose_secret().to_owned(),
            pair.refresh_token.expose_secret().to_owned(),
            pair.expires_at,
        )
    }

    /// cTrader keeps the spot subscriptions of a connection across a new account auth on it. It
    /// refuses one already held with `ALREADY_SUBSCRIBED` (demo, 2026-10-26).
    fn venue_peer(
        venue: &SharedVenue,
    ) -> impl FnMut(usize, &ProtoMessage) -> Vec<Action> + Send + 'static {
        let mut held = std::collections::HashSet::<(usize, i64)>::new();
        token_peer(
            Arc::clone(venue),
            move |connection, request| match request.payload_type {
                t if t == ProtoOaSymbolByIdReq::TYPE => symbols_peer(connection, request),
                t if t == ProtoOaSubscribeSpotsReq::TYPE => {
                    let asked: ProtoOaSubscribeSpotsReq = decode(request);
                    if asked
                        .symbol_id
                        .iter()
                        .any(|&id| held.contains(&(connection, id)))
                    {
                        let error = ProtoOaErrorRes {
                            error_code: "ALREADY_SUBSCRIBED".to_owned(),
                            ..Default::default()
                        };
                        return vec![reply(request, &error)];
                    }
                    held.extend(asked.symbol_id.iter().map(|&id| (connection, id)));
                    spots_peer(connection, request)
                }
                t if t == ProtoOaUnsubscribeSpotsReq::TYPE => {
                    let asked: ProtoOaUnsubscribeSpotsReq = decode(request);
                    for id in &asked.symbol_id {
                        held.remove(&(connection, *id));
                    }
                    spots_peer(connection, request)
                }
                _ => spots_peer(connection, request),
            },
        )
    }

    fn spot_unsubscriptions(received: &Received, connection: usize) -> Vec<Vec<i64>> {
        received
            .lock()
            .unwrap()
            .iter()
            .filter(|(c, f)| *c == connection && f.payload_type == ProtoOaUnsubscribeSpotsReq::TYPE)
            .map(|(_, f)| decode::<ProtoOaUnsubscribeSpotsReq>(f).symbol_id)
            .collect()
    }

    fn due_after(after: Duration) -> Timestamp {
        testing::now() + RENEW_BEFORE + jiff::SignedDuration::try_from(after).unwrap()
    }

    #[tokio::test]
    async fn a_token_of_unknown_expiry_is_renewed_and_saved_before_the_account_auth() {
        let venue = TokenVenue::new();
        let (url, received) = testing::start(venue_peer(&venue));
        let (credential, _dir) = credential_expiring(None);
        let tokens = credential.tokens();
        let before = testing::now();

        let client = connect(&url, credential).await.unwrap();

        assert_eq!(payload_types(&received, 0), [2100, 2173, 2102]);
        assert_eq!(renewals(&received), [REFRESH_TOKEN]);
        assert_eq!(account_auths(&received, 0), [renewed_access(1)]);
        let (access, refresh, expires_at) = stored(&tokens);
        assert_eq!(
            (access, refresh),
            (renewed_access(1), "renewedRefresh1".into())
        );
        let lifetime = jiff::SignedDuration::from_secs(EXPIRES_IN);
        let expires_at = expires_at.unwrap();
        assert!(before + lifetime <= expires_at && expires_at <= testing::now() + lifetime);
        client.disconnect().await;
    }

    #[rstest]
    #[case::within_a_day(23, &[2100, 2173, 2102], "renewedAccess1")]
    #[case::later_than_a_day(25, &[2100, 2102], "accessTokenValue")]
    #[tokio::test]
    async fn a_token_is_renewed_at_start_only_if_it_expires_within_a_day(
        #[case] expires_in_hours: i64,
        #[case] frames: &[u32],
        #[case] account_auth: &str,
    ) {
        let venue = TokenVenue::new();
        let (url, received) = testing::start(venue_peer(&venue));
        let (credential, _dir) = credential_expiring(Some(
            testing::now() + jiff::SignedDuration::from_hours(expires_in_hours),
        ));

        let client = connect(&url, credential).await.unwrap();

        assert_eq!(payload_types(&received, 0), frames);
        assert_eq!(account_auths(&received, 0), [account_auth]);
        client.disconnect().await;
    }

    #[tokio::test]
    async fn a_request_in_flight_across_a_renewal_is_answered_and_the_spots_kept() {
        let venue = TokenVenue::new();
        let held = Arc::new(Mutex::new(None::<ProtoMessage>));
        let renewed = Arc::clone(&venue);
        let mut peer = venue_peer(&venue);
        let (url, received) = testing::start(move |connection, request| {
            if request.payload_type == ProtoOaSymbolByIdReq::TYPE
                && renewed.lock().unwrap().renewals() == 0
            {
                *held.lock().unwrap() = Some(request.clone());
                return vec![];
            }
            let mut actions = peer(connection, request);
            let reauthenticated = request.payload_type == ProtoOaAccountAuthReq::TYPE
                && renewed.lock().unwrap().renewals() == 1;
            if let Some(request) = held.lock().unwrap().take_if(|_| reauthenticated) {
                actions.extend(symbols_peer(connection, &request));
                actions.push(Action::Send(crate::common::messages::frame(
                    &spot_event(41),
                    None,
                )));
            }
            actions
        });
        let (credential, _dir) = testing::credential();
        let (client, mut spots) = CTraderWebSocketClient::connect(&url, credential, None)
            .await
            .unwrap();
        client.subscribe_spots(41).unwrap();
        next_spot(&mut spots).await;
        let request = symbol_request(3);

        let (in_flight, ()) =
            tokio::join!(client.request::<_, ProtoOaSymbolByIdRes>(&request), async {
                testing::wait_until(&received, |frames| {
                    frames
                        .iter()
                        .any(|(_, f)| f.payload_type == ProtoOaSymbolByIdReq::TYPE)
                })
                .await;
                client.renew_token();
            },);

        assert_eq!(in_flight, Ok(symbols(&[3])));
        assert_eq!(next_spot(&mut spots).await, spot_event(41));
        assert_eq!(
            account_auths(&received, 0),
            [ACCESS_TOKEN.to_owned(), renewed_access(1)]
        );
        assert_eq!(
            spot_subscriptions(&received, 0).len(),
            1,
            "subscribed again"
        );
        client.disconnect().await;
    }

    #[tokio::test]
    async fn a_running_session_renews_its_token_on_schedule() {
        let venue = TokenVenue::new();
        let (url, received) = testing::start(venue_peer(&venue));
        let (credential, _dir) = credential_expiring(Some(due_after(Duration::from_secs(1))));
        let tokens = credential.tokens();
        let client = connect(&url, credential).await.unwrap();

        testing::wait_until(&received, |_| {
            account_auths(&received, 0).last() == Some(&renewed_access(1))
        })
        .await;

        assert_eq!(
            account_auths(&received, 0),
            [ACCESS_TOKEN.to_owned(), renewed_access(1)]
        );
        assert_eq!(renewals(&received), [REFRESH_TOKEN]);
        assert_eq!(stored(&tokens).0, renewed_access(1));
        client.disconnect().await;
    }

    #[tokio::test]
    async fn an_invalidated_token_is_renewed_and_the_account_authenticated_again() {
        let venue = TokenVenue::new();
        let (url, received) = testing::start(venue_peer(&venue));
        let (credential, _dir) = testing::credential();
        let tokens = credential.tokens();
        let client = connect(&url, credential).await.unwrap();
        venue.lock().unwrap().expire();

        let in_flight = client
            .request::<_, ProtoOaSymbolByIdRes>(&symbol_request(1))
            .await;
        testing::wait_until(&received, |_| venue.lock().unwrap().renewals() == 1).await;
        let next = client
            .request::<_, ProtoOaSymbolByIdRes>(&symbol_request(2))
            .await;

        assert_eq!(in_flight, Ok(symbols(&[1])));
        assert_eq!(next, Ok(symbols(&[2])));
        assert_eq!(
            account_auths(&received, 0),
            [
                ACCESS_TOKEN.to_owned(),
                ACCESS_TOKEN.to_owned(),
                renewed_access(1)
            ]
        );
        assert_eq!(stored(&tokens).0, renewed_access(1));
        client.disconnect().await;
    }

    #[tokio::test]
    async fn a_token_refused_as_expired_at_start_is_renewed() {
        let venue = TokenVenue::new();
        venue.lock().unwrap().expire();
        let (url, received) = testing::start(venue_peer(&venue));
        let (credential, _dir) = testing::credential();

        let client = connect(&url, credential).await.unwrap();

        assert_eq!(payload_types(&received, 0), [2100, 2102, 2173, 2102]);
        assert_eq!(
            account_auths(&received, 0),
            [ACCESS_TOKEN.to_owned(), renewed_access(1)]
        );
        assert_eq!(
            client
                .request::<_, ProtoOaSymbolByIdRes>(&symbol_request(1))
                .await,
            Ok(symbols(&[1]))
        );
        client.disconnect().await;
    }

    #[tokio::test]
    async fn a_refused_renewal_fails_naming_the_playground_and_keeps_the_pair() {
        let venue = TokenVenue::refusing();
        let (url, _) = testing::start(venue_peer(&venue));
        let (credential, _dir) = credential_expiring(None);
        let tokens = credential.tokens();

        let err = connect(&url, credential).await.unwrap_err();

        let err = format!("{err:#} {err:?}");
        for fact in ["CH_ACCESS_TOKEN_INVALID"].iter().chain(&PLAYGROUND) {
            assert!(err.contains(fact), "{fact}: {err}");
        }
        assert!(
            !err.contains(ACCESS_TOKEN) && !err.contains(REFRESH_TOKEN),
            "{err}"
        );
        assert_eq!(
            stored(&tokens),
            (ACCESS_TOKEN.into(), REFRESH_TOKEN.into(), None)
        );
    }

    fn slow_renewal(
        delay: Duration,
        mut peer: impl FnMut(usize, &ProtoMessage) -> Vec<Action> + Send + 'static,
    ) -> impl FnMut(usize, &ProtoMessage) -> Vec<Action> + Send + 'static {
        move |connection, request| {
            if request.payload_type == ProtoOaRefreshTokenReq::TYPE {
                std::thread::sleep(delay);
            }
            peer(connection, request)
        }
    }

    #[tokio::test]
    async fn sessions_starting_together_on_one_token_file_renew_it_once() {
        let venue = TokenVenue::new();
        let slow = Duration::from_millis(300);
        let (one_url, one) = testing::start(slow_renewal(slow, venue_peer(&venue)));
        let (other_url, other) = testing::start(slow_renewal(slow, venue_peer(&venue)));
        let (credential, _dir) = credential_expiring(None);
        let tokens = credential.tokens();

        let (one_client, other_client) = tokio::join!(
            connect(&one_url, credential.clone()),
            connect(&other_url, credential),
        );

        let (one_client, other_client) = (one_client.unwrap(), other_client.unwrap());
        assert_eq!(venue.lock().unwrap().renewals(), 1);
        assert_eq!(renewals(&one).len() + renewals(&other).len(), 1);
        assert_eq!(account_auths(&one, 0).last(), Some(&renewed_access(1)));
        assert_eq!(account_auths(&other, 0).last(), Some(&renewed_access(1)));
        assert_eq!(stored(&tokens).0, renewed_access(1));
        for client in [&one_client, &other_client] {
            assert_eq!(
                client
                    .request::<_, ProtoOaSymbolByIdRes>(&symbol_request(1))
                    .await,
                Ok(symbols(&[1]))
            );
        }
        one_client.disconnect().await;
        other_client.disconnect().await;
    }

    #[tokio::test]
    async fn running_sessions_due_together_renew_once_and_both_go_on() {
        let venue = TokenVenue::new();
        let slow = Duration::from_millis(300);
        let (one_url, one) = testing::start(slow_renewal(slow, venue_peer(&venue)));
        let (other_url, other) = testing::start(slow_renewal(slow, venue_peer(&venue)));
        let (credential, _dir) = credential_expiring(Some(due_after(Duration::from_millis(500))));
        let one_client = connect(&one_url, credential.clone()).await.unwrap();
        let other_client = connect(&other_url, credential).await.unwrap();

        testing::wait_until(&one, |_| {
            [&one, &other]
                .iter()
                .all(|r| account_auths(r, 0).last() == Some(&renewed_access(1)))
        })
        .await;

        assert_eq!(venue.lock().unwrap().renewals(), 1);
        for client in [&one_client, &other_client] {
            assert_eq!(
                client
                    .request::<_, ProtoOaSymbolByIdRes>(&symbol_request(1))
                    .await,
                Ok(symbols(&[1]))
            );
        }
        one_client.disconnect().await;
        other_client.disconnect().await;
    }

    #[tokio::test]
    async fn a_session_whose_token_another_renewed_takes_the_new_pair_from_the_file() {
        let venue = TokenVenue::new();
        let (one_url, one) = testing::start(venue_peer(&venue));
        let (other_url, other) = testing::start(venue_peer(&venue));
        let (credential, _dir) = testing::credential();
        let one_client = connect(&one_url, credential.clone()).await.unwrap();
        let other_client = connect(&other_url, credential).await.unwrap();

        one_client.renew_token();
        testing::wait_until(&one, |_| {
            account_auths(&one, 0).last() == Some(&renewed_access(1))
        })
        .await;
        let in_flight = other_client
            .request::<_, ProtoOaSymbolByIdRes>(&symbol_request(1))
            .await;
        let next = other_client
            .request::<_, ProtoOaSymbolByIdRes>(&symbol_request(2))
            .await;

        assert_eq!(in_flight, Ok(symbols(&[1])));
        assert_eq!(next, Ok(symbols(&[2])));
        assert_eq!(venue.lock().unwrap().renewals(), 1);
        assert!(renewals(&other).is_empty());
        assert_eq!(
            account_auths(&other, 0),
            [ACCESS_TOKEN.to_owned(), renewed_access(1)]
        );
        one_client.disconnect().await;
        other_client.disconnect().await;
    }

    fn account_dropped() -> Action {
        let event = ProtoOaAccountDisconnectEvent {
            ctid_trader_account_id: ACCOUNT_ID,
            ..Default::default()
        };
        Action::Send(crate::common::messages::frame(&event, None))
    }

    fn renewal_answer() -> ProtoOaRefreshTokenRes {
        ProtoOaRefreshTokenRes {
            access_token: "renewedAccessValue".to_owned(),
            token_type: "bearer".to_owned(),
            expires_in: EXPIRES_IN,
            refresh_token: "renewedRefreshValue".to_owned(),
            ..Default::default()
        }
    }

    fn renewing_peer(
        mut renewal: impl FnMut(&ProtoMessage) -> Vec<Action> + Send + 'static,
    ) -> impl FnMut(usize, &ProtoMessage) -> Vec<Action> + Send + 'static {
        move |connection, request| {
            if request.payload_type == ProtoOaRefreshTokenReq::TYPE {
                return renewal(request);
            }
            symbols_peer(connection, request)
        }
    }

    async fn reauthenticated(received: &Received) {
        testing::wait_until(received, |_| {
            account_auths(received, 0).last().map(String::as_str) == Some("renewedAccessValue")
        })
        .await;
    }

    #[rstest]
    #[case::after_ctrader_drops_the_account_session(
        |request: &ProtoMessage| vec![account_dropped(), reply(request, &renewal_answer())]
    )]
    #[case::without_its_client_msg_id(|_: &ProtoMessage| {
        vec![Action::Send(crate::common::messages::frame(
            &renewal_answer(),
            None,
        ))]
    })]
    #[tokio::test]
    async fn a_renewal_answer_is_saved_and_used(#[case] renewal: fn(&ProtoMessage) -> Vec<Action>) {
        let (url, received) = testing::start(renewing_peer(renewal));
        let (credential, _dir) = testing::credential();
        let tokens = credential.tokens();
        let client = connect(&url, credential).await.unwrap();

        client.renew_token();
        reauthenticated(&received).await;

        assert_eq!(stored(&tokens).0, "renewedAccessValue");
        assert_eq!(
            client
                .request::<_, ProtoOaSymbolByIdRes>(&symbol_request(1))
                .await,
            Ok(symbols(&[1]))
        );
        client.disconnect().await;
    }

    #[tokio::test]
    async fn a_disconnect_waits_for_the_renewal_in_flight_and_saves_its_pair() {
        let (open, gate) = std::sync::mpsc::channel::<()>();
        let (url, received) = testing::start(renewing_peer(move |request| {
            // Opened by the test, or closed by its end
            let _ = gate.recv();
            vec![reply(request, &renewal_answer())]
        }));
        let (credential, _dir) = testing::credential();
        let tokens = credential.tokens();
        let client = connect(&url, credential).await.unwrap();
        client.renew_token();
        testing::wait_until(&received, |frames| {
            frames
                .iter()
                .any(|(_, f)| f.payload_type == ProtoOaRefreshTokenReq::TYPE)
        })
        .await;

        tokio::join!(client.disconnect(), async {
            open.send(()).unwrap();
        });

        assert_eq!(stored(&tokens).0, "renewedAccessValue");
    }

    #[tokio::test]
    async fn an_account_session_ctrader_drops_is_authenticated_again() {
        let dropped = Arc::new(Mutex::new(false));
        let (url, received) = testing::start(move |connection, request| {
            let mut actions = symbols_peer(connection, request);
            let mut dropped = dropped.lock().unwrap();
            if request.payload_type == ProtoOaSymbolByIdReq::TYPE && !*dropped {
                *dropped = true;
                actions.insert(0, account_dropped());
            }
            actions
        });
        let (credential, _dir) = testing::credential();
        let client = connect(&url, credential).await.unwrap();

        let in_flight = client
            .request::<_, ProtoOaSymbolByIdRes>(&symbol_request(1))
            .await;
        testing::wait_until(&received, |_| account_auths(&received, 0).len() == 2).await;
        let next = client
            .request::<_, ProtoOaSymbolByIdRes>(&symbol_request(2))
            .await;

        assert_eq!(in_flight, Ok(symbols(&[1])));
        assert_eq!(next, Ok(symbols(&[2])));
        assert_eq!(account_auths(&received, 0), [ACCESS_TOKEN, ACCESS_TOKEN]);
        client.disconnect().await;
    }

    #[tokio::test]
    async fn spots_changed_during_a_renewal_are_sent_once_authenticated_again() {
        let venue = TokenVenue::new();
        let (url, received) =
            testing::start(slow_renewal(Duration::from_millis(300), venue_peer(&venue)));
        let (credential, _dir) = testing::credential();
        let (client, mut spots) = CTraderWebSocketClient::connect(&url, credential, None)
            .await
            .unwrap();
        client.subscribe_spots(41).unwrap();
        next_spot(&mut spots).await;

        client.renew_token();
        client.subscribe_spots(1).unwrap();
        client.unsubscribe_spots(41).unwrap();

        assert_eq!(next_spot(&mut spots).await, spot_event(1));

        testing::wait_until(&received, |_| {
            !spot_unsubscriptions(&received, 0).is_empty()
        })
        .await;
        let subscribed: Vec<Vec<i64>> = spot_subscriptions(&received, 0)
            .into_iter()
            .map(|r| r.symbol_id)
            .collect();
        assert_eq!(subscribed, [vec![41], vec![1]]);
        assert_eq!(spot_unsubscriptions(&received, 0), [vec![41]]);
        assert_eq!(
            account_auths(&received, 0),
            [ACCESS_TOKEN.to_owned(), renewed_access(1)]
        );
        client.disconnect().await;
    }
}
