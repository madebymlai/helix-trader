//! The client of one LSE socket, made of an outer client and the handler task that owns Nautilus'
//! `WebSocketClient` ("WebSocket client patterns" in Nautilus' adapter guide).
//!
//! The client is connected once LSE authenticates the key. It keeps the symbols the socket lists
//! to the key and the subscriptions the socket allows a connection. If LSE refuses the key,
//! connecting fails with LSE's refusal (`INVALID_KEY`, `TOO_MANY_CONNECTIONS`, ...).
//!
//! The handler tracks subscriptions in Nautilus' `SubscriptionState`. A subscription covers either
//! a symbol's ticks or every listed contract of an underlying's chain (`Topic`). The handler sends
//! each subscription once the connection is authenticated. It passes LSE's refusal on with its
//! symbol or underlying, because LSE answers subscriptions and unsubscriptions in turn and its
//! error names neither.
//!
//! Nautilus' transport reconnects a dropped connection with backoff. The handler then
//! authenticates and sends every subscription again (`reset_after_reconnect`). It passes on the
//! gap from the dropped connection's last frame to the new connection's authentication, and does
//! not fetch it. A connection that LSE closes for a refusal a new connection cannot lift
//! (`TERMINAL`) is not reconnected.
//!
//! Every frame is bound to its connection (`send_text_on_connection`). So no frame reaches a
//! connection before its authentication, and a frame not sent waits in the subscription state. The
//! transport's heartbeat is the keepalive LSE asks for (`{"action": "ping"}`).

use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, AtomicU64, Ordering},
    },
};

use ahash::AHashSet;
use anyhow::Context;
use nautilus_common::live::dst::time::{self, Duration, Instant};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_live::task::TaskSlot;
use nautilus_network::{
    Message, RECONNECTED,
    mode::ConnectionMode,
    websocket::{
        AuthTracker, CloseHandler, EpochMessageHandler, SubscriptionState, WebSocketClient,
        WebSocketConfig, auth::AuthState,
    },
};

use super::{
    RECONNECT_BACKOFF_FACTOR, RECONNECT_DELAY_INITIAL_MS, RECONNECT_DELAY_MAX_MS,
    RECONNECT_JITTER_MS, finish_handler,
    messages::{LseTick, LseWsAction, LseWsAuthenticated, LseWsFrame, LseWsRefusal},
};
use crate::common::{consts::LseSocket, credential::LseCredential};

pub(crate) const AUTH_TIMEOUT: Duration = Duration::from_secs(30);

// As often as LSE's Python client sends it, which keeps every socket open ("The Python client")
const KEEPALIVE_SECS: u64 = 25;

// LSE's WebSocket documentation, "Error codes"
const POLICY_VIOLATION: u16 = 1008;

// Refusals that a new connection would not lift ("Error codes"): a newer connection took the slot,
// the key is in use elsewhere or revoked, or the month's streaming is used up. The others clear
// once a connection that LSE still counts is gone, so the transport keeps reconnecting.
const TERMINAL: [&str; 4] = [
    "CONNECTION_REPLACED",
    "KEY_IN_USE",
    "KEY_REVOKED",
    "QUOTA_EXCEEDED",
];

// No LSE symbol holds it: a chain's topic is the channel `options` and its underlying (`Topic`)
const TOPIC_DELIMITER: char = ':';

const OPTIONS_CHANNEL: &str = "options";

/// What the client passes on.
#[derive(Debug, Clone)]
pub enum LseWsMessage {
    Tick(LseTick),
    /// LSE refused the subscription to `symbol`.
    Refused {
        symbol: String,
        refusal: LseWsRefusal,
    },
    /// LSE refused the subscription to the chain of `underlying`.
    OptionsRefused {
        underlying: String,
        refusal: LseWsRefusal,
    },
    /// The connection dropped and its replacement is authenticated, with its subscriptions sent
    /// again. Nothing came from `last`, the dropped connection's last frame, to `at`.
    Reconnected {
        last: Option<UnixNanos>,
        at: UnixNanos,
    },
}

/// A connection to one socket, authenticated with one key.
#[derive(Debug)]
pub struct LseWebSocketClient {
    socket: LseSocket,
    cmd_tx: tokio::sync::mpsc::UnboundedSender<HandlerCommand>,
    // `disconnect` joins it
    handler: TaskSlot<()>,
    connection_mode: Arc<AtomicU8>,
    connection_epoch: Arc<AtomicU64>,
    ready_epoch: Arc<AtomicU64>,
    auth: AuthTracker,
    // In capitals: LSE matches symbols in any case
    listed: AHashSet<String>,
    max_subscriptions: Option<usize>,
}

impl LseWebSocketClient {
    /// Connects to `socket` at `url` and authenticates with the key of `credential`.
    ///
    /// Sends the keepalive every `KEEPALIVE_SECS`, and passes ticks, refusals and reconnects to
    /// `out`.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The connection fails.
    /// - LSE refuses the key (with its code, message and details).
    /// - LSE does not authenticate the key within `AUTH_TIMEOUT`.
    pub async fn connect(
        socket: LseSocket,
        url: &str,
        credential: &LseCredential,
        out: tokio::sync::mpsc::UnboundedSender<LseWsMessage>,
    ) -> anyhow::Result<Self> {
        let name = socket.name();
        let (raw_tx, raw_rx) = tokio::sync::mpsc::unbounded_channel::<(u64, Message)>();

        // The last refusal's code, read on the reader task so that the close that follows is judged
        // by it (`TERMINAL`).
        let refused: Arc<Mutex<Option<String>>> = Arc::default();
        let seen = Arc::clone(&refused);
        let message_handler: EpochMessageHandler = Arc::new(move |epoch, message| {
            if let Message::Text(text) = &message
                && let Ok(LseWsFrame::Error(refusal)) = serde_json::from_slice(text)
            {
                *seen.lock().expect("not poisoned") = Some(refusal.code);
            }

            // The receiver is gone once the handler has stopped
            let _ = raw_tx.send((epoch, message));
        });
        let close_handler: CloseHandler = Arc::new(move |frame| {
            let code = refused.lock().expect("not poisoned").take();
            match (frame, code) {
                (Some(frame), Some(code))
                    if frame.code == POLICY_VIOLATION && TERMINAL.contains(&code.as_str()) =>
                {
                    log::error!("LSE's {name} closed the connection for {code}: not reconnecting");
                    false
                }
                _ => true,
            }
        });
        let config = WebSocketConfig::builder()
            .url(url.to_owned())
            .heartbeat_interval_secs(KEEPALIVE_SECS)
            .heartbeat_payload(LseWsAction::Ping.to_json())
            .reconnect_delay_initial_ms(RECONNECT_DELAY_INITIAL_MS)
            .reconnect_delay_max_ms(RECONNECT_DELAY_MAX_MS)
            .reconnect_backoff_factor(RECONNECT_BACKOFF_FACTOR)
            .reconnect_jitter_ms(RECONNECT_JITTER_MS)
            .build()
            .with_context(|| format!("the config of LSE's {name}"))?;
        let client = WebSocketClient::epoch_builder()
            .config(config)
            .epoch_handler(message_handler)
            .close_handler(close_handler)
            .connect()
            .await
            .with_context(|| format!("connecting to LSE's {name}"))?;
        let connection_mode = client.connection_mode_atomic();
        let connection_epoch = client.connection_epoch_atomic();
        let ready_epoch = Arc::new(AtomicU64::new(u64::MAX));
        let auth = AuthTracker::new();
        client.set_auth_tracker(auth.clone(), false);
        let (cmd_tx, cmd_rx) = tokio::sync::mpsc::unbounded_channel();
        cmd_tx
            .send(HandlerCommand::SetClient(client))
            .ok()
            .with_context(|| format!("the handler of LSE's {name} is gone"))?;
        let (authenticated_tx, authenticated_rx) = tokio::sync::oneshot::channel();
        let handler = LseWsHandler {
            socket,
            credential: credential.clone(),
            client: None,
            cmd_rx,
            raw_rx,
            out,
            authenticating: Some(authenticated_tx),
            auth: auth.clone(),
            ready_epoch: Arc::clone(&ready_epoch),
            subscriptions: SubscriptionState::new(TOPIC_DELIMITER),
            epoch: 0,
            authenticated: false,
            unanswered: VecDeque::new(),
            last_frame: None,
            gap: Gap::Closed,
        };
        let mut task = TaskSlot::new();
        task.spawn(handler.run())
            .map_err(|e| anyhow::anyhow!("starting the handler of LSE's {name}: {e}"))?;
        let mut connected = Self {
            socket,
            cmd_tx,
            handler: task,
            connection_mode,
            connection_epoch,
            ready_epoch,
            auth,
            listed: AHashSet::new(),
            max_subscriptions: None,
        };
        let deadline = Instant::now() + AUTH_TIMEOUT;
        let refused = match time::timeout(AUTH_TIMEOUT, authenticated_rx).await {
            Ok(Ok(Ok(authenticated))) => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if let Err(e) = connected.wait_until_active(remaining).await {
                    connected.disconnect().await;
                    return Err(e.context(format!("LSE's {name} lost readiness during connect")));
                }
                connected.listed = authenticated
                    .symbols
                    .into_iter()
                    .map(|listed| listed.symbol.to_ascii_uppercase())
                    .collect();
                connected.max_subscriptions = authenticated.max_subscriptions;
                return Ok(connected);
            }
            Ok(Ok(Err(refusal))) => format!("LSE's {name} refused the key: {refusal}"),
            Ok(Err(_)) => format!("LSE's {name} stopped before authenticating the key"),
            Err(_) => format!("LSE's {name} did not authenticate the key within {AUTH_TIMEOUT:?}"),
        };
        connected.disconnect().await;
        anyhow::bail!(refused)
    }

    fn is_handler_alive(&self) -> bool {
        !self.cmd_tx.is_closed() && self.handler.as_ref().is_some_and(|h| !h.is_finished())
    }

    /// Returns whether the handler is running, the transport is active, and the current connection
    /// epoch is authenticated.
    #[must_use]
    pub fn is_active(&self) -> bool {
        self.is_handler_alive()
            && ConnectionMode::from_atomic(&self.connection_mode).is_active()
            && self.auth.is_authenticated()
            && self.ready_epoch.load(Ordering::Acquire)
                == self.connection_epoch.load(Ordering::Acquire)
    }

    /// Returns whether the socket is live and recovering (reconnecting or authenticating again).
    #[must_use]
    pub fn is_recovering(&self) -> bool {
        if !self.is_handler_alive() || self.is_active() {
            return false;
        }
        let mode = ConnectionMode::from_atomic(&self.connection_mode);
        !mode.is_disconnect() && !mode.is_closed() && self.auth.auth_state() != AuthState::Failed
    }

    /// Waits for a recovering socket to become active and authenticated within `timeout`.
    ///
    /// # Errors
    ///
    /// Returns an error if the socket stops recovering (fails or closes) or does not become active
    /// within `timeout`.
    pub async fn wait_until_active(&self, timeout: Duration) -> anyhow::Result<()> {
        let name = self.socket.name();
        let deadline = Instant::now() + timeout;

        loop {
            if self.is_active() {
                return Ok(());
            }

            if !self.is_recovering() {
                anyhow::bail!("LSE's {name} stopped while recovering");
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                anyhow::bail!("LSE's {name} did not recover within {timeout:?}");
            }

            if self.auth.is_authenticated() {
                time::sleep(remaining.min(Duration::from_millis(10))).await;
            } else {
                let _ = self.auth.wait_for_authenticated(remaining).await;
            }
        }
    }

    /// Returns whether the socket lists `symbol` to the key, in any case. LSE accepts a
    /// subscription to an unlisted symbol and sends nothing.
    pub fn lists(&self, symbol: &str) -> bool {
        self.listed.contains(&symbol.to_ascii_uppercase())
    }

    /// Returns the symbols one connection may stream at once, as LSE stated on authenticating.
    pub fn max_subscriptions(&self) -> Option<usize> {
        self.max_subscriptions
    }

    /// Subscribes to the ticks of `symbol`, as the socket spells it.
    ///
    /// The subscription lasts for the rest of the connection, including reconnects.
    ///
    /// LSE's refusal comes after this returns (`Refused`).
    ///
    /// # Errors
    ///
    /// Returns an error if the client is disconnected.
    pub fn subscribe(&self, symbol: &str) -> anyhow::Result<()> {
        self.command(HandlerCommand::Subscribe(Topic::Symbol(symbol.to_owned())))
    }

    /// Ends the subscription of `symbol`. LSE may still send a tick or two of it.
    ///
    /// # Errors
    ///
    /// Returns an error if the client is disconnected.
    pub fn unsubscribe(&self, symbol: &str) -> anyhow::Result<()> {
        self.command(HandlerCommand::Unsubscribe(Topic::Symbol(
            symbol.to_owned(),
        )))
    }

    /// Acquires one reference to the ticks of every listed option contract of `underlying`.
    ///
    /// Balance each successful call with one `unsubscribe_options`. Only the first reference
    /// subscribes on the wire. Success means queued, not confirmed. An `OptionsRefused` leaves the
    /// chain wanted for replay after authentication on reconnect. Another acquisition is not a
    /// retry. LSE sends no last prices, so the first ticks are the contracts' next trades.
    ///
    /// # Errors
    ///
    /// Returns an error if the client is disconnected.
    pub fn subscribe_options(&self, underlying: &str) -> anyhow::Result<()> {
        self.command(HandlerCommand::Subscribe(Topic::Options(
            underlying.to_owned(),
        )))
    }

    /// Releases one reference to `underlying`'s chain.
    ///
    /// Only the final release unsubscribes on the wire, and an unmatched release does nothing.
    ///
    /// # Errors
    ///
    /// Returns an error if the client is disconnected.
    pub fn unsubscribe_options(&self, underlying: &str) -> anyhow::Result<()> {
        self.command(HandlerCommand::Unsubscribe(Topic::Options(
            underlying.to_owned(),
        )))
    }

    fn command(&self, command: HandlerCommand) -> anyhow::Result<()> {
        self.cmd_tx
            .send(command)
            .ok()
            .with_context(|| format!("the connection to LSE's {} is closed", self.socket.name()))
    }

    /// Closes the connection, joining the handler within `DISCONNECT_TIMEOUT`, then aborting it.
    pub async fn disconnect(mut self) {
        // The handler is gone once it has stopped
        let _ = self.cmd_tx.send(HandlerCommand::Disconnect);
        finish_handler(&mut self.handler, self.socket.name()).await;
    }
}

enum HandlerCommand {
    // The first command, queued before the sender is shared, so no subscription overtakes it
    SetClient(WebSocketClient),
    Subscribe(Topic),
    Unsubscribe(Topic),
    Disconnect,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Topic {
    Symbol(String),
    Options(String),
}

impl Topic {
    fn of(topic: &str) -> Self {
        match topic.split_once(TOPIC_DELIMITER) {
            Some((OPTIONS_CHANNEL, underlying)) => Self::Options(underlying.to_owned()),
            _ => Self::Symbol(topic.to_owned()),
        }
    }

    fn topic(&self) -> String {
        match self {
            Self::Symbol(symbol) => symbol.clone(),
            Self::Options(underlying) => format!("{OPTIONS_CHANNEL}{TOPIC_DELIMITER}{underlying}"),
        }
    }

    fn subscribe(&self) -> String {
        match self {
            Self::Symbol(symbol) => LseWsAction::Subscribe { symbol }.to_json(),
            Self::Options(underlying) => LseWsAction::SubscribeOptions { underlying }.to_json(),
        }
    }

    fn unsubscribe(&self) -> String {
        match self {
            Self::Symbol(symbol) => LseWsAction::Unsubscribe { symbol }.to_json(),
            Self::Options(underlying) => LseWsAction::UnsubscribeOptions { underlying }.to_json(),
        }
    }
}

enum Unanswered {
    Subscribe(Topic),
    Unsubscribe(Topic),
}

// From the dropped connection's last frame to the new connection's authentication
#[derive(Default)]
enum Gap {
    #[default]
    Closed,
    /// `last` is the dropped connection's last frame, if one came.
    Open { last: Option<UnixNanos> },
}

// The one owner of the `WebSocketClient`
struct LseWsHandler {
    socket: LseSocket,
    credential: LseCredential,
    client: Option<WebSocketClient>,
    cmd_rx: tokio::sync::mpsc::UnboundedReceiver<HandlerCommand>,
    raw_rx: tokio::sync::mpsc::UnboundedReceiver<(u64, Message)>,
    out: tokio::sync::mpsc::UnboundedSender<LseWsMessage>,
    authenticating: Option<tokio::sync::oneshot::Sender<Result<LseWsAuthenticated, LseWsRefusal>>>,
    auth: AuthTracker,
    ready_epoch: Arc<AtomicU64>,
    subscriptions: SubscriptionState,
    // The connection the handler speaks on: 0, then each replacement's
    epoch: u64,
    authenticated: bool,
    // Sent on that connection and unanswered, in the order LSE answers them
    unanswered: VecDeque<Unanswered>,
    last_frame: Option<UnixNanos>,
    gap: Gap,
}

impl LseWsHandler {
    async fn run(mut self) {
        loop {
            tokio::select! {
                biased;
                command = self.cmd_rx.recv() => match command {
                    Some(HandlerCommand::SetClient(client)) => self.client = Some(client),
                    Some(HandlerCommand::Subscribe(topic)) => {
                        let key = topic.topic();
                        if matches!(topic, Topic::Options(_)) && !self.subscriptions.add_reference(&key) {
                            continue;
                        }
                        self.subscriptions.mark_subscribe(&key);

                        if self.authenticated {
                            self.send_subscribe(topic).await;
                        }
                    }
                    Some(HandlerCommand::Unsubscribe(topic)) => {
                        let key = topic.topic();
                        if matches!(topic, Topic::Options(_)) && !self.subscriptions.remove_reference(&key) {
                            continue;
                        }
                        self.subscriptions.mark_unsubscribe(&key);

                        if self.authenticated && self.send(topic.unsubscribe()).await {
                            self.unanswered.push_back(Unanswered::Unsubscribe(topic));
                        }
                    }
                    Some(HandlerCommand::Disconnect) | None => break,
                },
                raw = self.raw_rx.recv() => match raw {
                    Some((epoch, message)) => self.receive(epoch, message).await,
                    None => break,
                },
            }
        }

        if let Some(client) = self.client.take() {
            client.disconnect().await;
        }
        self.auth
            .fail(format!("LSE's {} closed", self.socket.name()));
    }

    async fn receive(&mut self, epoch: u64, message: Message) {
        let Message::Text(text) = message else {
            return;
        };

        // A replacement's frames, including its welcome, can come before the transport's
        // `RECONNECTED`, and whichever comes first starts the new connection.
        if epoch > self.epoch {
            self.reconnected(epoch);
        }

        if &text[..] == RECONNECTED.as_bytes() || epoch < self.epoch {
            // Its connection started, or replaced
            return;
        }
        self.last_frame = Some(get_atomic_clock_realtime().get_time_ns());
        let name = self.socket.name();
        let frame = match serde_json::from_slice::<LseWsFrame>(&text) {
            Ok(frame) => frame,
            Err(e) => {
                log::warn!(
                    "a frame of LSE's {name} not read ({} bytes): {e}",
                    text.len()
                );
                return;
            }
        };

        match frame {
            LseWsFrame::Welcome => {
                let frame = LseWsAction::Auth {
                    api_key: self.credential.api_key(),
                }
                .to_json();
                self.send(frame).await;
            }
            LseWsFrame::Authenticated(authenticated) => self.authenticated(authenticated).await,
            LseWsFrame::Subscribed { symbol } => {
                self.unanswered.pop_front();
                self.subscriptions.confirm_subscribe(&symbol);
            }
            LseWsFrame::Unsubscribed { symbol } => {
                self.unanswered.pop_front();
                self.subscriptions.confirm_unsubscribe(&symbol);
            }
            LseWsFrame::OptionsSubscribed { underlying } => {
                self.unanswered.pop_front();
                self.subscriptions
                    .confirm_subscribe(&Topic::Options(underlying).topic());
            }
            LseWsFrame::OptionsUnsubscribed { underlying } => {
                self.unanswered.pop_front();
                self.subscriptions
                    .confirm_unsubscribe(&Topic::Options(underlying).topic());
            }
            LseWsFrame::Tick(tick) => self.pass(LseWsMessage::Tick(tick)),
            LseWsFrame::Pong | LseWsFrame::Symbols => {}
            LseWsFrame::Error(refusal) => self.refused(refusal),
        }
    }

    async fn authenticated(&mut self, authenticated: LseWsAuthenticated) {
        self.authenticated = true;
        self.ready_epoch.store(self.epoch, Ordering::Release);
        self.auth.succeed();

        if let Some(waiting) = self.authenticating.take() {
            let _ = waiting.send(Ok(authenticated));
        }

        if let Gap::Open { last } = std::mem::take(&mut self.gap) {
            self.pass(LseWsMessage::Reconnected {
                last,
                at: get_atomic_clock_realtime().get_time_ns(),
            });
        }

        for topic in self.subscriptions.reset_after_reconnect() {
            self.send_subscribe(Topic::of(&topic)).await;
        }
    }

    fn refused(&mut self, refusal: LseWsRefusal) {
        let name = self.socket.name();

        if !self.authenticated {
            match self.authenticating.take() {
                Some(waiting) => {
                    self.auth.fail(refusal.to_string());
                    let _ = waiting.send(Err(refusal));
                }
                None => log::error!("LSE's {name} refused the key: {refusal}"),
            }
            return;
        }

        match self.unanswered.pop_front() {
            Some(Unanswered::Subscribe(topic)) => {
                // Kept for the next connection
                self.subscriptions.mark_failure(&topic.topic());
                self.pass(match topic {
                    Topic::Symbol(symbol) => LseWsMessage::Refused { symbol, refusal },
                    Topic::Options(underlying) => LseWsMessage::OptionsRefused {
                        underlying,
                        refusal,
                    },
                });
            }
            Some(Unanswered::Unsubscribe(topic)) => {
                self.subscriptions.confirm_unsubscribe(&topic.topic());
                log::warn!(
                    "LSE's {name} refused the unsubscription of {}: {refusal}",
                    topic.topic()
                );
            }
            None => log::error!("LSE's {name} refused: {refusal}"),
        }
    }

    fn reconnected(&mut self, epoch: u64) {
        log::warn!(
            "LSE's {} reconnected: authenticating the key again",
            self.socket.name()
        );
        self.epoch = epoch;
        self.authenticated = false;
        self.auth.invalidate();
        self.unanswered.clear();

        if matches!(self.gap, Gap::Closed) {
            self.gap = Gap::Open {
                last: self.last_frame,
            };
        }
    }

    async fn send_subscribe(&mut self, topic: Topic) {
        if self.send(topic.subscribe()).await {
            self.unanswered.push_back(Unanswered::Subscribe(topic));
        }
    }

    // Returns whether `frame` was sent, where a frame not sent is never sent later, since
    // subscriptions wait in their state for the next connection. The frame is not logged, since an
    // auth frame holds the key.
    async fn send(&self, frame: String) -> bool {
        let Some(client) = self.client.as_ref().filter(|client| client.is_active()) else {
            return false;
        };

        match client
            .send_text_on_connection(frame, None, self.epoch)
            .await
        {
            Ok(()) => true,
            Err(e) => {
                log::debug!("a frame not sent to LSE's {}: {e}", self.socket.name());
                false
            }
        }
    }

    fn pass(&self, message: LseWsMessage) {
        // The receiver is gone once the client stopped listening
        let _ = self.out.send(message);
    }
}
