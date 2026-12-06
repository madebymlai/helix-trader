//! A mock LSE socket: a WebSocket server on 127.0.0.1 that replays LSE's captured frames.
//!
//! It opens each connection with LSE's captured welcome, records each frame it receives, and
//! answers the frame as a script says.

use std::{
    net::TcpListener,
    sync::{Arc, Condvar, Mutex},
    time::Duration,
};

use nautilus_common::testing::wait_until_async;
use serde_json::Value;
use tungstenite::{
    Message,
    protocol::{CloseFrame, frame::coding::CloseCode},
};

use super::{
    WS_AUTHENTICATED_FUTURES, WS_OPTIONS_SUBSCRIBED_AAPL, WS_OPTIONS_UNSUBSCRIBED_AAPL, WS_PONG,
    WS_SUBSCRIBED_GOLD, WS_TICKS_AAPL_OPTIONS, WS_TICKS_GOLD, WS_UNSUBSCRIBED_GOLD, WS_WELCOME,
};

/// What the peer does after a frame.
#[derive(Debug, Clone)]
pub enum SocketAction {
    /// Sends this text frame.
    Send(String),
    /// Waits until `MockLseSocket::release` is called.
    Hold,
    /// Closes the connection with this code and reason.
    Close(u16, String),
}

// The connection (0, 1, ... in the order they came) and the frame
pub(super) type Received = Arc<Mutex<Vec<(usize, Value)>>>;

type Released = Arc<(Mutex<bool>, Condvar)>;

/// The peer: its address and the frames it received.
#[derive(Debug)]
pub struct MockLseSocket {
    url: String,
    received: Received,
    released: Released,
    closed: Arc<(Mutex<usize>, Condvar)>,
}

impl MockLseSocket {
    /// Starts a peer that answers each frame with `script`, which takes the connection's number
    /// and the frame. Each connection runs on its own thread and opens with LSE's welcome.
    ///
    /// # Panics
    ///
    /// Panics if no port of 127.0.0.1 is free.
    #[must_use]
    pub fn start(script: impl FnMut(usize, &Value) -> Vec<SocketAction> + Send + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a free port");
        let url = format!("ws://{}", listener.local_addr().expect("an address"));
        let received: Received = Arc::default();
        let released: Released = Arc::default();
        let closed: Arc<(Mutex<usize>, Condvar)> = Arc::default();
        let log = Arc::clone(&received);
        let release_log = Arc::clone(&released);
        let closed_log = Arc::clone(&closed);
        let script = Arc::new(Mutex::new(script));

        std::thread::spawn(move || {
            for (connection, stream) in listener.incoming().enumerate() {
                let Ok(stream) = stream else { return };
                let log = Arc::clone(&log);
                let release = Arc::clone(&release_log);
                let closed_log = Arc::clone(&closed_log);
                let script = Arc::clone(&script);

                std::thread::spawn(move || {
                    let finish = || {
                        let (count, signal) = &*closed_log;
                        *count.lock().expect("not poisoned") += 1;
                        signal.notify_all();
                    };
                    let Ok(mut socket) = tungstenite::accept(stream) else {
                        finish();
                        return;
                    };

                    if socket.send(Message::text(WS_WELCOME.trim())).is_err() {
                        finish();
                        return;
                    }

                    while let Ok(message) = socket.read() {
                        let Message::Text(text) = message else {
                            continue;
                        };
                        let Ok(frame) = serde_json::from_str::<Value>(&text) else {
                            continue;
                        };
                        log.lock()
                            .expect("not poisoned")
                            .push((connection, frame.clone()));
                        let actions = (script.lock().expect("not poisoned"))(connection, &frame);
                        for action in actions {
                            match action {
                                SocketAction::Send(text) => {
                                    if socket.send(Message::text(text)).is_err() {
                                        finish();
                                        return;
                                    }
                                }
                                SocketAction::Hold => {
                                    let (released, signal) = &*release;
                                    let guard = released.lock().expect("not poisoned");
                                    drop(
                                        signal
                                            .wait_while(guard, |released| !*released)
                                            .expect("not poisoned"),
                                    );
                                }
                                SocketAction::Close(code, reason) => {
                                    let _ = socket.close(Some(CloseFrame {
                                        code: CloseCode::from(code),
                                        reason: reason.into(),
                                    }));
                                    let _ = socket.flush();

                                    // Drains until the client answers the close
                                    while socket.read().is_ok() {}
                                    finish();
                                    return;
                                }
                            }
                        }
                    }
                    finish();
                });
            }
        });
        Self {
            url,
            received,
            released,
            closed,
        }
    }

    /// Lets every held connection (`SocketAction::Hold`) go on.
    pub fn release(&self) {
        let (released, signal) = &*self.released;
        *released.lock().expect("not poisoned") = true;
        signal.notify_all();
    }

    /// Blocks up to 10 s until at least `count` peer connections have closed.
    ///
    /// # Panics
    ///
    /// Panics if fewer than `count` connections close within 10 s.
    pub fn wait_closed(&self, count: usize) {
        let (closed, signal) = &*self.closed;
        let guard = closed.lock().expect("not poisoned");
        let (guard, _) = signal
            .wait_timeout_while(guard, Duration::from_secs(10), |n| *n < count)
            .expect("not poisoned");
        assert!(
            *guard >= count,
            "expected at least {count} closed connections, saw {}",
            *guard
        );
    }

    /// Returns the peer's address.
    #[must_use]
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Returns the frames received so far, in the order they came, pings aside.
    #[must_use]
    pub fn received(&self) -> Vec<(usize, Value)> {
        self.received
            .lock()
            .expect("not poisoned")
            .iter()
            .filter(|(_, frame)| frame["action"] != "ping")
            .cloned()
            .collect()
    }

    /// Waits, up to 10 s, until a frame `matches`, pings included.
    ///
    /// # Panics
    ///
    /// Panics if none does within 10 s.
    pub async fn wait_until_any(&self, matches: impl Fn(&Value) -> bool) {
        wait_until_async(
            || {
                let met = self
                    .received
                    .lock()
                    .expect("not poisoned")
                    .iter()
                    .any(|(_, frame)| matches(frame));
                async move { met }
            },
            Duration::from_secs(10),
        )
        .await;
    }

    /// Waits, up to 10 s, until `condition` holds on the frames received (`received`), and returns
    /// them.
    ///
    /// # Panics
    ///
    /// Panics if it does not hold within 10 s.
    pub async fn wait_until(
        &self,
        condition: impl Fn(&[(usize, Value)]) -> bool,
    ) -> Vec<(usize, Value)> {
        wait_until_async(
            || {
                let met = condition(&self.received());
                async move { met }
            },
            Duration::from_secs(10),
        )
        .await;
        self.received()
    }
}

/// Returns what LSE's data-ws answers the free key, from its first captures.
///
/// It answers:
/// - The key, with its futures (`WS_AUTHENTICATED_FUTURES`, 16 subscriptions a connection).
/// - `GOLD.F`'s subscription, with its three captured ticks (see `socket_answer`).
///
/// # Panics
///
/// Panics if data-ws has no answer for `frame` here.
#[must_use]
pub fn data_ws_answer(frame: &Value) -> Vec<SocketAction> {
    socket_answer(WS_AUTHENTICATED_FUTURES, WS_TICKS_GOLD, frame)
}

/// Returns what an LSE socket answers the free key, from its captures:
/// - The key, with `authenticated`.
/// - A subscription, with its acknowledgement, then the ticks of its symbol among `ticks`, one
///   per line.
/// - An unsubscription, with its acknowledgement.
/// - A ping, with a pong.
///
/// From LSE's documentation, it also answers:
/// - A chain's subscription, with its acknowledgement, then the ticks of its contracts among
///   `WS_TICKS_AAPL_OPTIONS`.
/// - A chain's unsubscription, with its acknowledgement.
///
/// # Panics
///
/// Panics if the socket has no answer for `frame` here, or if a line of `ticks` is no tick.
#[must_use]
pub fn socket_answer(authenticated: &str, ticks: &str, frame: &Value) -> Vec<SocketAction> {
    let send = |text: &str| SocketAction::Send(text.trim().to_string());
    let symbol = frame["symbol"].as_str().unwrap_or_default();
    match frame["action"].as_str() {
        Some("auth") => vec![send(authenticated)],
        Some("subscribe") => {
            let mut answer = vec![send(&WS_SUBSCRIBED_GOLD.replace("GOLD.F", symbol))];
            answer.extend(
                ticks
                    .lines()
                    .filter(|line| {
                        let tick: Value = serde_json::from_str(line).expect("a tick a line");
                        tick["symbol"] == symbol
                    })
                    .map(send),
            );
            answer
        }
        Some("unsubscribe") => vec![send(&WS_UNSUBSCRIBED_GOLD.replace("GOLD.F", symbol))],
        Some("subscribe_options") => {
            let underlying = frame["underlying"].as_str().unwrap_or_default();
            let mut answer = vec![send(
                &WS_OPTIONS_SUBSCRIBED_AAPL.replace("AAPL", underlying),
            )];
            answer.extend(
                WS_TICKS_AAPL_OPTIONS
                    .lines()
                    .filter(|line| {
                        let tick: Value = serde_json::from_str(line).expect("a tick a line");

                        // An OSI symbol without spaces: its root, then 15 characters of expiry,
                        // kind and strike.
                        let contract = tick["symbol"].as_str().expect("a symbol");
                        contract
                            .len()
                            .checked_sub(15)
                            .is_some_and(|end| contract[..end] == *underlying)
                    })
                    .map(send),
            );
            answer
        }
        Some("unsubscribe_options") => {
            let underlying = frame["underlying"].as_str().unwrap_or_default();
            vec![send(
                &WS_OPTIONS_UNSUBSCRIBED_AAPL.replace("AAPL", underlying),
            )]
        }
        Some("ping") => vec![send(WS_PONG)],
        _ => panic!("the socket has no answer here for {frame}"),
    }
}
