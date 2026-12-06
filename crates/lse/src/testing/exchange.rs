//! Mocks LSE's exchange streams for the tests: CME Globex and Nasdaq TotalView, which share one
//! protocol.
//!
//! The module holds their frames. They were captured with the CME Group Lite+ key or built from
//! LSE's documentation (`test_data/README.md`). It also holds `MockExchangeStream`, a WebSocket
//! server on 127.0.0.1. The mock:
//! - Takes a connection only with the key of the stream's plan in its `X-API-Key` header, as LSE
//!   does.
//! - Answers the subscription as a script says.
//! - Records each subscription and key.

use std::{
    ffi::c_char,
    net::TcpListener,
    sync::{Arc, Condvar, Mutex},
    time::Duration,
};

use dbn::{
    BidAskPair, FlagSet, HasRType, MboMsg, Mbp1Msg, Mbp10Msg, RecordHeader, RecordRef, rtype,
};
use nautilus_common::testing::wait_until_async;
use serde_json::Value;
use tungstenite::{
    Message,
    handshake::server::{ErrorResponse, Request, Response},
    http::StatusCode,
    protocol::{CloseFrame, frame::coding::CloseCode},
};

use super::{CME_API_KEY, NASDAQ_API_KEY};

/// LSE's CME stream at Level 1 in the `dbn` encoding, captured on 13 November 2026 after CME's
/// Friday close.
///
/// One connection subscribes GCZ6 and GCG7. The capture holds the `hello`, then for each contract
/// a `snapshot_begin`, the best bid and offer at the close as a binary frame, and a
/// `snapshot_end`. Each line is one frame: a text frame as sent, or a binary frame in hex.
pub const CME_GCZ6_GCG7: &str = include_str!("../../test_data/cme_stream_gcz6_gcg7_l1_dbn.txt");

/// GCZ6's opening of `CME_GCZ6_GCG7` asked in the `json` encoding a minute before.
pub const CME_GCZ6_JSON: &str = include_str!("../../test_data/cme_stream_gcz6_l1_json.txt");

/// The first six messages of a Level 1 subscription to ESZ6 in the `json` encoding, from LSE's
/// WebSocket documentation ("Server messages", read 28 November 2026). The last is a trade in
/// which a seller took the bid (side `A`).
pub const CME_ESZ6_DOCUMENTED: &str =
    include_str!("../../test_data/cme_stream_esz6_l1_json_documented.txt");

/// A Level 2 session of GCZ6 in the `json` encoding, built from LSE's WebSocket documentation
/// ("What you receive", "The record"), as helix's key holds no Level 2.
///
/// It has three changes of the book after the opening. The levels after each change are those of
/// `GCZ26_BOOK`'s rows.
pub const CME_GCZ6_L2_DOCUMENTED: &str =
    include_str!("../../test_data/cme_stream_gcz6_l2_json_documented.txt");

/// A Level 3 session of GCZ6 in the `json` encoding, built from LSE's WebSocket documentation, as
/// helix's key holds no Level 3.
///
/// It has an opening with no book, then five order events. The orders are those of
/// `GCZ26_ORDERS`. In each exchange message, the last one is flagged 128.
pub const CME_GCZ6_L3_DOCUMENTED: &str =
    include_str!("../../test_data/cme_stream_gcz6_l3_json_documented.txt");

/// LSE's captured close, as JSON, of a Level 2 or 3 subscription on a Lite+ key.
pub const CME_LEVEL_REQUIRED: &str = include_str!("../../test_data/cme_close_level_required.json");

/// LSE's HTTP 401 to a stream connection with no CME Group key.
pub const CME_KEY_UNKNOWN: &str = include_str!("../../test_data/cme_stream_key_unknown.json");

/// LSE's captured close, as JSON, of a subscription to a contract the stream does not carry.
pub const CME_SYMBOL_UNAVAILABLE: &str =
    include_str!("../../test_data/cme_close_symbol_unavailable.json");

/// The contract of `CME_ESZ6_DOCUMENTED` under Databento's id.
pub const ESZ26: &str = "ESZ26.XCME";

/// NVDA's sessions of Nasdaq TotalView at Levels 1, 2 and 3 in the `json` encoding.
///
/// They are built from LSE's WebSocket documentation, which says the Nasdaq stream "sends the same
/// messages for stocks" as the CME stream. They are built because no helix key holds a Nasdaq plan
/// (`test_data/README.md`). Each matches the GCZ6 or ESZ6 session of its level, with prices at a
/// cent and the rows of `NVDA_BOOK` and `NVDA_ORDERS`.
pub const NASDAQ_NVDA_L1_DOCUMENTED: &str =
    include_str!("../../test_data/nasdaq_stream_nvda_l1_json_documented.txt");
pub const NASDAQ_NVDA_L2_DOCUMENTED: &str =
    include_str!("../../test_data/nasdaq_stream_nvda_l2_json_documented.txt");
pub const NASDAQ_NVDA_L3_DOCUMENTED: &str =
    include_str!("../../test_data/nasdaq_stream_nvda_l3_json_documented.txt");

/// LSE's HTTP 401 to a Nasdaq stream connection with a key of no Nasdaq plan.
pub const NASDAQ_KEY_UNKNOWN: &str = include_str!("../../test_data/nasdaq_stream_key_unknown.json");

/// A frame of the stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamFrame {
    Text(String),
    Binary(Vec<u8>),
}

/// Returns the frames of a captured session, one per line.
///
/// A line is a JSON text frame or a binary frame in hex.
///
/// # Panics
///
/// Panics if a line is neither.
#[must_use]
pub fn frames(captured: &str) -> Vec<StreamFrame> {
    captured
        .lines()
        .filter(|line| !line.is_empty())
        .map(|line| {
            if line.starts_with('{') {
                StreamFrame::Text(line.to_string())
            } else {
                StreamFrame::Binary(
                    (0..line.len())
                        .step_by(2)
                        .map(|at| u8::from_str_radix(&line[at..at + 2], 16).expect("hex"))
                        .collect(),
                )
            }
        })
        .collect()
}

/// Returns the frames of a `json` session as LSE sends them in the `dbn` encoding.
///
/// The `hello`, which names the `dbn` encoding, and the snapshot markers stay JSON text.
///
/// # Panics
///
/// Panics if a message is not JSON, or if `dbn_frame` cannot write a record.
#[must_use]
pub fn dbn_frames(json_encoded: &str) -> Vec<StreamFrame> {
    json_encoded
        .lines()
        .filter(|line| !line.is_empty())
        .map(|line| {
            let mut message: Value = serde_json::from_str(line).expect("JSON");
            match message["type"].as_str() {
                Some("hello") => {
                    message["encoding"] = Value::from("dbn");
                    StreamFrame::Text(message.to_string())
                }
                Some("snapshot_book" | "mbp1" | "mbp10" | "mbo") => {
                    StreamFrame::Binary(dbn_frame(line))
                }
                _ => StreamFrame::Text(line.to_string()),
            }
        })
        .collect()
}

/// Returns the binary frame LSE sends in the `dbn` encoding for `message`, a record of the `json`
/// encoding (`snapshot_book`, `mbp1`, `mbp10` or `mbo`), as LSE's documentation describes it.
///
/// The frame is a 24-byte little-endian header, then the record. The header holds:
/// - `L3DB`.
/// - Version 1.
/// - A kind byte: 1 in a snapshot, 2 live.
/// - Two unused bytes.
/// - The message's sequence, in 8 bytes.
/// - The contract's number, in 4 bytes.
/// - A record count, in 4 bytes.
///
/// The record is Databento's, of the type its `rtype` names: `Mbp1Msg` (1), `Mbp10Msg` (10) or
/// `MboMsg` (160). Its `channel_id`, which LSE does not list, is 0.
///
/// # Panics
///
/// Panics if `message` is not such a record.
#[must_use]
pub fn dbn_frame(message: &str) -> Vec<u8> {
    let message: Value = serde_json::from_str(message).expect("JSON");
    let kind: u8 = match message["type"].as_str() {
        Some("snapshot_book") => 1,
        Some("mbp1" | "mbp10" | "mbo") => 2,
        other => panic!("{other:?} is no record message"),
    };
    let record = &message["record"];
    let instrument_id = u32::try_from(whole(&record["instrument_id"])).expect("u32");
    let bytes = match u8::try_from(whole(&record["rtype"])).expect("u8") {
        rtype::MBP_1 => {
            let mbp1 = Mbp1Msg {
                hd: header::<Mbp1Msg>(rtype::MBP_1, record),
                price: price(&record["price"]),
                size: u32::try_from(whole(&record["size"])).expect("u32"),
                action: char_of(&record["action"]),
                side: char_of(&record["side"]),
                flags: FlagSet::new(u8::try_from(whole(&record["flags"])).expect("u8")),
                depth: u8::try_from(whole(&record["depth"])).expect("u8"),
                ts_recv: time(&record["ts_recv"]),
                ts_in_delta: i32::try_from(record["ts_in_delta"].as_i64().expect("i32"))
                    .expect("i32"),
                sequence: u32::try_from(whole(&record["sequence"])).expect("u32"),
                levels: [level(&record["levels"][0])],
            };
            RecordRef::from(&mbp1).as_ref().to_vec()
        }
        rtype::MBP_10 => {
            let mbp10 = Mbp10Msg {
                hd: header::<Mbp10Msg>(rtype::MBP_10, record),
                price: price(&record["price"]),
                size: u32::try_from(whole(&record["size"])).expect("u32"),
                action: char_of(&record["action"]),
                side: char_of(&record["side"]),
                flags: FlagSet::new(u8::try_from(whole(&record["flags"])).expect("u8")),
                depth: u8::try_from(whole(&record["depth"])).expect("u8"),
                ts_recv: time(&record["ts_recv"]),
                ts_in_delta: i32::try_from(record["ts_in_delta"].as_i64().expect("i32"))
                    .expect("i32"),
                sequence: u32::try_from(whole(&record["sequence"])).expect("u32"),
                levels: std::array::from_fn(|at| level(&record["levels"][at])),
            };
            RecordRef::from(&mbp10).as_ref().to_vec()
        }
        rtype::MBO => {
            let mbo = MboMsg {
                hd: header::<MboMsg>(rtype::MBO, record),
                order_id: text_number(&record["order_id"])
                    .parse()
                    .expect("an order id"),
                price: price(&record["price"]),
                size: u32::try_from(whole(&record["size"])).expect("u32"),
                flags: FlagSet::new(u8::try_from(whole(&record["flags"])).expect("u8")),
                channel_id: 0,
                action: char_of(&record["action"]),
                side: char_of(&record["side"]),
                ts_recv: time(&record["ts_recv"]),
                ts_in_delta: i32::try_from(record["ts_in_delta"].as_i64().expect("i32"))
                    .expect("i32"),
                sequence: u32::try_from(whole(&record["sequence"])).expect("u32"),
            };
            RecordRef::from(&mbo).as_ref().to_vec()
        }
        other => panic!("a record of rtype {other}, none of LSE's levels"),
    };
    let mut frame = Vec::with_capacity(24 + bytes.len());
    frame.extend_from_slice(b"L3DB");
    frame.extend_from_slice(&[1, kind, 0, 0]);
    frame.extend_from_slice(&whole(&message["sequence"]).to_le_bytes());
    frame.extend_from_slice(&instrument_id.to_le_bytes());
    frame.extend_from_slice(&1_u32.to_le_bytes());
    frame.extend_from_slice(&bytes);
    frame
}

fn whole(value: &Value) -> u64 {
    value.as_u64().expect("a whole number")
}

fn text_number(value: &Value) -> &str {
    value.as_str().expect("a number as a string")
}

fn price(value: &Value) -> i64 {
    text_number(value).parse().expect("a price")
}

fn time(value: &Value) -> u64 {
    text_number(value).parse().expect("a time")
}

fn char_of(value: &Value) -> c_char {
    value.as_str().expect("a character").as_bytes()[0] as c_char
}

fn header<R: HasRType>(rtype: u8, record: &Value) -> RecordHeader {
    RecordHeader::new::<R>(
        rtype,
        u16::try_from(whole(&record["publisher_id"])).expect("u16"),
        u32::try_from(whole(&record["instrument_id"])).expect("u32"),
        time(&record["ts_event"]),
    )
}

fn level(level: &Value) -> BidAskPair {
    BidAskPair {
        bid_px: price(&level["bid_px"]),
        ask_px: price(&level["ask_px"]),
        bid_sz: u32::try_from(whole(&level["bid_sz"])).expect("u32"),
        ask_sz: u32::try_from(whole(&level["ask_sz"])).expect("u32"),
        bid_ct: u32::try_from(whole(&level["bid_ct"])).expect("u32"),
        ask_ct: u32::try_from(whole(&level["ask_ct"])).expect("u32"),
    }
}

/// What the mock stream does after a connection's subscription.
#[derive(Debug, Clone)]
pub enum StreamAction {
    /// Sends this frame.
    Send(StreamFrame),
    /// Closes the connection with this code and reason.
    Close(u16, String),
    /// Sends nothing more until the test releases the stream (`MockExchangeStream::release`).
    Hold,
}

type Released = Arc<(Mutex<bool>, Condvar)>;

// The connection (0, 1, ... in the order they came) and the frame
type Received = Arc<Mutex<Vec<(usize, Value)>>>;

// Each connection's first subscription, by the connection, with the others open then
type OpenBeside = Arc<Mutex<Vec<(usize, Vec<usize>)>>>;

// The connections open, each with the level it subscribed at, if it has, signaled as one closes
type Open = Arc<(Mutex<Vec<(usize, Option<u64>)>>, Condvar)>;

/// How long a connection's subscription waits for another connection at its level to close, which
/// a client changing the level's subscription has asked before it subscribes.
const CLOSE_WAIT: Duration = Duration::from_secs(1);

/// The mock stream: its address, the frames it received and the key each connection offered.
#[derive(Debug)]
pub struct MockExchangeStream {
    url: String,
    received: Received,
    keys: Arc<Mutex<Vec<Option<String>>>>,
    released: Released,
    open_beside: OpenBeside,
    closed: Arc<(Mutex<usize>, Condvar)>,
}

impl MockExchangeStream {
    /// Starts LSE's CME stream. It answers each connection's subscription with `script`, takes
    /// `CME_API_KEY` and refuses any other key with LSE's 401 (`CME_KEY_UNKNOWN`).
    ///
    /// # Panics
    ///
    /// Panics if no port of 127.0.0.1 is free.
    #[must_use]
    pub fn cme(script: impl FnMut(usize, &Value) -> Vec<StreamAction> + Send + 'static) -> Self {
        Self::start(CME_API_KEY, CME_KEY_UNKNOWN, script)
    }

    /// Starts LSE's Nasdaq stream. It answers each connection's subscription with `script`, takes
    /// `NASDAQ_API_KEY` and refuses any other key with LSE's 401 (`NASDAQ_KEY_UNKNOWN`).
    ///
    /// # Panics
    ///
    /// Panics if no port of 127.0.0.1 is free.
    #[must_use]
    pub fn nasdaq(script: impl FnMut(usize, &Value) -> Vec<StreamAction> + Send + 'static) -> Self {
        Self::start(NASDAQ_API_KEY, NASDAQ_KEY_UNKNOWN, script)
    }

    // A connection without `api_key` in its `X-API-Key` header is refused with HTTP 401 and
    // `refusal`.
    fn start(
        api_key: &'static str,
        refusal: &'static str,
        script: impl FnMut(usize, &Value) -> Vec<StreamAction> + Send + 'static,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a free port");
        let url = format!(
            "ws://{}/v1/stream",
            listener.local_addr().expect("an address")
        );
        let received: Received = Arc::default();
        let keys: Arc<Mutex<Vec<Option<String>>>> = Arc::default();
        let released: Released = Arc::default();
        let open: Open = Arc::default();
        let open_beside: OpenBeside = Arc::default();
        let closed_count: Arc<(Mutex<usize>, Condvar)> = Arc::default();
        let (log, key_log, release) = (
            Arc::clone(&received),
            Arc::clone(&keys),
            Arc::clone(&released),
        );
        let (open_log, beside_log, closed_log) = (
            Arc::clone(&open),
            Arc::clone(&open_beside),
            Arc::clone(&closed_count),
        );
        let script = Arc::new(Mutex::new(script));

        std::thread::spawn(move || {
            let mut connection = 0;

            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                let (log, key_log, script, release) = (
                    Arc::clone(&log),
                    Arc::clone(&key_log),
                    Arc::clone(&script),
                    Arc::clone(&release),
                );
                let (open, beside, closed_log) = (
                    Arc::clone(&open_log),
                    Arc::clone(&beside_log),
                    Arc::clone(&closed_log),
                );
                let accepted =
                    tungstenite::accept_hdr(stream, |request: &Request, response: Response| {
                        let key = request
                            .headers()
                            .get("x-api-key")
                            .and_then(|key| key.to_str().ok())
                            .map(ToString::to_string);
                        let known = key.as_deref() == Some(api_key);
                        key_log.lock().expect("not poisoned").push(key);

                        if known {
                            Ok(response)
                        } else {
                            let mut refused = ErrorResponse::new(Some(refusal.to_string()));
                            *refused.status_mut() = StatusCode::UNAUTHORIZED;
                            Err(refused)
                        }
                    });
                let Ok(mut socket) = accepted else {
                    continue;
                };
                let this = connection;
                connection += 1;
                open.0.lock().expect("not poisoned").push((this, None));

                std::thread::spawn(move || {
                    let closed = || {
                        let (connections, signal) = &*open;
                        let mut connections = connections.lock().expect("not poisoned");
                        let before = connections.len();
                        connections.retain(|(of, _)| *of != this);
                        if connections.len() < before {
                            let (count, closed_signal) = &*closed_log;
                            *count.lock().expect("not poisoned") += 1;
                            closed_signal.notify_all();
                        }
                        signal.notify_all();
                    };
                    let mut answered = false;

                    while let Ok(message) = socket.read() {
                        if message.is_close() {
                            closed();
                        }
                        let Message::Text(text) = message else {
                            continue;
                        };
                        let Ok(frame) = serde_json::from_str::<Value>(&text) else {
                            continue;
                        };
                        log.lock()
                            .expect("not poisoned")
                            .push((this, frame.clone()));

                        if answered {
                            continue;
                        }
                        answered = true;

                        // A connection the client closed before this one subscribed may not have
                        // read its close yet, as its thread runs apart from this one.
                        let level = frame["level"].as_u64();
                        let (connections, signal) = &*open;
                        let mut connections = connections.lock().expect("not poisoned");
                        if let Some(own) = connections.iter_mut().find(|(of, _)| *of == this) {
                            own.1 = level;
                        }
                        let (connections, _) = signal
                            .wait_timeout_while(connections, CLOSE_WAIT, |connections| {
                                connections
                                    .iter()
                                    .any(|(of, at)| *of != this && *at == level)
                            })
                            .expect("not poisoned");
                        let others: Vec<usize> = connections
                            .iter()
                            .map(|(of, _)| *of)
                            .filter(|of| *of != this)
                            .collect();
                        drop(connections);
                        beside.lock().expect("not poisoned").push((this, others));
                        let actions = (script.lock().expect("not poisoned"))(this, &frame);
                        for action in actions {
                            let sent = match action {
                                StreamAction::Send(StreamFrame::Text(text)) => {
                                    socket.send(Message::text(text))
                                }
                                StreamAction::Send(StreamFrame::Binary(bytes)) => {
                                    socket.send(Message::binary(bytes))
                                }
                                StreamAction::Hold => {
                                    let (released, signal) = &*release;
                                    let guard = released.lock().expect("not poisoned");
                                    drop(
                                        signal
                                            .wait_while(guard, |released| !*released)
                                            .expect("not poisoned"),
                                    );
                                    Ok(())
                                }
                                StreamAction::Close(code, reason) => {
                                    let _ = socket.close(Some(CloseFrame {
                                        code: CloseCode::from(code),
                                        reason: reason.into(),
                                    }));
                                    let _ = socket.flush();

                                    // Drains until the client answers the close
                                    while socket.read().is_ok() {}
                                    closed();
                                    return;
                                }
                            };

                            if sent.is_err() {
                                closed();
                                return;
                            }
                        }
                    }
                    closed();
                });
            }
        });
        Self {
            url,
            received,
            keys,
            released,
            open_beside,
            closed: closed_count,
        }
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

    /// Returns each connection's first subscription, by the connection, with the other
    /// connections still open when it came: LSE counts the contracts of every connection of the
    /// account open at once.
    #[must_use]
    pub fn open_beside_subscriptions(&self) -> Vec<(usize, Vec<usize>)> {
        self.open_beside.lock().expect("not poisoned").clone()
    }

    /// Lets every held connection (`StreamAction::Hold`) go on.
    pub fn release(&self) {
        let (released, signal) = &*self.released;
        *released.lock().expect("not poisoned") = true;
        signal.notify_all();
    }

    /// Returns the stream's address.
    #[must_use]
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Returns the frames received so far, in the order they came.
    #[must_use]
    pub fn received(&self) -> Vec<(usize, Value)> {
        self.received.lock().expect("not poisoned").clone()
    }

    /// Returns the key each connection offered, in the order they came.
    #[must_use]
    pub fn keys(&self) -> Vec<Option<String>> {
        self.keys.lock().expect("not poisoned").clone()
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

/// Returns `frames` sent, as a script's answer.
#[must_use]
pub fn sent(frames: Vec<StreamFrame>) -> Vec<StreamAction> {
    frames.into_iter().map(StreamAction::Send).collect()
}

/// Returns `frames` sent, held after the first `opened` until the test releases the stream.
#[must_use]
pub fn held(frames: Vec<StreamFrame>, opened: usize) -> Vec<StreamAction> {
    let mut actions = sent(frames);
    actions.insert(opened, StreamAction::Hold);
    actions
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    /// GCZ6's opening, captured in both encodings, matches LSE's `dbn` documentation to the byte.
    #[rstest]
    fn a_record_of_the_json_encoding_is_the_binary_frame_lse_sends_in_the_dbn_encoding() {
        let snapshot_book = CME_GCZ6_JSON
            .lines()
            .find(|line| line.contains("\"snapshot_book\""))
            .unwrap();
        let captured = frames(CME_GCZ6_GCG7)
            .into_iter()
            .find_map(|frame| match frame {
                StreamFrame::Binary(bytes) => Some(bytes),
                StreamFrame::Text(_) => None,
            })
            .unwrap();

        assert_eq!(dbn_frame(snapshot_book), captured);
    }
}
