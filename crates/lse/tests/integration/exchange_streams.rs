//! Tests the data client's exchange data through its factory.
//!
//! The tests cover CME Group contracts and `XNAS` stocks on the mock CME and Nasdaq streams, at
//! Levels 1 to 3.
//!
//! LSE's documented sessions:
//!
//! - Level 1 of ESZ6 on the CME stream (looked up in LSE's catalogue with the CME key) opens with
//!   the best bid and offer, then a change of them and a trade record's quote and trade. The trade
//!   has the record's aggressor side, a seller who took the bid, and the record's sequence as its
//!   id.
//! - Level 1 of NVDA on the Nasdaq stream (taken by its ticker, with LSE's catalogue asked nothing)
//!   follows the same course, its trade a buyer's who took the offer.
//! - Level 2 of GCZ6 and NVDA opens with the last ten levels a side, then the book after each of
//!   three changes: the best bid's size is cut, an order joins the best ask, the ninth ask level
//!   is removed.
//! - Level 3 has no opening book, so the deltas start at the first order event. The events of each
//!   exchange message come as one batch ending `F_LAST`: a buy and a sell order are added at one
//!   time, the buy's size changes, and the sell is removed. LSE ends its message with an event of
//!   no action, which gives no delta.
//!
//! Each record is stamped when LSE received it (`ts_recv`), as Nautilus' Databento decoder does,
//! and numbered by its sequence on the stream.
//!
//! GCZ6 is the front contract and GCG7 its next, which a roll subscribes. Once a contract has
//! expired, LSE refuses a subscription naming it (`symbol unavailable`, a close with 1008, which is
//! not reconnected), so a reconnection names the live contracts alone.

use std::{
    cell::RefCell,
    num::{NonZeroU32, NonZeroUsize},
    rc::Rc,
    time::Duration,
};

use jiff::Timestamp;
use lse::{
    LseDataClientConfig, LseDataClientFactory,
    testing::{
        CME_API_KEY, CME_ESZ6_DOCUMENTED, CME_GCZ6_GCG7, CME_GCZ6_L2_DOCUMENTED,
        CME_GCZ6_L3_DOCUMENTED, CME_LEVEL_REQUIRED, CME_SYMBOL_UNAVAILABLE, ESZ26, GCZ26,
        MockExchangeStream, MockLse, NASDAQ_API_KEY, NASDAQ_NVDA_L1_DOCUMENTED,
        NASDAQ_NVDA_L2_DOCUMENTED, NASDAQ_NVDA_L3_DOCUMENTED, NVDA, OGF27_P3500,
        PAIRS_CME_OPTIONS_GCG7, PAIRS_CME_OPTIONS_GCG7_WITHOUT_OG3Z6_P3700,
        PAIRS_CME_OPTIONS_GCG27, PAIRS_ESZ6, PAIRS_GCG7, PAIRS_GCZ6, Reply, StreamAction,
        StreamFrame, dbn_frames, esz26, frames, gcz26, held, nvda, ogf27_p3500, sent,
    },
};
use nautilus_common::{
    cache::Cache,
    clients::DataClient,
    clock::{Clock, VirtualClock},
    factories::DataClientFactory,
    live::runner::replace_data_event_sender,
    messages::{
        DataEvent,
        data::{
            SubscribeBookDeltas, SubscribeBookDepth, SubscribeQuotes, SubscribeTrades,
            UnsubscribeBookDepth, UnsubscribeQuotes, UnsubscribeTrades,
        },
    },
    testing::wait_until_async,
};
use nautilus_core::{UUID4, UnixNanos, string::secret::SecretString};
use nautilus_model::{
    data::{BookOrder, Data, OrderBookDelta, QuoteTick, TradeTick},
    enums::{AggressorSide, BookAction, BookType, OptionKind, OrderSide, RecordFlag},
    identifiers::{ClientId, InstrumentId, Symbol, TradeId},
    instruments::{Instrument, InstrumentAny},
    types::{Price, Quantity},
};
use rstest::rstest;
use serde_json::{Value, json};

type Events = tokio::sync::mpsc::UnboundedReceiver<DataEvent>;

const GCG27: &str = "GCG27.XCEC";

fn gcg27() -> InstrumentAny {
    let InstrumentAny::FuturesContract(mut contract) = gcz26() else {
        unreachable!("a futures contract")
    };
    contract.id = InstrumentId::from(GCG27);
    contract.raw_symbol = Symbol::from("GCG7");
    InstrumentAny::FuturesContract(contract)
}

async fn streaming(
    lse: &MockLse,
    stream: &MockExchangeStream,
    streamed: &[&str],
    instruments: Vec<InstrumentAny>,
) -> (Box<dyn DataClient>, anyhow::Result<()>, Events) {
    streaming_with(&cme_config(lse, stream, streamed), instruments).await
}

fn cme_config(
    lse: &MockLse,
    stream: &MockExchangeStream,
    streamed: &[&str],
) -> LseDataClientConfig {
    LseDataClientConfig::builder()
        .cme_api_key(SecretString::from(CME_API_KEY))
        .base_url_http(lse.url().to_string())
        .base_url_ws_cme(stream.url().to_string())
        .cme_calls_per_minute(NonZeroU32::new(6000).unwrap())
        .stream_ids(ids(streamed))
        .build()
}

fn nasdaq_config(lse: &MockLse, stream: &MockExchangeStream, key: &str) -> LseDataClientConfig {
    LseDataClientConfig::builder()
        .nasdaq_api_key(SecretString::from(key))
        .base_url_http(lse.url().to_string())
        .base_url_ws_nasdaq(stream.url().to_string())
        .stream_ids(ids(&[NVDA]))
        .build()
}

type Configured = fn(&MockLse, &MockExchangeStream) -> LseDataClientConfig;

fn esz26_on_cme(lse: &MockLse, stream: &MockExchangeStream) -> LseDataClientConfig {
    cme_config(lse, stream, &[ESZ26])
}

fn gcz26_on_cme(lse: &MockLse, stream: &MockExchangeStream) -> LseDataClientConfig {
    cme_config(lse, stream, &[GCZ26])
}

fn nvda_on_nasdaq(lse: &MockLse, stream: &MockExchangeStream) -> LseDataClientConfig {
    nasdaq_config(lse, stream, NASDAQ_API_KEY)
}

async fn streaming_with(
    config: &LseDataClientConfig,
    instruments: Vec<InstrumentAny>,
) -> (Box<dyn DataClient>, anyhow::Result<()>, Events) {
    let (tx, events) = tokio::sync::mpsc::unbounded_channel();
    replace_data_event_sender(tx);
    let mut cache = Cache::default();
    for instrument in instruments {
        cache.add_instrument(instrument).unwrap();
    }
    let factory = LseDataClientFactory::new();
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let mut client = factory
        .create(
            factory.name(),
            config,
            Rc::new(RefCell::new(cache)).into(),
            clock,
        )
        .unwrap();
    let connected = client.connect().await;
    (client, connected, events)
}

fn ids(ids: &[&str]) -> Vec<InstrumentId> {
    ids.iter().map(|&id| InstrumentId::from(id)).collect()
}

fn quotes_of(of: &[&str]) -> SubscribeQuotes {
    SubscribeQuotes::new(
        ids(of),
        Some(ClientId::from("LSE")),
        None,
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    )
}

fn trades_of(of: &[&str]) -> SubscribeTrades {
    SubscribeTrades::new(
        ids(of),
        Some(ClientId::from("LSE")),
        None,
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    )
}

async fn next(events: &mut Events) -> Data {
    let event = tokio::time::timeout(Duration::from_secs(10), events.recv())
        .await
        .expect("no data event within 10 s")
        .unwrap();
    let DataEvent::Data(data) = event else {
        panic!("not data: {event:?}")
    };
    data
}

fn es_quote(
    (bid, bid_size): (&str, u64),
    (ask, ask_size): (&str, u64),
    ts_recv: u64,
    ts_init: UnixNanos,
) -> Data {
    Data::Quote(QuoteTick::new(
        InstrumentId::from(ESZ26),
        Price::from(bid),
        Price::from(ask),
        Quantity::from(bid_size),
        Quantity::from(ask_size),
        UnixNanos::from(ts_recv),
        ts_init,
    ))
}

/// Returns the quote or trade `data` stamped as made at nought. The client's clock is no fact of
/// LSE's.
fn made_at_nought(data: Data) -> Data {
    match data {
        Data::Quote(quote) => Data::Quote(QuoteTick {
            ts_init: UnixNanos::default(),
            ..quote
        }),
        Data::Trade(trade) => Data::Trade(TradeTick {
            ts_init: UnixNanos::default(),
            ..trade
        }),
        other => panic!("neither a quote nor a trade: {other:?}"),
    }
}

#[rstest]
#[case::a_cme_group_contract(
    MockLse::start(vec![Reply::json(PAIRS_ESZ6)]),
    MockExchangeStream::cme(|_, _| held(dbn_frames(CME_ESZ6_DOCUMENTED), 4)),
    esz26_on_cme,
    esz26(),
    [
        es_quote(("7012.75", 2), ("7013.25", 1), 1_795_388_645_130_182_942, UnixNanos::default()),
        es_quote(("7012.75", 1), ("7013.25", 1), 1_795_388_645_202_999_061, UnixNanos::default()),
        es_quote(("7012.75", 1), ("7013.25", 1), 1_795_388_645_203_315_115, UnixNanos::default()),
        Data::Trade(TradeTick::new(
            InstrumentId::from(ESZ26),
            Price::from("7012.75"),
            Quantity::from(1),
            AggressorSide::Sell,
            TradeId::new("20542"),
            UnixNanos::from(1_795_388_645_203_315_115),
            UnixNanos::default(),
        )),
    ],
    &[("/v3/pairs", Some("ESZ6"), Some(CME_API_KEY))],
    ("ESZ6", CME_API_KEY),
)]
#[case::an_xnas_stock(
    MockLse::start(vec![]),
    MockExchangeStream::nasdaq(|_, _| held(dbn_frames(NASDAQ_NVDA_L1_DOCUMENTED), 4)),
    nvda_on_nasdaq,
    nvda(),
    [
        nvda_quote(("211.15", 200), ("211.17", 900), "14:30:00.000471", UnixNanos::default()),
        nvda_quote(("211.15", 100), ("211.17", 900), "14:30:00.001706", UnixNanos::default()),
        nvda_quote(("211.15", 100), ("211.17", 800), "14:30:00.001862", UnixNanos::default()),
        Data::Trade(TradeTick::new(
            InstrumentId::from(NVDA),
            Price::from("211.17"),
            Quantity::from(100),
            AggressorSide::Buy,
            TradeId::new("503"),
            on_the_12th("14:30:00.001862"),
            UnixNanos::default(),
        )),
    ],
    &[],
    ("NVDA", NASDAQ_API_KEY),
)]
#[tokio::test]
async fn an_instrument_receives_its_opening_best_bid_and_offer_then_its_quotes_and_trades(
    #[case] lse: MockLse,
    #[case] stream: MockExchangeStream,
    #[case] config: Configured,
    #[case] instrument: InstrumentAny,
    #[case] expected: [Data; 4],
    #[case] looked_up: &[(&str, Option<&str>, Option<&str>)],
    #[case] (symbol, key): (&str, &str),
) {
    let id = instrument.id().to_string();
    let (mut client, connected, mut events) =
        streaming_with(&config(&lse, &stream), vec![instrument]).await;
    connected.unwrap();

    client.subscribe_quotes(quotes_of(&[&id])).unwrap();
    client.subscribe_trades(trades_of(&[&id])).unwrap();
    let opening = next(&mut events).await;
    stream.release();
    let received = [
        opening,
        next(&mut events).await,
        next(&mut events).await,
        next(&mut events).await,
    ];

    assert_eq!(received.map(made_at_nought), expected);
    let calls = lse.calls();
    let lookups: Vec<_> = calls
        .iter()
        .map(|call| {
            (
                call.path.as_str(),
                call.param("symbol"),
                call.api_key.as_deref(),
            )
        })
        .collect();
    assert_eq!(lookups, looked_up);
    assert_eq!(
        stream.received(),
        [(
            0,
            json!({"op": "subscribe", "symbols": [symbol], "level": 1, "encoding": "dbn"})
        )]
    );
    assert_eq!(stream.keys(), [Some(key.to_string())]);
}

/// Synthetic: LSE's documented session without its record 20541. The gap is logged and left, and the
/// trade after it comes.
#[tokio::test]
async fn the_records_after_a_gap_come_and_nothing_stands_in_for_those_missed() {
    let lse = MockLse::start(vec![Reply::json(PAIRS_ESZ6)]);
    let stream = MockExchangeStream::cme(|_, _| {
        let mut frames = dbn_frames(CME_ESZ6_DOCUMENTED);
        frames.remove(4);
        held(frames, 4)
    });
    let (mut client, connected, mut events) =
        streaming(&lse, &stream, &[ESZ26], vec![esz26()]).await;
    connected.unwrap();
    client.subscribe_trades(trades_of(&[ESZ26])).unwrap();

    stream.release();

    let Data::Trade(trade) = next(&mut events).await else {
        panic!("not the trade")
    };
    assert_eq!(trade.trade_id, TradeId::new("20542"));
    client.disconnect().await.unwrap();
    assert!(events.try_recv().is_err(), "data beside the trade");
}

#[tokio::test]
async fn a_contract_subscribed_after_the_start_is_looked_up_and_carried_from_a_new_connection() {
    let lse = MockLse::start(vec![Reply::json(PAIRS_GCZ6), Reply::json(PAIRS_GCG7)]);
    let stream = MockExchangeStream::cme(|_, subscription| {
        let mut frames = frames(CME_GCZ6_GCG7);
        if subscription["symbols"] == json!(["GCZ6"]) {
            frames.truncate(4);
        }
        sent(frames)
    });
    let (mut client, connected, mut events) =
        streaming(&lse, &stream, &[GCZ26], vec![gcz26(), gcg27()]).await;
    connected.unwrap();
    client.subscribe_quotes(quotes_of(&[GCZ26])).unwrap();
    let Data::Quote(opening) = next(&mut events).await else {
        panic!("not GCZ6's opening quote")
    };
    assert_eq!(opening.instrument_id, InstrumentId::from(GCZ26));

    client.subscribe_quotes(quotes_of(&[GCG27])).unwrap();

    let Data::Quote(quote) = next(&mut events).await else {
        panic!("not a quote")
    };
    assert_eq!(
        (
            quote.instrument_id,
            quote.bid_price,
            quote.bid_size,
            quote.ask_price,
            quote.ask_size,
            quote.ts_event
        ),
        (
            InstrumentId::from(GCG27),
            Price::from("3890.00"),
            Quantity::from(1),
            Price::from("3932.00"),
            Quantity::from(1),
            UnixNanos::from(1_794_607_200_675_397_000)
        )
    );
    let subscriptions: Vec<Value> = stream
        .received()
        .into_iter()
        .map(|(_, frame)| frame["symbols"].clone())
        .collect();
    assert_eq!(subscriptions, [json!(["GCZ6"]), json!(["GCG7", "GCZ6"])]);
    let looked_up: Vec<_> = lse
        .calls()
        .iter()
        .map(|call| call.param("symbol").unwrap().to_string())
        .collect();
    assert_eq!(looked_up, ["GCZ6", "GCG7"]);
}

/// LSE counts the contracts of every connection of an account open at once ("Connection and
/// subscription"), and a level's subscription changes on a new connection, so at the plan's cap
/// a new connection subscribing beside its old one could be refused for the old set. The client
/// subscribes on the new connection only once the old one is closed: Nautilus' reconnect closes
/// the old socket before the new one takes over (`WebSocketClient`'s writer swap), and the
/// client sends a subscription only on the new connection once it does.
#[tokio::test]
async fn a_level_s_new_connection_subscribes_once_its_old_one_is_closed() {
    let lse = MockLse::start(vec![Reply::json(PAIRS_GCZ6), Reply::json(PAIRS_GCG7)]);
    let stream = MockExchangeStream::cme(|_, subscription| {
        let mut frames = frames(CME_GCZ6_GCG7);
        if subscription["symbols"] == json!(["GCZ6"]) {
            frames.truncate(4);
        }
        sent(frames)
    });
    let (mut client, connected, mut events) =
        streaming(&lse, &stream, &[GCZ26], vec![gcz26(), gcg27()]).await;
    connected.unwrap();
    client.subscribe_quotes(quotes_of(&[GCZ26])).unwrap();
    next(&mut events).await;

    client.subscribe_quotes(quotes_of(&[GCG27])).unwrap();
    wait_until_async(
        || {
            let recorded = stream.open_beside_subscriptions().len() == 2;
            async move { recorded }
        },
        Duration::from_secs(10),
    )
    .await;

    assert_eq!(
        stream.open_beside_subscriptions(),
        [(0, vec![]), (1, vec![])]
    );
}

#[tokio::test]
async fn a_contract_whose_data_at_a_level_all_ended_is_left_out_of_its_next_connection() {
    let lse = MockLse::start(vec![Reply::json(PAIRS_GCZ6), Reply::json(PAIRS_GCG7)]);
    let stream = MockExchangeStream::cme(|connection, _| {
        let mut actions = sent(frames(CME_GCZ6_GCG7));
        if connection == 0 {
            actions.push(StreamAction::Hold);
            actions.push(StreamAction::Close(1001, "going away".to_string()));
        }
        actions
    });
    let (mut client, connected, _events) =
        streaming(&lse, &stream, &[GCZ26, GCG27], vec![gcz26(), gcg27()]).await;
    connected.unwrap();
    client.subscribe_quotes(quotes_of(&[GCZ26, GCG27])).unwrap();

    client
        .unsubscribe_quotes(&UnsubscribeQuotes::new(
            ids(&[GCG27]),
            Some(ClientId::from("LSE")),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
        .unwrap();
    stream.release();

    let subscriptions: Vec<Value> = stream
        .wait_until(|received| received.len() == 2)
        .await
        .into_iter()
        .map(|(_, frame)| frame["symbols"].clone())
        .collect();
    assert_eq!(subscriptions, [json!(["GCG7", "GCZ6"]), json!(["GCZ6"])]);
}

/// Level 1's first connection is held until the test releases it, then dropped.
fn level_1_dropped_once() -> MockExchangeStream {
    let mut level_1 = 0;
    MockExchangeStream::cme(move |_, subscription| {
        if subscription["level"] != 1 {
            return sent(dbn_frames(CME_GCZ6_L2_DOCUMENTED));
        }
        level_1 += 1;
        let mut actions = sent(frames(CME_GCZ6_GCG7));
        if level_1 == 1 {
            actions.push(StreamAction::Hold);
            actions.push(StreamAction::Close(1001, "going away".to_string()));
        }
        actions
    })
}

async fn level_1_subscriptions(stream: &MockExchangeStream, count: usize) -> Vec<Value> {
    let level_1 = |received: &[(usize, Value)]| -> Vec<Value> {
        received
            .iter()
            .filter(|(_, frame)| frame["level"] == 1)
            .map(|(_, frame)| frame["symbols"].clone())
            .collect()
    };
    level_1(
        &stream
            .wait_until(|received| level_1(received).len() == count)
            .await,
    )
}

/// A config that reads a rolled root's depth and the next contract's quotes streams GCZ6 and GCG7.
/// GCZ6's depth, taken at Level 2, ends at the roll, so Level 1's next connection leaves it out, or
/// LSE would refuse it and stop GCG7's quotes.
#[tokio::test]
async fn a_contract_whose_data_ended_at_one_level_is_left_out_of_every_level_it_takes_none_at() {
    let lse = MockLse::start(vec![Reply::json(PAIRS_GCZ6), Reply::json(PAIRS_GCG7)]);
    let stream = level_1_dropped_once();
    let (mut client, connected, _events) =
        streaming(&lse, &stream, &[GCZ26, GCG27], vec![gcz26(), gcg27()]).await;
    connected.unwrap();
    client.subscribe_book_depth(depth_of(&[GCZ26], 10)).unwrap();
    client.subscribe_quotes(quotes_of(&[GCG27])).unwrap();

    client
        .unsubscribe_book_depth(&UnsubscribeBookDepth::new(
            ids(&[GCZ26]),
            Some(ClientId::from("LSE")),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
        .unwrap();
    stream.release();

    assert_eq!(
        level_1_subscriptions(&stream, 2).await,
        [json!(["GCG7", "GCZ6"]), json!(["GCG7"])]
    );
}

#[tokio::test]
async fn a_reconnect_names_only_the_contracts_taken_at_its_level_not_those_streamed_untaken() {
    let lse = MockLse::start(vec![Reply::json(PAIRS_GCZ6), Reply::json(PAIRS_GCG7)]);
    let stream = level_1_dropped_once();
    let (mut client, connected, _events) =
        streaming(&lse, &stream, &[GCZ26, GCG27], vec![gcz26(), gcg27()]).await;
    connected.unwrap();

    client.subscribe_quotes(quotes_of(&[GCG27])).unwrap();
    stream.release();

    assert_eq!(
        level_1_subscriptions(&stream, 2).await,
        [json!(["GCG7", "GCZ6"]), json!(["GCG7"])]
    );
}

#[tokio::test]
async fn lse_s_refusal_of_the_subscription_fails_the_connect_with_its_reason() {
    let lse = MockLse::start(vec![Reply::json(PAIRS_GCZ6)]);
    let close: Value = serde_json::from_str(CME_SYMBOL_UNAVAILABLE).unwrap();
    let reason = close["reason"].as_str().unwrap().to_string();
    let stream =
        MockExchangeStream::cme(move |_, _| vec![StreamAction::Close(1008, reason.clone())]);

    let (_client, connected, _) = streaming(&lse, &stream, &[GCZ26], vec![gcz26()]).await;

    let err = format!("{:#}", connected.unwrap_err());
    assert!(err.contains("1008 symbol unavailable: NGZ6"), "{err}");
}

fn gold_options_on_cme(lse: &MockLse, stream: &MockExchangeStream) -> LseDataClientConfig {
    LseDataClientConfig::builder()
        .cme_api_key(SecretString::from(CME_API_KEY))
        .base_url_http(lse.url().to_string())
        .base_url_ws_cme(stream.url().to_string())
        .cme_calls_per_minute(NonZeroU32::new(6000).unwrap())
        .option_underlyings(ids(&["GC.XCEC"]))
        .build()
}

/// Synthetic: LSE's documented ESZ6 session under OGF7 P3500's name, LSE's documentation saying
/// that Level 1 carries every CME option as it carries a future ("Contracts"), with the same
/// records. Its prices fit the option's tick of 0.10 at two decimals.
fn ogf7_p3500_session() -> Vec<StreamFrame> {
    dbn_frames(&CME_ESZ6_DOCUMENTED.replace("ESZ6", "OGF7 P3500"))
}

/// An option of an underlying the config streams opens LSE's CME stream with no contract named at
/// the start, is looked up among LSE's `cme_options` listings of the future its definition says
/// it sits on, GCG27, named GCG7 there, by its name and the expiry its definition gives, and is
/// carried at Level 1 from its first subscription: its trade carries the record's aggressor side,
/// a seller who took the bid, as its history's trades carry LSE's export's side.
#[tokio::test]
async fn an_option_of_an_underlying_streamed_is_looked_up_and_its_trades_carry_their_side() {
    let lse = MockLse::start(vec![Reply::json(PAIRS_CME_OPTIONS_GCG7)]);
    let stream = MockExchangeStream::cme(|_, _| sent(ogf7_p3500_session()));
    let (mut client, connected, mut events) =
        streaming_with(&gold_options_on_cme(&lse, &stream), vec![ogf27_p3500()]).await;
    connected.unwrap();
    assert_eq!(stream.received(), []);

    client.subscribe_trades(trades_of(&[OGF27_P3500])).unwrap();

    let Data::Trade(trade) = next(&mut events).await else {
        panic!("not the trade")
    };
    assert_eq!(
        made_at_nought(Data::Trade(trade)),
        Data::Trade(TradeTick::new(
            InstrumentId::from(OGF27_P3500),
            Price::from("7012.75"),
            Quantity::from(1),
            AggressorSide::Sell,
            TradeId::new("20542"),
            UnixNanos::from(1_795_388_645_203_315_115),
            UnixNanos::default(),
        ))
    );
    assert_eq!(
        stream.received(),
        [(
            0,
            json!({"op": "subscribe", "symbols": ["OGF7 P3500"], "level": 1, "encoding": "dbn"})
        )]
    );
    let lookups: Vec<_> = lse
        .calls()
        .iter()
        .map(|call| {
            (
                call.param("market").map(ToString::to_string),
                call.param("underlying").map(ToString::to_string),
                call.api_key.clone(),
            )
        })
        .collect();
    assert_eq!(
        lookups,
        [(
            Some("cme_options".to_string()),
            Some("GCG7".to_string()),
            Some(CME_API_KEY.to_string())
        )]
    );
}

/// OGF7's 3500 put and call, both on GCG7.
fn ogf27_3500s() -> Vec<InstrumentAny> {
    let InstrumentAny::OptionContract(put) = ogf27_p3500() else {
        unreachable!("an option")
    };
    let mut call = put.clone();
    call.id = InstrumentId::from(OGF27_C3500);
    call.raw_symbol = Symbol::from("OGF7 C3500");
    call.option_kind = OptionKind::Call;
    vec![
        InstrumentAny::OptionContract(put),
        InstrumentAny::OptionContract(call),
    ]
}

const OGF27_C3500: &str = "OGF27 C3500.XCEC";

/// The symbols each subscription of the stream named.
fn subscribed_symbols(stream: &MockExchangeStream) -> Vec<Value> {
    stream
        .received()
        .into_iter()
        .map(|(_, frame)| frame["symbols"].clone())
        .collect()
}

/// The options of one underlying are found in one listing of it, however many are subscribed:
/// the second waits for the first's lookup rather than asking LSE again.
#[tokio::test]
async fn the_options_of_one_underlying_are_found_in_one_lookup_of_its_listings() {
    let lse = MockLse::start(vec![Reply::json(PAIRS_CME_OPTIONS_GCG7)]);
    let stream = MockExchangeStream::cme(|_, _| sent(ogf7_p3500_session()));
    let (mut client, connected, _events) =
        streaming_with(&gold_options_on_cme(&lse, &stream), ogf27_3500s()).await;
    connected.unwrap();

    client
        .subscribe_trades(trades_of(&[OGF27_P3500, OGF27_C3500]))
        .unwrap();

    stream
        .wait_until(|received| {
            received
                .iter()
                .any(|(_, frame)| frame["symbols"] == json!(["OGF7 C3500", "OGF7 P3500"]))
        })
        .await;
    let underlyings: Vec<_> = lse
        .calls()
        .iter()
        .map(|call| call.param("underlying").map(ToString::to_string))
        .collect();
    assert_eq!(underlyings, [Some("GCG7".to_string())]);
}

/// An option on GCG27 as `ogf27_p3500` defines one, under `id` and LSE's `name`, of `right`,
/// expiring at `expiry`.
fn option_on_gcg27(id: &str, name: &str, right: OptionKind, expiry: &str) -> InstrumentAny {
    let InstrumentAny::OptionContract(mut option) = ogf27_p3500() else {
        unreachable!("an option")
    };
    option.id = InstrumentId::from(id);
    option.raw_symbol = Symbol::from(name);
    option.option_kind = right;
    option.expiration_ns = UnixNanos::from(expiry.parse::<Timestamp>().unwrap());
    InstrumentAny::OptionContract(option)
}

fn trades_ended(of: &str) -> UnsubscribeTrades {
    UnsubscribeTrades::new(
        ids(&[of]),
        Some(ClientId::from("LSE")),
        None,
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    )
}

/// OG3Z6 P3700 is not among GCG7's listings when it first joins, asked again once, so it streams
/// nothing and its drop is no error. Another unlisted option's lookup, OGF7 P3500 moved to the
/// 29th, asks GCG7's listings again, which now list the put: rejoining, it streams, and dropped
/// again it is left out of the stream's next connection, which OGF7 C3500 opens.
#[tokio::test]
async fn an_option_lse_lists_after_a_lookup_missed_it_streams_and_its_drop_ends_it() {
    let lse = MockLse::start(vec![
        Reply::json(PAIRS_CME_OPTIONS_GCG7_WITHOUT_OG3Z6_P3700),
        Reply::json(PAIRS_CME_OPTIONS_GCG27),
        Reply::json(PAIRS_CME_OPTIONS_GCG7_WITHOUT_OG3Z6_P3700),
        Reply::json(PAIRS_CME_OPTIONS_GCG7),
    ]);
    let stream = MockExchangeStream::cme(|_, _| sent(ogf7_p3500_session()));
    let late = "OG3Z26 P3700.XCEC";
    let instruments = vec![
        option_on_gcg27(late, "OG3Z6 P3700", OptionKind::Put, "2026-12-18T18:30:00Z"),
        option_on_gcg27(
            OGF27_P3500,
            "OGF7 P3500",
            OptionKind::Put,
            "2026-12-29T18:30:00Z",
        ),
        option_on_gcg27(
            OGF27_C3500,
            "OGF7 C3500",
            OptionKind::Call,
            "2026-12-28T18:30:00Z",
        ),
    ];
    let (mut client, connected, _events) =
        streaming_with(&gold_options_on_cme(&lse, &stream), instruments).await;
    connected.unwrap();
    let asked = |count: usize| {
        let lse = &lse;
        async move {
            wait_until_async(
                || {
                    let done = lse.calls().len() == count;
                    async move { done }
                },
                Duration::from_secs(10),
            )
            .await;
        }
    };
    client.subscribe_trades(trades_of(&[late])).unwrap();
    asked(3).await;
    client.unsubscribe_trades(&trades_ended(late)).unwrap();
    client.subscribe_trades(trades_of(&[OGF27_P3500])).unwrap();
    asked(4).await;
    client.subscribe_trades(trades_of(&[late])).unwrap();
    stream.wait_until(|received| !received.is_empty()).await;

    client.unsubscribe_trades(&trades_ended(late)).unwrap();
    client.subscribe_trades(trades_of(&[OGF27_C3500])).unwrap();
    stream.wait_until(|received| received.len() == 2).await;

    assert_eq!(
        subscribed_symbols(&stream),
        [json!(["OG3Z6 P3700"]), json!(["OGF7 C3500"])]
    );
    assert_eq!(lse.calls().len(), 4);
}

/// An option's trades dropped while its quotes' lookup is pending are no error, as when its trades'
/// lookup missed it and its quotes' found it but has not yet named it on the stream: the quotes
/// stream once the lookup answers.
#[tokio::test]
async fn an_option_s_drop_of_one_kind_while_another_kind_is_looked_up_is_no_error() {
    let lse = MockLse::start(vec![
        Reply::json(PAIRS_CME_OPTIONS_GCG7).after(Duration::from_millis(300)),
    ]);
    let stream = MockExchangeStream::cme(|_, _| sent(ogf7_p3500_session()));
    let (mut client, connected, _events) =
        streaming_with(&gold_options_on_cme(&lse, &stream), ogf27_3500s()).await;
    connected.unwrap();
    client.subscribe_quotes(quotes_of(&[OGF27_P3500])).unwrap();

    let dropped = client.unsubscribe_trades(&trades_ended(OGF27_P3500));

    dropped.unwrap();
    stream.wait_until(|received| !received.is_empty()).await;
    assert_eq!(subscribed_symbols(&stream), [json!(["OGF7 P3500"])]);
}

/// An option dropped while its lookup is pending is never streamed, its drop no error: the
/// dropped put's lookup answers after its call is subscribed, and only the call is streamed.
#[tokio::test]
async fn an_option_dropped_while_its_lookup_is_pending_is_never_streamed() {
    let lse = MockLse::start(vec![
        Reply::json(PAIRS_CME_OPTIONS_GCG7).after(Duration::from_millis(300)),
    ]);
    let stream = MockExchangeStream::cme(|_, _| sent(ogf7_p3500_session()));
    let (mut client, connected, _events) =
        streaming_with(&gold_options_on_cme(&lse, &stream), ogf27_3500s()).await;
    connected.unwrap();
    client.subscribe_trades(trades_of(&[OGF27_P3500])).unwrap();

    let dropped = client.unsubscribe_trades(&UnsubscribeTrades::new(
        ids(&[OGF27_P3500]),
        Some(ClientId::from("LSE")),
        None,
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    ));
    client.subscribe_trades(trades_of(&[OGF27_C3500])).unwrap();

    dropped.unwrap();
    stream.wait_until(|received| !received.is_empty()).await;
    assert_eq!(subscribed_symbols(&stream), [json!(["OGF7 C3500"])]);
}

#[tokio::test]
async fn an_option_s_book_is_refused_naming_level_1_unasked() {
    let lse = MockLse::start(vec![]);
    let stream = MockExchangeStream::cme(|_, _| sent(ogf7_p3500_session()));
    let (mut client, connected, _events) =
        streaming_with(&gold_options_on_cme(&lse, &stream), vec![ogf27_p3500()]).await;
    connected.unwrap();

    let err = client
        .subscribe_book_depth(depth_of(&[OGF27_P3500], 10))
        .unwrap_err()
        .to_string();

    assert!(
        err.contains(OGF27_P3500) && err.contains("Level 1"),
        "{err}"
    );
    assert!(lse.calls().is_empty());
    assert_eq!(stream.received(), []);
}

#[rstest]
fn the_options_of_an_underlying_on_cme_need_the_cme_key_from_the_client_s_creation() {
    let (tx, _events) = tokio::sync::mpsc::unbounded_channel();
    replace_data_event_sender(tx);
    let config = LseDataClientConfig::builder()
        .api_key(SecretString::from("lse-test-key-0123456789"))
        .option_underlyings(ids(&["GC.XCEC"]))
        .build();
    let factory = LseDataClientFactory::new();
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));

    let Err(e) = factory.create(
        factory.name(),
        &config,
        Rc::new(RefCell::new(Cache::default())).into(),
        clock,
    ) else {
        panic!("created");
    };

    let err = format!("{e:#}");
    assert!(
        err.contains("GC.XCEC") && err.contains("LSE_CME_API_KEY"),
        "{err}"
    );
}

/// ESZ6 of 2016 was delisted on 16 December 2016 (`PAIRS_ESZ6`). LSE's CME stream takes a contract
/// by its listing's symbol, ESZ6, which now carries 2026's contract, so streaming it would pass
/// 2026's records on as 2016's.
#[tokio::test]
async fn a_delisted_contract_is_refused_for_streaming_naming_it() {
    let lse = MockLse::start(vec![Reply::json(PAIRS_ESZ6)]);
    let stream = MockExchangeStream::cme(|_, _| sent(dbn_frames(CME_ESZ6_DOCUMENTED)));

    let (_client, connected, _) = streaming(&lse, &stream, &["ESZ16.XCME"], vec![]).await;

    let err = format!("{:#}", connected.unwrap_err());
    assert!(
        err.contains("ESZ16.XCME") && err.contains("delisted 2016-12-16"),
        "{err}"
    );
    assert_eq!(stream.received(), []);
}

fn depth_of(of: &[&str], depth: usize) -> SubscribeBookDepth {
    SubscribeBookDepth::new(
        InstrumentId::from(of[0]),
        BookType::L2_MBP,
        Some(ClientId::from("LSE")),
        None,
        UUID4::new(),
        UnixNanos::default(),
        NonZeroUsize::new(depth),
        false,
        None,
        None,
    )
}

fn deltas_of(of: &str) -> SubscribeBookDeltas {
    SubscribeBookDeltas::new(
        InstrumentId::from(of),
        BookType::L3_MBO,
        Some(ClientId::from("LSE")),
        None,
        UUID4::new(),
        UnixNanos::default(),
        None,
        false,
        None,
        None,
    )
}

fn by_level(
    level_2: impl Fn(usize) -> Vec<StreamAction> + Send + 'static,
    level_3: impl Fn(usize) -> Vec<StreamAction> + Send + 'static,
) -> MockExchangeStream {
    MockExchangeStream::cme(
        move |connection, subscription| match subscription["level"].as_u64() {
            Some(2) => level_2(connection),
            Some(3) => level_3(connection),
            _ => sent(frames(CME_GCZ6_GCG7)[..4].to_vec()),
        },
    )
}

fn level_required() -> Vec<StreamAction> {
    let close: Value = serde_json::from_str(CME_LEVEL_REQUIRED).unwrap();
    vec![StreamAction::Close(
        u16::try_from(close["code"].as_u64().unwrap()).unwrap(),
        close["reason"].as_str().unwrap().to_string(),
    )]
}

fn level(order: &BookOrder, count: u32) -> (Price, Quantity, u32) {
    (order.price, order.size, count)
}

type Level = (Price, Quantity, u32);

/// Each case gives the opening's tenth bid and ask, then for each depth its sequence, stamp, best
/// bid, best ask and count of asks.
#[rstest]
#[case::a_cme_group_contract(
    MockLse::start(vec![Reply::json(PAIRS_GCZ6)]),
    by_level(|_| sent(dbn_frames(CME_GCZ6_L2_DOCUMENTED)), |_| Vec::new()),
    gcz26_on_cme,
    gcz26(),
    (
        (Price::from("3907.20"), Quantity::from(8), 6),
        (Price::from("3909.20"), Quantity::from(7), 4),
    ),
    [
        (
            1001,
            UnixNanos::from(1_794_493_800_000_471_000),
            (Price::from("3908.10"), Quantity::from(2), 1),
            (Price::from("3908.30"), Quantity::from(9), 4),
            10,
        ),
        (
            1002,
            UnixNanos::from(1_794_493_800_001_706_000),
            (Price::from("3908.10"), Quantity::from(1), 1),
            (Price::from("3908.30"), Quantity::from(9), 4),
            10,
        ),
        (
            1003,
            UnixNanos::from(1_794_493_800_001_707_000),
            (Price::from("3908.10"), Quantity::from(1), 1),
            (Price::from("3908.30"), Quantity::from(11), 5),
            10,
        ),
        (
            1004,
            UnixNanos::from(1_794_493_800_999_131_000),
            (Price::from("3908.10"), Quantity::from(1), 1),
            (Price::from("3908.30"), Quantity::from(11), 5),
            8,
        ),
    ],
    "GCZ6",
)]
#[case::an_xnas_stock(
    MockLse::start(vec![]),
    nvda_by_level(),
    nvda_on_nasdaq,
    nvda(),
    (
        (Price::from("211.06"), Quantity::from(800), 6),
        (Price::from("211.26"), Quantity::from(700), 4),
    ),
    [
        (
            1001,
            on_the_12th("14:30:00.000471"),
            (Price::from("211.15"), Quantity::from(200), 1),
            (Price::from("211.17"), Quantity::from(900), 4),
            10,
        ),
        (
            1002,
            on_the_12th("14:30:00.001706"),
            (Price::from("211.15"), Quantity::from(100), 1),
            (Price::from("211.17"), Quantity::from(900), 4),
            10,
        ),
        (
            1003,
            on_the_12th("14:30:00.001707"),
            (Price::from("211.15"), Quantity::from(100), 1),
            (Price::from("211.17"), Quantity::from(1100), 5),
            10,
        ),
        (
            1004,
            on_the_12th("14:30:00.999131"),
            (Price::from("211.15"), Quantity::from(100), 1),
            (Price::from("211.17"), Quantity::from(1100), 5),
            8,
        ),
    ],
    "NVDA",
)]
#[tokio::test]
async fn a_level_2_subscription_delivers_the_instrument_s_ten_levels_then_its_depths(
    #[case] lse: MockLse,
    #[case] stream: MockExchangeStream,
    #[case] config: Configured,
    #[case] instrument: InstrumentAny,
    #[case] tenth: (Level, Level),
    #[case] expected: [(u64, UnixNanos, Level, Level, usize); 4],
    #[case] symbol: &str,
) {
    let id = instrument.id();
    let (mut client, connected, mut events) =
        streaming_with(&config(&lse, &stream), vec![instrument]).await;
    connected.unwrap();

    client
        .subscribe_book_depth(depth_of(&[&id.to_string()], 10))
        .unwrap();

    let mut depths = Vec::new();

    for _ in 0..4 {
        let Data::BookDepth(depth) = next(&mut events).await else {
            panic!("not a depth")
        };
        depths.push(depth);
    }
    let opening = &depths[0];
    assert_eq!(
        (
            level(&opening.bids[9], opening.bid_counts[9]),
            level(&opening.asks[9], opening.ask_counts[9]),
        ),
        tenth
    );
    assert_eq!(
        depths
            .iter()
            .map(|depth| depth.instrument_id)
            .collect::<Vec<_>>(),
        [id; 4]
    );
    assert_eq!(
        depths
            .iter()
            .map(|depth| (
                depth.sequence,
                depth.ts_event,
                level(&depth.bids[0], depth.bid_counts[0]),
                level(&depth.asks[0], depth.ask_counts[0]),
                depth.asks.iter().filter(|ask| ask.side.is_some()).count(),
            ))
            .collect::<Vec<_>>(),
        expected
    );
    let subscriptions: Vec<Value> = stream
        .received()
        .into_iter()
        .map(|(_, frame)| frame)
        .collect();
    assert_eq!(
        subscriptions,
        [
            json!({"op": "subscribe", "symbols": [symbol], "level": 1, "encoding": "dbn"}),
            json!({"op": "subscribe", "symbols": [symbol], "level": 2, "encoding": "dbn"}),
        ]
    );
}

#[rstest]
#[case::a_cme_group_contract(
    MockLse::start(vec![Reply::json(PAIRS_GCZ6)]),
    by_level(|_| Vec::new(), |_| sent(dbn_frames(CME_GCZ6_L3_DOCUMENTED))),
    gcz26_on_cme,
    gcz26(),
    (6_411_893_001, "3908.10", 1, 3),
    (6_411_893_002, "3908.30", 2),
    "GCZ6",
)]
#[case::an_xnas_stock(
    MockLse::start(vec![]),
    nvda_by_level(),
    nvda_on_nasdaq,
    nvda(),
    (382_910_001, "211.15", 100, 300),
    (382_910_002, "211.17", 200),
    "NVDA",
)]
#[tokio::test]
async fn a_level_3_subscription_delivers_order_book_deltas_from_the_first_live_record(
    #[case] lse: MockLse,
    #[case] stream: MockExchangeStream,
    #[case] config: Configured,
    #[case] instrument: InstrumentAny,
    #[case] (buy, buy_price, buy_size, changed_size): (u64, &str, u64, u64),
    #[case] (sell, sell_price, sell_size): (u64, &str, u64),
    #[case] symbol: &str,
) {
    let id = instrument.id();
    let (mut client, connected, mut events) =
        streaming_with(&config(&lse, &stream), vec![instrument]).await;
    connected.unwrap();

    client
        .subscribe_book_deltas(deltas_of(&id.to_string()))
        .unwrap();

    let mut batches = Vec::new();

    for _ in 0..3 {
        let Data::BookDeltas(deltas) = next(&mut events).await else {
            panic!("not book deltas")
        };
        batches.push(deltas);
    }
    let last = RecordFlag::F_LAST as u8;
    let delta = |action, side, order_id, price, size, flags, sequence, ts: u64| {
        OrderBookDelta::new(
            id,
            action,
            BookOrder::new(side, Price::from(price), Quantity::from(size), order_id),
            flags,
            sequence,
            UnixNanos::from(ts),
            UnixNanos::default(),
        )
    };
    let received: Vec<Vec<OrderBookDelta>> = batches
        .iter()
        .map(|batch| {
            assert_eq!(batch.instrument_id, id);
            batch
                .deltas
                .iter()
                .map(|delta| OrderBookDelta {
                    ts_init: UnixNanos::default(),
                    ..*delta
                })
                .collect()
        })
        .collect();
    assert_eq!(
        received,
        [
            vec![
                delta(
                    BookAction::Add,
                    OrderSide::Buy,
                    buy,
                    buy_price,
                    buy_size,
                    0,
                    7312,
                    1_794_493_800_000_471_000
                ),
                delta(
                    BookAction::Add,
                    OrderSide::Sell,
                    sell,
                    sell_price,
                    sell_size,
                    last,
                    7313,
                    1_794_493_800_000_472_000
                ),
            ],
            vec![delta(
                BookAction::Update,
                OrderSide::Buy,
                buy,
                buy_price,
                changed_size,
                last,
                7314,
                1_794_493_800_001_706_000
            )],
            vec![delta(
                BookAction::Delete,
                OrderSide::Sell,
                sell,
                sell_price,
                sell_size,
                last,
                7315,
                1_794_493_800_027_391_000
            )],
        ]
    );
    let subscriptions: Vec<Value> = stream
        .received()
        .into_iter()
        .map(|(_, frame)| frame)
        .collect();
    assert_eq!(
        subscriptions,
        [
            json!({"op": "subscribe", "symbols": [symbol], "level": 1, "encoding": "dbn"}),
            json!({"op": "subscribe", "symbols": [symbol], "level": 3, "encoding": "dbn"}),
        ]
    );
}

#[tokio::test]
async fn a_level_lse_refused_is_asked_again_by_a_later_subscription() {
    let lse = MockLse::start(vec![Reply::json(PAIRS_GCZ6)]);
    let stream = by_level(
        |connection| {
            if connection == 1 {
                level_required()
            } else {
                sent(dbn_frames(CME_GCZ6_L2_DOCUMENTED))
            }
        },
        |_| Vec::new(),
    );
    let (mut client, connected, mut events) =
        streaming(&lse, &stream, &[GCZ26], vec![gcz26()]).await;
    connected.unwrap();
    client.subscribe_book_depth(depth_of(&[GCZ26], 10)).unwrap();
    stream.wait_until(|received| received.len() == 2).await;

    wait_until_async(
        || {
            let asked_again = stream
                .received()
                .iter()
                .any(|(connection, _)| *connection == 2);

            if !asked_again {
                client.subscribe_book_depth(depth_of(&[GCZ26], 10)).unwrap();
            }
            async move { asked_again }
        },
        Duration::from_secs(10),
    )
    .await;

    let Data::BookDepth(depth) = next(&mut events).await else {
        panic!("not a depth")
    };
    assert_eq!(depth.sequence, 1001);
    let levels: Vec<(usize, Value)> = stream
        .received()
        .into_iter()
        .map(|(connection, frame)| (connection, frame["level"].clone()))
        .collect();
    assert_eq!(levels, [(0, json!(1)), (1, json!(2)), (2, json!(2))]);
    assert!(
        client.is_connected(),
        "L2 plan refusal must not mark L1-connected LSE client disconnected"
    );
}

/// Nautilus' Databento client serves MBP-10's ten levels alone, and LSE streams ten. The client
/// refuses another depth before LSE is asked.
#[tokio::test]
async fn a_depth_of_other_than_ten_levels_is_refused_unasked() {
    let lse = MockLse::start(vec![Reply::json(PAIRS_GCZ6)]);
    let stream = by_level(|_| sent(dbn_frames(CME_GCZ6_L2_DOCUMENTED)), |_| Vec::new());
    let (mut client, connected, _events) = streaming(&lse, &stream, &[GCZ26], vec![gcz26()]).await;
    connected.unwrap();

    let err = client
        .subscribe_book_depth(depth_of(&[GCZ26], 5))
        .unwrap_err();

    let err = format!("{err:#}");
    assert!(err.contains(GCZ26) && err.contains("depth of 5"), "{err}");
    assert_eq!(stream.received().len(), 1);
}

/// LSE's sockets stream a series' ticks alone, with no book, so no Level 2 or 3 connection opens.
/// GCG7's quotes, asked after the refusals, open a Level 1 connection naming GCG7 alone, because
/// GCZ6 is taken at no level.
#[tokio::test]
async fn the_book_of_an_lsedge_series_is_refused_naming_it() {
    let lse = MockLse::start(vec![Reply::json(PAIRS_GCZ6), Reply::json(PAIRS_GCG7)]);
    let stream = by_level(|_| Vec::new(), |_| Vec::new());
    let (mut client, connected, _events) =
        streaming(&lse, &stream, &[GCZ26], vec![gcz26(), gcg27()]).await;
    connected.unwrap();

    let depth = client
        .subscribe_book_depth(depth_of(&["GOLD-FUTURES.LSEDGE"], 10))
        .unwrap_err();
    let deltas = client
        .subscribe_book_deltas(deltas_of("GOLD-FUTURES.LSEDGE"))
        .unwrap_err();
    client.subscribe_quotes(quotes_of(&[GCG27])).unwrap();

    for err in [depth, deltas] {
        assert!(
            format!("{err:#}").contains("GOLD-FUTURES.LSEDGE"),
            "{err:#}"
        );
    }
    let received = stream.wait_until(|received| received.len() == 2).await;
    assert_eq!(
        received,
        [
            (
                0,
                json!({"op": "subscribe", "symbols": ["GCZ6"], "level": 1, "encoding": "dbn"})
            ),
            (
                1,
                json!({"op": "subscribe", "symbols": ["GCG7"], "level": 1, "encoding": "dbn"})
            ),
        ]
    );
}

async fn streaming_nvda(
    lse: &MockLse,
    stream: &MockExchangeStream,
    key: &str,
) -> (Box<dyn DataClient>, anyhow::Result<()>, Events) {
    streaming_with(&nasdaq_config(lse, stream, key), vec![nvda()]).await
}

fn nvda_by_level() -> MockExchangeStream {
    MockExchangeStream::nasdaq(|_, subscription| match subscription["level"].as_u64() {
        Some(2) => sent(dbn_frames(NASDAQ_NVDA_L2_DOCUMENTED)),
        Some(3) => sent(dbn_frames(NASDAQ_NVDA_L3_DOCUMENTED)),
        _ => sent(dbn_frames(NASDAQ_NVDA_L1_DOCUMENTED)[..4].to_vec()),
    })
}

fn on_the_12th(time: &str) -> UnixNanos {
    UnixNanos::from(format!("2026-11-12T{time}Z").parse::<Timestamp>().unwrap())
}

fn nvda_quote(
    (bid, bid_size): (&str, u64),
    (ask, ask_size): (&str, u64),
    ts_recv: &str,
    ts_init: UnixNanos,
) -> Data {
    Data::Quote(QuoteTick::new(
        InstrumentId::from(NVDA),
        Price::from(bid),
        Price::from(ask),
        Quantity::from(bid_size),
        Quantity::from(ask_size),
        on_the_12th(ts_recv),
        ts_init,
    ))
}

/// LSE's Nasdaq stream answers a key with no Nasdaq plan with HTTP 401 (captured), for the free key
/// and the CME Group Lite+ key alike.
#[tokio::test]
async fn lse_s_refusal_of_a_key_of_no_nasdaq_plan_fails_the_connect() {
    let lse = MockLse::start(vec![]);
    let stream = nvda_by_level();

    let (_client, connected, _) = streaming_nvda(&lse, &stream, CME_API_KEY).await;

    let err = format!("{:#}", connected.unwrap_err());
    assert!(err.contains("401"), "{err}");
    assert!(stream.received().is_empty(), "{:?}", stream.received());
}

#[tokio::test]
async fn a_cme_group_contract_and_an_xnas_stock_stream_each_on_its_exchange_s_stream() {
    let lse = MockLse::start(vec![Reply::json(PAIRS_GCZ6)]);
    let cme = MockExchangeStream::cme(|_, _| sent(frames(CME_GCZ6_GCG7)[..4].to_vec()));
    let nasdaq = nvda_by_level();
    let config = LseDataClientConfig::builder()
        .cme_api_key(SecretString::from(CME_API_KEY))
        .nasdaq_api_key(SecretString::from(NASDAQ_API_KEY))
        .base_url_http(lse.url().to_string())
        .base_url_ws_cme(cme.url().to_string())
        .base_url_ws_nasdaq(nasdaq.url().to_string())
        .stream_ids(ids(&[GCZ26, NVDA]))
        .build();
    let (mut client, connected, mut events) = streaming_with(&config, vec![gcz26(), nvda()]).await;
    connected.unwrap();

    client.subscribe_quotes(quotes_of(&[GCZ26, NVDA])).unwrap();

    let mut opened: Vec<(InstrumentId, Price)> = Vec::new();

    for _ in 0..2 {
        let Data::Quote(quote) = next(&mut events).await else {
            panic!("not a quote")
        };
        opened.push((quote.instrument_id, quote.bid_price));
    }
    opened.sort_by_key(|(id, _)| id.to_string());
    assert_eq!(
        opened,
        [
            (InstrumentId::from(GCZ26), Price::from("3870.00")),
            (InstrumentId::from(NVDA), Price::from("211.15")),
        ]
    );
    let subscribed = |stream: &MockExchangeStream| -> Vec<Value> {
        stream
            .received()
            .into_iter()
            .map(|(_, frame)| frame["symbols"].clone())
            .collect()
    };
    assert_eq!(subscribed(&cme), [json!(["GCZ6"])]);
    assert_eq!(subscribed(&nasdaq), [json!(["NVDA"])]);
    assert_eq!(cme.keys(), [Some(CME_API_KEY.to_string())]);
    assert_eq!(nasdaq.keys(), [Some(NASDAQ_API_KEY.to_string())]);
    let looked_up: Vec<_> = lse
        .calls()
        .iter()
        .map(|call| {
            (
                call.param("market").map(ToString::to_string),
                call.api_key.clone(),
            )
        })
        .collect();
    assert_eq!(
        looked_up,
        [(Some("cme".to_string()), Some(CME_API_KEY.to_string()))]
    );
}

#[tokio::test]
async fn connect_rolls_back_if_exchange_stream_closes_terminally_before_connect_returns() {
    use std::sync::Arc;

    let lse = MockLse::start(vec![Reply::json(PAIRS_GCZ6), Reply::json(PAIRS_GCZ6)]);
    let cme = Arc::new(MockExchangeStream::cme(|connection, _| {
        if connection == 0 {
            let mut actions = sent(frames(CME_GCZ6_GCG7)[..1].to_vec());
            actions.push(StreamAction::Hold);
            actions.push(StreamAction::Close(4001, "key revoked".to_owned()));
            return actions;
        }
        sent(frames(CME_GCZ6_GCG7)[..4].to_vec())
    }));
    let cme_peer = Arc::clone(&cme);
    let nasdaq = MockExchangeStream::nasdaq(move |connection, _| {
        if connection == 0 {
            cme_peer.release();
            cme_peer.wait_closed(1);
        }
        sent(dbn_frames(NASDAQ_NVDA_L1_DOCUMENTED)[..4].to_vec())
    });
    let config = LseDataClientConfig::builder()
        .cme_api_key(SecretString::from(CME_API_KEY))
        .nasdaq_api_key(SecretString::from(NASDAQ_API_KEY))
        .base_url_http(lse.url().to_string())
        .base_url_ws_cme(cme.url().to_string())
        .base_url_ws_nasdaq(nasdaq.url().to_string())
        .stream_ids(ids(&[GCZ26, NVDA]))
        .build();
    let (mut client, connected, _events) = streaming_with(&config, vec![gcz26(), nvda()]).await;

    assert!(
        connected.is_err(),
        "connect succeeded after CME stream closed terminally before Nasdaq stream finished"
    );
    assert!(client.is_disconnected());
    assert!(
        nasdaq.received().iter().any(|(c, _)| *c == 0),
        "Nasdaq stream was never opened during attempt 1"
    );
    nasdaq.wait_closed(1);

    client.connect().await.unwrap();
    assert!(client.is_connected());
    assert!(nasdaq.received().iter().any(|(c, _)| *c == 1));
    client.disconnect().await.unwrap();
}

#[tokio::test]
async fn repeated_connect_waits_for_recovering_exchange_stream_then_retry_succeeds() {
    use std::{future::Future, sync::Mutex};

    let (drop_tx, drop_rx) = std::sync::mpsc::channel::<()>();
    let drop_rx = Mutex::new(Some(drop_rx));
    let lse = MockLse::start(vec![Reply::json(PAIRS_GCZ6)]);
    let stream = MockExchangeStream::cme(move |connection, _| {
        if connection == 0 {
            let mut actions = sent(frames(CME_GCZ6_GCG7)[..4].to_vec());
            actions.push(StreamAction::Hold);
            actions.push(StreamAction::Close(1012, "feed reset".to_owned()));
            return actions;
        }

        if connection == 1
            && let Some(rx) = drop_rx.lock().unwrap().take()
        {
            let _ = rx.recv();
        }
        sent(frames(CME_GCZ6_GCG7)[..4].to_vec())
    });
    let (mut client, connected, _events) = streaming(&lse, &stream, &[GCZ26], vec![gcz26()]).await;
    connected.unwrap();
    assert!(client.is_connected());
    client.subscribe_quotes(quotes_of(&[GCZ26])).unwrap();

    // Release connection 0 to close with retryable 1012; connection 1 holds before `hello`
    stream.release();
    stream
        .wait_until(|received| received.iter().any(|(c, _)| *c == 1))
        .await;

    assert!(
        client.is_disconnected(),
        "LSE client reported connected while exchange stream was recovering"
    );

    tokio::time::pause();
    let timed_out = client.connect().await;
    tokio::time::resume();
    assert!(
        timed_out.is_err(),
        "repeated connect succeeded while exchange stream was still recovering"
    );
    assert!(client.is_disconnected());

    {
        let retry = client.connect();
        tokio::pin!(retry);
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(
            retry.as_mut().poll(&mut cx).is_pending(),
            "retry did not wait on recovering exchange stream"
        );
        drop_tx.send(()).unwrap();
        retry.await.unwrap();
    }
    assert!(client.is_connected());
    assert!(
        stream.received().iter().all(|(c, _)| *c <= 1),
        "retry tore down recovering exchange stream instead of waiting on connection 1"
    );
    client.disconnect().await.unwrap();
}

#[tokio::test]
async fn connect_rebuilds_after_terminal_exchange_close() {
    let lse = MockLse::start(vec![Reply::json(PAIRS_GCZ6), Reply::json(PAIRS_GCZ6)]);
    let stream = MockExchangeStream::cme(|connection, _| {
        if connection == 0 {
            let mut actions = sent(frames(CME_GCZ6_GCG7)[..4].to_vec());
            actions.push(StreamAction::Hold);
            actions.push(StreamAction::Close(4001, "key revoked".to_owned()));
            return actions;
        }
        sent(frames(CME_GCZ6_GCG7)[..4].to_vec())
    });
    let (mut client, connected, _events) = streaming(&lse, &stream, &[GCZ26], vec![gcz26()]).await;
    connected.unwrap();

    stream.release();
    wait_until_async(
        || {
            let disconnected = client.is_disconnected();
            async move { disconnected }
        },
        Duration::from_secs(5),
    )
    .await;

    client.connect().await.unwrap();
    assert!(client.is_connected());
    assert!(
        stream.received().iter().any(|(c, _)| *c == 1),
        "retry did not reopen exchange stream after terminal close"
    );
    client.disconnect().await.unwrap();
}

#[tokio::test]
async fn replacing_closed_exchange_stream_via_subscribe_stays_disconnected_until_hello() {
    use std::{future::Future, sync::Mutex};

    let (hello_tx, hello_rx) = std::sync::mpsc::channel::<()>();
    let hello_rx = Mutex::new(Some(hello_rx));
    let lse = MockLse::start(vec![Reply::json(PAIRS_GCZ6)]);
    let stream = MockExchangeStream::cme(move |connection, _| {
        if connection == 0 {
            let mut actions = sent(frames(CME_GCZ6_GCG7)[..4].to_vec());
            actions.push(StreamAction::Hold);
            actions.push(StreamAction::Close(4001, "key revoked".to_owned()));
            return actions;
        }

        if connection == 1
            && let Some(rx) = hello_rx.lock().unwrap().take()
        {
            let _ = rx.recv();
        }
        sent(frames(CME_GCZ6_GCG7)[..4].to_vec())
    });
    let (mut client, connected, _events) = streaming(&lse, &stream, &[GCZ26], vec![gcz26()]).await;
    connected.unwrap();

    stream.release();
    wait_until_async(
        || {
            let disconnected = client.is_disconnected();
            async move { disconnected }
        },
        Duration::from_secs(5),
    )
    .await;

    // Subscribing replaces the closed Mbp1 client with a new ExchangeStreamClient::start(...)
    // whose handshake/hello is held; client must stay disconnected until hello arrives.
    client.subscribe_quotes(quotes_of(&[GCZ26])).unwrap();
    assert!(
        client.is_disconnected(),
        "client reported connected while replacement Mbp1 stream was dialing"
    );
    stream
        .wait_until(|received| received.iter().any(|(c, _)| *c == 1))
        .await;
    assert!(
        client.is_disconnected(),
        "client reported connected before replacement Mbp1 received hello"
    );

    {
        let retry = client.connect();
        tokio::pin!(retry);
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(
            retry.as_mut().poll(&mut cx).is_pending(),
            "repeated connect did not wait for replacement Mbp1 hello"
        );
        hello_tx.send(()).unwrap();
        retry.await.unwrap();
    }
    assert!(client.is_connected());
    client.disconnect().await.unwrap();
}
