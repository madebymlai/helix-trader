//! The sockets for the instruments the data client streams, and LSE's exchange streams.
//!
//! The sockets carry the quotes of `LSEDGE` series and the trades of `OPRA` contracts. LSE's CME
//! stream carries the CME Group contracts. Its Nasdaq stream carries the `XNAS` stocks (see
//! `exchange`).
//!
//! `open` turns one connection into a socket (see `LseSymbol::stream` and `OpraContract::stream`).
//! It fails unless:
//! - The socket lists the symbol of every series to the key.
//! - The socket allows all its subscriptions (`max_subscriptions`).
//!
//! LSE accepts a subscription to a symbol it does not list, and then sends nothing. It refuses a
//! subscription beyond its limit (`LIMIT_REACHED`) only once the subscription is asked.
//!
//! An option contract streams on data-ws in its underlying's chain. One subscription covers every
//! listed contract. LSE refuses it for an underlying with no listed options
//! (`INVALID_UNDERLYING`). A trades subscription to any contract of a chain the config streams
//! subscribes the whole chain, so a strategy that follows strikes needs no subscription beyond
//! those `open` checked. Ticks of other contracts in the chain are dropped (see `parse_trade`).
//!
//! The client logs LSE's refusal of a subscription as an error, and the gap after a reconnect as a
//! warning.

use std::{str::FromStr, sync::Arc};

use ahash::AHashMap;
use anyhow::Context;
use jiff::{Timestamp, tz::TimeZone};
use nautilus_common::{
    cache::CacheView,
    live::{
        dst::time::{Duration, Instant},
        sender::EventSender,
    },
    messages::DataEvent,
};
use nautilus_core::{collections::AtomicMap, time::AtomicTime};
use nautilus_live::task::{TaskGroup, TaskRef};
use nautilus_model::{
    data::{Data, DataType, NautilusDataType},
    identifiers::InstrumentId,
};

use super::{
    TASK_FORCE, TASK_GRACE,
    exchange::{ExchangeAccess, ExchangeInstrument, ExchangeStreams, StreamKind},
    precisions, send,
};
use crate::{
    common::{
        consts::{CmeGroupVenue, LSE_API_KEY, LSEDGE_VENUE, LseExchange, LseSocket, OPRA_VENUE},
        credential::LseCredential,
        symbol::{LseInstrument, OpraContract},
    },
    config::LseDataClientConfig,
    http::{listing::CmeListings, parse::TradeIds},
    websocket::{
        client::{LseWebSocketClient, LseWsMessage},
        parse::{parse_quote, parse_trade},
    },
};

#[derive(Debug, Clone, Copy)]
struct Subscribed {
    instrument_id: InstrumentId,
    price_precision: u8,
    size_precision: u8,
}

/// The series whose quotes are subscribed, by socket and capitalized symbol.
type QuotedBySymbol = Arc<AtomicMap<(LseSocket, String), Subscribed>>;

/// The option contracts whose trades are subscribed, by capitalized data-ws name.
type TradedByName = Arc<AtomicMap<String, Subscribed>>;

/// The sockets of the instruments the client streams.
#[derive(Debug)]
pub(super) struct LseStreams {
    credential: Option<LseCredential>,
    streamed: Vec<(InstrumentId, LseSocket, String)>,
    options: Vec<(InstrumentId, OpraContract)>,
    /// The chains of the config's `OPRA` option underlyings, by their names at LSE.
    chains: Vec<String>,
    urls: Vec<(LseSocket, String)>,
    sockets: AHashMap<LseSocket, LseWebSocketClient>,
    tick_tasks: AHashMap<LseSocket, TaskRef>,
    quoted: QuotedBySymbol,
    traded: TradedByName,
    tasks: TaskGroup,
    cme: ExchangeStreams,
    nasdaq: ExchangeStreams,
    data_sender: EventSender<DataEvent>,
    clock: &'static AtomicTime,
}

impl LseStreams {
    /// Creates the streams for the instruments and option underlyings `config` streams. None is
    /// open.
    ///
    /// Each instrument uses one key:
    /// - `LSEDGE` series, `OPRA` contracts and `OPRA` underlyings' chains use `credential`.
    /// - CME Group contracts and the options of CME Group underlyings use `cme` (looked up in
    ///   `listings`).
    /// - `XNAS` stocks use `nasdaq`.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - An instrument is neither an `LSEDGE` series, an `OPRA` contract, a CME Group contract nor
    ///   an `XNAS` stock.
    /// - An option underlying is under neither `OPRA` nor a CME Group venue.
    /// - An instrument is a series of a market with no socket here.
    /// - An instrument or an option underlying is streamed with no key of its product.
    pub(super) fn new(
        config: &LseDataClientConfig,
        credential: Option<LseCredential>,
        (cme, nasdaq): (Option<ExchangeAccess>, Option<ExchangeAccess>),
        listings: &Arc<CmeListings>,
        data_sender: EventSender<DataEvent>,
        clock: &'static AtomicTime,
    ) -> anyhow::Result<Self> {
        let year = Timestamp::from(clock.get_time_ns())
            .to_zoned(TimeZone::UTC)
            .year();
        let (mut streamed, mut options) = (Vec::new(), Vec::new());
        let (mut contracts, mut stocks) = (Vec::new(), Vec::new());

        for &id in &config.stream_ids {
            match LseInstrument::from_instrument_id(id, year)? {
                LseInstrument::Series(series) => {
                    let (socket, symbol) =
                        series.stream().with_context(|| format!("streaming {id}"))?;
                    streamed.push((id, socket, symbol));
                }
                LseInstrument::Opra(contract) => options.push((id, contract)),
                LseInstrument::Cme(contract) => contracts.push(ExchangeInstrument::Cme(contract)),
                LseInstrument::CmeOption(option) => anyhow::bail!(
                    "{option} is a CME option, which the client streams as it is subscribed, of an \
                     underlying among the config's option_underlyings, not among its stream_ids"
                ),
                LseInstrument::Nasdaq(stock) => stocks.push(ExchangeInstrument::Nasdaq(stock)),
            }
        }
        let exchange_streams = |exchange, streamed, access| {
            ExchangeStreams::new(
                exchange,
                streamed,
                access,
                Arc::clone(listings),
                config.exchange_stream_url(exchange).to_owned(),
                data_sender.clone(),
                clock,
            )
        };
        let (mut chained, mut cme_options) = (Vec::new(), Vec::new());

        for &underlying in &config.option_underlyings {
            if underlying.venue == *OPRA_VENUE {
                chained.push(underlying);
            } else if CmeGroupVenue::of(underlying.venue).is_some() {
                cme_options.push(underlying);
            } else {
                anyhow::bail!(
                    "the options of {underlying} stream on none of LSE's streams: it streams \
                     options of underlyings under {OPRA} and those under {}",
                    CmeGroupVenue::named(),
                    OPRA = *OPRA_VENUE,
                );
            }
        }
        let cme =
            exchange_streams(LseExchange::Cme, contracts, cme)?.carrying_options(cme_options)?;
        let nasdaq = exchange_streams(LseExchange::Nasdaq, stocks, nasdaq)?;

        if credential.is_none()
            && !(streamed.is_empty() && options.is_empty() && chained.is_empty())
        {
            anyhow::bail!(
                "streaming {} needs the LSE key: set {LSE_API_KEY}, or give the config's",
                streamed
                    .iter()
                    .map(|(id, ..)| id.to_string())
                    .chain(options.iter().map(|(id, _)| id.to_string()))
                    .chain(chained.iter().map(|id| format!("the options of {id}")))
                    .collect::<Vec<_>>()
                    .join(", ")
            );
        }
        let mut chains: Vec<String> = Vec::new();

        for underlying in &chained {
            let chain = underlying.symbol.as_str().to_owned();
            if !chains.contains(&chain) {
                chains.push(chain);
            }
        }
        let sockets = streamed
            .iter()
            .map(|&(_, socket, _)| socket)
            .chain(options.iter().map(|(_, contract)| contract.stream().0))
            .chain((!chains.is_empty()).then_some(LseSocket::Data));
        let mut urls: Vec<(LseSocket, String)> = Vec::new();
        for socket in sockets {
            if !urls.iter().any(|(of, _)| *of == socket) {
                urls.push((socket, config.ws_url(socket).to_owned()));
            }
        }
        Ok(Self {
            credential,
            streamed,
            options,
            chains,
            urls,
            sockets: AHashMap::new(),
            tick_tasks: AHashMap::new(),
            quoted: Arc::default(),
            traded: Arc::default(),
            tasks: TaskGroup::new(),
            cme,
            nasdaq,
            data_sender,
            clock,
        })
    }

    pub(super) fn has_resources(&self) -> bool {
        !self.sockets.is_empty()
            || !self.tick_tasks.is_empty()
            || !self.tasks.is_open()
            || self.cme.has_resources()
            || self.nasdaq.has_resources()
    }

    pub(super) fn is_ready(&self) -> bool {
        self.tasks.is_open()
            && self.urls.iter().all(|(socket, _)| {
                self.sockets
                    .get(socket)
                    .is_some_and(LseWebSocketClient::is_active)
                    && self.tick_tasks.get(socket).is_some_and(TaskRef::is_active)
            })
            && self.cme.is_ready()
            && self.nasdaq.is_ready()
    }

    pub(super) fn is_recovering(&self) -> bool {
        if self.is_ready() || !self.tasks.is_open() {
            return false;
        }
        let mut any_recovering = false;

        for (socket, _) in &self.urls {
            if !self.tick_tasks.get(socket).is_some_and(TaskRef::is_active) {
                return false;
            }
            let Some(client) = self.sockets.get(socket) else {
                return false;
            };

            if client.is_recovering() {
                any_recovering = true;
            } else if !client.is_active() {
                return false;
            }
        }

        for exchange in [&self.cme, &self.nasdaq] {
            if exchange.is_recovering() {
                any_recovering = true;
            } else if !exchange.is_ready() {
                return false;
            }
        }
        any_recovering
    }

    pub(super) async fn wait_until_ready(&self, timeout: Duration) -> anyhow::Result<()> {
        let deadline = Instant::now() + timeout;

        while !self.is_ready() {
            anyhow::ensure!(self.is_recovering(), "LSE streams stopped while recovering");

            for (socket, _) in &self.urls {
                if let Some(client) = self.sockets.get(socket)
                    && !client.is_active()
                {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    client.wait_until_active(remaining).await?;
                }
            }
            self.cme.wait_until_ready(deadline).await?;
            self.nasdaq.wait_until_ready(deadline).await?;
        }
        Ok(())
    }

    /// Connects to each socket streamed, then opens the CME and Nasdaq streams (see
    /// `ExchangeStreams::open`).
    ///
    /// After an error, no socket is left open.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - A connection fails or LSE refuses the key (see `LseWebSocketClient::connect`).
    /// - A socket does not list a series.
    /// - The subscriptions exceed the limit.
    /// - `ExchangeStreams::open` fails.
    pub(super) async fn open(&mut self) -> anyhow::Result<()> {
        if self.has_resources() {
            self.close().await?;
            self.tasks
                .start_generation()
                .map_err(|e| anyhow::anyhow!("reopening the LSE tick tasks: {e}"))?;
        }

        for (socket, url) in self.urls.clone() {
            if let Err(e) = self.open_socket(socket, &url).await {
                self.close().await?;
                return Err(e);
            }
        }

        for exchange in [LseExchange::Cme, LseExchange::Nasdaq] {
            if let Err(e) = self.exchange_mut(exchange).open().await {
                self.close().await?;
                return Err(e);
            }
        }
        Ok(())
    }

    async fn open_socket(&mut self, socket: LseSocket, url: &str) -> anyhow::Result<()> {
        let name = socket.name();
        let (out_tx, out) = tokio::sync::mpsc::unbounded_channel();
        let credential = self
            .credential
            .as_ref()
            .context("an instrument streamed with no LSE key")?;
        let client = LseWebSocketClient::connect(socket, url, credential, out_tx).await?;
        let streamed: Vec<_> = self
            .streamed
            .iter()
            .filter(|(_, of, _)| *of == socket)
            .collect();
        let mut chains: Vec<&str> = self
            .options
            .iter()
            .filter(|(_, contract)| contract.stream().0 == socket)
            .map(|(_, contract)| contract.root())
            .chain(
                self.chains
                    .iter()
                    .filter(|_| socket == LseSocket::Data)
                    .map(String::as_str),
            )
            .collect();
        chains.sort_unstable();
        chains.dedup();
        let subscriptions = streamed.len() + chains.len();
        let unlisted: Vec<String> = streamed
            .iter()
            .filter(|(_, _, symbol)| !client.lists(symbol))
            .map(|(id, _, symbol)| format!("{id} ({symbol})"))
            .collect();
        let checked = if !unlisted.is_empty() {
            Err(anyhow::anyhow!(
                "LSE's {name} does not list {} to the key: LSE would accept its subscription \
                 and send nothing",
                unlisted.join(", ")
            ))
        } else if let Some(max) = client.max_subscriptions()
            && subscriptions > max
        {
            Err(anyhow::anyhow!(
                "LSE's {name} allows {max} symbols on a connection of the key \
                 (max_subscriptions), an underlying's chain of options taking one, and one \
                 connection streams them all: {subscriptions} are streamed, {} symbols and {} \
                 chains",
                streamed.len(),
                chains.len()
            ))
        } else {
            Ok(())
        };

        if let Err(e) = checked {
            client.disconnect().await;
            return Err(e);
        }
        self.sockets.insert(socket, client);
        let task = self.spawn_ticks(socket, out)?;
        self.tick_tasks.insert(socket, task);
        Ok(())
    }

    fn spawn_ticks(
        &self,
        socket: LseSocket,
        mut out: tokio::sync::mpsc::UnboundedReceiver<LseWsMessage>,
    ) -> anyhow::Result<TaskRef> {
        let name = socket.name();
        let quoted = Arc::clone(&self.quoted);
        let traded = Arc::clone(&self.traded);
        let sender = self.data_sender.clone();
        let clock = self.clock;
        let cancelled = self.tasks.cancellation_token();
        self.tasks
            .spawn_named("lse-socket-ticks", async move {
                // Each contract's trade ids, in arrival order
                let mut trade_ids: AHashMap<InstrumentId, TradeIds> = AHashMap::new();

                loop {
                    let message = tokio::select! {
                        biased;
                        () = cancelled.cancelled() => return,
                        message = out.recv() => match message {
                            Some(message) => message,
                            None => return,
                        },
                    };

                    match message {
                        LseWsMessage::Tick(tick) => {
                            let symbol = tick.symbol.to_ascii_uppercase();
                            let (of, parsed) =
                                if let Some(of) = quoted.get_cloned(&(socket, symbol.clone())) {
                                    let quote = parse_quote(
                                        &tick,
                                        of.instrument_id,
                                        of.price_precision,
                                        of.size_precision,
                                        clock.get_time_ns(),
                                    );
                                    (of, quote.map(Data::Quote))
                                } else if let Some(of) = traded.get_cloned(&symbol) {
                                    let trade = parse_trade(
                                        &tick,
                                        of.instrument_id,
                                        of.price_precision,
                                        of.size_precision,
                                        trade_ids.entry(of.instrument_id).or_default(),
                                        clock.get_time_ns(),
                                    );
                                    (of, trade.map(Data::Trade))
                                } else {
                                    // A subscription just ended, or a contract in a chain that
                                    // is not subscribed.
                                    continue;
                                };

                            match parsed {
                                Ok(data) => send(&sender, DataEvent::Data(data)),
                                Err(e) => log::warn!(
                                    "a tick of {} from LSE's {name} skipped: {e:#}",
                                    of.instrument_id
                                ),
                            }
                        }
                        LseWsMessage::Refused { symbol, refusal } => log::error!(
                            "LSE's {name} refused the subscription of {symbol}: {refusal}; \
                             no quotes of it stream"
                        ),
                        LseWsMessage::OptionsRefused {
                            underlying,
                            refusal,
                        } => log::error!(
                            "LSE's {name} refused the chain of {underlying}: {refusal}; no \
                             trades of its contracts stream"
                        ),
                        LseWsMessage::Reconnected { last, at } => log::warn!(
                            "LSE's {name} reconnected and resubscribed: nothing came from {} \
                             to {at}, a gap left as it is",
                            last.map_or_else(|| "the connection".to_string(), |l| l.to_string())
                        ),
                    }
                }
            })
            .map_err(|e| anyhow::anyhow!("starting the ticks of LSE's {name}: {e}"))
    }

    /// Subscribes to the quotes of `id`, at the precision of its definition in `cache`.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - `id` is not streamed by the client.
    /// - Its socket is not open.
    /// - `cache` has no definition of it, as LSE publishes none.
    pub(super) fn subscribe_quotes(
        &mut self,
        id: InstrumentId,
        cache: &CacheView,
    ) -> anyhow::Result<()> {
        if let Some(exchange) = LseExchange::of_venue(id.venue) {
            return self
                .exchange_mut(exchange)
                .subscribe(id, StreamKind::Quotes, cache);
        }
        check_stream(&NautilusDataType::QuoteTick, id)?;
        let (socket, symbol) = self.streamed_as(id)?;
        let client = self.socket(socket)?;
        let quoted = defined(id, cache)?;
        self.quoted
            .insert((socket, symbol.to_ascii_uppercase()), quoted);
        client.subscribe(symbol)
    }

    /// Ends the quotes of `id`.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - `id` is not streamed by the client.
    /// - Its socket is not open.
    pub(super) fn unsubscribe_quotes(&self, id: InstrumentId) -> anyhow::Result<()> {
        if let Some(exchange) = LseExchange::of_venue(id.venue) {
            return self.exchange(exchange).unsubscribe(id, StreamKind::Quotes);
        }
        let (socket, symbol) = self.streamed_as(id)?;
        self.quoted.remove(&(socket, symbol.to_ascii_uppercase()));
        self.socket(socket)?.unsubscribe(symbol)
    }

    /// Subscribes to the trades of `id`, at the precision of its definition in `cache`.
    ///
    /// An `OPRA` contract subscribes to its underlying's chain, unless one of the chain's contracts
    /// is subscribed. Nothing happens if its trades are subscribed.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - `id` is not a CME Group contract, an `XNAS` stock or an `OPRA` contract of a chain the
    ///   client streams (LSE's sockets stream a series' ticks as quotes).
    /// - Its socket is not open.
    /// - `cache` has no definition of it.
    pub(super) fn subscribe_trades(
        &mut self,
        id: InstrumentId,
        cache: &CacheView,
    ) -> anyhow::Result<()> {
        if let Some(exchange) = LseExchange::of_venue(id.venue) {
            return self
                .exchange_mut(exchange)
                .subscribe(id, StreamKind::Trades, cache);
        }
        let contract = self.contract(id)?;
        let (socket, name) = contract.stream();
        let client = self.socket(socket)?;

        if self.traded.contains_key(&name) {
            return Ok(());
        }
        let traded = defined(id, cache)?;

        // Publish membership before the handler can elicit the first tick
        self.traded.insert(name.clone(), traded);
        client.subscribe_options(contract.root()).inspect_err(|_| {
            self.traded.remove(&name);
        })
    }

    /// Ends the trades of `id`.
    ///
    /// An `OPRA` contract ends its underlying's chain with its last subscribed contract. Nothing
    /// happens if its trades are not subscribed.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - `id` is not a CME Group contract, an `XNAS` stock or an `OPRA` contract of a chain the
    ///   client streams.
    /// - Its socket is not open.
    pub(super) fn unsubscribe_trades(&self, id: InstrumentId) -> anyhow::Result<()> {
        if let Some(exchange) = LseExchange::of_venue(id.venue) {
            return self.exchange(exchange).unsubscribe(id, StreamKind::Trades);
        }
        let contract = self.contract(id)?;
        let (socket, name) = contract.stream();
        let client = self.socket(socket)?;

        if !self.traded.contains_key(&name) {
            return Ok(());
        }
        client.unsubscribe_options(contract.root())?;
        self.traded.remove(&name);
        Ok(())
    }

    /// Subscribes to the book depth of `id`, ten levels a side at Level 2 (see
    /// `ExchangeStreams::subscribe`).
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - `id` is neither a CME Group contract nor an `XNAS` stock.
    /// - `ExchangeStreams::subscribe` fails.
    pub(super) fn subscribe_book_depth(
        &mut self,
        id: InstrumentId,
        cache: &CacheView,
    ) -> anyhow::Result<()> {
        let exchange = booked(id, &NautilusDataType::OrderBookDepth)?;
        self.exchange_mut(exchange)
            .subscribe(id, StreamKind::Depth, cache)
    }

    /// Ends the book depth of `id`.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - `id` is neither a CME Group contract nor an `XNAS` stock.
    /// - `id` is not subscribed.
    pub(super) fn unsubscribe_book_depth(&self, id: InstrumentId) -> anyhow::Result<()> {
        self.exchange(booked(id, &NautilusDataType::OrderBookDepth)?)
            .unsubscribe(id, StreamKind::Depth)
    }

    /// Subscribes to the book deltas of `id`, order events at Level 3 (see
    /// `ExchangeStreams::subscribe`).
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - `id` is neither a CME Group contract nor an `XNAS` stock.
    /// - `ExchangeStreams::subscribe` fails.
    pub(super) fn subscribe_book_deltas(
        &mut self,
        id: InstrumentId,
        cache: &CacheView,
    ) -> anyhow::Result<()> {
        let exchange = booked(id, &NautilusDataType::OrderBookDelta)?;
        self.exchange_mut(exchange)
            .subscribe(id, StreamKind::Deltas, cache)
    }

    /// Ends the book deltas of `id`.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - `id` is neither a CME Group contract nor an `XNAS` stock.
    /// - `id` is not subscribed.
    pub(super) fn unsubscribe_book_deltas(&self, id: InstrumentId) -> anyhow::Result<()> {
        self.exchange(booked(id, &NautilusDataType::OrderBookDelta)?)
            .unsubscribe(id, StreamKind::Deltas)
    }

    fn exchange(&self, exchange: LseExchange) -> &ExchangeStreams {
        match exchange {
            LseExchange::Cme => &self.cme,
            LseExchange::Nasdaq => &self.nasdaq,
        }
    }

    fn exchange_mut(&mut self, exchange: LseExchange) -> &mut ExchangeStreams {
        match exchange {
            LseExchange::Cme => &mut self.cme,
            LseExchange::Nasdaq => &mut self.nasdaq,
        }
    }

    fn streamed_as(&self, id: InstrumentId) -> anyhow::Result<(LseSocket, &str)> {
        match self.streamed.iter().find(|(of, _, _)| *of == id) {
            Some((_, socket, symbol)) => Ok((*socket, symbol)),
            None => anyhow::bail!(
                "{id} is not among the instruments the LSE client streams (its config's \
                 stream_ids), whose sockets it opens"
            ),
        }
    }

    fn contract(&self, id: InstrumentId) -> anyhow::Result<OpraContract> {
        check_stream(&NautilusDataType::TradeTick, id)?;
        let contract = OpraContract::from_instrument_id(id)?;
        anyhow::ensure!(
            self.options
                .iter()
                .any(|(_, of)| of.root() == contract.root())
                || self.chains.iter().any(|chain| chain == contract.root()),
            "{id} is of an underlying whose chain the LSE client does not stream: its config's \
             stream_ids name no contract of {root} and its option_underlyings name no {root}, and \
             its chain would take a subscription beyond those connect checked",
            root = contract.root()
        );
        Ok(contract)
    }

    fn socket(&self, socket: LseSocket) -> anyhow::Result<&LseWebSocketClient> {
        self.sockets
            .get(&socket)
            .with_context(|| format!("LSE's {} is not connected", socket.name()))
    }

    pub(super) fn begin_shutdown(&self) {
        self.tasks.begin_shutdown();
        self.cme.begin_shutdown();
        self.nasdaq.begin_shutdown();
    }

    /// Stops the tasks and disconnects every socket and exchange stream.
    ///
    /// # Errors
    ///
    /// Returns an error if the tasks do not stop.
    pub(super) async fn close(&mut self) -> anyhow::Result<()> {
        self.tasks.begin_shutdown();
        let (stopped, cme, nasdaq) = tokio::join!(
            self.tasks.finish_shutdown(TASK_GRACE, TASK_FORCE),
            self.cme.close(),
            self.nasdaq.close()
        );

        for (_, client) in self.sockets.drain() {
            client.disconnect().await;
        }
        self.tick_tasks.clear();
        self.quoted.rcu(|quoted| quoted.clear());
        self.traded.rcu(|traded| traded.clear());
        stopped.map_err(|e| anyhow::anyhow!("stopping the LSE tick tasks: {e}"))?;
        cme.and(nasdaq)
    }
}

/// Checks that the client streams `series`, a Nautilus data type and its catalog identifier (an
/// instrument id, or a bar type for bars).
///
/// The client streams:
/// - An `LSEDGE` series' quotes.
/// - An `OPRA` contract's trades.
/// - A CME Group contract's or an `XNAS` stock's quotes, trades, book depth and book deltas. A
///   rolled root's go on its contracts.
///
/// A live run checks before anything connects, so no subscription the client cannot serve fails
/// after the node has started. An error names the series and what LSE streams instead.
///
/// # Errors
///
/// Returns an error if:
/// - The series is bars: LSE streams no candles, so they are built from quotes or trades
///   (`INTERNAL`).
/// - The series is an `LSEDGE` series' trades: its sockets' ticks are quotes.
/// - The series is an `OPRA` contract's quotes: LSE's US options feed carries trades alone.
/// - The series is the book of either.
/// - The series is any other data.
/// - The series is an instrument of another venue.
/// - The series has no instrument id.
pub fn streams(series: &(NautilusDataType, String)) -> anyhow::Result<()> {
    let (data, identifier) = series;
    if *data == NautilusDataType::Bar {
        anyhow::bail!(
            "LSE streams no bars {identifier}: its candles are history alone; declare the \
             bars built (INTERNAL) from the instrument's quotes or trades LSE streams"
        );
    }
    let id = InstrumentId::from_str(identifier)
        .with_context(|| format!("the {data} of {identifier}, no instrument id"))?;
    check_stream(data, id)
}

/// Checks that the client streams `data_type`, custom data.
///
/// It streams none, because LSE's rows are history alone. Nautilus' default custom data
/// subscription would only log it as not implemented.
///
/// # Errors
///
/// Returns an error if called, whatever `data_type` is.
pub fn streams_custom(data_type: &DataType) -> anyhow::Result<()> {
    anyhow::bail!(
        "LSE streams no custom data, {data_type}: its rows are history alone, asked of its HTTP \
         API, which no socket carries"
    )
}

fn check_stream(data: &NautilusDataType, id: InstrumentId) -> anyhow::Result<()> {
    use NautilusDataType as D;
    let venue = id.venue;
    let exchange = LseExchange::of_venue(venue).is_some();
    match data {
        D::QuoteTick | D::TradeTick | D::OrderBookDepth | D::OrderBookDelta if exchange => Ok(()),
        D::QuoteTick if venue == *LSEDGE_VENUE => Ok(()),
        D::TradeTick if venue == *OPRA_VENUE => Ok(()),
        D::TradeTick if venue == *LSEDGE_VENUE => anyhow::bail!(
            "LSE streams no trades of {id}: its sockets' ticks of a series are quotes (a \
             futures tick's price is its bid); read its quotes, or bars built from them, priced \
             BID, ASK or MID; it streams the trades of US option contracts, under OPRA, of CME \
             Globex contracts, under {}, and of Nasdaq TotalView stocks, under XNAS",
            CmeGroupVenue::named()
        ),
        D::QuoteTick if venue == *OPRA_VENUE => anyhow::bail!(
            "LSE streams no quotes of {id}: its US options feed carries trades alone; read its \
             trades, or bars built from them, priced LAST"
        ),
        D::OrderBookDepth | D::OrderBookDelta if venue == *LSEDGE_VENUE || venue == *OPRA_VENUE => {
            anyhow::bail!(
                "LSE streams no book of {id}: its sockets stream a series' ticks alone; it \
                 streams the book of CME Globex contracts, under {}, and of Nasdaq TotalView \
                 stocks, under XNAS, Level 2's ten levels a side as depth and Level 3's orders \
                 as deltas",
                CmeGroupVenue::named()
            )
        }
        _ if exchange || venue == *LSEDGE_VENUE || venue == *OPRA_VENUE => anyhow::bail!(
            "LSE streams no {data} of {id}: of {venue} it streams {}",
            if exchange {
                "quotes, trades, book depth and book deltas"
            } else if venue == *LSEDGE_VENUE {
                "quotes"
            } else {
                "trades"
            }
        ),
        _ => anyhow::bail!(
            "LSE streams nothing of {id}: {venue} is none of the venues it streams, {LSEDGE}, \
             {}, XNAS and OPRA",
            CmeGroupVenue::named(),
            LSEDGE = *LSEDGE_VENUE
        ),
    }
}

/// Returns the exchange whose stream carries the book of `id`.
///
/// # Errors
///
/// Returns an error if `id` is neither a CME Group contract nor an `XNAS` stock (see
/// `check_stream`).
///
/// # Panics
///
/// Panics if `data` is no book (`OrderBookDepth` or `OrderBookDelta`).
fn booked(id: InstrumentId, data: &NautilusDataType) -> anyhow::Result<LseExchange> {
    check_stream(data, id)?;
    Ok(LseExchange::of_venue(id.venue).expect("LSE streams a book of an exchange's alone"))
}

fn defined(id: InstrumentId, cache: &CacheView) -> anyhow::Result<Subscribed> {
    let (price_precision, size_precision) = precisions(cache, id)?;
    Ok(Subscribed {
        instrument_id: id,
        price_precision,
        size_precision,
    })
}

#[cfg(test)]
mod tests {
    use nautilus_model::data::NautilusDataType as Data;
    use rstest::rstest;

    use super::*;

    fn series(data: Data, identifier: &str) -> (Data, String) {
        (data, identifier.to_string())
    }

    #[rstest]
    #[case::a_series_quotes(Data::QuoteTick, "GOLD-FUTURES.LSEDGE")]
    #[case::an_option_s_trades(Data::TradeTick, "AAPL  261120C00355000.OPRA")]
    #[case::a_contract_s_quotes(Data::QuoteTick, "GCZ26.XCEC")]
    #[case::a_contract_s_trades(Data::TradeTick, "GCZ26.XCEC")]
    #[case::a_contract_s_depth(Data::OrderBookDepth, "GCZ26.XCEC")]
    #[case::a_contract_s_deltas(Data::OrderBookDelta, "GCZ26.XCEC")]
    #[case::a_root_s_trades(Data::TradeTick, "GC.XCEC")]
    #[case::a_stock_s_quotes(Data::QuoteTick, "NVDA.XNAS")]
    #[case::a_stock_s_deltas(Data::OrderBookDelta, "NVDA.XNAS")]
    fn a_series_lse_streams_passes(#[case] data: Data, #[case] identifier: &str) {
        streams(&series(data, identifier)).unwrap();
    }

    #[rstest]
    #[case::a_contract_s_bars(Data::Bar, "GCZ26.XCEC-1-MINUTE-LAST-EXTERNAL", &["INTERNAL"])]
    #[case::a_series_bars(Data::Bar, "GOLD-FUTURES.LSEDGE-1-MINUTE-LAST-EXTERNAL", &["INTERNAL"])]
    #[case::a_series_trades(Data::TradeTick, "GOLD-FUTURES.LSEDGE", &["quotes"])]
    #[case::an_option_s_quotes(Data::QuoteTick, "AAPL  261120C00355000.OPRA", &["trades"])]
    #[case::a_series_book(Data::OrderBookDepth, "GOLD-FUTURES.LSEDGE", &["XCEC"])]
    #[case::an_option_s_book(Data::OrderBookDelta, "AAPL  261120C00355000.OPRA", &["XCME"])]
    #[case::a_contract_s_mark_prices(
        Data::MarkPriceUpdate,
        "GCZ26.XCEC",
        &["quotes", "trades", "book depth", "book deltas"]
    )]
    #[case::another_venue(
        Data::QuoteTick,
        "SXR8.IBIS",
        &["LSEDGE", "XCME", "XCBT", "XNYM", "XCEC", "XNAS", "OPRA"]
    )]
    fn a_series_lse_does_not_stream_is_refused_naming_it(
        #[case] data: Data,
        #[case] identifier: &str,
        #[case] instead: &[&str],
    ) {
        let err = streams(&series(data, identifier)).unwrap_err().to_string();

        assert!(err.contains(identifier), "{err}");
        for streamed in instead {
            assert!(err.contains(streamed), "{streamed}: {err}");
        }
    }

    #[rstest]
    fn lse_s_rows_are_refused_naming_them() {
        let metadata = nautilus_core::Params::new(
            [
                ("source".to_string(), serde_json::json!("bond_yields")),
                ("symbol".to_string(), serde_json::json!("US10Y")),
            ]
            .into(),
        );
        let rows = DataType::new("LseRow", Some(metadata), Some("US10Y".into()));

        let err = streams_custom(&rows).unwrap_err().to_string();

        assert!(err.contains(&rows.to_string()), "{err}");
    }
}
