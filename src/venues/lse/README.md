# LSE

`fill-catalog` fills the history of the venues LSE serves through the [node fill](../../catalog/README.md), each series' request naming the client of the [LSE adapter](../../../crates/lse/README.md). A live run streams their live data through the same client.

## Venues and keys

| Venue    | Instruments                                | Definitions                         | History and live data | Orders                   | Key                                                |
| -------- | ------------------------------------------ | ----------------------------------- | --------------------- | ------------------------ | -------------------------------------------------- |
| `LSEDGE` | London Strategic Edge's own derived series | the catalog alone                   | LSE                   | none: LSE trades nothing | `LSE_API_KEY`                                      |
| `GLBX`   | CME Globex contracts, Levels 1 to 3        | [Databento](../databento/README.md) | LSE                   | [IB](../ib/README.md)    | `LSE_CME_API_KEY`, a CME Group plan's key          |
| `XNAS`   | Nasdaq TotalView stocks, Levels 1 to 3     | Databento                           | LSE                   | IB                       | `LSE_NASDAQ_API_KEY`, a Nasdaq plan's key          |
| `OPRA`   | US option contracts                        | Databento                           | LSE                   | IB                       | `LSE_API_KEY`: the free key opens LSE's US options |

The [routing table](../mod.rs) holds each row. Set the keys in the environment or `.env`. `fill-catalog` reads each key only when something is missing, and a live run reads the venue's key when it creates LSE's client. `GLBX`, `XNAS` and `OPRA` also need `DATABENTO_API_KEY` for their definitions: it, and Databento's dataset end, are read whenever such a series lacks something (see [Databento](../databento/README.md)). The adapter's [credentials](../../../crates/lse/README.md#credentials) say which key LSE's client sends where.

## What is refused, and when

Before anything connects, a fill fails naming the series, and a live warmup requests none of it (`venues::serves`, `lse::serves`), when LSE's history does not serve it:

- A bar type of another width, of another price, or daily and longer (see [the adapter's exports](../../../crates/lse/README.md#exports)). LSE's daily, weekly and monthly candles carry no close and are its minute bars aggregated, so declare such a bar `from` a shorter LSE candle (1-MINUTE or 4-HOUR EXTERNAL) and Nautilus aggregates it on the calendar (see [strategy bars](../../strategy/README.md#configuration-and-series)).
- Bars of a `GLBX` or `XNAS` instrument, and any other request the client does not support.
- A declared index's trades, an index having none.
- A custom series of `source = "options_chain"` (see [`OPRA`](#opra)).

LSE's own answer to a request fails the fill, and a warmup ends incomplete: the quotes of an `LSEDGE` series but an index's and of an `OPRA` contract fail with `400 data-unavailable`, LSE serving their past as timeframes alone, and so does the book of either. LSE's refusals during a fill are under [Fill windows and quotas](#fill-windows-and-quotas), and what a live run refuses is under [Live](#live).

## LSEDGE

`LSEDGE` series are trades, LSE's tick slices, and bars, LSE's candles, from `1-SECOND-LAST-EXTERNAL` to `4-HOUR-LAST-EXTERNAL`, each stamped at its close, as every bar in helix is. Each derived market fills so:

- US, UK and Canadian stocks, futures and crypto as trades or bars.
- Forex and commodities, of which LSE stores no trades, as bars, such as gold spot (`XAU/USD-COMMODITIES.LSEDGE`).
- Indices as quotes or bars. An index's ticks are its values, of no size, so each is a quote whose bid and ask are the value, with no sizes, as a live run streams an index's ticks.

An `LSEDGE` instrument is LSE's symbol, a hyphen and its LSE market in capitals: GOLD in `futures` is `GOLD-FUTURES.LSEDGE` (see [the adapter's instruments](../../../crates/lse/README.md#instruments)).

LSE publishes no definitions, so write each one into the catalog by hand before filling:

1. Build an `IndexInstrument` of the instrument's id, with LSE's symbol as raw symbol, the currency of its prices, a price precision and increment to the series' tick, and whole lots as sizes.
2. Stamp it at 1970, so that it stands for any time.
3. Write it with Nautilus' catalog API (`ParquetDataCatalog::write_instruments`) on the pinned crates.

No helix command writes one and the repository keeps none. The data engine answers each definition request from the catalog before asking LSE. A fill of an instrument the catalog does not define fails at its definition request, naming it, before LSE is asked, and a definition coarser than LSE's prices fails the fill rather than round them.

## GLBX

A `GLBX` contract takes the ID Databento gives it, in Nautilus' two-digit year: GCZ6 of 2026 is `GCZ26.GLBX`. LSE names a contract by its year's last digit, a name that comes round every ten years, so the adapter asks LSE for the listing of the contract's month in LSE's catalogue (see [the adapter's instruments](../../../crates/lse/README.md#instruments)).

A Databento continuous symbol (`GC.v.0.GLBX`) is refused naming it, LSE serving dated contracts alone. Read the root (`GC.GLBX`) instead, which the [roll calendar](../../rolls/README.md) rolls through its dated contracts.

A contract's series can be:

- trades or quotes, with the sizes LSE sends;
- book depths, ten levels a side, from LSE's Level 2 book;
- book deltas, from its Level 3 orders, each delta event ending `F_LAST` (see [the adapter's book and orders](../../../crates/lse/README.md#book-and-orders)).

A `GLBX` contract's or option's trades carry the aggressor side LSE records, buy or sell, none where CME gives none. LSE's history of a CME trade is stamped at its exchange time, earlier than the trades from Databento that the catalog may hold, which Nautilus' Databento decoder stamps at `ts_recv` (see [the adapter's live CME Globex](../../../crates/lse/README.md#live-cme-globex)). The adapter asks LSE for a book and orders an hour an export (see [the adapter's book and orders](../../../crates/lse/README.md#book-and-orders)).

The definition is Databento's: the fill asks it of Databento's client by client id, before the contract's series, and the data engine writes it back to the catalog and puts it in the cache, where the LSE client reads its precision (see [Databento](../databento/README.md)). A definition is asked within the dataset's end, so a fill ending today asks it up to there, holding at least the last whole UTC day before it.

A `GLBX` option takes the ID Nautilus' Databento decoder gives it: its product's code, month and two-digit year, then its right and strike. OG's 3500 put of January 2027 is `OGF27 P3500.GLBX`, on `GCG27`, which Databento defines by its raw symbol `OGF7 P3500`, with a multiplier of 100 troy ounces (see [the adapter's instruments](../../../crates/lse/README.md#instruments) for how the adapter finds its listing).

### CME Group plans

CME Group Lite+ holds twelve years of Level 1 (`history-limit` before them) and no Level 2 or 3. A fill of a `GLBX` contract's book depths or deltas on its key fails with LSE's `level-required`, naming CME Group Standard, the cheapest plan that sells them. A live run is refused them too, see [GLBX streams](#glbx-streams). Plans also cap the contracts streamed at once, see [Stream limits](#stream-limits).

## XNAS

An `XNAS` stock takes the ID Databento gives it, its ticker under `XNAS`, the venue of Databento's `XNAS.ITCH`: NVIDIA is `NVDA.XNAS`. A share class is written after a space, as Nautilus' Databento client writes it, since a dot separates symbol and venue: Berkshire Hathaway's class B is `BRK B.XNAS`. LSE's `nasdaq` lists it under Nasdaq's ticker, the class after a dot (`BRK.B`), as Databento's raw symbol is, so the adapter asks LSE by that, with no lookup (see [the adapter's instruments](../../../crates/lse/README.md#instruments)).

The definition is Databento's, of `XNAS.ITCH`, an `Equity` in round lots of 100, asked as a `GLBX` contract's is, with `DATABENTO_API_KEY`, within that dataset's end.

Its series are those of a `GLBX` contract, with sizes in shares: trades, quotes, book depths and book deltas. Its bars are refused naming them.

Helix holds no Nasdaq plan. LSE refuses the free key and the CME Group Lite+ key Nasdaq TotalView's rows (`403 plan-required`, naming Nasdaq Lite, the cheapest plan that sells them) and its stream (HTTP 401), so an `XNAS` fill or live run on them fails with LSE's refusal. With no `LSE_NASDAQ_API_KEY` it fails naming the variable before LSE is asked.

## OPRA

An `OPRA` contract takes the ID Databento gives it, its OSI symbol under `OPRA`: AAPL's 355 call of 20 November 2026 is `AAPL  261120C00355000.OPRA`, its root padded to six characters. LSE's US options list it under that symbol, which names one contract, so the adapter asks LSE by it (see [the adapter's instruments](../../../crates/lse/README.md#instruments)).

The definition is Databento's, of `OPRA.PILLAR`, asked as a `GLBX` contract's is, with `DATABENTO_API_KEY`, within that dataset's end. Databento's record gives a contract no multiplier and no tick, so the definition has a standard contract's 100 shares and a cent tick (see [Databento](../databento/README.md)). A trade LSE prices finer than the definition fails the fill rather than being rounded.

LSE stores US options since October 2025, their trades alone, as OPRA reports them, with no side. A contract's series are trades, LSE's tick slices of it, and bars, its candles, as an `LSEDGE` series'.

Three of LSE's option datasets are not filled:

- Greeks (`data=greeks`). LSE computes them twice a day, after the fact, and streams none, so a backtest reading them would hold values a live run does not have then. Nautilus' `GreeksCalculator` computes an option's greeks from its trades and its underlying's price, the same in both (see [the adapter's instruments](../../../crates/lse/README.md#instruments)).
- The options chain, a snapshot of the contracts as they stand, with no history. A custom series of `source = "options_chain"` fails the fill naming it before LSE is asked.
- The options flow. Its trades are the tick slice's, which an `OPRA` contract's trades fill, and the rest of a flow row is not filled.

## Fill windows and quotas

A series is requested in day-long windows from the request start. The adapter asks LSE a UTC day an export within each window, one download at a time on each key and within the calls a minute of each key's plan, and asks again in halves for an export LSE refuses as too wide (see [the adapter's exports](../../../crates/lse/README.md#exports) for retries, checksums and conversion).

### Refusals

- LSE's refusal, such as `symbol-unknown` for a symbol it does not list or `plan-required`, fails the fill with its code, message and required plan.
- A quota refusal (`rows-exhausted`, `allowance-exhausted`) stops the fill with LSE's message. The windows filled before it are kept, and the next run asks for what is still missing.

### Incomplete days

LSE stores a UTC day the morning after it. A window reaching into the current UTC day, or into the day before while LSE answers no rows of it, is answered but not written back, the span is logged, and the next run asks for it again (see [shared fill semantics](../../catalog/README.md) for coverage and resume).

A window ending at the current day's midnight holds its first instant, so end a fill at the last instant of the day before (`…T23:59:59.999999999Z`) to have that day written back once LSE has loaded it.

A reference series follows the same rule by its collection's dates: LSE stores a date the morning after it, and some reference collections days or weeks later, its catalogue saying the last date it holds of each. A window whose last date LSE may not have loaded yet, or a reference collection's after that last date, is answered but not written back and asked again. So is a window of releases holding a past one that LSE has not filled with its actual.

## Reference series

LSE's reference series are custom series of one type, `LseRow` (see [the adapter's reference rows](../../../crates/lse/README.md#reference-rows)): the rows of each of its 21 reference collections, of its macro series of releases and of yields, and of an instrument's splits and dividends, its factors. They need no definition and no venue.

### Config

A strategy's config lists each in `[data].series` as a custom series: the Nautilus data type of LSE's type, an identifier of the config's choosing and LSE's metadata (see [strategy](../../strategy/README.md#configuration-and-series)):

```
{ data = "Custom:LseRow", identifier = "US10Y", metadata = { source = "bond_yields", symbol = "US10Y" } }
```

The sources and their symbols are those `lse::serves_custom` checks. A factors series (`source = "factors_dividends"` or `"factors_splits"`) names its instrument's LSE symbol and market, as an `LSEDGE` id writes them (`AAPL-US_STOCKS`). Data requirements carry the series as that custom series (`DataRequirements::custom`), keyed in the catalog by its identifier.

The routing table names LSE the history and live data of `LseRow` (`venues::CustomRow`) by its type alone, and a config's metadata is checked as LSE's client checks a request (`lse::serves_custom`). A source the client does not stamp, a symbol of factors naming no market, or another key is refused as the config loads. So are LSE's macro observations (`macro_observation`): an observation is keyed by the day of its period, not when it came out, LSE giving no release time of it, so declare its releases (`macro_release`) instead.

### Fill and replay

`fill-catalog` checks each series again before anything connects and asks LSE's client for it over the fill's window, whole, contract by contract over each slice if its identifier is a root's (see [rolls](../../rolls/README.md)). Nautilus writes the rows back as custom data under its identifier, a contract's id on a root. A backtest replays the rows by that data type, which the process registers with Nautilus as it starts (`venues::register_custom_data`).

### Row stamps

A row is stamped when its values are known, as far as LSE's columns say; each collection's rule, the earnings calendar's restated figures and the known early stamps are under [the adapter's reference rows](../../../crates/lse/README.md#reference-rows). So a window holds the rows known in it, and a series whose rows are published long after their key (COT, financial reports) is asked of LSE whole up to the window's end.

## Live

LSE's data client streams the live data of all four venues, with no execution client for `LSEDGE` and with IB's execution client for the other three. Helix makes no data client the default route; [live](../../live/README.md#startup-and-routing) says why and how the node routes them.

A live run reading a series LSE's client does not stream is refused naming it before anything connects (`venues::streams`, `lse::streams`):

- External bars of any of the four venues, LSE streaming no candles. Declare the bars built, `INTERNAL`, from the quotes or trades it streams.
- An `LSEDGE` series' trades or book.
- An `OPRA` contract's quotes or book.
- Any reference series (`lse::streams_custom`), the adapter streaming none of their rows.

### Definitions

- `LSEDGE`: the catalog's, through the warmup, which asks LSE's client for each definition the cache lacks before anything else. The data engine answers it from the catalog, as a fill's, and the client reads it before it subscribes. A definition the catalog lacks reaches LSE's client, which fails the request naming the instrument. The warmup then ends incomplete with that reason, and the instrument's subscription fails naming it too.
- `GLBX`, `XNAS` and `OPRA`: IB's (`venues::live_definitions_client`), which the warmup and the roller ask. IB's clients load each contract the run reads when they connect, and Nautilus' node puts what its data clients publish at connect in the cache before the strategy starts, so the warmup asks none, and the catalog's Databento definitions are not used live (see [live](../../live/README.md#startup-and-routing)). IB's multiplier is its contract details' (100 for a standard contract), as Databento's in the catalog is, and LSE's trades are read at IB's definition's precision. This is unverified on a live gateway: no run has loaded an `OPRA` contract from IB.

### LSEDGE quotes

A live run streams the quotes of the `LSEDGE` instruments it reads from LSE's sockets, bid and ask with no sizes (see [the adapter's live quotes](../../../crates/lse/README.md#live-quotes)). LSE has no history of a derived market's quotes but an index's, so the warmup of another `LSEDGE` quote series ends incomplete, logging LSE's refusal (`400 data-unavailable`), and the series' features warm on the live quotes.

The client connects to the socket of each instrument's market at the node's start. The start fails, as Nautilus fails a node whose client does not connect, when:

- LSE refuses the key or a second connection;
- the socket does not list an instrument, as tsx-ws, which lists one Canadian stock of those it streams, `NVDA.TO`, does for any other;
- a socket's instruments are more than one connection of the key may stream (16 a socket on the free key).

### GLBX streams

A live run streams `GLBX` contracts from LSE's CME stream, with `LSE_CME_API_KEY`: quotes and trades at Level 1, book depths at Level 2 and book deltas at Level 3, which the adapter's [live CME Globex](../../../crates/lse/README.md#live-cme-globex) describes. Live data is stamped when LSE received it, as Databento's is.

CME Group Lite+ holds Level 1 alone: LSE refuses its key Levels 2 and 3 (`CME Levels 2 and 3 need CME Standard or above`), which the client logs as an error after the node's start, the subscription being made then. So a run reading a contract's depths or deltas on that key streams none of them.

### XNAS streams

A live run streams `XNAS` stocks from LSE's Nasdaq stream, with `LSE_NASDAQ_API_KEY`, each stock under its ticker (see [the adapter's live Nasdaq TotalView](../../../crates/lse/README.md#live-nasdaq-totalview)). A gap in a contract's sequence, or across a reconnect, is logged and left. IB stays their broker, on IB's `NASDAQ`, so a run reading one needs the IB account.

### OPRA trades

A live run streams the trades of `OPRA` contracts from data-ws, one chain subscription for each underlying whatever the number of its contracts, each tick read as a trade with no side (see [the adapter's live option trades](../../../crates/lse/README.md#live-option-trades)). A chain sends no last prices, so a contract streams nothing until its next trade, and nothing outside US options' hours. IB stays their broker, so a run reading one needs the IB account.

### Option series

A live run reading an option series streams its sets' members' trades and the futures they sit on through the same client, routed the series' venue, each as it joins the set (see [option series](../../option_series/README.md#live)). The client is told each series' underlying (`option_underlyings`):

- On `GLBX` it opens LSE's CME stream with `LSE_CME_API_KEY` though no contract is streamed at the start. A missing key fails the node's build, naming the variable and the underlying, before anything connects.
- On `OPRA` it is one more chain of data-ws's subscriptions, counted at the node's start against the key's limit as a contract's chain is.
- A `GLBX` option streams at Level 1 alone, its trades with the aggressor side LSE's record gives, as its history's trades have (see [the adapter's live CME Globex](../../../crates/lse/README.md#live-cme-globex)).
- A member LSE lists no listing of stays in the set and streams nothing, the client warning once naming it, as a fill stores no trades of it (see [option series](../../option_series/README.md#fill)).

### Stream limits

LSE refuses a subscription past the plan's cap on streamed contracts by closing the connection with 1008 (`this account's plan allows 50 contracts at once; it would hold 51`), which the client does not reconnect, so the level's data stops until a later subscription. The caps are by plan (`crates/lse/src/http/models.rs`; LSE's WebSocket documentation, "Connection and subscription").

So a live run reading a `GLBX` option series reads the CME key's plan before it builds the strategy (`/v3/usage`, `venues::stream_limits`), LSE's stream naming no cap. Its start refuses a run whose contracts are more than the plan holds, naming the count and the plan, before anything is warmed or subscribed. It counts:

- the set's members and the futures they sit on, once IB's answer sizes the set;
- the run's other `GLBX` quotes and trades;
- the contracts Nautilus builds its internal `GLBX` bars from (trades for LAST, quotes otherwise, the target's ATR bars among them).

A set grown past the cap at an expiry or a refresh, or a roll keeping the pre contract the set reads beside the post, shuts the run down too, before its new contracts are subscribed. The count is of the run alone: another run on the account is not counted.

## Backtest

A backtest simulates `LSEDGE` as a venue no broker trades (see [backtest venues](../../backtest/README.md#leverage-and-venues)).

## Tests

Offline tests run against the adapter's mock LSE peer, a mock Databento peer and mock sockets, in these places:

- `src/venues/lse`: the fill through the node of each derived market, of `GLBX`, `XNAS` and `OPRA` series (a contract's trades and quotes, an option's trades a UTC day at a time, an option series resumed after a quota stop, book depths and deltas from LSE's documented exports), and of each kind of LSE's other sources, written back at the time its rows are known.
- `src/venues/mod.rs`: the live clients' routing, `GLBX`'s, `XNAS`'s and `OPRA`'s to LSE's client and IB's both, and a live node built whichever client registers first.
- `tests/node_warmup`: a live warmup serving an `LSEDGE` definition from the catalog, and a live start whose `GLBX` quotes and trades come from LSE's client against the mock CME stream.
- `tests/backtest/backtest_read_only_venue.rs` and `tests/backtest/backtest_custom_series.rs`: a backtest reading a filled `LSEDGE` series and replaying filled bond yields.

The adapter's own tests are in [the crate](../../../crates/lse/README.md#tests); `docs/testing.md` says which layers a module's tests cover.

The gated tests run against LSE itself and only with `NAUTILUS_LSE_RUN=1` set in the shell. Each file's module doc says what it covers.

[`tests/live/lse_history.rs`](../../../tests/live/lse_history.rs) fills series from LSE into a temporary catalog with the keys of the environment or `.env` (`LSE_API_KEY`, `LSE_CME_API_KEY`, `DATABENTO_API_KEY`). It counts against the free key's rows a day. None of its fills is a book or orders, helix's CME key holding Level 1 alone, and none an `XNAS` stock, helix holding no Nasdaq plan.

```sh
NAUTILUS_LSE_RUN=1 cargo test --test live lse_history:: -- --nocapture
```

[`tests/live/lse_quotes.rs`](../../../tests/live/lse_quotes.rs) streams for a minute each, through LSE's client on a node, the gold futures quotes from data-ws and `GCZ26.GLBX`'s Level 1 from LSE's CME stream with `LSE_CME_API_KEY`, each definition in a temporary catalog. Data-ws allows the key one connection, so no live run may hold it meanwhile. While CME is closed the contract's opening quote alone comes.

```sh
NAUTILUS_LSE_RUN=1 cargo test --test live lse_quotes:: -- --nocapture
```

[`tests/live/lse_markets.rs`](../../../tests/live/lse_markets.rs) streams the quotes of a series of each derived market from LSE through LSE's client on a node, each on its socket: gold futures, Apple, the euro, gold spot and the S&P 500 on data-ws, bitcoin and Vodafone on london-ws, Nvidia's Canadian listing on tsx-ws. It stops once each has quoted, within a minute. LSE opens each subscription with the symbol's last tick, and bitcoin's quote must be of the last hour, as data-ws, which lists it too, would send one of 8 November. It holds one connection on each of the three sockets meanwhile.

```sh
NAUTILUS_LSE_RUN=1 cargo test --test live lse_markets:: -- --nocapture
```

[`tests/live/lse_option_trades.rs`](../../../tests/live/lse_option_trades.rs) streams for a minute the trades of AAPL's options of the week, the calls and puts of the Friday expiry struck at 200 to 500 by 5, through LSE's client on a node routed `OPRA`, all through AAPL's chain, their definitions written into the node's cache as Databento's decoder gives them. It holds data-ws's one connection meanwhile. A chain brings only its contracts' next trades, so run it while US options trade, 14:30 to 21:00 UTC on a trading day. At any other time it fails saying so. It has not run in US options' hours, which is unverified: with US options closed it connected and subscribed AAPL's chain with no refusal and failed with no trade.

```sh
NAUTILUS_LSE_RUN=1 cargo test --test live lse_option_trades:: -- --nocapture
```
