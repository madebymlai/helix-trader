# LSE

A NautilusTrader adapter for London Strategic Edge's market data (LSE Data 3.0), laid out as Nautilus' adapters are. It has a data client and no execution client, because LSE trades nothing. The adapter names no symbol and decides nothing about what a key may have: it asks LSE, and LSE's refusal is the request's failure, passed on with its code, message and required plan.

| Series                                                                                            | History                                                                                                                                                                    | Live                                                                                                                                                  |
| ------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| Derived markets (`LSEDGE`)                                                                        | trades as `TradeTick`s from the tick slice, candles as external `Bar`s, quotes for indices only ([exports](#exports))                                                      | quotes as `QuoteTick`s, each on the socket that carries it ([live quotes](#live-quotes))                                                              |
| US option contracts (`OPRA`)                                                                      | trades as `TradeTick`s from the tick slice, candles as external `Bar`s ([exports](#exports))                                                                               | trades as `TradeTick`s through the underlying's chain on data-ws ([live option trades](#live-option-trades))                                          |
| CME Globex futures (`GLBX`)                                                                       | Level 1 trades and quotes ([exports](#exports)); Level 2 book as ten-level `OrderBookDepth`s and Level 3 orders as `OrderBookDelta`s ([book and orders](#book-and-orders)) | Level 1 `QuoteTick`s and `TradeTick`s, Level 2 `OrderBookDepth`s, Level 3 `OrderBookDeltas` on LSE's CME stream ([live CME Globex](#live-cme-globex)) |
| CME Globex options (`GLBX`)                                                                       | trades ([instruments](#cme-globex-options))                                                                                                                                | trades at Level 1 on the CME stream ([live CME Globex](#cme-options))                                                                                 |
| Nasdaq TotalView stocks (`XNAS`)                                                                  | the same as CME futures                                                                                                                                                    | the same as CME futures, on LSE's Nasdaq stream ([live Nasdaq TotalView](#live-nasdaq-totalview))                                                     |
| LSE's reference collections, macro series of releases and yields, instrument splits and dividends | custom data `LseRow` ([reference rows](#reference-rows))                                                                                                                   | none                                                                                                                                                  |

The data client refuses what it does not serve. Every other request fails as Nautilus' data client default does (unsupported), and every other subscription is logged as not implemented. A caller checks a series before anything connects with `streams`, which refuses one the client does not stream, naming it and saying what LSE streams instead. `serves_custom` checks a custom data type the same way, and `streams_custom` refuses every one. The four functions are re-exported in `crates/lse/src/lib.rs`; their doc comments are the reference. What the client leaves unserved is under [not served](#not-served).

Read [instruments](#instruments) first, since every request and subscription starts from an instrument id. Then read [credentials](#credentials) and [exports](#exports). [Tests](#tests), [data testing](#data-testing) and [LSE's documentation](#lses-documentation) cover verifying the adapter and re-pinning LSE's documentation.

## Instruments

The adapter refuses a malformed id, naming it. No instrument takes its definition from LSE (see [definitions](#definitions)).

### Derived markets

A series of a derived market (futures, stocks, indices, forex, commodities, crypto) is one instrument under the venue `LSEDGE`, not `LSE`, which is IB's London Stock Exchange. Its symbol is LSE's symbol, a hyphen and LSE's market in capitals: GOLD in `futures` is `GOLD-FUTURES.LSEDGE` (`LseSymbol`). LSE lists one symbol in several markets and its market names have no hyphen, so the last hyphen splits symbol from market. An exchange market's listings (`cme`, `nasdaq`, `us_options`) are not `LSEDGE` series.

### CME Globex futures

A CME Globex futures contract is the instrument Databento gives it, under `GLBX` (LSE's `XCME`), in Nautilus' two-digit year (`FuturesYearDigits::Two`): `ESZ26.GLBX` is the E-mini S&P 500 of December 2026. Nautilus' futures symbol functions (`identifiers::futures`) parse and write the names.

CME names a contract by its product, its month letter and its year's last digit (two digits for natural gas and, from 2030, crude oil), so a name comes round every ten years: LSE's `ESZ6` names the contracts of 2016 and of 2026. LSE's listing number (`pair_id`) names a contract alone, so a contract is asked of LSE by it. The client looks the number up once, in LSE's catalogue (`/v3/pairs?market=cme&symbol=…`):

1. Ask for the name under the year's last digit (`ESZ6`), then under its last two digits (`ESZ26`).
2. Take the listing whose name says the contract's month (`ES futures 2026-12`). For a contract LSE names by its symbol alone (some delisted contracts, such as `GCZ4`), take the listing delisted from three months before the contract's month to its end.
3. Ask for the data by that listing's `pair_id`.

A one-digit year, a root or a spread is refused naming it.

### CME Globex options

A CME Globex option is the instrument Databento gives it, under `GLBX`, its symbol written as Nautilus' Databento decoder writes it: its product's code, month letter and two-digit year, a space, C or P and its strike. `OGF27 P3500.GLBX` is OG's 3500 put of January 2027, on the future `GCG27` (`CmeOption`). An id of a right other than C or P, of no strike, or of no product, month and two-digit year before it, is refused.

LSE's catalogue names an option as CME does, by its year's last digit (`OGF7 P3500`), so its name comes round every ten years as a future's does, and the `cme` market lists options by product family alone (`underlying=GOLD`), not by symbol. So the lookup goes through the option's future, in LSE's `cme_options` listings (LSE's docs, "CME options"):

1. Read the future the option sits on from its definition in the cache. A request of an option the cache does not define as an option on a CME future fails naming it, before LSE is asked.
2. Search `/v3/pairs?market=cme_options&underlying=GCG7` once. The search holds the future's options of every decade.
3. Take the listing of the option's name and right that expires at the instant its definition gives (`expires_at`). The expiry tells apart the options a name stands for in each decade.
4. Ask for the data in `cme` by that listing's `pair_id`, as for a future.

LSE lists only some of the options the exchange does. For an option it has no listing of, after the future's listings are asked again once for one listed since, the client answers requests with none and streams nothing. It warns once, naming the option and the listings of its name, and asks LSE no more for it.

LSE serves a CME option's trades as Parquet with the aggressor side, and its candles. It refuses the option's quotes, book and orders (`400 data-unavailable`, "CME options are served as trades and as candles of 1 minute or longer"). The client asks no candles of a CME option, as of no CME instrument, and streams its trades at Level 1 on LSE's CME stream (see [CME options](#cme-options)).

### Nasdaq TotalView stocks

A Nasdaq TotalView stock is the instrument Databento gives it, under `XNAS`, the venue of Databento's `XNAS.ITCH`, Nasdaq's TotalView-ITCH feed, which Nautilus' IB adapter maps to IB's `NASDAQ`. Its symbol is its ticker, so `NVDA.XNAS` is NVIDIA's common stock (`NasdaqStock`).

- A share class follows a space (`BRK B.XNAS`), as Nautilus' Databento client writes it by default (`share_class_space`) and as Nautilus' IB adapter does, since a dot separates symbol and venue.
- Databento's raw symbols of `XNAS.ITCH` are in Nasdaq's convention, the class after a dot (`BRK.B`; Databento's "CMS vs. Nasdaq symbology"), and LSE's `nasdaq` lists the same tickers (`/v3/pairs?market=nasdaq`). So a stock is asked of LSE by its ticker with the space turned into a dot, with no lookup of its listing, and streamed under it. LSE numbers a Nasdaq stock as it numbers the US stock (`pair_id`), which the client does not ask by.
- A ticker in lower case, which LSE would match but Nautilus never writes, or with its class after a dot, which Nautilus' Databento client turns into a space, is refused naming it.

LSE answers a renamed ticker for the days it was listed (LSE's docs, "Symbols"), and its catalogue lists some tickers twice, a delisted listing beside a later one. Its docs do not say which listing a reused ticker selects over dates of the earlier one, and Databento's id names the ticker alike, so such a stock's earlier history is LSE's answer for the ticker over those dates.

### US options

A US option contract is the instrument Databento gives it, under `OPRA`, the venue of the `OPRA.PILLAR` publisher that sends its definitions. Its symbol is the contract's OSI symbol as Databento writes it: the root padded to six characters, the expiry's YYMMDD, C or P, and the strike in thousandths to eight digits. `AAPL  261120C00355000.OPRA` is AAPL's 355 call of 20 November 2026 (`OpraContract`).

LSE's US options (`us_options`) list the contract under that symbol, which names one contract, so it is asked of LSE by it, with the LSE key, which opens US options on the free plan. An id under `OPRA` that is no such symbol (unpadded as LSE's sockets write it, or with its root in lower case) is refused naming it. Nautilus' OSI function (`osi_option_symbol`) writes the symbol again from its parts, and the two must match.

The definition is Databento's. Its OPRA record gives no multiplier (neither `contract_multiplier` nor `unit_of_measure_qty`), so Nautilus' Databento decoder gives a standard contract's 100 shares (`decode_option_multiplier`). LSE stores the contracts' trades alone, as OPRA reports them, since October 2025.

### Definitions

LSE publishes no instrument definitions. The client fails an instrument request naming the instrument, so a definition the catalog lacks fails where it is asked for (Nautilus' data engine asks the client only for one its catalogs lack). The client converts LSE's prices and sizes at the precisions of the instrument in its cache, so the definition must reach the cache from elsewhere: a catalog Nautilus answers the instrument request from first, or, for a CME contract or a Nasdaq stock, Databento's data client. A request of an instrument the cache lacks fails naming it, before LSE is asked.

## Not served

LSE data the client does not serve, and why:

- **Greeks** (`data=greeks`, one row a traded minute). LSE computes them twice a day, after the fact, and streams none. Stamped at their minute, they would hand a backtest values a live run does not have at that minute. Stamped when LSE computed them, they come too late for the day. The path is Nautilus' `GreeksCalculator` from the cache, the same in a backtest and live (see Nautilus' [greeks guide](https://github.com/nautechsystems/nautilus_trader/blob/067cfa2022336651a674e0d28a08ab4dd6e64cc6/docs/concepts/greeks.md)). Its cost of carry is 0 (Black-76) unless the cache holds a yield curve named after the underlying's id (`Cache::add_yield_curve`) or `instrument_greeks` is given `flat_dividend_yield`. That is right for an option on a future and wrong for a US option on an index or a stock. Nautilus has no historical request of its `OptionGreeks`; a venue's greeks reach a catalog by an adapter writing them, as Tardis' do.
- **Options chain** (`/v3/options/chain`). It is the listed, unexpired contracts of an underlying as they stand. The call takes no dates, so it has no history. A custom data request of it (`LseRow` with `source = "options_chain"`) fails saying so, before LSE is asked.
- **Options flow** (`/v3/options/flow`). Its trades are the tick slice's, which a trades request of the contract answers. Its greeks are the greeks export's. The rest of a flow row is derivable from its trade or its symbol (underlying, expiry, kind, strike, days to expiry) or from LSE's `pair_id`, except its venue's letter, the OPRA participant that reported the trade, which no Nautilus trade carries.

## Credentials

LSE issues a key for its own markets and, with an exchange plan, a key of the exchange's, which authenticates only where its market is carried (`/v3/usage`, `product`; `LseProduct`). The client takes each key from its config or reads it when the node creates the client.

| Key            | Config field     | Environment variable | Market                         |
| -------------- | ---------------- | -------------------- | ------------------------------ |
| LSE            | `api_key`        | `LSE_API_KEY`        | derived markets and US options |
| CME Group plan | `cme_api_key`    | `LSE_CME_API_KEY`    | CME Globex                     |
| Nasdaq plan    | `nasdaq_api_key` | `LSE_NASDAQ_API_KEY` | Nasdaq TotalView               |

Any key may be missing:

- A request of a market whose key is missing fails naming its variable, before LSE is asked.
- A client that streams a series whose key is missing is not created: a derived series with no LSE key, a CME contract with no CME key, a Nasdaq stock with no Nasdaq key. The socket or stream authenticates with that key.
- A client with no key is not created.
- LSE refuses a key of another plan its market's rows (`403 plan-required`) and its stream (HTTP 401, `key-unknown`). That refusal is the request's or the connection's failure.

A key goes in the `X-API-Key` header of its market's calls, and for the CME and Nasdaq keys also in the header of their stream's opening request. No `Debug` output and no error holds it, and redirects are refused, so that it goes nowhere else.

The config's fields and defaults are in `LseDataClientConfig` (`crates/lse/src/config.rs`).

## Exports

### Request mapping

| Request                                         | LSE call                                                                                                                                                                                         |
| ----------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Trades of a derived market or a US option       | the tick slice (`/v3/export`, `timeframe=tick`); the option by its OSI symbol in `us_options` (LSE's `data=trades` belongs to its paid feeds)                                                    |
| Trades and quotes of a CME contract or option   | `data=trades` and `data=quotes`, each by `pair_id`                                                                                                                                               |
| Trades and quotes of a Nasdaq stock             | the same, by ticker in `nasdaq`, with the Nasdaq key                                                                                                                                             |
| Quotes of an index                              | the tick slice, each value a quote whose bid and ask are the value, with no sizes, as data-ws streams an index's ticks (see [live quotes](#live-quotes)), so that history and live give one type |
| Quotes of any other derived market or US option | asked of LSE, which refuses them (`400 data-unavailable`): it serves their past as timeframes alone                                                                                              |
| Trades of an index                              | fail before LSE is asked, saying its ticks are quotes and its candles bars: the tick slice holds its values with no size                                                                         |

Each export is asked as Parquet, at prices as published (`adjusted=0`), a UTC day an export over two timestamps, `[from, to)`.

### Window and halving

A request's window is closed, `[start, end]`, so it is asked as `[start, end + 1 ns)`, as Nautilus' Databento client asks one. A window ending at a midnight, as Nautilus' day windows from a midnight do, has that midnight's instant asked in its last day's export, LSE serving exports across midnight, rather than in an export of that instant alone.

An export LSE refuses as too wide (`413 export-too-wide`: past the 2,500,000 rows one export may read on every plan, or not counted within LSE's 10 seconds) is asked again in halves, and a half LSE still refuses is halved again, down to a second. Past that LSE's refusal fails the request, since no second of any series LSE serves holds that many rows.

### Integrity

LSE answers an export with its file: it keeps no prepared file (`/v3/jobs` answers `export-unknown`), so there is no job to poll. A download cut short is fetched again, as LSE's docs say.

- A file is taken only from a 200 carrying its SHA-256 (`x-checksum-sha256`), as LSE sends every file. Any other success fails the request with its status, as an answer LSE's docs do not describe.
- A whole file whose SHA-256 is not the one LSE gives fails the request, naming the export by its selection and by LSE's id of it (`x-export-id`), for LSE to look into. LSE builds a file whole before sending it, so that its checksum is exact.
- One export downloads at a time on each key, as LSE allows one a key.

### Rate limits and retries

Each key's calls are spaced to stay within the calls a minute of its plan in any minute, each key counting its own. The defaults are the fewest of the plans the key may be on, the free plan's for the LSE key (`calls_per_minute`) and Lite's for each exchange key (`cme_calls_per_minute`, `nasdaq_calls_per_minute`; `crates/lse/src/common/consts.rs`). To go faster, set the plan's figure (`/v3/usage`, `calls_per_minute`).

| LSE's answer                                                                                                                          | The client                                                                                                                                                                      |
| ------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 429 of calls or of the one download (`calls-exhausted`, `connections-exhausted`, `exports-busy`), or a busy 503                       | asks again after LSE's `Retry-After`, or a backoff, ten times at most (`max_retries` in `crates/lse/src/http/client.rs`); a catalogue lookup is asked again the same way        |
| 429 of a quota (`allowance-exhausted`, `rows-exhausted`)                                                                              | fails the request at once with LSE's message. The quota lasts until Monday or until 00:00 UTC, and what the request did not get is the caller's to ask for again once it resets |
| `date-not-trading`, or a `data-unavailable` whose message begins "No stored data for this selection"                                  | answers no rows. LSE's docs give that message as the only one for a selection with no stored row                                                                                |
| any other `data-unavailable` (a tick slice of a market storing no trades such as forex and commodities, or a derived market's quotes) | fails the request                                                                                                                                                               |
| every other refusal                                                                                                                   | fails the request with LSE's status, code, message and required plan, for example `403 plan-required: This feed requires a subscription; required plan: CME Group Lite`         |

### Partial coverage

LSE stores a UTC day after it ends, the morning after it (its book and orders later still), and answers a day it has not loaded as one it holds no row of (`data-unavailable`: "the dates asked may not be loaded yet (or nothing traded in them)"). So the client takes the current UTC day as not loaded, whatever LSE answers, and the day before as not loaded until LSE answers rows of it. A window ending at a midnight reaches into the next day by that instant, and so into that span if the next day is in it.

A request reaching into that span is answered with what LSE holds in a plain `DataResponse` rather than a completed `DataResponseEnvelope`, and the span is logged. The request completes, but Nautilus' data engine writes a payload-only reply to no catalog, as it certifies no coverage, so a fill asks for the window again on its next run rather than recording a day LSE had not loaded as one with no rows. Nautilus' OKX client answers a window it cannot confirm the same way.

### Bars

A bars request of a derived market's series or of a US option asks LSE's candles (`/v3/export`, `data=candles`, LSE's default) of the bar type's width, as published and as Parquet, as trades are. A CME contract's or a Nasdaq stock's bars are not asked, and fail naming them.

**Accepted bar types.** LSE serves candles 1, 5, 15 and 30 seconds, 1, 3, 5, 15 and 30 minutes, and 1 and 4 hours wide, as `1-SECOND-LAST-EXTERNAL` to `4-HOUR-LAST-EXTERNAL` bars (`CandleWidth`). Each of LSE's widths is one bar specification: `60-MINUTE` is not `1-HOUR`. A candle has one price, the last: of trades where its market has trades, and of LSE's stored quotes in forex and commodities, which store no trades (LSE's docs; gold spot's candles have no volume). A candle's volume is a size.

Any other bar type is refused naming it, before LSE is asked: a width LSE does not serve, another price, bars Nautilus builds (`INTERNAL`), and LSE's daily, weekly and monthly candles. LSE stamps those at their session's first traded minute, gives no close, and builds them from its minute bars, the same stored bars as its minute candles. Their refusal says to declare the bar from a shorter LSE candle (1-MINUTE or 4-HOUR EXTERNAL) instead, which Nautilus aggregates on the calendar, each bar closed exactly.

**Stamping.** LSE stamps a candle at its open, on a grid of its width from 1970 in UTC. The client stamps its bar at its close, the open plus the width (`BarSpecification::timedelta`), in both `ts_event` and `ts_init`, as Nautilus' adapters stamp bars by default (Databento's `bars_timestamp_on_close`).

**Windowing.** A request over `[start, end]` gets the bars closing in it. LSE folds a candle from the rows inside the export alone, so a candle cut by the export's start comes partial. The client therefore asks only whole candles, from the first one's open to the last one's close, a UTC day an export as trades are, and asks nothing if no candle closes in the window. An export of candles LSE refuses as too wide is halved between the two candles nearest its middle. An export of a single candle, which no width holds too many rows for, is not halved.

### Conversion

**Prices and sizes.** LSE sends them as doubles. The client converts each once, through its shortest decimal form, which must fit the instrument's precision. A finer price fails the request rather than being rounded, as a definition too coarse would round it.

**Trades** are stamped at LSE's time, in both `ts_event` and `ts_init`.

**Aggressor side.** A CME contract's or option's and a Nasdaq stock's trades carry the side LSE's trades export records (`aggressor`: `buy`, `sell`, or `unknown` where the exchange gives none, which is no aggressor; LSE's docs, "Response schemas"). An export with no `aggressor` column or another value fails the request. A tick slice records no side, so its trades have none, and the client never infers one.

**Trade id.** The id is an FNV-1a hash (as Nautilus' Databento adapter derives ids) of the trade's instrument, time, price, size and its place among the trades alike before it in the file. Trades alike keep ids apart and a refill gives the same ids (`trade_id` in `crates/lse/src/http/parse.rs`).

**Quotes** are stamped at LSE's time, with the bid and ask sizes LSE sends. A quote with an empty side, a price LSE's schema allows to be empty, gives no `QuoteTick`, as Nautilus' Databento decoder gives none of a record with an undefined side (`decode_mbp1_msg`).

## Book and orders

A book depth request of a CME contract asks its book (`data=book`), Level 2, and a book deltas request asks its orders (`data=orders`), Level 3, each by its listing's number with the CME key. For a Nasdaq stock each is asked by its ticker with the Nasdaq key. Each is asked as Parquet, a UTC hour an export rather than a day, as LSE's docs ask of a busy contract ("an hour or less of a busy contract at a time"). An hour LSE refuses as too wide is halved as any export is.

**Size.** At LSE's 2,500,000 rows an export, a file weighs about 75 MB of book or 40 MB of orders. That is within the 100 MiB Nautilus' HTTP client takes of an answer (`HttpClient`, a limit its builder does not set at the pin: `max_decompressed_bytes` bounds a decoded body alone). A file past it fails the request with Nautilus' error rather than being halved.

**Refusals.**

- A plan that does not sell the level is refused by LSE, its refusal passed on with the required plan. CME Group Lite+, which holds Level 1 alone, gets `403 level-required: Level 2 book needs CME Group Standard or above; required plan: CME Group Standard`, and the same of Level 3 orders.
- A depth other than ten, the levels of LSE's book, fails naming it before LSE is asked, as Nautilus' Databento client serves MBP-10's alone.
- A book or orders request of an `LSEDGE` series is asked of LSE, which refuses it (`400 data-unavailable`).

The columns of both exports are read in `crates/lse/src/http/parse.rs` and shown by `crates/lse/test_data/export_gcz6_book.parquet` and `export_gcz6_orders.parquet`; LSE's own account is in its "Response schemas" (`crates/lse/docs-snapshot`).

### Book export

Each row is the book after its event. It becomes an `OrderBookDepth` of ten levels a side at the row's time and sequence, as Nautilus' Databento decoder makes one of an MBP-10 record (`decode_mbp10_msg`). The event's own action, side, price, size and depth are not kept. A level with no price is empty and no level of the snapshot.

### Orders export

Each order added (`A`), changed (`M`) or removed (`C`) becomes an `OrderBookDelta` of the order, by its id, side (`B` the bid, `A` the ask, `N` neither), price and size, as Nautilus' Databento decoder maps an MBO record (`decode_mbo_msg`). The delta has no sequence, LSE giving none. A row of no action (`N`) gives none.

A CME contract's orders carry its trades too: a row of each trade (`T`), its side the aggressor's and its order id the aggressing order's, then one of each resting order it filled (`F`). Neither gives a delta, as Nautilus' decoder gives none of either on LSE's stream (see [live CME Globex](#record-decoding)). The trade is the trades export's, and its book changes come as the order events before it.

A trade that repeats an earlier one's time, sequence and order id has `#` and a count added to its order id (`12345#1`, or `#1` where it names no order). So order ids are read as text, and only a delta's is taken as a number.

Those are the codes LSE's CME stream documentation gives the same records ("Record fields"). Any other action fails the request naming it, a cleared book (`R`), which LSE gives at Level 2 alone, among them. LSE's docs do not say whether its orders open a day with a book, which a first capture will show, and the client invents none.

### Event framing

LSE's exports carry no event boundary (the flags of its CME records, which its docs say mark the last of an exchange message). So the records of one time are one event, its last record flagged `F_LAST`, as Nautilus' Tardis loader frames the rows of one timestamp and as Nautilus' order book delta contract asks of every event. A file never cuts a time.

### Column types

The columns whose type LSE's docs do not give, its counts, numbers, actions and sides, are read as the type Nautilus takes, whatever LSE types them as. A value that does not convert fails the request.

### Provenance

Level 2 and 3 formats and every Nasdaq format are LSE's documentation's, not a capture's (see [documented only](#captured-and-documented-only)). A Nasdaq stock's trades and quotes are taken in the columns of a CME contract's, as LSE's docs give one schema of each for both markets ("The selection"). LSE's docs give the codes of a CME record's actions. They do not say whether a Nasdaq stock's orders carry others, as Nasdaq's executions, and an action other than `A`, `M`, `C`, `N`, `T` and `F` fails the request naming it, as for a CME contract.

## Reference rows

Every LSE row that is not a price is one custom data type, `LseRow`, made with Nautilus' custom data macros (`docs/concepts/custom_data.md`). A row holds its source (the collection, macro series or factors it is of, such as `bond_yields`), its symbol (`US10Y`), its time, and the row's other fields as LSE sent them, in JSON (numbers, strings, `null`, dates and times in ISO 8601).

### Requesting

A caller asks through Nautilus' custom data request, `request_data`, of an `LseRow` data type naming the source and the symbol in its metadata, and nothing else there (`DataType::new("LseRow", Some({source: "bond_yields", symbol: "US10Y"}), Some(identifier))`). The identifier is the caller's, which the client does not read: it answers with the request's data type, so the data engine writes the rows back under that identifier, whatever it is.

The process registers `LseRow` with Nautilus once, before anything reads or writes its rows (`LseRow::register`), as Nautilus' docs ask of a Rust custom type: the data engine encodes the rows it writes back, and a catalog decodes those it reads, by its type's name.

These fail before LSE is asked:

- a data type that is not `LseRow`'s;
- a data type naming no source or symbol, or another key in its metadata;
- a source the client does not stamp, LSE's macro observations among them;
- LSE's options chain (`options_chain`), which has no history (see [not served](#not-served)).

`serves_custom` makes the same check before anything connects. The client streams no custom data, its rows being history alone.

### Sources

The `source` of the metadata is one of:

- **A reference collection**, by its name (`/v3/reference/export`), the `symbol` one of its series. LSE's catalogue (`/v3/reference`) lists the collections and `Stamp` (`crates/lse/src/http/models.rs`) classifies them. A source that is none of these, nor of the sources below, fails naming it before LSE is asked. So does a collection LSE adds, until it is classified, rather than be stamped at its key's end, which a row published after its key would reach a reader early at.
- **`macro_release` and `macro_yield`**, LSE's macro series of releases and of yields (`/v3/macro/export`, `kind=release` or `yield`), the `symbol` its code (`US.Core Inflation Rate YoY`, `US10Y`). `macro_observation`, its series of observations, fails before LSE is asked, naming `macro_release`: an observation is keyed by the day of its period, not when it came out (a weekly mortgage rate by the Thursday of its release), and LSE gives no release time of it, so it would reach a reader weeks early. Its releases hold the same values at the times they came out, from about 2015.
- **`factors_splits` and `factors_dividends`**, an instrument's splits and dividends as LSE's factors answer them (`/v3/factors`, whole, in JSON). The `symbol` is LSE's symbol, a hyphen and its market in capitals (`AAPL-US_STOCKS`), as an `LSEDGE` series' symbol is written, its market asked in LSE's lower case. A symbol with no market fails naming it before LSE is asked. A dividend's `amount` has the `unit` of the factors (`USD`, or `GBX`, pence); a futures series has no dividends. LSE gives the 500 newest dividends of an instrument alone (`truncated`), so a window from before the oldest it gave fails, naming the reference collection `dividends`, which holds them all. The collections `dividends` and `stock_splits` hold the same events by a bare symbol (`AAPL`, `GMS.L`).

### Stamping

A row is stamped when its values are all known, in both `ts_event` and `ts_init`, so that no reader sees a value early, as far as LSE's columns say it (`Stamp`, a closed table of LSE's collections). Its key is the column LSE's export selects its rows by (a collection's `time_column` in LSE's catalogue; a macro series' `day` or `released_at`; a factor's day).

| Stamped at                                 | Rows                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | Why                                                                                                                                                                                                                                                                                                             |
| ------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| The end of its date (00:00 UTC plus a day) | daily bond yields and macro yields; sovereign yields, corporate bonds, credit indices and FX derivatives (a day's market values); dividends and stock splits, of the collections and of the factors; the earnings calendar                                                                                                                                                                                                                                              | A day's close is known at its end, as a candle is stamped at its close (Nautilus' Databento decoder, `bars_timestamp_on_close`). Dividends and splits are keyed by the ex-date or the effective date, though announced before it. The earnings calendar is keyed by the report date, LSE giving no report time. |
| 22:00 New York time of its date            | insider trades                                                                                                                                                                                                                                                                                                                                                                                                                                                          | They are keyed by the day of the SEC filing that publishes them, and 22:00 Eastern is the latest a Form 3, 4 or 5 is filed on its business day (Regulation S-T, Rule 13(a)(4)), disseminated by EDGAR that evening. The time zone is jiff's, from the tz database the crate bundles.                            |
| The close of its interval                  | bond yields at intervals                                                                                                                                                                                                                                                                                                                                                                                                                                                | LSE stamps an interval at its open (`ts`).                                                                                                                                                                                                                                                                      |
| Its key                                    | company profiles and stock fundamentals (`updated_at`, LSE's update of the snapshot); macro releases (`released_at`)                                                                                                                                                                                                                                                                                                                                                    | The key is the time it was known.                                                                                                                                                                                                                                                                               |
| A time of another column                   | the economic calendar (`datetime`, in UTC, a release's time on the day of its key); a COT report of a Tuesday (the end of its `release_date`, the Friday it comes out, or `created_at`, LSE's ingest about an hour after, where LSE gives no release date); a financial report (a statement at its `accepted_date`, the SEC's acceptance of its filing, in UTC; a derived row (`metrics`, `ratios`, `growth`) at the latest acceptance of the statements of its period) | The release is when its values are known.                                                                                                                                                                                                                                                                       |

Caveats:

- LSE gives no publication time, so the client stamps a financial report as LSE gives it. A statement EDGAR accepts after 17:30 New York time is filed on, and disseminated, the next business day (Regulation S-T, Rule 13(a)(2), Forms 3, 4 and 5 aside), so such a row is stamped up to a night, or a weekend, early.
- One row of 2012 in LSE's data has its `accepted_date` in New York time unconverted to UTC, so it is stamped four or five hours early.
- The earnings calendar's figures are as LSE holds them today, restated and split-adjusted by every split since, so ratios hold over time and absolute levels do not. Its `last_updated` is LSE's refresh, not when a figure came out.
- A row known at none of the times is left out, with a warning naming it, rather than stamped at a time of the client's choosing: a release of no time, a report of no release date or ingest, a derived report of a period of no statement accepted (such as the trailing twelve months' metrics and ratios, `TTM`).

### Windows

A request over `[start, end]` asks the rows known in it and answers them in time order, the rows known outside it left out.

- A row known a fixed time after its key is asked by the dates of the keys of the rows known in the window, both included, as Parquet. LSE refuses a time (`filter-bad`) for a collection keyed by dates, and selects a day's rows by its date either way.
- A row known at a time of another column may be keyed any time before it (a COT report or a financial report published days or months after its key), so its series is asked whole up to the window's last date, so that none known in the window is missed.
- A reference collection is asked after LSE's catalogue, for its time column.
- An export is downloaded as a market's is: one at a time, checked by its SHA-256, a refusal for the moment asked again, and a selection LSE holds no row of (`data-unavailable`, "No stored data for this selection") answering no rows (see [exports](#integrity)).

LSE stores a date the morning after it, as it does a market's day (see [partial coverage](#partial-coverage)). A request is answered with what LSE holds in a plain `DataResponse`, with the span logged, when the last date of a key the window may hold is:

- the current UTC day, or the day before while LSE holds no row of it;
- a date after the last its catalogue says a reference collection holds (`last`, read with the collection's time column), which LSE loads days or weeks late for some;
- a release LSE has not filled yet, a row of no `actual`, in a past window of the economic calendar or of a macro series of releases, until LSE fills it. A window holding a release LSE never fills is asked again on every fill.

## Live quotes

The config names the instruments the client streams (`stream_ids`); a fill's node names none and opens no socket. `connect` opens the socket each one's market streams on, one connection a socket, as LSE's limits ask. Each series streams under that socket's name of it, as LSE's socket documentation spells it ("Symbols on each socket"). Each socket's address is LSE's own unless the config gives one (`base_url_ws_data`, `base_url_ws_london`, `base_url_ws_tsx`).

| Socket     | Series                 | Symbol                                                                                       |
| ---------- | ---------------------- | -------------------------------------------------------------------------------------------- |
| data-ws    | US stock, commodity    | its symbol (`AAPL`, `BRK.B`, `XAU/USD`)                                                      |
| data-ws    | forex pair             | a slash for the underscore (`EUR_USD` is `EUR/USD`)                                          |
| data-ws    | futures series         | suffixed `.F` (`GOLD-FUTURES.LSEDGE` is `GOLD.F`)                                            |
| data-ws    | index                  | suffixed `.IDX` (`SPX.IDX`)                                                                  |
| london-ws  | UK stock               | suffixed `.L`, dots as hyphens, a trailing dot dropped (`BT.A` is `BT-A.L`, `BP.` is `BP.L`) |
| london-ws  | crypto pair in dollars | `BTCUSDT` is `BTC/USD`                                                                       |
| tsx-ws     | Canadian stock         | suffixed `.TO`, dots as hyphens (`BBD.B` is `BBD-B.TO`)                                      |
| chicago-ws | none                   | it carries futures and forex, which data-ws carries whole, sending the same ticks            |

Not streamed:

- A series of a market no socket streams, or a crypto symbol not quoted in Tether, fails the client's creation, naming it.
- data-ws lists four "US bond yields" (`USB02Y/USD`, `USB05Y/USD`, `USB10Y/USD`, `USB30Y/USD`) with no name or category, but they tick the notes' prices, not yields, and no market of LSE's HTTP API lists them. So no `LSEDGE` series names them and none is streamed. LSE's yields are rows of its reference collections and macro series, history alone.

### Connect

`connect` answers the socket's welcome with the key and is connected once LSE authenticates it, as Nautilus' adapter guide asks of `connect`. It fails, closing what it opened:

- with LSE's code and message if LSE refuses the key (`INVALID_KEY`) or a connection beyond the key's (`TOO_MANY_CONNECTIONS`, giving `max_connections`);
- naming the instruments the socket does not list to the key, LSE accepting a subscription to a symbol it does not list and sending nothing;
- naming LSE's limit if the subscriptions of a socket's instruments are more than one connection of the key allows (`max_subscriptions`, 16 on the free key). A symbol is one subscription for each series and a chain one for each underlying of the option contracts (see [live option trades](#live-option-trades)). LSE refuses one beyond the limit (`LIMIT_REACHED`) only once asked, after the node started.

A socket's list is its catalogue, which says what it may stream, not what it does. All four sockets list one catalogue of stocks, ETFs, forex, commodities, crypto and indices beside their own entries. tsx-ws lists one Canadian stock, `NVDA.TO`, of those it streams, so a Canadian stock other than `NVDA.TO` fails the connect as unlisted.

### Ticks

A quotes subscription reads the instrument's precisions from the cache, failing naming it if the cache has no definition, then subscribes its symbol.

- Each tick becomes a quote of its bid and ask at the instrument's precision, each through its shortest decimal form, which must fit it, as an export's prices. A finer one is skipped with a warning rather than rounded.
- Sizes are zero, LSE's socket ticks carrying none, and the tick's price and volume are dropped: a futures tick's price is its bid.
- On Canadian stocks LSE's bid and ask both repeat the price, its feed carrying no quotes (LSE's socket documentation, "The tick"), and on indices they repeat the index's value, so their quotes have no spread.
- A quote is stamped at LSE's time of it (`ts_event`) and when it came (`ts_init`).
- LSE opens a subscription with the symbol's last tick, which comes through as any other.
- LSE's refusal of a subscription, such as `LIMIT_REACHED`, is logged as an error with its code and message, and the subscription is sent again on the next connection.

## Live option trades

### Chain subscription

A US option contract the config streams, an `OPRA` id, streams on data-ws in its underlying's chain. One subscription (`{"action": "subscribe_options", "underlying": "AAPL"}`) brings the ticks of every listed contract of the underlying, all strikes and expiries, and takes one of the connection's subscriptions however many contracts it has (LSE's socket documentation, "Option chains"). The underlying is the root of the contract's OSI symbol, and a contract's ticks name it by its OSI symbol without spaces (`AAPL261120C00355000`).

A trades subscription of a contract reads its precisions from the cache, failing naming it if the cache has no definition (Databento's in a fill, and so in a catalog). It then subscribes its underlying's chain unless a contract of it is subscribed already. Each tick of a contract subscribed becomes a trade, and the chain's other ticks are dropped. The chain is unsubscribed with its last contract's trades.

The subscribed contract may be any contract of an underlying whose chain the config streams, named in `stream_ids` or not. A strategy following strikes, as the underlying moves and its expiries pass, subscribes the contracts it reaches while running. `connect` checks one chain a subscription for each underlying the config names a contract of, and no subscription beyond those. A contract of an underlying the config names no contract of fails naming it, its chain a subscription `connect` did not check.

`option_underlyings` names underlyings whose options the client streams as they are subscribed, with no contract of them in `stream_ids`: an `OPRA` underlying by its symbol (`AAPL.OPRA`), whose chain is then one of the subscriptions `connect` counts, so a trades subscription of any of its contracts streams. An underlying of another venue but `GLBX` fails the client's creation naming it. A chain's subscription counts as one of the key's on its connection at `connect`.

### Conversion

LSE's US options feed carries trades alone ("The market: us_options"), and a tick's volume is the size of its trade (0 on a quote, which fails the tick). Each tick becomes a `TradeTick` of its price and volume, at the contract's precisions, as an export's are. It has no aggressor side, LSE sending none, and is stamped at LSE's time (`ts_event`) and when it came (`ts_init`). Its trade id is made as an export's trade's is, so that a trade LSE stamps alike live and in history gets one id.

A chain sends no last prices: its first ticks are its contracts' next trades, so outside US options' hours none comes.

### Refusals

- A socket lists no contract, so none is checked against its list.
- LSE refuses an underlying with no listed options (`INVALID_UNDERLYING`, "No options available for …"). It is logged as an error, and the chain is sent again on the next connection, as a symbol's is.
- A trades subscription of a derived market's series fails naming it, its ticks being quotes.

### Reference counts for Rust callers

Direct Rust callers of `LseWebSocketClient` must balance every successful `subscribe_options(underlying)` with one `unsubscribe_options(underlying)`. Two acquisitions need two releases: only the first acquisition and last release send frames, and an unmatched release sends nothing. Success means the command was queued, not that LSE confirmed it; a queue error leaves the reference count unchanged. A refusal reports the underlying but keeps the chain wanted. Another acquisition is not a retry: after reconnect the client authenticates and replays each still-wanted chain once. Ordinary symbol subscriptions are unchanged.

## Live CME Globex

The config's `stream_ids` may name CME Globex contracts too, under `GLBX`. LSE's CME stream is `wss://cme.londonstrategicedge.com/v1/stream` (`base_url_ws_cme` overrides it), with the key in the opening request's `X-API-Key` header. Its connections and their reconnection are described under [connections and reconnection](#connections-and-reconnection).

### Connect and levels

A connection carries one subscription, its first message: the contracts at one level, in the `dbn` encoding, LSE taking one level a connection ("to change the contracts or the level, open another connection").

- `connect` looks each contract up in LSE's catalogue with the CME key, as a request does (see [instruments](#cme-globex-futures)). The listing's symbol is the name LSE's CME stream takes the contract by, the HTTP API's (LSE's WebSocket documentation, "Contracts").
- It names the contracts in Level 1's first subscription (every trade and the best bid and offer), LSE checking each, and returns once LSE answers with `hello`.
- It fails with LSE's refusal: of a lookup, with its code and message, or of the subscription, which LSE closes with 1008 and its reason (`symbol unavailable: NGZ6`, a contract the stream does not carry). A key that is no CME Group key is refused with HTTP 401, which Nautilus' transport reports by its status alone.
- A contract whose listing LSE has delisted fails `connect` too, naming the contract, before the stream connects, and so does a later subscription of one, logged as an error. The stream takes a contract by its listing's symbol, which names the later contract of that name now (`ESZ16.GLBX` is `ESZ6`, which carries 2026's), so it would stream another contract's records under its id. Its history is asked by its listing's number, which names it alone.

Level 2, a contract's ten best levels a side after each change of one, and Level 3, its order events, each take a connection of their own, which the first book depth or book deltas subscription opens, as Nautilus' Databento client opens a schema at its first subscription. The subscriptions made while it connects join its first message. LSE refuses the level to a key of a plan without it (`CME Levels 2 and 3 need CME Standard or above`, CME Group Lite+ among them) by closing with 1008. The client logs it as an error, naming the level and the contracts, and a later subscription of that level asks LSE again on a new connection.

### Record decoding

LSE opens each contract with its last best bid and offer at Level 1, its last ten levels at Level 2 and nothing at Level 3 ("the stream carries order events and no opening book"), then streams its records, each a binary frame: LSE's 24-byte header (`L3DB`, its version, a snapshot or live kind, the contract's sequence, the stream's number for the contract and a count of records), then the record, Databento's `Mbp1Msg`, `Mbp10Msg` or `MboMsg`, as the connection's level is, which the client reads with the `dbn` crate. Each record becomes Nautilus data through Nautilus' Databento decoder:

| Level | Decoder            | Becomes                                                                                                                | Notes                                                                                                                                                                                                                                                                                                                  |
| ----- | ------------------ | ---------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1     | `decode_mbp1_msg`  | a `QuoteTick` of the best bid and offer, with the sizes LSE sends; a `TradeTick` if the record is a trade (action `T`) | The trade's aggressor side is the side that took the resting order (LSE's WebSocket documentation, "Record fields"): `B` a buyer, `A` a seller, none for `N`, which LSE gives a trade the exchange names no side of, as the opening auction's. LSE's trades export records the same side (see [exports](#conversion)). |
| 2     | `decode_mbp10_msg` | an `OrderBookDepth` of ten levels a side after the record's change, with each level's count of orders                  | An empty level (no price) is none, as a book export's row is (see [book and orders](#book-export)).                                                                                                                                                                                                                    |
| 3     | `decode_mbo_msg`   | an `OrderBookDelta` of the order an event adds (`A`), changes (`M`) or removes (`C`), by its id, side, price and size  | An event of no action (`N`) changes no order and gives none, and nor do a trade (`T`) and the fills of the resting orders it took (`F`), which LSE's Level 3 carries after a trade's order events. The book's changes come as those order events, and Level 1 carries the trade.                                       |

Rules that hold at every level:

- Prices are at the price precision of the contract's definition in the cache, a finer price failing the record rather than rounding.
- The decoder stamps each record at its `ts_recv`, when LSE received it, as Nautilus' Databento client stamps its data, and `ts_init` when the record came. LSE's exports stamp a CME trade, quote, book or orders row at its exchange time, which is earlier, so a contract's live data and its history from LSE differ in that.
- The decoder numbers a trade, a depth and a delta by the record's own sequence, which LSE leaves 0. The client gives each the stream's sequence of its record instead, one of its contract's and level's alone (a trade's id, a depth's and a delta's `sequence`).
- A contract's deltas start at its first order event and none is invented, its book unknown before it.
- LSE flags the last event of each exchange message, or of a trade with its fills (128, `F_LAST`). The client gathers a contract's deltas until it and sends them as one `OrderBookDeltas`, as Nautilus' Databento client sends a live event's. A flagged event of no delta ends its message too, its `F_LAST` put on the message's last delta, as Nautilus' Databento decoder does on history, so that each event ends `F_LAST` (the adapter guide's delta contract).

### Subscriptions and roll

A quotes, trades, book depth or book deltas subscription of a contract reads its price precision from the cache, failing naming it if the cache has no definition, and takes that data of the contract's records from then on. A contract's records before any subscription are not sent. A quotes or depth subscription opens with the contract's latest best bid and offer or ten levels, LSE's opening or a later record's, unless they went out already.

- A depth other than ten fails naming it, as Nautilus' Databento client serves MBP-10's ten levels alone.
- The book type of a deltas subscription is not read, LSE's orders being Level 3, as Databento's client serves MBO for any.
- A contract the stream does not carry at a level (a later contract of a rolled root) is looked up and carried from a new connection of that level, since LSE takes one subscription a connection. The client asks Nautilus' transport to reconnect, and the new connection's subscription names it beside the others taken at the level, which open again.
- A level's connection after its first names only the contracts taking data at that level. A contract the config streams that no subscription takes (as a run started just before a roll streams the old contract beside the new) is named on Level 1's first connection alone, and an unsubscription leaves the contract out of every level it then takes no data at.
- The stream carries an unsubscribed contract on, LSE taking no unsubscription on a connection, until the level's connection is replaced, whose subscription leaves it out. An expired contract named there (a rolled root's old contract) would have LSE refuse the whole subscription (`symbol unavailable`, closing the connection with 1008, which is not reconnected) and stop the level's data.
- A replaced connection with no contract to name sends no subscription, the level's next subscription carrying its contract from a new one.

### CME options

A CME option is streamed for a `GLBX` underlying of the config's `option_underlyings` (`GC.GLBX`, its futures root, or a dated future). That has `connect` start Level 1's connection with no contract and no LSE check, and the client's creation fail without the CME key, naming the variable and the underlying.

- A trades or quotes subscription of an option (`OGF27 P3500.GLBX`) reads its precision, the future it sits on and its expiry from its definition in the cache, failing naming it without one. It looks its listing up as its history does (see [instruments](#cme-globex-options)) and carries it under the listing's symbol (`OGF7 P3500`) at Level 1 from the level's next connection, as a later contract is. Level 1 "carries every CME Group future, spread and option" (LSE's WebSocket documentation, "Contracts").
- Its trades carry the record's aggressor side, as a future's and its export's do.
- A book depth or deltas subscription of an option fails naming it, unasked: Levels 2 and 3 carry the most traded futures alone.
- The listings on a future are one search, a page of 10,000 at a time, asked once for all its options (an option subscribed meanwhile waits for it) and again when an option is not among them, as a strike listed since. So an expiry's hundreds of strikes stream at once rather than a lookup at a time within the CME key's calls a minute. An option unsubscribed while its lookup is under way is never streamed.
- A level's new connection subscribes only once its old one is closed (Nautilus' reconnect closes the old socket before the new one takes over), so LSE never counts the old set beside the new.

#### Connection limits

LSE counts the contracts of an account's connections against its plan (Lite 500 at Level 1, Lite+ and above 10,000) and refuses a subscription past it by closing the connection with 1008, which is not reconnected. The client does not count the contracts; its caller does, from the key's plan (`/v3/usage`, `LseUsage::cme_level_1_contracts`).

## Live Nasdaq TotalView

The config's `stream_ids` may name Nasdaq TotalView stocks too, under `XNAS`. `connect` then connects to LSE's Nasdaq stream, `wss://nasdaq.londonstrategicedge.com/v1/stream` (`base_url_ws_nasdaq` overrides it), with the Nasdaq key. The stream "sends the same messages for stocks" as the CME stream (LSE's WebSocket documentation, "The CME Group stream"), so its client, its records and their decoding are the CME stream's (see [live CME Globex](#live-cme-globex)). The Nasdaq stream has a connection of its own for each level and its own state, beside the CME stream's.

- A stock's Level 1 best bid and offer and trades, Level 2 ten levels a side and Level 3 order events become `QuoteTick`s and `TradeTick`s, `OrderBookDepth`s and `OrderBookDeltas` alike, through Nautilus' Databento decoders, at the precision of the stock's definition, Databento's of `XNAS.ITCH`.
- A stock is subscribed under its ticker, LSE's catalogue asked nothing, a ticker naming its stock (see [instruments](#nasdaq-totalview-stocks)). A stock the config does not stream is carried from the level's next connection when first subscribed, as a later CME contract is.
- A trade carries its record's aggressor side as a CME contract's does (`B` a buyer, `A` a seller, none for `N`).
- LSE answers a key of no Nasdaq plan with HTTP 401 (`key-unknown`), which fails `connect`.

## Connections and reconnection

Each socket and each stream connection is a client on Nautilus' `WebSocketClient`, an outer client and the handler task owning it, as Nautilus' adapter guide lays one out ("WebSocket client patterns"). Nautilus' `SubscriptionState` holds the subscriptions carried. On the CME and Nasdaq streams the handler connects the transport itself, once it carries a contract, so no subscription overtakes the connection.

Nautilus' transport reconnects a dropped connection with backoff (1 s, doubling to 30 s, with jitter). What differs by stream:

|                                     | data sockets (data-ws, london-ws, tsx-ws)                                                                                                                                                                  | CME and Nasdaq streams                                                                                                                                                                                    |
| ----------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Keepalive                           | `{"action": "ping"}` every 25 s, as LSE's Python client sends it                                                                                                                                           | a ping every 15 s, as LSE pings, so that a dead connection is replaced                                                                                                                                    |
| After a reconnect                   | authenticates the key again and sends every subscription again; logs the gap, from the dropped connection's last frame to the new one's authentication, leaving it as it is: nothing is fetched to fill it | sends the subscription again, each contract opening again; an opening beyond the contract's last record is passed on, the records between logged as a gap, and one that brings nothing new is passed over |
| Not reconnected, logged as an error | a close for a refusal a new connection cannot lift: `CONNECTION_REPLACED`, `KEY_IN_USE`, `KEY_REVOKED`, `QUOTA_EXCEEDED`                                                                                   | a close for a refusal a new connection would not lift: 1008 (the subscription refused) or 4001 (the key replaced or revoked, or its plan ended); the level's next subscription opens a new connection     |
| Reconnected                         | a close as beyond the key's connections, with backoff, as LSE may still count the connection dropped                                                                                                       | every other close, among them 4003 (the account's connections all held), 1012 (LSE's feed connection reset) and 1013 (a contract not ready yet)                                                           |

On the CME and Nasdaq streams LSE gives each contract's records a sequence, one more than the last.

- A jump is a gap, as when the stream drops the records a slow reader could not take. It is logged, naming the records that did not come, and left, nothing standing in for them.
- A new `epoch` in LSE's `hello` is a reset of its feed, whose sequences start again. The reset is logged and its gap left.
- A gap at Level 3 can leave a book built from the deltas wrong, an order whose removal did not come staying in it, LSE sending no book to mend it.

## Feature flags

- `test-support`: Exposes the mock LSE peers and their captured payloads (`testing`), for a caller's tests of its own fill and live node through the adapter.

## Tests

`cargo test -p lse` runs them, with the workspace's or alone. The tests run against mock LSE peers (`testing`): an HTTP server, a socket for each of LSE's sockets a test streams on, and LSE's CME and Nasdaq streams. The peers replay payloads and frames from `crates/lse/test_data/` (its README has each file's provenance).

As Nautilus' adapter guide places them ("Testing"):

- The pure protocol logic (the symbol boundary, the stamps, the parsers of exports and frames, the messages) is tested in `src`.
- The public boundaries are tested in `tests/integration`, against the peers: the HTTP client, an export over any span, the listings, the socket and exchange stream clients, and the data client through its factory, on a node too. The crate's dev-dependency on itself with `test-support` gives them the peers, and `common`, `http` and `websocket` are public for them, as Nautilus' adapters make theirs.
- Three tests of the data client stay in `src`. They make it with no environment (`LseDataClient::new`, its `var` answering nothing), which its factory, reading the process's, does not let a test inject, to show a missing key named before LSE is asked.

Nautilus' [data testing spec](https://github.com/nautechsystems/nautilus_trader/blob/067cfa2022336651a674e0d28a08ab4dd6e64cc6/docs/developer_guide/spec_data_testing.md) cases run through `DataTester` on a node against the mock socket and streams, in `crates/lse/tests/integration/data_tester.rs`. `DataTester` requests no custom data and no history of book deltas or depth. So the custom data request is tested against the mock peer alone, and a custom actor on a node against the mock peer asks the client for a CME contract's and a Nasdaq stock's book history, as the spec asks historical book deltas to be tested until the tester does.

A test against LSE itself needs a key, so its caller holds and gates it, as this repository's caller does (`NAUTILUS_LSE_RUN=1`, see the [root README](../../README.md)).

### Captured and documented-only

Some tests replay LSE's documentation, not a capture, because helix's keys cannot reach the data. The formats they stand on are LSE's documented formats until a capture confirms them, and there is no run of them against LSE:

- CME Level 2 and Level 3, history and live: helix's CME Group Lite+ key holds Level 1 alone, and LSE's refusal of both levels to it is captured.
- Nasdaq TotalView, everything but its refusals: no key of helix's holds a Nasdaq plan, and LSE's refusals of its rows and its stream to helix's keys are captured.
- Live records of an option, US or CME: the markets were closed whenever the keys were at hand. The tests replay ticks and sessions built from LSE's socket documentation, beside data-ws's acknowledgements of a chain and its refusal, which were captured.
- A CME contract's live records: LSE's documented ESZ6 session stands in, written as LSE's `dbn` encoding sends it, which the test support's conversion reproduces byte for byte on GCZ6's opening, captured in both encodings.

## Data testing

`crates/lse/examples/node_data_tester.rs` runs Nautilus' `DataTester` on a live node with the client, against LSE itself, for the cases of Nautilus' [data testing spec](https://github.com/nautechsystems/nautilus_trader/blob/067cfa2022336651a674e0d28a08ab4dd6e64cc6/docs/developer_guide/spec_data_testing.md) the adapter supports. Its module documentation lists the cases and the keys it needs: `LSE_API_KEY` and `LSE_CME_API_KEY`, from the environment or `.env`. The node runs until interrupted:

```sh
cargo run -p lse --features test-support --example lse-data-tester
```

The cases not run are a CME contract's book depth and deltas (TC-D12, TC-D10), because LSE refuses Levels 2 and 3 to helix's CME Group Lite+ key, and every case of a Nasdaq stock, because helix holds no Nasdaq plan. The adapter streams no other kind, so every other subscription case is skipped, and every other request case, LSE having no call for it.

## LSE's documentation

`crates/lse/docs-snapshot/` holds the text of LSE's documentation as of the last commit that changed it: the documentation the adapter was last checked against, the pin from which to read what LSE changed since. LSE's server gives no version of its contract, and its Python client's repository, `lse-data`, records the server's changes only with a release of the client.

`docs-snapshot/fetch.py` copies two sources, each under its own directory, because each documents what the other does not:

- `site/`: the pages of LSE's site laid out by its documentation kit, the [API](https://londonstrategicedge.com/api-documentation/) and [WebSocket](https://londonstrategicedge.com/websocket-documentation/) documentation among them. The site alone gives the sockets' protocol and LSE's CME and Nasdaq streams.
- `lse-data/docs/`: the files of `lse-data`'s `docs/`, as its main branch holds them. For example, `docs/api.md` alone gave the `date` column of a daily, weekly or monthly candle.

The script's mechanics are in its docstring. A page or a file added is copied and the copy of one removed is deleted. A page the site no longer serves is answered with its home page, so the text of a past page is the copy committed here alone.

To see what LSE changed since the pin, then move the pin once the adapter follows:

```sh
python3 crates/lse/docs-snapshot/fetch.py
git diff crates/lse/docs-snapshot/
```
