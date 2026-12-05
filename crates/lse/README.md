# LSE

NautilusTrader data-only adapter for London Strategic Edge (LSE Data 3.0). The adapter enforces no plan entitlements locally: it forwards LSE's refusals with status, error code, message, and required plan.

| Series                              | History                                                                                                                         | Live                                                                                                            |
| ----------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------- |
| Derived markets (`LSEDGE`)          | `TradeTick` (tick slices), `Bar` (external candles), `QuoteTick` (indices only; [Exports](#exports))                            | `QuoteTick` on market-specific sockets ([Live quotes](#live-quotes))                                            |
| US options (`OPRA`)                 | `TradeTick` (tick slices), `Bar` (external candles; [Exports](#exports))                                                        | `TradeTick` via per-underlying `data-ws` chains ([Live option trades](#live-option-trades))                     |
| CME Globex futures (CME Group MICs) | L1 trades/quotes ([Exports](#exports)); L2 10-level `OrderBookDepth`, L3 `OrderBookDelta` ([Book and orders](#book-and-orders)) | L1 quotes/trades, L2 `OrderBookDepth`, L3 `OrderBookDeltas` on CME stream ([Live CME Globex](#live-cme-globex)) |
| CME Globex options (CME Group MICs) | Trades with aggressor sides ([CME Globex options](#cme-globex-options))                                                         | L1 trades on CME stream ([CME options](#cme-options))                                                           |
| Nasdaq TotalView (`XNAS`)           | Same as CME Globex futures                                                                                                      | Same as CME Globex futures on Nasdaq stream ([Live Nasdaq TotalView](#live-nasdaq-totalview))                   |
| Reference, macro, and factors       | Custom data `LseRow` ([Reference rows](#reference-rows))                                                                        | None                                                                                                            |

Unsupported requests fail with Nautilus' default unsupported error and unsupported subscriptions log not-implemented. Callers can pre-validate via `serves`, `streams`, `serves_custom`, and `streams_custom` re-exported in [`src/lib.rs`](src/lib.rs). See [Not served](#not-served) for intentionally excluded LSE endpoints.

## Instruments

Malformed instrument IDs fail immediately. LSE publishes no definitions (see [Definitions](#definitions)).

### Derived markets

Derived series (futures, stocks, indices, forex, commodities, crypto) use venue `LSEDGE` (avoiding `LSE`, IB's London Stock Exchange) formatted `<SYMBOL>-<MARKET>.LSEDGE` (split on the last hyphen, e.g., `GOLD-FUTURES.LSEDGE`; `LseSymbol`). Exchange feeds (`cme`, `nasdaq`, `us_options`) do not use `LSEDGE`.

### CME Globex futures

Use Databento two-digit year IDs under the contract's CME Group exchange MIC (`CmeGroupVenue`: `XCME`, `XCBT`, `XNYM`, or `XCEC`; `ESZ26.XCME`, parsed via `identifiers::futures`), as Nautilus' Databento (`use_exchange_as_venue`) and IB (`convert_exchange_to_mic_venue`) adapters key them. LSE names no contract's exchange, so the client keeps the MIC of the ID it is asked by and gives data under that ID. One-digit years, roots, spreads, and `GLBX` are rejected.

Because CME single-digit year codes repeat every decade (`ESZ6` matches 2016 and 2026), the client resolves LSE's unique `pair_id` once via `/v3/pairs?market=cme&symbol=...`: queries single-digit then two-digit year, matches by contract month in the name (or delisting date within `[month - 3m, month_end]` for bare-symbol delisted contracts like `GCZ4`), and requests history by `pair_id`.

### CME Globex options

Use Databento IDs under the option's exchange MIC (`OGF27 P3500.XCEC`; `CmeOption`). Because LSE's `cme` market lists options only by product family, lookups use `/v3/pairs?market=cme_options&underlying=<FUTURE_1DIGIT>` (reading the underlying future and `expires_at` from the cached definition), disambiguating decades by exact expiry timestamp, and then querying `market=cme` by `pair_id`.

If LSE omits a strike (after one catalogue refresh), the client warns once and treats it as empty/silent without re-querying. LSE serves CME option trades (with aggressor side) and candles only; quotes, books, and orders return `400 data-unavailable`, and this adapter requests trades only.

### Nasdaq TotalView stocks

Use Databento IDs under `XNAS` (`NVDA.XNAS`; share classes space-separated as `BRK B.XNAS`; `NasdaqStock`). Lowercase tickers or dot-separated share classes are rejected. The client converts spaces back to Nasdaq dots (`BRK.B`) and queries/streams directly by ticker without a `pair_id` lookup. Reused tickers return whatever LSE serves for the requested dates.

### US options

Use Databento padded OSI IDs under `OPRA` (`AAPL  261120C00355000.OPRA`; 6-character padded root + `YYMMDD` + `C`/`P` + 8-digit strike in thousandths; `OpraContract`, verified against `osi_option_symbol`). Unpadded or lowercase IDs are rejected. Queries run directly by OSI symbol on the free `LSE_API_KEY`; LSE stores US option trades starting October 2025.

### Definitions

LSE serves no instrument definitions, so `request_instrument` always fails naming the instrument (Nautilus checks catalogs first). Because price/size conversion relies on cached instrument precisions, every requested instrument must already exist in the cache (from a catalog or Databento/IB); missing definitions fail before contacting LSE.

## Not served

- **Greeks (`data=greeks`)**: Computed post-hoc twice daily with no live stream, making historical replay lookahead-prone or stale. Use Nautilus' `GreeksCalculator` instead ([Nautilus Greeks docs](https://github.com/nautechsystems/nautilus_trader/blob/c09af0cc46a627ebab1f16725307c98640ce32c9/docs/concepts/greeks.md); note its Black-76 default assumes zero carry unless a yield curve or dividend yield is supplied).
- **Options chain (`/v3/options/chain`)**: Current snapshot only with no historical dates; `LseRow` requests with `source = "options_chain"` fail locally.
- **Options flow (`/v3/options/flow`)**: Trades duplicate `OPRA` tick slices, Greeks duplicate `data=greeks`, and other fields derive from the trade/symbol (only the OPRA participant letter has no Nautilus trade field).

## Credentials

LSE issues separate API keys per product; pass them via `LseDataClientConfig` ([`src/config.rs`](src/config.rs)) or environment variables:

| Product        | Config field     | Environment variable | Markets                        |
| -------------- | ---------------- | -------------------- | ------------------------------ |
| LSE            | `api_key`        | `LSE_API_KEY`        | Derived markets and US options |
| CME Group plan | `cme_api_key`    | `LSE_CME_API_KEY`    | CME Globex                     |
| Nasdaq plan    | `nasdaq_api_key` | `LSE_NASDAQ_API_KEY` | Nasdaq TotalView               |

- At least one key must be set to build the client; streaming requires the matching market's key at construction, while historical requests fail naming the missing variable before calling LSE.
- Keys send via `X-API-Key` headers (including CME/Nasdaq WebSocket handshakes), are scrubbed from `Debug`/errors, and never follow HTTP redirects.

## Exports

### Request mapping

| Nautilus request                      | LSE `/v3/export` call                                                |
| ------------------------------------- | -------------------------------------------------------------------- |
| Derived market or `OPRA` trades       | `timeframe=tick` (`us_options` by OSI symbol)                        |
| CME Group or `XNAS` trades and quotes | `data=trades` / `data=quotes` (CME by `pair_id`, Nasdaq by ticker)   |
| `LSEDGE` index quotes                 | `timeframe=tick` mapped to zero-size quotes with `bid = ask = value` |
| Non-index `LSEDGE` or `OPRA` quotes   | Forwarded to LSE -> `400 data-unavailable`                           |
| `LSEDGE` index trades                 | Rejected locally (use quotes or bars)                                |

Exports request unadjusted Parquet (`adjusted=0`) over half-open `[start, end + 1 ns)`, a window in one export, since LSE limits an export by its rows alone. Books and orders go in 1-hour exports ([Book and orders](#book-and-orders)), and the day before the current UTC day and the current day in 1-day exports, so that LSE's rows of the day before alone say whether it is loaded ([Partial coverage](#partial-coverage)). A window ending 1 ns past a split (a midnight, or an hour for books and orders) keeps that instant in the export before it. Exports returning `413 export-too-wide` (> 2.5M rows or > 10 s count timeout) recursively halve down to 1 second before failing.

### Integrity, rate limits, and retries

Exports stream synchronously (no polling jobs), one concurrent download per key, paced to each key's per-minute limit (defaults: free/Lite minimums in [`src/common/consts.rs`](src/common/consts.rs); override from `/v3/usage` for higher plans). Every response must be HTTP `200` with a matching `x-checksum-sha256` header or the request fails naming `x-export-id`.

| LSE response                                                                | Client behavior                                                                                                   |
| --------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------- |
| `429` (`calls-exhausted`, `connections-exhausted`, `exports-busy`) or `503` | Retry up to 10 times using `Retry-After` or backoff (`max_retries` in [`src/http/client.rs`](src/http/client.rs)) |
| `429` quota (`allowance-exhausted`, `rows-exhausted`)                       | Fail immediately with LSE's message (caller retries after daily/weekly reset)                                     |
| `date-not-trading` or `data-unavailable` ("No stored data...")              | Return empty result                                                                                               |
| All other `data-unavailable` or 4xx/5xx refusals                            | Fail with status, code, message, and required plan                                                                |

### Partial coverage

Because LSE loads each UTC day the next morning and returns `data-unavailable` for unloaded days, any request touching today UTC (or yesterday UTC with zero rows) replies as an uncertified `DataResponse` (logged, never written back to the catalog) so subsequent fills retry it cleanly.

### Bars

Derived markets and `OPRA` serve `1-SECOND-LAST-EXTERNAL` through `4-HOUR-LAST-EXTERNAL` (`CandleWidth`, exact unit match: `60-MINUTE != 1-HOUR`). Unsupported widths, non-`LAST` prices, `INTERNAL` bars, CME Group and `XNAS` bars, and daily/weekly/monthly candles fail locally (aggregate daily+ bars internally from `1-MINUTE` or `4-HOUR` `EXTERNAL` candles).

LSE open timestamps convert to close timestamps (`open + width` for both `ts_event` and `ts_init`). Requests align to whole candle boundaries closing within `[start, end]` so exports never return partial leading candles; `413` halving splits between candles.

### Conversion

- **Prices and sizes**: Converted from `f64` via shortest decimal representation; values finer than cached instrument precision fail rather than silently rounding.
- **Trades**: Stamped at LSE timestamp (`ts_event = ts_init`). CME Group and `XNAS` trades preserve `aggressor` (`buy`, `sell`, `unknown` -> none; missing column fails); tick slices have no side. Trade IDs use deterministic FNV-1a hashes of `(instrument, time, price, size, duplicate_rank)` ([`src/http/parse.rs`](src/http/parse.rs)).
- **Quotes**: Stamped at LSE time with LSE sizes; quotes with an empty bid or ask side are skipped.

## Book and orders

CME Group contracts (by `pair_id`) and `XNAS` (by ticker) serve L2 10-level book (`data=book`) and L3 orders (`data=orders`) in 1-hour Parquet exports (recursively halved on `413`):

- **Size limit**: 2.5M-row files (~75 MB book, ~40 MB orders) stay under Nautilus `HttpClient`'s 100 MiB response cap; larger files fail rather than halving.
- **Refusals**: Plans lacking L2/L3 (such as CME Lite+) fail with `403 level-required`; depths other than `10` fail locally; `LSEDGE` books fail with `400 data-unavailable`.
- **Book export**: Maps each post-event row to a 10-level `OrderBookDepth` (empty price levels omitted).
- **Orders export**: Maps `A`/`M`/`C` rows to `OrderBookDelta` (sequence `0`). `N` (none), `T` (trade), and `F` (resting fill) emit no delta; unrecognized actions (including `R`) fail explicitly. Text `order_id` handles `#N` duplicate-trade suffixes.
- **Event framing**: Because exports omit `F_LAST`, rows sharing a timestamp frame as one event with `F_LAST` on the final record.
- **Provenance**: L2/L3 and all Nasdaq export schemas come from LSE documentation rather than live captures ([Captured and documented-only](#captured-and-documented-only)).

## Reference rows

All non-price LSE datasets map to registered custom data type `LseRow` (`source`, `symbol`, timestamp, and JSON payload). Call `LseRow::register` once at process startup and query via `request_data` with metadata `{ source, symbol }` only (caller chooses the catalog `identifier`). Custom data is history-only (`streams_custom` rejects all).

### Sources

- **Reference collections (21)**: Queried via `/v3/reference/export` and classified by `Stamp` ([`src/http/models.rs`](src/http/models.rs)); unknown or unclassified collections fail locally rather than risking lookahead timestamps.
- **`macro_release` and `macro_yield`**: Queried via `/v3/macro/export`. `macro_observation` is rejected in favor of `macro_release` because observations lack publication timestamps.
- **`factors_splits` and `factors_dividends`**: Queried via `/v3/factors` using `<SYMBOL>-<MARKET>` (`AAPL-US_STOCKS`). If LSE's 500-row dividend cap truncates the requested window, the request fails directing the caller to the `dividends` reference collection.

### Stamping

Every row stamps `ts_event = ts_init` at the earliest timestamp all its values are known (`Stamp`):

| Timestamp rule                   | Datasets                                                                                                                                                                              | Rationale                                                                                    |
| -------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------- |
| End of date (next day 00:00 UTC) | Daily bond/macro/sovereign yields, corporate bonds, credit indices, FX derivatives, dividends, splits, earnings calendar                                                              | End-of-day closes, ex/effective dates, and untimed report dates are known once the day ends. |
| 22:00 America/New_York of date   | Insider trades                                                                                                                                                                        | Latest SEC EDGAR filing cutoff for Forms 3, 4, and 5 (Reg S-T Rule 13(a)(4)).                |
| Interval close                   | Intraday bond yields                                                                                                                                                                  | LSE stamps intervals at open (`ts`).                                                         |
| Key timestamp                    | Company profiles, stock fundamentals (`updated_at`), macro releases (`released_at`)                                                                                                   | Key itself is publication/update time.                                                       |
| Auxiliary publication column     | Economic calendar (`datetime` UTC), COT (`release_date` end or `created_at`), financial reports (`accepted_date` UTC; derived metrics/ratios/growth take latest statement acceptance) | Release/acceptance timestamp is when figures became public.                                  |

Caveats: EDGAR statements accepted after 17:30 ET disseminate the next business day (up to one night/weekend early); one 2012 LSE row carries unconverted ET in `accepted_date`; earnings calendar values are restated/split-adjusted; rows missing a valid known-time (such as `TTM` derived metrics) are skipped with a warning.

### Windows

Queries return rows known within `[start, end]` in time order. Fixed-offset collections query by key date range; variable-lag collections (COT, financial reports) fetch from the key's earliest date up to `end` (ten years back on LSE's free plan) so delayed releases are not missed. Windows reaching today UTC, yesterday with no rows, past a collection's catalogue `last` date, or containing past releases with null `actual` return uncertified so refills retry them.

## Live quotes

`LseDataClientConfig::stream_ids` selects instruments to stream on `connect` (fills pass none and open no sockets). Override URLs via `base_url_ws_{data,london,tsx}`:

| Socket      | Markets                | Wire symbol format                                                                      |
| ----------- | ---------------------- | --------------------------------------------------------------------------------------- |
| `data-ws`   | US stocks, commodities | Raw symbol (`AAPL`, `BRK.B`, `XAU/USD`)                                                 |
| `data-ws`   | Forex                  | Slash separator (`EUR_USD` -> `EUR/USD`)                                                |
| `data-ws`   | Futures, indices       | `.F` (`GOLD.F`), `.IDX` (`SPX.IDX`)                                                     |
| `london-ws` | UK stocks, USD crypto  | `.L` with dots as hyphens (`BT.A` -> `BT-A.L`, `BP.` -> `BP.L`); `BTCUSDT` -> `BTC/USD` |
| `tsx-ws`    | Canadian stocks        | `.TO` with dots as hyphens (`BBD.B` -> `BBD-B.TO`; currently lists `NVDA.TO` only)      |

Unsupported markets, non-USDT crypto, and `data-ws` bond-price tickers (`USB*Y/USD`) are rejected. `connect` authenticates and fails early on `INVALID_KEY`, `TOO_MANY_CONNECTIONS`, unlisted symbols, or exceeding `max_subscriptions` (16 on free keys). Ticks become zero-size `QuoteTick`s (bid = ask for CA stocks and indices; finer-than-precision prices warn and drop; `ts_event` = LSE time, `ts_init` = receipt time).

## Live option trades

`OPRA` contracts in `stream_ids` or underlyings in `option_underlyings` (`AAPL.OPRA`) stream on `data-ws` via per-underlying chains (`subscribe_options`, counting as 1 subscription regardless of strike count). Each chain tick decodes to an unsigned `TradeTick` with deterministic FNV-1a trade IDs matching exports; chains send new trades only (silent outside US option hours). Subscribing to an `OPRA` contract whose underlying is absent from both `stream_ids` and `option_underlyings` fails because its chain was not checked at `connect`, and `option_underlyings` rejects venues other than `OPRA` and the CME Group MICs at construction.

Direct Rust callers of `LseWebSocketClient` must pair every successful `subscribe_options(underlying)` with one `unsubscribe_options(underlying)` (reference-counted; only first acquire and last release emit wire frames).

## Live CME Globex

CME Group instruments stream from `wss://cme.londonstrategicedge.com/v1/stream` (`base_url_ws_cme`, `X-API-Key` header) with one connection per level (L1 opened at `connect`; L2/L3 opened lazily on first book subscription, failing with close code `1008` on plans like Lite+ that lack L2/L3). Delisted contracts fail `connect` because LSE reuses single-digit year symbols.

Binary frames carry LSE's 24-byte `L3DB` header plus Databento `dbn` structs decoded with Nautilus' Databento decoders:

| Level | Decoder            | Output                                                | Notes                                                                    |
| ----- | ------------------ | ----------------------------------------------------- | ------------------------------------------------------------------------ |
| 1     | `decode_mbp1_msg`  | `QuoteTick` (BBO + sizes) and `TradeTick` (`T`)       | Preserves aggressor side (`B`, `A`, `N` -> none); opens with latest BBO. |
| 2     | `decode_mbp10_msg` | 10-level `OrderBookDepth`                             | Empty levels omitted; opens with latest 10 levels.                       |
| 3     | `decode_mbo_msg`   | `OrderBookDeltas` (`A`, `M`, `C` batched to `F_LAST`) | `N`/`T`/`F` emit no delta; no opening book snapshot.                     |

Live records stamp `ts_event = ts_recv` (later than export exchange times), copy the stream's per-contract sequence onto every decoded event, and fail on prices finer than cached precision.

Because LSE accepts one subscription per connection (no in-place subscribe/unsubscribe), adding a new contract (e.g., on roll or new option strike) reconnects that level's socket with only currently subscribed contracts so expired contracts never trigger a `1008` refusal.

### CME options

Listing CME Group underlyings in `option_underlyings` (`GC.XCEC`) opens the L1 CME stream with `LSE_CME_API_KEY` at connect. Subscribing an option looks up its future's `cme_options` page once (10,000 rows per page, refreshed once on miss) and streams L1 trades with aggressor sides. L2/L3 subscriptions on options fail locally. Callers enforce plan contract caps (Lite: 500; Lite+: 10,000 via `/v3/usage`).

## Live Nasdaq TotalView

`XNAS` instruments stream from `wss://nasdaq.londonstrategicedge.com/v1/stream` (`base_url_ws_nasdaq`, `LSE_NASDAQ_API_KEY`) using the same L1/L2/L3 framing, decoders, and reconnect rules as CME Globex, subscribing directly by Nasdaq ticker with separate per-level connections. Keys lacking a Nasdaq plan fail `connect` with HTTP `401` (`key-unknown`).

## Connections and reconnection

Each socket/stream runs on Nautilus' `WebSocketClient` with `SubscriptionState` and exponential backoff (1 s to 30 s with jitter):

| Behavior            | Data sockets (`data-ws`, `london-ws`, `tsx-ws`)                         | CME and Nasdaq streams                                                                                       |
| ------------------- | ----------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------ |
| Keepalive           | `{"action": "ping"}` every 25 s                                         | Ping every 15 s                                                                                              |
| Reconnect recovery  | Re-authenticates, resubscribes, logs disconnect gap without backfilling | Resubscribes; passes newer snapshots, logs sequence/epoch gaps without backfilling (L3 gaps can drift books) |
| Terminal (no retry) | `CONNECTION_REPLACED`, `KEY_IN_USE`, `KEY_REVOKED`, `QUOTA_EXCEEDED`    | Close `1008` (subscription refused) or `4001` (key/plan invalid)                                             |
| Retryable closes    | Connection-limit closes                                                 | `4003`, `1012`, `1013`, and transport drops                                                                  |

## Feature flags

- `test-support`: Exposes mock LSE HTTP/WebSocket peers and captured fixtures (`testing`) for downstream integration tests.

## Tests

Run adapter tests with:

```sh
cargo test -p lse
```

Protocol parsing and symbol logic live in `src`; public client/factory integration tests and Nautilus [data testing spec](https://github.com/nautechsystems/nautilus_trader/blob/c09af0cc46a627ebab1f16725307c98640ce32c9/docs/developer_guide/spec_data_testing.md) cases (`DataTester`) live in `tests/integration` against mock peers replaying [`test_data/`](test_data/README.md). Gated live tests live in the root crate (`NAUTILUS_LSE_RUN=1`).

### Captured and documented-only

Where Helix lacks a plan key or market hours prevented live capture, mock fixtures derive from LSE's pinned documentation rather than live captures:

- CME L2/L3 (history and live; CME Lite+ refusal is captured).
- Nasdaq TotalView (all data; `403`/`401` refusals are captured).
- Live option ticks (US and CME; `data-ws` chain ack/refusal frames are captured).
- Live CME post-snapshot records (documented `ESZ6` session; `GCZ6` opening frame was captured in both `json` and `dbn` to pin conversion byte-for-byte).

## Data testing

Run Nautilus' `DataTester` directly against LSE using `LSE_API_KEY` and `LSE_CME_API_KEY` (`examples/node_data_tester.rs` documents supported cases; skips CME L2/L3 and Nasdaq without plans):

```sh
cargo run -p lse --features test-support --example lse-data-tester
```

## LSE's documentation

`crates/lse/docs-snapshot/` pins the LSE site pages (`site/`) and Python client docs (`lse-data/docs/`) that the adapter was verified against. Refresh the snapshot to diff upstream API or WebSocket changes:

```sh
python3 crates/lse/docs-snapshot/fetch.py
git diff crates/lse/docs-snapshot/
```
