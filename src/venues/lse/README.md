# LSE

`fill-catalog` fetches historical data for LSE-served venues through the [node fill](../../catalog/README.md) using the [LSE adapter](../../../crates/lse/README.md), and `live` streams real-time data through the same client.

## Venues and keys

| Venue                          | Instruments                           | Definitions                         | History and live | Execution             | Environment key                       |
| ------------------------------ | ------------------------------------- | ----------------------------------- | ---------------- | --------------------- | ------------------------------------- |
| `LSEDGE`                       | LSE derived series                    | Manual catalog only                 | LSE              | None (data-only)      | `LSE_API_KEY`                         |
| `XCME`, `XCBT`, `XNYM`, `XCEC` | CME Globex futures/options (L1 to L3) | [Databento](../databento/README.md) | LSE              | [IB](../ib/README.md) | `LSE_CME_API_KEY` (CME Group plan)    |
| `XNAS`                         | Nasdaq TotalView equities (L1 to L3)  | Databento                           | LSE              | IB                    | `LSE_NASDAQ_API_KEY` (Nasdaq plan)    |
| `OPRA`                         | US equity/index options               | Databento                           | LSE              | IB                    | `LSE_API_KEY` (included on free plan) |

Set keys in the environment or `.env` ([routing table](../mod.rs)). `fill-catalog` reads a key only when data is missing; `live` reads it when building the client. CME Group, `XNAS`, and `OPRA` fills also require `DATABENTO_API_KEY` for definitions ([Databento](../databento/README.md)). See [LSE credentials](../../../crates/lse/README.md#credentials) for per-endpoint auth details.

## Refused series

Preflight rejects series unsupported by LSE history (`venues::serves`, `lse::serves`) before connecting, and live warmup skips them:

- Unsupported bar widths, non-`LAST` bar prices, or daily/weekly/monthly LSE candles (LSE daily+ candles omit close times and aggregate minute bars; build daily+ bars as `INTERNAL` composite bars `from` `1-MINUTE` or `4-HOUR` `EXTERNAL` candles instead).
- External bars on a CME Group venue or `XNAS`.
- Trades on indices (indices publish quotes/values only).
- Custom series with `source = "options_chain"` (snapshot-only, no history).

Requests for non-index `LSEDGE` quotes, `OPRA` quotes, or `LSEDGE`/`OPRA` books fail from LSE with `400 data-unavailable`. See [Live](#live) for live-only refusals.

## Venue specifics

### LSEDGE

Derived market series support `1-SECOND-LAST-EXTERNAL` through `4-HOUR-LAST-EXTERNAL` close-stamped candles plus market-appropriate ticks:

- **US/UK/CA stocks, futures, crypto**: Trades or bars.
- **Forex and commodities**: Bars only (no stored trades, e.g., `XAU/USD-COMMODITIES.LSEDGE`).
- **Indices**: Quotes (bid = ask = index value, zero size) or bars.

Format instrument IDs as `<SYMBOL>-<MARKET>.LSEDGE` (`GOLD-FUTURES.LSEDGE`; see [LSE instruments](../../../crates/lse/README.md#instruments)). Because LSE publishes no definitions, write `IndexInstrument` definitions into the catalog manually using `ParquetDataCatalog::write_instruments` stamped at Unix epoch `0` with precision fine enough for LSE's prices (coarser precisions fail the fill rather than rounding).

### CME Group venues

A CME Globex contract is keyed under its CME Group exchange's MIC, `XCME` (CME), `XCBT` (CBOT), `XNYM` (NYMEX), or `XCEC` (COMEX), as Databento writes its definition's exchange and IB's adapter maps its exchange (`lse::CmeGroupVenue`). LSE names no contract's exchange, so its client keeps the MIC of the ID it is asked by.

- **Futures**: Use Databento two-digit year IDs (`GCZ26.XCEC`). Continuous symbols (`GC.v.0.XCEC`) are rejected; declare calendar roots (`GC.XCEC`; see [Rolls](../../rolls/README.md)). Supports trades (with CME aggressor sides), quotes, 10-level book depths (L2), and L3 book deltas (framed with `F_LAST`).
- **Options**: Use Databento IDs (`OGF27 P3500.XCEC`, underlying `GCG27`, 100 oz multiplier). Supports trades with aggressor sides.
- **Timestamps**: LSE history stamps CME trades at exchange time, earlier than Databento's `ts_recv` timestamps (see [LSE live CME](../../../crates/lse/README.md#live-cme-globex)).
- **Plan limits**: CME Group Lite+ covers 12 years of L1 only (`history-limit` earlier; `level-required` naming CME Group Standard for L2/L3).

### XNAS

Use Databento IDs (`NVDA.XNAS`, share classes space-separated as `BRK B.XNAS`; the adapter maps spaces back to Nasdaq dots for LSE). Supports trades, quotes, L2 depths, and L3 deltas in shares; external bars are rejected. Requires `LSE_NASDAQ_API_KEY` on a Nasdaq plan (`403 plan-required` / HTTP `401` on free or CME keys).

### OPRA

Use Databento padded OSI IDs (`AAPL  261120C00355000.OPRA`, 100-share multiplier, `$0.01` tick). LSE stores unsigned US option trades (tick slices) and candles starting October 2025; prices finer than definition precision fail the fill.

LSE's `greeks`, `options_chain`, and `options_flow` endpoints are not filled: Greeks are computed post-hoc twice daily (use Nautilus' `GreeksCalculator` instead), chains have no history, and flow trades duplicate `OPRA` tick slices.

## Fill windows and quotas

Series fill in growing windows (`lse::WINDOWS`): a UTC day first, each window after an empty one twice as long up to 32 days, and a day again after a window with data. A series with data each day stays at 1-day windows, and an empty stretch of `n` days, such as a strike that never traded, costs about `log2(n)` exports rather than `n`. The adapter asks a window in one export, one download at a time per key within plan rate limits, splitting and halving as [LSE exports](../../../crates/lse/README.md#exports) describes:

- **Refusals and quotas**: Errors like `symbol-unknown`, `plan-required`, `rows-exhausted`, and `allowance-exhausted` abort the fill immediately with LSE's message while preserving prior completed windows for resume.
- **History window**: The free key (Global Markets Free) reaches ten years back from today 00:00 UTC on `LSEDGE`, `OPRA`, macro, and reference data (`/v3/usage` `history` and `data_history`). A window starting earlier fails with `403 history-limit` naming the tier that reaches further.
- **Incomplete days**: LSE loads each UTC day the next morning. Windows touching today UTC (or yesterday with zero rows) return uncertified and unwritten so subsequent fills retry them. Each series is therefore asked in two requests split at yesterday's midnight UTC (`lse::apart_from_the_day_before`), so no window before yesterday reaches into it, however long it grew: the windows before it are written back, and only those from yesterday are retried. End fills at `23:59:59.999999999Z` rather than midnight `00:00:00Z` to avoid touching the next day.
- **Reference lag**: Reference collections and economic/macro releases follow the same uncertified rule past each collection's latest published date or when past releases lack `actual` values.

## Reference series

LSE reference collections (21 datasets), macro releases/yields, and corporate-action factors (`factors_dividends`, `factors_splits`) load as custom data type `LseRow` ([LSE reference rows](../../../crates/lse/README.md#reference-rows)):

```toml
{ data = "Custom:LseRow", identifier = "US10Y", metadata = { source = "bond_yields", symbol = "US10Y" } }
```

- Validated at config load by `lse::serves_custom` (factors require `<SYMBOL>-<MARKET>` format like `AAPL-US_STOCKS`; `macro_observation` is rejected in favor of `macro_release` because observations lack release timestamps).
- Filled whole per window (or per contract slice for rolling root identifiers) and replayed at publication/known timestamps registered via `venues::register_custom_data`.

## Live

LSE streams live data for all its venues (`LSEDGE` read-only; the CME Group venues, `XNAS`, `OPRA` executed via IB). Preflight rejects (`venues::streams`, `lse::streams`):

- External bars on all its venues (use `INTERNAL` bars built from quotes or trades).
- `LSEDGE` trades or books, `OPRA` quotes or books, and all `LseRow` reference series.

### Live definitions and streams

- **Definitions**: `LSEDGE` definitions load from the local catalog via warmup (missing definitions fail warmup and subscription). CME Group, `XNAS`, and `OPRA` definitions come from IB on connect (IB `OPRA` live definitions remain unverified on a live gateway).
- **`LSEDGE` quotes**: Zero-size bid/ask quotes from LSE sockets (`data-ws`, `london-ws`, `tsx-ws`; see [LSE live quotes](../../../crates/lse/README.md#live-quotes)). Non-index quote series have no history, so warmup logs `400 data-unavailable` and features warm on live ticks. Startup fails on bad keys, extra connections, unlisted symbols (such as Canadian stocks other than `NVDA.TO` on `tsx-ws`), or exceeding per-connection symbol caps (16 on free keys).
- **CME Group streams**: Level 1 quotes/trades, Level 2 depths, and Level 3 deltas on LSE's CME stream (`LSE_CME_API_KEY`), stamped at LSE receipt time. On Lite+ keys, L2/L3 subscriptions are refused after startup with WebSocket close `1008` ("CME Levels 2 and 3 need CME Standard or above"), logged as an error while streaming no book data.
- **`XNAS` streams**: Nasdaq stream (`LSE_NASDAQ_API_KEY`) using raw tickers; sequence gaps log and continue.
- **`OPRA` trades**: Unsigned option trades via per-underlying `data-ws` chains (1 subscription per underlying; emits only new trades during US option hours).

### Option series

Live option series pass `option_underlyings` to LSE's client ([Option series live](../../option_series/README.md#live)):

- A CME Group venue's series opens the CME stream with `LSE_CME_API_KEY` (missing key fails node build) and streams option trades with aggressor sides at Level 1. Unlisted strikes warn once and stream nothing.
- `OPRA` registers one `data-ws` chain subscription per underlying, counted against the key's subscription cap at connect.

### Stream limits

Exceeding a CME plan's concurrent contract cap causes LSE to close the WebSocket with code `1008` (non-reconnecting). For CME Group option series, Helix queries `/v3/usage` before startup (`venues::stream_limits`) and rejects or shuts down runs whose active options, backing futures, and other CME Group quote/trade/internal-bar inputs, counted across the four MICs, exceed the plan limit (counted per process, excluding external runs on the same key).

## Backtest

Backtests simulate `LSEDGE` as a read-only zero-balance venue ([Backtest venues](../../backtest/README.md#leverage-and-venues)).

## Tests

Offline tests run against mock LSE, Databento, and WebSocket peers in `src/venues/lse`, `src/venues/mod.rs`, `tests/node_warmup`, and `tests/backtest/backtest_{read_only_venue,custom_series}.rs`. Adapter unit/integration tests live in [crates/lse](../../../crates/lse/README.md#tests).

Live tests require `NAUTILUS_LSE_RUN=1` plus relevant `.env` keys (`LSE_API_KEY`, `LSE_CME_API_KEY`, `DATABENTO_API_KEY`). Note that `lse_history` consumes free-key daily rows, `data-ws` allows one connection per key (stop other live runs first), and `lse_option_trades` must run during US option hours (14:30-21:00 UTC, currently unverified during market hours):

```sh
NAUTILUS_LSE_RUN=1 cargo test --test live lse_history:: -- --nocapture
NAUTILUS_LSE_RUN=1 cargo test --test live lse_quotes:: -- --nocapture
NAUTILUS_LSE_RUN=1 cargo test --test live lse_markets:: -- --nocapture
NAUTILUS_LSE_RUN=1 cargo test --test live lse_option_trades:: -- --nocapture
```
