# Interactive Brokers

Interactive Brokers (IB) is the default provider for every venue without a dedicated row in the [routing table](../mod.rs), handling definitions, history, live data, and execution.

IB also executes orders and supplies live contract definitions for the CME Group venues (`XCME`, `XCBT`, `XNYM`, `XCEC`, mapped to IB's `CME`, `CBOT`, `NYMEX`, and `COMEX`), `XNAS` (mapped to IB's `NASDAQ`), and `OPRA`, while catalog definitions come from [Databento](../databento/README.md) and market history/live feeds come from [LSE](../lse/README.md). On a live node, IB's data client receives explicit venue routes for IB-data venues and IB's execution client acts as the default order route ([Live routing](../../live/README.md#startup-and-routing)).

See [Catalog](../../catalog/README.md) for shared fill semantics and [Live](../../live/README.md) for node startup, Redis, and recovery.

## History

IB history serves what Nautilus' IB clients support (`venues::serves`, [`ib::serves`](mod.rs)):

- **Bars**: `EXTERNAL` time bars priced `LAST`, `BID`, `ASK`, or `MID` for all IB bar widths except monthly.
- **Ticks**: Quotes (`BID_ASK`) and trades (`TRADES`).

Unsupported requests fail preflight during `fill-catalog` and receive no live warmup:

- Books and non-standard price types.
- `LAST` bars on instruments without trades (such as `IDEALPRO` FX and spot metals; fill `EUR/USD.IDEALPRO` as `BID`/`ASK` bars, which carry zero volume, or quotes).
- Trades on IB currency-pair venues (`IDEALPRO`, `PAXOS`, `ZEROHASH`), where Nautilus' `request_trades` logs an error without replying and would hang warmup.

History fills always run against the Docker paper gateway, even for live accounts (see [Account and gateway](#account-and-gateway)).

Temporary: IB fills through the direct `IbHistory::fill` writer because Nautilus' IB data client answers even a complete window as a payload-only response (`history_event`), which the data engine's `update_catalog` does not write back. nautilus_trader#5472 is closed, but Nautilus has yet to send IB's answers as completed envelopes; helix-trader#4 removes `fill`, `data`, and `walk_back` once it does.

### Bars

- **Chunking**: Walks backward from `--end` using explicit duration chunks (`walk_back` in [`mod.rs`](mod.rs)) sized to IB's step-size table (`request_duration`). A single wide start-to-end request (nautilus_trader#5621) can exceed IB's 60 s timeout on spans like one year of minute bars.
- **Small-bar pacing and retention**: Bars `<= 30s` enforce IB pacing locally (`SmallBarPacing` in [`mod.rs`](mod.rs)) and are limited to IB's 6-month retention window. Fills requesting bars `<= 30s` older than six months (from the series resume point `catalog::resumed`) fail preflight before connecting.
- **End buffer**: `--end` must be at least 1 minute before `now` so in-progress bars are not cached and skipped on resume.
- **Timestamps**: IB returns bar open times and the adapter stamps bars at close (`ts_event` and `ts_init`). Full-session bars are requested to match live feeds; partial sessions can still misalign close timestamps at coarser intervals.

### Ticks

Historical quotes and trades paginate backward in 1,000-tick requests (`page_back` in [`mod.rs`](mod.rs)), capped at one trading session per request, decoded with Nautilus' parsers.

Helix does not call Nautilus' `request_ticks` because it silently drops page errors, stops early when a single second contains 1,000+ ticks, and loses truncated boundary seconds. Instead, `page_back` fails explicitly (naming instrument, window, and IB error) on any refusal, timeout, dropped `ibapi` frame, or saturated single second. An error-free empty page terminates paging cleanly.

IB retains roughly three years of ticks stamped to 1-second resolution. Tick requests are unpaced (IB publishes no tick pacing table); if IB throttles a request, the error fails the fill.

### Futures

Expired futures resolve via explicit contracts with `includeExpired`. Historical depth varies by exchange, and IB may return flat zero-volume bars after expiration. Avoid IB continuous futures for history because their roll rules and adjustments differ and they are not tradable.

## Instrument IDs

IB's simplified instrument IDs keep the venue of the ID a contract is loaded by. A contract IB's clients load otherwise, such as an option chain's or a fill's contract that was not loaded, takes its exchange's MIC (`convert_exchange_to_mic_venue`, set on history and both live clients): `COMEX` becomes `XCEC`, as Databento and LSE key CME Group contracts. Nautilus maps each CME Group exchange to one MIC (`exchange_to_mic_venue`) and each MIC back to its exchange (`VENUE_MEMBERS`). Other IB exchanges with a MIC take it too (`NYSE` becomes `XNYS`); one without keeps its name (`IDEALPRO`). See [Instrument identity](../../catalog/README.md#instrument-identity).

## Account and gateway

Set `--account` or `NAUTILUS_IB_ACCOUNT_ID` to a bare account ID (IDs starting with `D` select paper; others select live) and provide `TWS_USERNAME` and `TWS_PASSWORD` in the environment or `.env`. Live logins require IBKR Mobile 2FA approval within the startup timeout.

`live` and `fill-catalog` manage the Dockerized IB Gateway automatically (do not run a manual TWS/Gateway on the same port). Pull the image first:

```sh
docker pull ghcr.io/gnzsnz/ib-gateway:stable
```

Historical fills always connect to the paper gateway (port `4002`; live uses `4001`) with a separate client ID so fills can run alongside a live node. Share Level 1 market data API subscriptions with your paper account in IB Client Portal.

Gateway constraints:

- Containers stay running for reuse; logging in supersedes any existing session for the same IB user.
- Concurrent commands share a running container, each waiting on login; wait for the first container to finish starting before launching a second command.
- Distinct processes require distinct client IDs (not divisible by 1000).
- Gateway API must allow writes (read-only mode breaks initial execution connection).
- After a gateway restart, periodic checks continue, but full startup reconciliation does not re-run.

## Trading and warmup

### Orders

IB accounts are netting. Nautilus' IB execution adapter rejects `reduce_only` and `post_only` flags, so trades on IB-executed venues (including the CME Group venues, `XNAS`, and `OPRA`) omit both flags on bracket exits and time closes in both backtest and live (`strategy::orders`).

### Equity

Live IB trades size off account balance totals rather than `Portfolio::equity` (`venues::equity_source`). IB reports `NetLiquidation` (cash plus open position value across all venues and processes) in the account's base currency as Nautilus' balance total; calling `Portfolio::equity` would double-count unrealized P&L (upstream nautilus_trader#3565 and #5634 closed as not planned). Backtests simulate IB balances without unrealized P&L and use `Portfolio::equity`.

The gated tests `ib_gateway::ib_reports_its_account_summary_in_the_accounts_base_currency_alone` and `ib_gateway::net_liquidation_moves_with_an_open_positions_pnl` pin this behavior.

### Bracket exits

Nautilus' IB adapter submits bracket children with the parent ID and no custom OCA group; IB automatically places children in a native OCA group named after the entry's `permId` (type 3, reduce without block), so exits remain linked on IB's servers even if the node disconnects:

- Partial fills on one exit reduce the sibling exit proportionally.
- When a time close cancels one exit, IB cancels the entire OCA group; canceling the second exit can return IB error `161` or `10148` (logged as cancel-rejected warning, harmless because the order is already canceled).
- Because IB denies `reduce_only`, three overlap risks remain: closing a position via another order leaves bracket exits working; a time close racing with an exit fill can flip into a new opposite position; and overlapping trades on a netting account can have one trade's close flatten other trades while leaving their OCA exits active.

### Warmup

- Live bars use full-session 1-minute `TRADES` bars (`BID` and `ASK` bars for `IDEALPRO` FX conversion pairs; see [Live FX conversions](../../live/README.md#fx-conversions)). Market orders price from cached `LAST` bars (not `MID` bars alone).
- Warmup fetches quotes/trades in 1,000-tick requests and bars in sub-day windows (avoiding nautilus_trader#5621's multi-session `3 D` padding). Responses end before the partial current minute and are not written back to the catalog.
- IB's data client returns partial payloads on failed history requests, so a failing warmup window leaves a silent gap.

## Live data

Live preflight validates subscriptions against [`ib::streams`](live.rs):

- **Quotes**: Supported (`subscribe_quotes`).
- **Trades**: Supported (`subscribe_trades`), except currency-pair venues (`IDEALPRO`, `PAXOS`, `ZEROHASH`).
- **Bars**: `EXTERNAL` time bars `>= 5s` (`LAST`, `BID`, `ASK`, `MID`). IB does not stream 1-second bars (history only) or `IDEALPRO` `LAST` bars (crypto pairs use `AGGTRADES`).
- **Book deltas**: Supported as `L2_MBP` rows (`ib::BOOK` in [`live.rs`](live.rs)); requires IB Level II exchange permissions (unverified live). `L3_MBO` and book depth snapshots are unsupported and fail preflight. IB history serves no books, so backtests only replay live-recorded books.

## Option series

Live CME Group and `OPRA` option series fetch definitions from IB's data client (`venues::option_definitions`; requires an IB account). See [Option series live](../../option_series/README.md#live) for rotation and Databento parity.

- **Requests**: `ib::option_definitions` ([`live.rs`](live.rs)) calls `request_instruments` with `build_options_chain` and `force_instrument_update` at startup and 15 minutes before each midnight UTC refresh. Futures roots query IB's continuous future on the exchange of the root's MIC (`possible_exchanges_for_venue`), dated futures that future, plus a second `build_futures_chain` request so backing dated futures are cached alongside options. `OPRA` underlyings query stocks on `SMART` (indexes are not supported).
- **Chain window**: Starts at `35 * (expiries + 1)` days and doubles up to 366 days if fewer expiries return ([`rotator.rs`](../../option_series/rotator.rs)). An unlisted product triggers up to four expanding requests before startup fails.
- **Venue mapping**: `ib::option_venues` maps each underlying's IB symbol to its series' venue via `symbol_to_mic_venue`, which Nautilus checks before the exchange, so contract IDs match Databento format: a CME Group series' MIC, the one its exchange converts to (`convert_exchange_to_mic_venue`), and `OPRA` for an `OPRA` series, as IB lists its options on `SMART`. Nautilus writes each loaded contract under the venue of the longest mapped prefix of its IB symbol (`symbol_mic_venue`), so series whose symbols only start alike each keep their own venue (`GC.XCEC` alongside `G.OPRA`). Preflight rejects one IB symbol on two venues (`GC.XCEC` alongside `GC.OPRA`), and an IB instrument whose longest matching series prefix is on another venue (`GCI.NYSE` alongside `G.OPRA`).

## Tests

Offline tests (including IB-vs-Databento/LSE definition drift fixtures) live in `src/venues/ib`.

End-to-end live tests in `tests/live/` require `NAUTILUS_IB_RUN=1` and a paper `NAUTILUS_IB_ACCOUNT_ID`. `ib_restart` and `ib_gateway::net_liquidation_moves_with_an_open_positions_pnl` additionally require `NAUTILUS_IB_LIVE_ORDERS=1` and place paper orders (check file headers for account prerequisites and run one module per process):

```sh
NAUTILUS_IB_RUN=1 cargo test --test live ib_gateway::
NAUTILUS_IB_RUN=1 NAUTILUS_IB_LIVE_ORDERS=1 cargo test --test live ib_gateway::net_liquidation -- --nocapture
NAUTILUS_IB_RUN=1 cargo test --test live ib_minute_bars:: -- --nocapture
NAUTILUS_IB_RUN=1 cargo test --test live ib_warmup_days:: -- --nocapture
NAUTILUS_IB_RUN=1 cargo test --test live ib_quote_fill:: -- --nocapture
NAUTILUS_IB_RUN=1 cargo test --test live ib_pair_warmup:: -- --nocapture
NAUTILUS_IB_RUN=1 NAUTILUS_IB_LIVE_ORDERS=1 cargo test --test live ib_restart:: -- --test-threads=1
```
