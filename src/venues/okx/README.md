# OKX

OKX handles definitions, history, live data, and execution for `OKX` instruments ([routing table](../mod.rs)). See [Catalog](../../catalog/README.md) for shared fill semantics and [Live](../../live/README.md) for startup, routing, recording, and recovery.

## History

`fill-catalog` fills perpetual swaps and EEA X-Perps through Nautilus' OKX data client using public endpoints (no API key needed once definitions are stored). It fetches funding rates first, then market series (bars in 1-day windows). Windows not certified complete by the client are left unwritten and retried next run.

### Supported and unsupported series

History serves what Nautilus' OKX client implements (`venues::serves`, [`okx::serves`](mod.rs)):

- **Supported**: Trades (`request_trades`) and `EXTERNAL` `LAST` candles at OKX-supported bar widths (listed in `okx::serves`).
- **Unsupported** (fail fill preflight and skip warmup): Quotes, books, non-`LAST` bar prices, dated futures, and FX conversion pairs in `[trade].conversions` (rejected at config load because neither quotes nor BID/ASK bars exist).

### Definitions

Definitions are fetched directly from OKX's public API and enriched with account leverage margins (rather than through Nautilus' data client, which sets margins to zero) before the node fill starts. Writing a new definition requires API credentials to read account leverage; refills with existing definitions need no key.

## Account setup

1. Set `OKX_ENVIRONMENT` (`demo` or `live`) and `OKX_API_KEY`, `OKX_API_SECRET`, `OKX_API_PASSPHRASE` in the environment or `.env`. Keys are region- and environment-specific; Helix targets EEA endpoints (EEA retail accounts trade X-Perps rather than global USDT swaps, and demo/live contract lists can differ).
2. Set the account to **one-way (net)** position mode. Startup rejects hedge/long-short mode without altering account settings.
3. Configure cross-margin leverage manually per instrument on OKX before filling its catalog definition. All orders submit in cross margin.
4. Disable hyphens in client order IDs (OKX rejects hyphens):

   ```toml
   [base]
   use_hyphens_in_client_order_ids = false
   ```

Live startup loads definitions from `--catalog` (failing if missing) and verifies live account leverage matches stored definition margins without modifying leverage.

Temporary: Helix reads account leverage directly via signed `GET /api/v5/account/leverage-info` ([`account.rs`](account.rs)) until Nautilus' OKX adapter exposes account leverage (helix-trader#21).

## Funding and margins

- **Funding**: Fetched in 2-week chunks. OKX retains roughly three months of funding history (unverified observation); older periods have no stored funding, and the first update of each request lacks a prior interval and does not settle. Verify funding coverage across your full backtest window ([Backtest funding](../../backtest/README.md#funding)).
- **Margins**: Both initial and maintenance margin equal `1 / cross_leverage` captured at definition fill time, so backtests lock `notional / leverage` ([Backtest margins](../../backtest/README.md#margins)). OKX liquidation and tiered maintenance rules are not simulated.
- **Leverage changes**: Because definitions are written once, changing leverage on OKX requires filling a fresh catalog so `live` startup checks pass.

## Orders

OKX currently rejects bracket orders: Nautilus' OKX execution client does not accept stop orders inside order lists or map brackets to OKX attached TP/SL orders (`UNSUPPORTED_ORDER_LIST` / `ORDER_LIST_DENIED`, tracked upstream in nautilus_trader#5668). Time-only strategies using market entries work normally.

## Warmup and limits

- Composite bars warm up from catalog minute candles followed by REST candles (written back when certified complete), then switch to WebSocket candles. Quotes and quote-built bars log a warmup warning and start from live subscriptions.
- Warmups exceeding 500 REST pages beyond catalog coverage (roughly 835 hours at 100 candles/page, up to 300/page under 2 hours old) log an incomplete warmup while retaining fetched candles.
- X-Perp candles have been verified on demo; X-Perp live orders have not yet been verified there.

## Live data

Live preflight validates subscriptions against quotes, trades, supported `EXTERNAL` `LAST` candles, and L2 books:

- **Book deltas**: `L2_MBP` via OKX's `books` channel (400 levels, no depth parameter; see `BOOK` in [`live.rs`](live.rs)).
- **Book depth**: 5 levels per side via OKX's `books5` channel (note that LSE depth provides 10 levels per side, and features do not declare minimum depth).
- OKX history serves no books, so backtests replay live-recorded books only.

## Tests

The demo account-check test in `tests/live/okx_demo.rs` requires `NAUTILUS_OKX_RUN=1` and reads account state without placing orders. Inspect gates before running other venue tests and run one live module per process ([Root tests](../../../README.md#tests)):

```sh
NAUTILUS_OKX_RUN=1 cargo test --test live okx_demo:: -- --nocapture
```
