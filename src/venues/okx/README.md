# OKX

OKX serves `OKX` instruments, history and live (see the [routing table](../mod.rs)). See [catalog](../../catalog/README.md) for shared fill semantics and [live](../../live/README.md) for startup, routing, recording and recovery.

## History

`fill-catalog` fills swaps and X-Perps through the node with Nautilus' OKX data client, on public endpoints without a key. It fills the strategy's source series and each instrument's funding, over what the catalog lacks, funding before the other series of an instrument. Bars are requested a day at a time. The data engine writes back only the windows the client reports complete; the fill counts a window answered without that report, writes nothing for it, and asks for it again on the next run.

### Served series

History serves what Nautilus' OKX data client requests (`venues::serves`, [`okx::serves`](mod.rs)): an instrument's trades (`request_trades`) and its candles (`request_bars`). Candles are `EXTERNAL` bars of the LAST price at a width OKX has a candle of (the widths are in [`okx::serves`](mod.rs)'s error message). The client asks OKX's trade-price candles whatever price a bar type names, so no other price is served. It implements no `request_quotes` and no book request.

### Refused series

A series OKX does not serve fails a fill before anything connects, naming why, and gets no warmup.

- No rate of an OKX pair can be read, because neither its BID and ASK bars nor its quotes are served. A config listing one in `[trade] conversions` is refused at load (see [strategy](../../strategy/README.md#configuration-and-series)).
- Dated futures are refused.

### Definitions

Definitions are not requested through the node, whose OKX client defines instruments with margins of 0. They are read from OKX's public API, given the account's margins (see [Funding and margins](#funding-and-margins)) and written before the node starts.

Writing a definition the catalog lacks reads the account's leverage for it, so it needs the key and environment of [Account setup](#account-setup). A fill whose definitions are all stored needs no key.

## Account setup

1. Set `OKX_ENVIRONMENT` to `demo` or `live` and provide `OKX_API_KEY`, `OKX_API_SECRET` and `OKX_API_PASSPHRASE` in the environment or `.env`. Keys are specific to both region and environment. The clients use the EEA region; EEA retail accounts trade X-Perps rather than global USDT swaps. Demo and live can list different contracts, so select an instrument present in the chosen environment rather than assuming the same ID works in both.
2. Set the account to one-way (net) position mode. Startup refuses long/short mode and does not change the account.
3. Set each instrument's leverage manually in cross margin before filling its definition, which holds it as the instrument's margin (see [Funding and margins](#funding-and-margins)). Orders use cross margin.
4. Disable hyphens in client order IDs in the strategy config; OKX refuses them:

   ```toml
   [base]
   use_hyphens_in_client_order_ids = false
   ```

Live startup reads each instrument's definition from `--catalog` and refuses a missing one. It checks the account's leverage against the definition and refuses a mismatch; it never sets leverage.

Temporary, helix-trader#21: the adapter does not read an account's leverage, so helix reads it through OKX's signed `GET /api/v5/account/leverage-info` ([`account.rs`](account.rs)), until Nautilus' OKX client reads it.

## Funding and margins

Funding is requested two weeks at a time from OKX's funding history, which keeps about three months (an observation, not a guarantee; UNVERIFIED). Older funding is absent from the catalog. The first update of each request has no preceding interval, so a backtest does not settle it. Check funding depth for the full backtest window; see [backtest](../../backtest/README.md).

Both instrument margin rates are the account's: 1 / the leverage the account trades the instrument at in cross margin when its definition is written, as IC's definitions hold IC's margins. A backtest locks its position's notional times that margin, so an OKX position locks notional / leverage (see [backtest](../../backtest/README.md#leverage-and-venues)). OKX liquidation and tiered maintenance rules are not simulated.

A definition is written once. After changing an instrument's leverage on OKX, fill a fresh catalog, whose definition holds the new margin; `live` refuses an account whose leverage differs from the catalog's.

## Orders

OKX denies a trade with exits: Nautilus' OKX execution client takes no stop order in an order list and does not send a bracket as OKX's attached take profit and stop loss, so the whole bracket is denied before any request (`UNSUPPORTED_ORDER_LIST`, then `ORDER_LIST_DENIED`), until nautilus_trader#5668 is fixed. A trade with a time limit alone, a market entry, is sent.

## Warmup and limits

Composite bars warm up from catalog minute candles and then REST candles (see [strategy](../../strategy/README.md#warmup)); live minute candles arrive through WebSocket. The data engine writes the REST candles back to the catalog when the client reports their window complete. Quote-built bars and an instrument's quotes get no warmup (see [Refused series](#refused-series)): the warmup logs a warning and they start at the subscription.

A warmup needing more than 500 pages of minute candles beyond the catalog, roughly 835 hours (100 candles a page, up to 300 on a page less than two hours old), fails its request: the warmup is logged incomplete and keeps the candles fetched.

X-Perp candle behavior has been observed on demo; X-Perp orders have not been verified there.

## Live data

OKX's live data streams an instrument's quotes, its trades and its candles, the bar types its [history](#history) serves, and its book. A live start checks every series the run subscribes to against this set before anything connects, and refuses one it does not stream (see [live](../../live/README.md#startup-and-routing)). Bars built from quotes get no warmup, so they start at the live quotes.

### Book

A run subscribes to a book in OKX's format, the one the client takes; any other fails ([`BOOK`](live.rs) holds the format and the channels):

- Deltas are of an L2_MBP book, each a price level, asked no depth. The client takes them as OKX's `books` channel, 400 levels deep.
- Depth snapshots are five levels a side, OKX's `books5`, the most the client subscribes to.

An `OrderBookDepth` holds the levels OKX sends, at most five a side, where LSE's hold ten. A feature reading depth therefore reads at most five levels a side on OKX, and no feature declares the levels it needs (see [features](../../model/README.md#features-and-data)).

OKX's history serves no book, so a warmup requests none and a backtest replays the book live runs recorded.

## Tests

The account-check test in `tests/live/okx_demo.rs` requires `NAUTILUS_OKX_RUN=1` in the shell and reads the demo account without placing orders. Other venue tests may place real orders; inspect their gates and account before running. See the [root README](../../../README.md#tests) for running live modules one per process.

```sh
NAUTILUS_OKX_RUN=1 cargo test --test live okx_demo:: -- --nocapture
```
