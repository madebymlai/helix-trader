# cTrader

A NautilusTrader adapter for Spotware's cTrader Open API, naming no broker. It serves forex and metals definitions, quotes (history from cTrader's tick history, live from its spot events) and an execution client on a hedging account, all on one cTrader session.

Only quotes are served: `SERVED_DATA` holds the kind, and `quoted` refuses any other series.

The caller names the broker:

- Its venue, which the instruments carry and the account takes as `<venue>-DEMO` or `<venue>-LIVE`; its clients are named after it.
- The variables of its account (`CTraderAccountVars`), which `CTraderConnection::from_vars` reads beside the login's credential. The account's environment selects Spotware's demo or live endpoint.

Building the vendored protobufs (`proto/`, Spotware's, MIT-licensed) requires `protoc`, one of the build requirements in the [root README](../../README.md).

## Credentials

The credential is the cTrader login's, not a broker's. One Open API app and one token pair serve the accounts the login holds at every broker, and a renewal invalidates the old pair, so every broker's connection shares the pair and its token file.

Set these in the process' environment:

- `CTRADER_CLIENT_ID` and `CTRADER_CLIENT_SECRET`, from the app at openapi.ctrader.com.
- `CTRADER_ACCESS_TOKEN` and `CTRADER_REFRESH_TOKEN`, the token pair from the app's Playground. The Playground also lists the accounts the pair grants, each with its ctidTraderAccountId and broker.

Each account's environment (`demo` or `live`) and id are in the variables its caller names.

### Token file

The environment's pair seeds `$XDG_STATE_HOME/ctrader/token.json`, or `~/.local/state/ctrader/token.json` by default. Fills and live sessions of every broker share the file.

- The file keeps the latest pair. The environment's pair is spent after a renewal, and the settings it came from are never written.
- The directory is mode 0700 and the file 0600. Keep the file private and shared by the processes that use the same credential.
- Renewal holds an advisory lock across the request and the atomic file replacement, so processes sharing the file use the latest pair rather than spend the same refresh token.

A session authenticates the app, then the account, with the file's pair. A running session renews before expiry and reauthenticates when necessary.

### Recovering credentials

If a renewal is refused, or the connection or process dies between the renewal request and its answer, obtain a new pair from the cTrader Playground and replace both tokens of the credential. The changed seed replaces the file on the next connection.

## Session

After a reconnect the session reauthenticates and resubscribes, and in-flight requests fail.

- Each client's socket reports its availability to the node through Nautilus' `SocketControl`, as `SocketStateChanged` events of the client. It takes the node's `reconnect_socket` of its endpoint, after which its session authenticates again as after a drop.
- A broker's two clients share its client id, so each socket has its own endpoint (`SOCKET_ENDPOINT` in [`data/mod.rs`](src/data/mod.rs) and [`execution/mod.rs`](src/execution/mod.rs)).
- Trade outcomes require live reconciliation. Each frame is bound to the connection it was sent on and is never replayed on another. A frame refused at a drop waits for the new session's authentication. A frame whose write timed out or failed after it began counts as sent, its outcome left to reconciliation.

## Tick history

cTrader history provides BID and ASK ticks separately, without sizes. The rules of [`session/ticks.rs`](src/session/ticks.rs) that a reader would not guess:

- The session pages backwards in windows of at most a week (`TICK_REQUEST_SPAN`), retaining ticks at page boundaries. A full page in one millisecond fails rather than silently losing data.
- Ticks merge into one quote per millisecond, carrying the last value of the other side, including a seed from before the window.
- No quote is emitted before both sides are known. Crossed quotes are dropped and locked quotes kept.

Historical requests go one every 250 ms, without burst, under cTrader's limit (see the module doc of [`websocket/mod.rs`](src/websocket/mod.rs)). A request holds its window and the seed ticks before it in memory.

Synthetic quote size is `QUOTE_SIZE`, or the instrument's maximum order size if that is smaller. It has two consequences:

- An order larger than the size can fill partly at a worse price in backtests: the matching engine fills a market order up to the quote's size and the rest one tick worse.
- Nautilus adds each quote's size into its bar's volume, a `Quantity` that panics past 18,446,744,073. A bar can hold at most 18,446,744,073 divided by the quote size in quotes, so a larger quote size lowers the number of ticks a bar survives.

## Live quotes

The data client's live quotes are the spot events, merged by the rule of the tick history.

- It serves quotes, not external or composite bars. Bars are built internally from its quotes.
- A spot subscription is confirmed for the symbols cTrader's answer lists as subscribed (`subscribedSymbolId`). A symbol the answer leaves out, or a refused subscription, is logged as an error and stays pending, sent again on the next connection.
- Failed history requests report the failure and are not written back.
- A market closed throughout a short warmup can produce an empty response and a cold strategy.

## Instruments and account

### Identity and CFDs

An instrument id is the symbol's name in cTrader on the venue (`XAUUSD.<venue>`). cTrader symbol ids differ between servers, so the adapter resolves symbols by name.

Symbols with known currency assets become CFDs, Nautilus' `Cfd`, as the brokers' cTrader products are: cash-settled contracts with no ownership of the asset. The asset class is FX on a fiat base such as EUR and Commodity on a metal such as XAU. Indices and shares are refused.

### Margins

Initial and maintenance margins use the reciprocal of the lower of the account's leverage and the symbol's first dynamic-leverage tier. Higher tiers can require more margin at the broker than this single rate models.

Margins are fixed at connect for the clients' own use. An instrument request asks cTrader for the instrument anew, so its answer holds the symbol's definition and margin of the moment. The spot events and the tick history are still read at the definition loaded at connect. After cTrader changes a symbol's definition, an instrument request's answer can differ from the instrument the quotes are built for until the client reconnects.

### Account

The account must be hedged, be the credential's, and use a deposit currency Nautilus knows. The execution client checks it on connect.

`CTraderConnection::check_account` checks it earlier, on a separate session, so that a wrong account fails a start before a node is built (the live start calls it, `src/venues/mod.rs`). It refuses the wrong account, a netting or spread-betting account, and a token that cannot be renewed.

## Execution client

### Positions

On a hedging account an order without a position ID opens a separate position, even on the opposite side. Close or reduce a particular position by naming it. A reduce-only order without a position ID is denied.

Reconciliation reports each position separately, including its protections and deals. Incomplete deal history is marked incomplete rather than applied as a false position. An order's fills are its deals alone (`requires_authoritative_fills`): reconciliation waits for them rather than infer a fill from an order's status.

Account balance and margin state are published at connect but are not refreshed after fills, so they can become stale.

### Order types and time in force

The client supports market, limit and stop-market orders and supported brackets. Unsupported order types, time-in-force values and flags are denied. A time in force is mapped only where cTrader honors it, and any other is denied with `OrderDeniedReason::UnsupportedTimeInForce`.

- Pending orders (`LIMIT`, `STOP`) are GTC or GTD. cTrader accepts one sent IOC or FOK and holds it as GTC, which would leave working an order the strategy believes done.
- A market order GTC, IOC or DAY goes as a `MARKET`, which cTrader executes at once and cancels whatever it cannot fill (IOC).
- A limit order IOC goes as a `MARKET_RANGE` whose base is the limit price, with no slippage. cTrader bounds the range on the worse side only, so the order fills at the limit or better, or is refused at execution and rejected (see Failures), where Nautilus' backtest venue cancels it. A fill that would be worse than its range was refused whole on a demo; Spotware documents a partial fill within the range, after which the rest is cancelled.
- FOK, a stop-market order's IOC, a pending order's DAY, AT_THE_OPEN and AT_THE_CLOSE are denied: cTrader has no fill-or-kill (it refuses FOK on a `MARKET` or `MARKET_RANGE`) and refused `MARKET_ON_OPEN`. The dated demo observations are in the module doc of [`execution/orders.rs`](src/execution/orders.rs).

### Brackets

A bracket's legs are its position's protections, which cTrader holds as long as the position, so a bracket whose legs are not GTC is denied. The protections live on the cTrader position. Amendments preserve the other protection because cTrader can otherwise remove it.

Two verification limits:

- Partial-close protection updates have only mock-peer coverage, not venue verification.
- Absolute protections on a market entry were accepted on a demo despite the protocol's stated restriction. Do not assume the same behavior on every account.

### Failures

A failed order command is one of Nautilus' `CommandFailure` classes and follows its policy.

- Rejected or denied. A request the session never sent is rejected (a new order or a close) or denied (a modify or cancel). A request cTrader refuses is rejected, except that a refused modify or cancel leaves the order working.
- Refused at execution. cTrader refuses an order at execution (no price, an IOC order out of its range, the liquidity provider's refusal) not with `ORDER_REJECTED` but by cancelling it with its deal rejected. An order so cancelled with nothing filled is rejected, its reason the deal's status and `rejectReason` (`INTERNALLY_REJECTED: Market VWAP is worse than Limit price`). `ORDER_REJECTED` names its `errorCode` and its deal's `rejectReason` if it carries one. A refusal for funds is an order error (`NOT_ENOUGH_MONEY`), before execution.
- Unknown outcome. The command emits nothing and stays in flight until venue events, a query or reconciliation resolve it. The cases are a request sent without an answer, a session gone without saying whether it was sent, and the error codes listed in [`execution/failure.rs`](src/execution/failure.rs) (a rate limit, an unreachable or maintained server, `UNKNOWN_ERROR`). A move or removal of a protection of unknown outcome stays asked even once Nautilus resolves the command, so the next amendment of the other protection of that position carries it.

### Commission

A fill's commission is the charge its deal states. A deal that states none is not booked at zero: a report request that needs it fails, and its trade event emits nothing and is applied by a later replay or reconciliation.

The demo accounts the fixtures come from charge commission, so every deal there states it. A live run on a commission-free account must confirm that its deals state a commission of zero rather than omit it, since otherwise none of its fills is booked.

## Feature flags

- `test-support`: Exposes the hooks of a caller's end-to-end test of a session's token renewal on a real cTrader server, as Nautilus' crates expose theirs: `CTraderSession::renew_token`, `CTraderSession::connect_with_spots` and `CTraderCredential::stored_tokens`. The types they return, `SpotEvents` and `TokenPair`, are public whatever the features.

## Tests

The tests run against a mock cTrader peer replaying payloads captured from a broker's demo (`test_data/`, scrubbed), under a made-up venue, client id and setting names, so a broker's name left in the adapter fails a test. They run with the workspace's, or alone:

```sh
cargo test -p ctrader
```

The end-to-end test of a session's token renewal on a real demo needs a broker's credential, so its caller holds and gates it, as this repository's caller does in its tests. It rotates the real token pair of the credential, every broker's, in the token file: run it only when prepared to manage the shared state file and recover the credentials if a renewal is interrupted (see [recovering credentials](#recovering-credentials)). The `test-support` feature exposes the hooks it needs (see [feature flags](#feature-flags)).
