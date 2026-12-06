# cTrader

Broker-agnostic NautilusTrader adapter for Spotware's cTrader Open API. It provides FX, metals, and index CFD instrument definitions, historical and live quotes, and hedging-account execution over a single cTrader protocol session.

Only quotes are served (`SERVED_DATA`); `quoted` rejects all other series kinds. Callers supply broker identity (venue name, `<venue>-DEMO`/`<venue>-LIVE` account naming, and `CTraderAccountVars` environment variable names; the account's `demo`/`live` environment selects Spotware's endpoint).

Building the vendored MIT-licensed Spotware protobufs in `proto/` requires `protoc` (see the [root README](../../README.md)).

## Credentials

Credentials belong to the cTrader Open API login rather than an individual broker. One app and one OAuth token pair serve all accounts under that login across brokers, and token renewal invalidates the previous pair.

Set in the process environment:

- `CTRADER_CLIENT_ID` and `CTRADER_CLIENT_SECRET` from `openapi.ctrader.com`.
- `CTRADER_ACCESS_TOKEN` and `CTRADER_REFRESH_TOKEN` from the cTrader Playground (which also lists granted `ctidTraderAccountId` values and brokers).

### Token file

Environment tokens seed `$XDG_STATE_HOME/ctrader/token.json` (default `~/.local/state/ctrader/token.json`), shared by all fills and live sessions using the same login:

- The file stores the newest rotated token pair (environment variables are never rewritten and become stale after the first renewal).
- Created with directory mode `0700` and file mode `0600`.
- Token renewal acquires an advisory file lock across the API call and atomic file swap so concurrent processes do not spend the same refresh token.
- Active sessions renew tokens proactively before expiry and reauthenticate automatically.

### Recovering credentials

If renewal fails or a process crashes between sending a refresh request and saving the response, generate a fresh token pair in the cTrader Playground and update both environment variables. The new seed replaces the state file on next connect.

## Session

On reconnect, the session reauthenticates and resubscribes while failing in-flight requests:

- Each client socket reports availability via Nautilus' `SocketControl` (`SocketStateChanged`) and supports `reconnect_socket` on its dedicated endpoint (`SOCKET_ENDPOINT` in [`data/mod.rs`](src/data/mod.rs) and [`execution/mod.rs`](src/execution/mod.rs), keeping data and execution sockets distinct under a shared client ID).
- Frames bind to their connection and never replay across reconnects. Frames rejected before send wait for reauthentication; frames whose write times out or fails mid-write count as sent and resolve via live reconciliation.

## Tick history

cTrader serves `BID` and `ASK` historical ticks separately without volume sizes ([`session/ticks.rs`](src/session/ticks.rs)):

- Paginates backward in windows up to 7 days (`TICK_REQUEST_SPAN`), retaining boundary ticks and failing if a single millisecond fills an entire page.
- Merges into one quote per millisecond carrying forward the opposite side (including a pre-window seed tick); no quote emits until both sides exist. Crossed quotes are dropped; locked quotes are kept.
- Rate-limited to one request every 250 ms without bursting ([`websocket/mod.rs`](src/websocket/mod.rs)). Each request buffers its window and seed ticks in memory.

Quotes receive a synthetic size equal to `min(QUOTE_SIZE, instrument.max_quantity)`:

- In backtests, market orders larger than synthetic quote size fill partially at top of book and the remainder one tick worse.
- Nautilus accumulates quote sizes into bar volume (`Quantity` overflows past `18,446,744,073`), so larger quote sizes reduce the maximum tick count per bar.

## Live quotes

Live quotes derive from cTrader spot events merged by the same millisecond rule:

- Serves quotes only (no external or composite bars; build bars internally from quotes).
- Spot subscriptions confirm only for symbols returned in `subscribedSymbolId`; omitted or rejected symbols log an error and retry on the next connection.
- Failed history requests report errors without writing catalog coverage. Short warmups over closed markets can return empty and leave strategies cold.

## Instruments and account

### Identity and CFDs

Instrument IDs use `<SYMBOL>.<VENUE>` (resolved by symbol name because numeric cTrader symbol IDs vary by server). Known currency-backed symbols decode as Nautilus `Cfd` instruments (`FX` asset class for fiat bases like `EUR`, `Commodity` for metals like `XAU`, `Cryptocurrency` for crypto). Cash and forward index symbols classified under cTrader's index asset classes/categories decode as `AssetClass::Index` `Cfd` instruments with `base_currency: None`. Equities, non-currency commodities, bonds, test symbols, and spread-betting contracts are rejected.

### Margins

Initial and maintenance margins equal `1 / min(account_leverage, first_dynamic_leverage_tier)`. Higher notional tiers at the broker may require more margin than this flat rate models.

Session quote parsing uses definitions loaded at connect, whereas explicit instrument requests fetch fresh symbol definitions and margins from cTrader; reconnect if a broker changes symbol parameters mid-session.

### Account

Accounts must be hedging accounts granted by the token pair with a Nautilus-recognized deposit currency. `CTraderConnection::check_account` validates these preconditions on a lightweight preflight session before building a live node (`src/venues/mod.rs`), rejecting netting/spread-betting accounts, mismatched IDs, and unrenewable tokens.

## Execution client

### Positions

On hedging accounts, orders without a `position_id` open a new position even on the opposite side; specify `position_id` to reduce or close an existing position. Reduce-only orders without `position_id` are denied.

Reconciliation reports each position with its protections and deals. Incomplete deal history marks reports incomplete rather than synthesizing positions, and fills derive exclusively from deals (`requires_authoritative_fills`). Account balance and margin publish at connect and are not refreshed after fills.

### Order types and time in force

Supports `MARKET`, `LIMIT`, `STOP_MARKET`, and supported brackets; unsupported order types and flags are denied, and unsupported time-in-force values fail with `OrderDeniedReason::UnsupportedTimeInForce` (demo observations documented in [`execution/orders.rs`](src/execution/orders.rs)):

- **Pending `LIMIT` / `STOP_MARKET`**: `GTC` or `GTD` only (`DAY`, `FOK`, and `STOP_MARKET` + `IOC` are denied because cTrader silently downgrades pending `IOC`/`FOK` to `GTC`; see `LIMIT` + `IOC` below).
- **`MARKET`**: `GTC`, `IOC`, or `DAY` map to cTrader `MARKET` (immediate execution, unfilled remainder canceled).
- **`LIMIT` + `IOC`**: Maps to zero-slippage `MARKET_RANGE` anchored at the limit price (fills at limit or better, or rejects at execution; note Spotware documents partial fills within range while demo rejected worse fills whole).
- **Denied**: `FOK`, `STOP_MARKET` + `IOC`, `AT_THE_OPEN`, `AT_THE_CLOSE`.

### Brackets

Bracket legs attach as position protections (so legs must be `GTC`). Modifying one protection re-sends the sibling protection because cTrader otherwise drops it.

Verification limits:

- Partial-close protection updates have mock-peer coverage only (unverified on a real venue).
- Absolute protections on market entries worked on demo despite protocol docs stating otherwise; do not rely on this across all brokers.

### Failures

Order command failures map to Nautilus' `CommandFailure` policy ([`execution/failure.rs`](src/execution/failure.rs)):

- **Rejected / denied**: Unsent requests reject (new/close) or deny (modify/cancel). Venue refusals reject new orders and leave existing orders working on failed modify/cancel.
- **Refused at execution**: cTrader reports execution refusals (no price, IOC out of range, LP reject) as cancellations with a rejected deal; zero-fill cancellations translate to `ORDER_REJECTED` carrying `rejectReason` (insufficient funds emits `NOT_ENOUGH_MONEY` pre-execution).
- **Unknown outcome**: Dropped connections mid-write, unanswered requests, rate limits, maintenance, and `UNKNOWN_ERROR` stay in flight until venue events or reconciliation resolve them. Pending protection edits of unknown outcome remain sticky across subsequent sibling amendments.

### Commission

Fill commissions come from each deal's reported charge. Deals omitting a commission field are not booked as zero: report requests covering such a deal fail, and live trade events emit nothing until a later replay or reconciliation supplies the commission. Verify that commission-free accounts explicitly report `0` commission before running live.

## Feature flags

- `test-support`: Exposes `CTraderSession::renew_token`, `CTraderSession::connect_with_spots`, and `CTraderCredential::stored_tokens` for caller-gated live token-renewal tests (`SpotEvents` and `TokenPair` are always public).

## Tests

Offline tests replay scrubbed demo captures (`test_data/`) against a mock cTrader peer under synthetic venue/client names (leaving any real broker name in the crate fails tests):

```sh
cargo test -p ctrader
```

Live token-renewal tests are gated by the caller because they rotate real OAuth tokens across all brokers sharing the credential ([Recovering credentials](#recovering-credentials)).
