# IC Markets

IC Markets is a cTrader broker: a line of `CTRADER_BROKERS` in the [routing table](../mod.rs). Its venue and its clients are named `ICMARKETS`, and its accounts `ICMARKETS-DEMO` and `ICMARKETS-LIVE`. The [cTrader adapter](../../../crates/ctrader/README.md) does the rest: definitions, quotes, the session and the execution client. A live run reading a series other than quotes is refused before anything connects (see [live](../../live/README.md#startup-and-routing)).

See [catalog](../../catalog/README.md) for shared fill semantics and [live](../../live/README.md) for startup, routing, reconciliation and recording.

## Account

Set `IC_ACCOUNT_ID` to the account's ctidTraderAccountId and `IC_ENVIRONMENT` to `demo` or `live`. The app and the token pair are the cTrader login's, shared with every broker (see [credentials](../../../crates/ctrader/README.md#credentials)).

Startup checks the account before it builds the node (see [account](../../../crates/ctrader/README.md#account)). IC accounts are hedging by default.

## Margins and costs

The margin rule is the adapter's (see [margins](../../../crates/ctrader/README.md#margins)). On the demo account the leverage is 1:30, under gold's 1:200 and EUR/USD's 1:1000, giving a margin fraction of 1/30. IC's demo symbols have one tier, which covers every size. Higher tiers elsewhere can require more margin.

Both catalog and live instruments use these margins. IC backtests use leverage 1.

The demo account's commission is IC's Raw charge, 30 USD per million per side, charged in the account's currency: a backtest's `--commission-rate 0.00003`.

## Conversions

For a EUR account trading USD-quoted instruments, list `EURUSD.ICMARKETS` in the strategy's `[trade] conversions`. cTrader's history serves quotes alone, so the live clients load the pair and read its quotes (`venues::rate_series`).

Nautilus' risk engine needs the pair's rate for margin validation and denies orders without it. Until a quote of the pair reaches the cache there is no rate, and a trade is not sent (see [FX conversions](../../live/README.md#fx-conversions)).

## Tests

Offline tests of the clients' wiring are in `src/venues`. Those of the environment, the credential and the rest of the adapter are in [the crate](../../../crates/ctrader/README.md#tests).

The demo tests in `tests/live/` run on the broker `NAUTILUS_CTRADER_RUN` names in the shell, here `ic`, and on its demo account only.

- `ctrader_orders_demo` and `ctrader_restart_demo` place demo-account orders. Verify the account and check it afterwards. The restart test needs the account flat in gold, and its tests run one at a time.
- `ctrader_token_demo` is the renewal test. It rotates the login's real token pair, every broker's, so run it only when prepared to recover the credentials (see [the adapter's tests](../../../crates/ctrader/README.md#tests)).
- Run live-node tests in separate processes (see [live](../../live/README.md#tests)).

```sh
NAUTILUS_CTRADER_RUN=ic cargo test --test live ctrader_demo:: -- --nocapture
NAUTILUS_CTRADER_RUN=ic cargo test --test live ctrader_live_demo:: -- --nocapture
NAUTILUS_CTRADER_RUN=ic cargo test --test live ctrader_conversions_demo:: -- --nocapture
NAUTILUS_CTRADER_RUN=ic cargo test --test live ctrader_orders_demo:: -- --nocapture
NAUTILUS_CTRADER_RUN=ic cargo test --test live ctrader_restart_demo:: -- --test-threads=1 --nocapture
NAUTILUS_CTRADER_RUN=ic cargo test --test live ctrader_token_demo:: -- --nocapture
```
