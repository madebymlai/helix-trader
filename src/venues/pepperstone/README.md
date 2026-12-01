# Pepperstone

Pepperstone is a cTrader broker: a line of `CTRADER_BROKERS` in the [routing table](../mod.rs). Its venue and its clients are named `PEPPERSTONE`, and its accounts `PEPPERSTONE-DEMO` and `PEPPERSTONE-LIVE`. The [cTrader adapter](../../../crates/ctrader/README.md) does the rest: definitions, quotes, the session and the execution client.

See [catalog](../../catalog/README.md) for shared fill semantics and [live](../../live/README.md) for startup, routing, reconciliation and recording.

## Account

Set `PEPPERSTONE_ACCOUNT_ID` to the account's ctidTraderAccountId and `PEPPERSTONE_ENVIRONMENT` to `demo` or `live`. The app and the token pair are the cTrader login's, shared with every broker (see [credentials](../../../crates/ctrader/README.md#credentials)). The token must grant the account: the app's Playground lists what it grants, and the broker of each.

Startup checks the account before it builds the node (see [account](../../../crates/ctrader/README.md#account)).

## Margins and costs

### Margins

The maintained account is the *Pepperstone - Europe* demo, in USD at 1:30. The margin rule is the adapter's (see [margins](../../../crates/ctrader/README.md#margins)):

- Gold has leverage 1:20 (its tier, under the account's), so its margin is 1/20.
- EUR/USD has leverage 1:30, so its margin is 1/30.
- Higher tiers can require more margin.

Both catalog and live instruments use these margins. Backtests use leverage 1.

Gold's maximum order, and so its synthetic quote size, is 5,000 oz.

### Commissions

The account charges per lot per side, in the account's currency, rounded to its cents:

- 3.5 USD on gold, a lot being 100 oz, so a side of 1 oz costs 0.04 USD (as observed on demo).
- 3 USD on EUR/USD, a lot being 100,000 EUR.

A backtest charges them with `--commission-per-quantity`, the amount on each unit of a fill's quantity: `0.035 USD` on gold, an ounce a unit, and `0.00003 USD` on EUR/USD, a euro a unit. Each fill's charge is rounded to the cent as Nautilus rounds money, a half cent to the even cent (0.10 USD on 3 oz of gold).

The demo test bounds a side of 1 oz between 0.03 and 0.04 USD, so how the account rounds a half cent is not checked.

## Tests

The demo tests in `tests/live/` run on the broker `NAUTILUS_CTRADER_RUN` names in the shell, here `pepperstone`, and on its demo account only.

- `ctrader_orders_demo` and `ctrader_restart_demo` place demo-account orders. Verify the account and check it afterwards. The restart test needs the account flat in gold, and its tests run one at a time.
- The renewal test, which rotates the login's real token pair, is the adapter's and needs no second run here (see [the adapter's tests](../../../crates/ctrader/README.md#tests)).
- Run live-node tests in separate processes (see [live](../../live/README.md#tests)).

```sh
NAUTILUS_CTRADER_RUN=pepperstone cargo test --test live ctrader_demo:: -- --nocapture
NAUTILUS_CTRADER_RUN=pepperstone cargo test --test live ctrader_live_demo:: -- --nocapture
NAUTILUS_CTRADER_RUN=pepperstone cargo test --test live ctrader_conversions_demo:: -- --nocapture
NAUTILUS_CTRADER_RUN=pepperstone cargo test --test live ctrader_orders_demo:: -- --nocapture
NAUTILUS_CTRADER_RUN=pepperstone cargo test --test live ctrader_restart_demo:: -- --test-threads=1 --nocapture
```
