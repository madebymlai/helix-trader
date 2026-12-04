# IC Markets

IC Markets is configured as a cTrader broker entry in `CTRADER_BROKERS` ([routing table](../mod.rs)) using venue/client name `ICMARKETS` and accounts `ICMARKETS-DEMO` / `ICMARKETS-LIVE`. Instrument definitions, quotes, session handling, and execution are provided by the [cTrader adapter](../../../crates/ctrader/README.md). Live runs subscribing to any series other than quotes fail preflight ([Live startup](../../live/README.md#startup-and-routing)).

See [Catalog](../../catalog/README.md) for shared fill semantics and [Live](../../live/README.md) for startup, routing, reconciliation, and recording.

## Account

Set `IC_ACCOUNT_ID` to your `ctidTraderAccountId` and `IC_ENVIRONMENT` to `demo` or `live`. App credentials and OAuth tokens are shared across all cTrader brokers under the same login ([cTrader credentials](../../../crates/ctrader/README.md#credentials)).

Startup verifies account type and access before building the live node ([cTrader account checks](../../../crates/ctrader/README.md#account)). IC Markets accounts default to hedging mode.

## Margins and costs

Margins follow the [cTrader adapter rule](../../../crates/ctrader/README.md#margins) (inverse of the lower of account leverage and the symbol's first dynamic-leverage tier). On the demo account (1:30 leverage, below gold's 1:200 and EUR/USD's 1:1000), margin is `1/30` across a single tier; higher-tier accounts may require more margin. Both catalog and live instruments store these margins, and backtests run at 1x leverage.

The demo account uses IC Markets' Raw Spread commission: `30 USD` per million notional per side in account currency (`--commission-rate 0.00003` in backtests).

## Conversions

For a EUR account trading USD-quoted instruments, add `EURUSD.ICMARKETS` to `[trade].conversions`. Because cTrader serves quotes only, Helix loads and subscribes to pair quotes automatically (`venues::rate_series`). Nautilus requires a cached FX rate for margin validation and sizing; trades are skipped until the first quote arrives ([Live FX conversions](../../live/README.md#fx-conversions)).

## Tests

Offline wiring tests live in `src/venues`, and adapter tests live in [crates/ctrader](../../../crates/ctrader/README.md#tests).

Demo integration tests in `tests/live/` target IC Markets when `NAUTILUS_CTRADER_RUN=ic` (demo accounts only; run one module per process):

- `ctrader_orders_demo` and `ctrader_restart_demo` place demo orders (`ctrader_restart_demo` requires the account to be flat in gold and single-threaded).
- `ctrader_token_demo` rotates the shared live cTrader OAuth token pair across all brokers; run it only when prepared to manage or recover credentials ([cTrader credentials](../../../crates/ctrader/README.md#recovering-credentials)).

```sh
NAUTILUS_CTRADER_RUN=ic cargo test --test live ctrader_demo:: -- --nocapture
NAUTILUS_CTRADER_RUN=ic cargo test --test live ctrader_live_demo:: -- --nocapture
NAUTILUS_CTRADER_RUN=ic cargo test --test live ctrader_conversions_demo:: -- --nocapture
NAUTILUS_CTRADER_RUN=ic cargo test --test live ctrader_orders_demo:: -- --nocapture
NAUTILUS_CTRADER_RUN=ic cargo test --test live ctrader_restart_demo:: -- --test-threads=1 --nocapture
NAUTILUS_CTRADER_RUN=ic cargo test --test live ctrader_token_demo:: -- --nocapture
```
