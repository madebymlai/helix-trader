# Pepperstone

Pepperstone is configured as a cTrader broker entry in `CTRADER_BROKERS` ([routing table](../mod.rs)) using venue/client name `PEPPERSTONE` and accounts `PEPPERSTONE-DEMO` / `PEPPERSTONE-LIVE`. Instrument definitions, quotes, session handling, and execution are provided by the [cTrader adapter](../../../crates/ctrader/README.md).

See [Catalog](../../catalog/README.md) for shared fill semantics and [Live](../../live/README.md) for startup, routing, reconciliation, and recording.

## Account

Set `PEPPERSTONE_ACCOUNT_ID` to your `ctidTraderAccountId` and `PEPPERSTONE_ENVIRONMENT` to `demo` or `live`. App credentials and OAuth tokens are shared across all cTrader brokers under the same login ([cTrader credentials](../../../crates/ctrader/README.md#credentials)); verify in the cTrader Playground that your token grants access to the Pepperstone account.

Startup verifies account type and access before building the live node ([cTrader account checks](../../../crates/ctrader/README.md#account)).

## Margins and costs

### Margins

The maintained account is *Pepperstone - Europe* demo (USD, 1:30 leverage). Margins follow the [cTrader adapter rule](../../../crates/ctrader/README.md#margins):

- **Gold (`XAUUSD`)**: 1:20 tier leverage -> `1/20` margin; max order size (and synthetic quote size) is `5,000 oz`.
- **`EURUSD`**: 1:30 account leverage -> `1/30` margin.
- Higher-tier sizes can require additional margin.

Both catalog and live definitions carry these margins, and backtests run at 1x leverage.

### Commissions

Pepperstone Razor charges per lot per side in account currency, rounded to cents:

- **Gold**: `3.50 USD` per 100 oz lot (`--commission-per-quantity "0.035 USD"`; 1 oz fills observed at `0.04 USD` on demo).
- **`EURUSD`**: `3.00 USD` per 100,000 EUR lot (`--commission-per-quantity "0.00003 USD"`).

Backtest per-quantity charges round per fill using half-to-even cent rounding (for example, `0.10 USD` on 3 oz of gold). Exact broker half-cent tie-breaking is not pinned (demo tests bound 1 oz between `0.03` and `0.04 USD`).

## Tests

Demo integration tests in `tests/live/` target Pepperstone when `NAUTILUS_CTRADER_RUN=pepperstone` (demo accounts only; run one module per process):

- `ctrader_orders_demo` and `ctrader_restart_demo` place demo orders (`ctrader_restart_demo` requires the account to be flat in gold and single-threaded).
- Token renewal (`ctrader_token_demo`) is covered at the adapter level and does not need re-running per broker ([cTrader tests](../../../crates/ctrader/README.md#tests)).

```sh
NAUTILUS_CTRADER_RUN=pepperstone cargo test --test live ctrader_demo:: -- --nocapture
NAUTILUS_CTRADER_RUN=pepperstone cargo test --test live ctrader_live_demo:: -- --nocapture
NAUTILUS_CTRADER_RUN=pepperstone cargo test --test live ctrader_conversions_demo:: -- --nocapture
NAUTILUS_CTRADER_RUN=pepperstone cargo test --test live ctrader_orders_demo:: -- --nocapture
NAUTILUS_CTRADER_RUN=pepperstone cargo test --test live ctrader_restart_demo:: -- --test-threads=1 --nocapture
```
