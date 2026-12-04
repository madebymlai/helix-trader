<!-- markdownlint-disable-next-line MD041 -->
<p align="center">
  <img src="docs/assets/banner.svg" alt="helix trader" width="100%">
</p>

# Helix Trader

A config-driven systematic trading and machine learning harness in Rust, built natively on [NautilusTrader](https://github.com/nautechsystems/nautilus_trader).

Nautilus provides the event-driven engine, simulator, and portfolio accounting. Helix turns it into an end-to-end trading system where a single strategy configuration drives historical data fills, model training, backtesting, and live execution across venues.

## Why Helix

- **Config-driven workflow**: Declare instruments, market data, risk settings, and model configuration once in TOML. `fill-catalog`, `train`, `backtest`, and `live` derive their requirements from that config, keeping venue and plumbing boilerplate out of strategy code.
- **Native walk-forward ML**: Build deterministic datasets on the same matching engine that executes backtests, train and calibrate models out of fold, score predictions out of sample, and run live retraining without maintaining a separate research stack.
- **Composable multi-venue routing**: Mix definition providers, historical feeds, live streams, and execution brokers per venue, extended with standalone Rust Nautilus adapters in [`crates/`](crates/).
- **Built-in market plumbing**: Futures roll schedules, dynamic option series, risk-based sizing with FX conversions, live execution reconciliation, and crash-safe market data recording.

## Quick start

### Prerequisites

- **Build tools**: Rust (minimum version in [Cargo.toml](Cargo.toml)), `clang`, `cmake`, `mold`, and `protoc` (linker settings in [.cargo/config.toml](.cargo/config.toml)).
- **Live runtime**: Docker or Podman for IB Gateway and the Redis execution cache ([Live](src/live/README.md)).

### Run an example

Helix ships minimal reference examples covering plain and model strategies ([Example strategies](src/strategy/examples/README.md)).

To run the maintained IC Markets example, complete the [IC Markets setup](src/venues/ic/README.md), create `.env` from [.env.example](.env.example), and run:

```sh
cargo build --release

# 1. Fill the catalog for the strategy config
target/release/helix-trader fill-catalog ema --config config/ema.toml \
  --start 2026-01-01 --end 2026-10-01

# 2. Run a backtest with explicit fees and starting balance
target/release/helix-trader backtest ema --config config/ema.toml \
  --start 2026-02-01 --end 2026-10-01 \
  --commission-rate 0.00003 --balance "10000 USD"
```

For model strategies (such as [`config/model_ema.toml`](config/model_ema.toml)), run `train` before `backtest`:

```sh
target/release/helix-trader train model_ema --config config/model_ema.toml \
  --from 2026-02-01 --to 2026-10-01
```

Run `helix-trader <command> --help` for full options.

Live trading can place real orders. Before running `live`, review [Live](src/live/README.md) and the target venue guide for account mode and credential setup, and validate on a paper or demo account first.

## Tests

Run `cargo test` for unit and integration tests (including golden dataset rows). See [Testing](docs/testing.md) for test layers, fixtures, and conventions.

After modifying a strategy, run its strategy-gated unit tests:

```sh
cargo test --features strategy-tests --lib strategy::<name>::
```

Lint with `cargo clippy --all-targets --all-features` (`--all-features` is for linting only).

Real-venue live tests are gated by environment variables (`NAUTILUS_IB_RUN=1`, `NAUTILUS_OKX_RUN=1`, `NAUTILUS_CTRADER_RUN=ic` or `pepperstone`, `NAUTILUS_LSE_RUN=1`). They can place orders or rotate live OAuth tokens, so read [Live](src/live/README.md) and the venue guide first. Run one live test module per process ([Testing](docs/testing.md)):

```sh
NAUTILUS_CTRADER_RUN=ic cargo test --test live ctrader_demo:: -- --nocapture
```

## Documentation

### Core guides

- [Architecture](docs/architecture.md): Design rules, Nautilus integration, and process constraints.
- [Testing](docs/testing.md): Test layers, fixtures, and live test isolation.
- [Documenting code](docs/documenting-code.md): Comments, doc comments, and Rustdoc sections.
- [Releases](docs/releases.md): Release notes and publishing workflow.

### Modules

- [Catalog](src/catalog/README.md): Historical fills, preflight checks, and instrument identity.
- [Strategy](src/strategy/README.md): Strategy authoring, config, sizing, bars, and warmup.
- [Model](src/model/README.md): Model strategies, datasets, learners, calibration, meta-labeling, and stores.
- [Option series](src/option_series/README.md): Option series definitions, contract sets, rotation, and live chains.
- [Backtest](src/backtest/README.md): Replay semantics, fill models, costs, reports, and trades output.
- [Live](src/live/README.md): Live node lifecycle, routing, Redis reconciliation, recording, and retraining.
- [Rolls](src/rolls/README.md): Futures roll calendar, contract transitions, and continuous bars.

### Venues and adapters

- **Venues**: [IB](src/venues/ib/README.md), [IC Markets](src/venues/ic/README.md), [Pepperstone](src/venues/pepperstone/README.md), [OKX](src/venues/okx/README.md), [LSE](src/venues/lse/README.md), [Databento](src/venues/databento/README.md).
- **Adapter crates**: [cTrader](crates/ctrader/README.md) (shared by IC Markets and Pepperstone) and [LSE](crates/lse/README.md) (data-only client).

## Disclaimer

This is a personal research project and not financial advice. Trading involves risk of loss; deploy live only what you have thoroughly backtested and paper traded.
