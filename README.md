<!-- markdownlint-disable-next-line MD041 -->
<p align="center">
  <img src="docs/assets/banner.svg" alt="helix trader" width="100%">
</p>

## Introduction

Helix Trader is a pure-Rust trading system built on [NautilusTrader](https://github.com/nautechsystems/nautilus_trader) for multi-asset, multi-venue strategies.

Data collection, model training, out-of-sample backtesting, and live execution run from a single strategy implementation and configuration. Bar construction, warmup, risk sizing, currency conversion, and venue account semantics stay aligned between simulation and live runs, reducing deployment divergence while keeping strategy code focused on trading logic.

Model-driven strategies learn from full trade simulations, capturing spread, commissions, latency, and exit behavior in risk-normalized returns. Models train walk-forward with out-of-fold calibration and refresh on schedule during live runs without interrupting execution.

Helix decouples market data from order execution per venue, pairing dedicated historical and live feeds with execution brokers without changing strategy code. Contract lifecycles such as futures rolls and rotating option chains stay consistent across historical fills, backtests, and live sessions.

Live sessions validate feeds, instruments, and account configuration before connecting so errors surface at startup. Open orders and positions reconcile across restarts, and incoming live data records back into the local catalog for future research and retraining.

## Quick start

### Prerequisites

- **Build tools**: Rust (minimum version in [Cargo.toml](Cargo.toml)), `clang`, `cmake`, `mold`, and `protoc` (linker settings in [.cargo/config.toml](.cargo/config.toml)).
- **Live runtime**: Docker or Podman for IB Gateway and the Redis execution cache ([Live](src/live/README.md)).

### Build and run

Helix ships minimal reference examples covering rule-based (`ema`) and model-driven (`model_ema`) strategies ([Example strategies](src/strategy/examples/README.md)). Complete the [IC Markets setup](src/venues/ic/README.md), create `.env` from [.env.example](.env.example), and build the binary:

```sh
cargo build --release
```

Four commands take a strategy from historical data to live execution (rule-based strategies skip `train`):

```sh
# 1. Pull required instrument definitions and historical series into a catalog
target/release/helix-trader fill-catalog model_ema \
  --config config/model_ema.toml --start 2026-01-01 --end 2026-10-01

# 2. (Model strategies) Build datasets and publish walk-forward models
target/release/helix-trader train model_ema \
  --config config/model_ema.toml --from 2026-03-01 --to 2026-10-01

# 3. Replay out of sample with explicit fees, balance, and optional latency
target/release/helix-trader backtest model_ema \
  --config config/model_ema.toml --start 2026-03-01 --end 2026-10-01 \
  --commission-rate 0.00003 --balance "100000 USD"

# 4. Run paper/demo or live with warmup, reconciliation, recording, and retrains
target/release/helix-trader live model_ema --config config/model_ema.toml
```

Run `helix-trader <command> --help` for full CLI options. Live trading can place real orders; review [Live](src/live/README.md) and the target venue guide for account mode and credential setup, and run reference examples on paper or demo accounts only.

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
- [Documentation](docs/documentation.md): README writing, comments, doc comments, and Rustdoc conventions.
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
