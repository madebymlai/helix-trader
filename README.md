<!-- markdownlint-disable-next-line MD041 -->
<p align="center">
  <img src="docs/assets/banner.svg" alt="helix trader" width="100%">
</p>

## Introduction

Helix Trader is a pure-Rust trading system built on [NautilusTrader](https://github.com/nautechsystems/nautilus_trader) for multi-asset, multi-venue strategies.

Historical data collection, walk-forward model training, out-of-sample backtesting, and live execution run from a single strategy implementation and configuration. Bar construction, warmup windows, risk sizing, FX conversions, and broker position modes (netting or hedging) stay aligned between simulation and live sessions, reducing deployment divergence while keeping strategy code focused on trading logic.

Model strategies train on full trade simulations. Each label records realized net R after spread, commissions, latency, and exact bracket or time exits. Walk-forward fits purge overlapping trades, calibrate predictions out of fold into expected R, support optional meta-labeling to filter setups, and retrain on schedule during live runs without interrupting active trading.

Helix decouples market data from order execution per venue, pairing institutional historical and live feeds with execution brokers across futures, options, equities, FX, and crypto without changing strategy code. Futures roll calendars and multi-expiry option chains rotate active contracts and strikes automatically while keeping underlying prices current across historical fills, backtests, and live sessions.

Live runs validate stream capabilities, instruments, and account currency paths before connecting so strategies fail fast on misconfiguration. Open orders and positions reconcile across restarts, and incoming live feeds record back into the local catalog for future backtests and retrains.

## The workflow

```sh
# 1. Pull required instrument definitions and historical series into a local catalog
helix-trader fill-catalog <strategy> --config <config.toml> --start ... --end ...

# 2. (Model strategies) Build fingerprinted datasets and publish walk-forward models
helix-trader train <strategy> --config <config.toml> --from ... --to ...

# 3. Replay out of sample with explicit fees, balance, and optional latency
helix-trader backtest <strategy> --config <config.toml> --start ... --end ...

# 4. Run paper or live with warmup, Redis reconciliation, recording, and retrains
helix-trader live <strategy> --config <config.toml>
```

## Quick start

### Prerequisites

- **Build tools**: Rust (minimum version in [Cargo.toml](Cargo.toml)), `clang`, `cmake`, `mold`, and `protoc` (linker settings in [.cargo/config.toml](.cargo/config.toml)).
- **Live runtime**: Docker or Podman for IB Gateway and the Redis execution cache ([Live](src/live/README.md)).

### Run an example

Helix ships minimal reference examples covering rule-based and model-driven strategies ([Example strategies](src/strategy/examples/README.md)).

To run the maintained IC Markets example, complete the [IC Markets setup](src/venues/ic/README.md), create `.env` from [.env.example](.env.example), and run:

```sh
cargo build --release
target/release/helix-trader fill-catalog ema --config config/ema.toml \
  --start 2026-01-01 --end 2026-10-01
target/release/helix-trader backtest ema --config config/ema.toml \
  --start 2026-02-01 --end 2026-10-01 \
  --commission-rate 0.00003 --balance "10000 USD"
```

Run `helix-trader <command> --help` for full CLI options.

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
