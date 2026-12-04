<!-- markdownlint-disable-next-line MD041 -->
<p align="center">
  <img src="docs/assets/banner.svg" alt="helix trader" width="100%">
</p>

# Helix Trader

Helix Trader is a systematic trading system written in Rust on top of [NautilusTrader](https://github.com/nautechsystems/nautilus_trader). The same strategy code runs in backtest, paper, and live modes across Interactive Brokers, OKX, IC Markets, and Pepperstone (cTrader hedging accounts), with read-only market data support for London Strategic Edge (LSE).

## Quick start

### Prerequisites

- **Build tools**: Rust (minimum version in [Cargo.toml](Cargo.toml)), `clang`, `cmake`, `mold`, and `protoc`. Linker settings live in [.cargo/config.toml](.cargo/config.toml).
- **Live runtime**: Docker or Podman for IB Gateway and the Redis live cache. See [Live](src/live/README.md).

### Run the example

The maintained example runs on IC Markets. Complete the [IC Markets setup](src/venues/ic/README.md) and create `.env` from [.env.example](.env.example) before filling the catalog.

```sh
cargo build --release
target/release/helix-trader fill-catalog ema --config config/ema.toml \
  --start 2026-01-01 --end 2026-10-01
target/release/helix-trader backtest ema --config config/ema.toml \
  --start 2026-02-01 --end 2026-10-01 \
  --commission-rate 0.00003 --balance "10000 USD"
```

The strategy TOML config defines the instrument universe for `fill-catalog`, `backtest`, `live`, and `train`. Check the relevant venue guide when changing instruments, and run `<command> --help` for full CLI flags.

Live trading can place real orders. Before running `live`, review [Live](src/live/README.md) and the venue guide for account mode and credential requirements, and validate on a paper or demo account first.

## Tests

Run `cargo test` for unit tests and integration tests (including golden dataset rows). See [Testing](docs/testing.md) for test layers, fixtures, and conventions.

After modifying a strategy, run its strategy-gated unit tests:

```sh
cargo test --features strategy-tests --lib strategy::<name>::
```

Run Clippy with `cargo clippy --all-targets --all-features` (`--all-features` is for linting only).

Real-venue live tests are gated by environment variables: `NAUTILUS_IB_RUN=1`, `NAUTILUS_OKX_RUN=1`, `NAUTILUS_CTRADER_RUN=ic` or `pepperstone`, and `NAUTILUS_LSE_RUN=1`. These tests can place orders or rotate live OAuth tokens, so read [Live](src/live/README.md) and the target venue guide first. Run one live test module per process (see [Testing](docs/testing.md)):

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
