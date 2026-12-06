<!-- markdownlint-disable-next-line MD041 -->
<p align="center">
  <img src="docs/assets/banner.svg" alt="helix trader" width="100%">
</p>

# Helix Trader

**From raw market data to live orders in pure Rust, powered by [NautilusTrader](https://github.com/nautechsystems/nautilus_trader).**

NautilusTrader gives you a fast event-driven engine, simulator, and portfolio accounting. Turning that engine into a working trading desk still means rebuilding the same hard plumbing every time: historical catalog fills, futures rolls, option chains, walk-forward ML without lookahead, cross-venue routing, risk sizing, and live state reconciliation.

Helix Trader is that layer. One TOML config defines your instruments, feeds, costs, risk budget, and model schedule, and four commands take a strategy from data collection to live execution in one Rust binary, keeping strategy code focused on trading logic.

## What Helix solves

- **Same code from research to live**: Backtests and live trading run the exact same strategy, bars, warmup, FX conversions, and broker position modes (netting or hedging), eliminating the rewrite and drift between what you test and what you trade.
- **ML trained on net trade P&L**: Models train on simulated trades after spread, commission, latency, and exact exits rather than raw price moves. Walk-forward fits purge overlapping trades, calibrate predictions into expected R, support meta-labeling, and retrain live on schedule without pausing execution.
- **Data feeds decoupled from brokers**: Stream institutional historical and live market data from dedicated feeds while executing through your broker across futures, options, equities, FX, and crypto, with no changes to strategy code.
- **Futures rolls and option chains handled natively**: Build on futures roots and multi-expiry option chains directly. Helix tracks roll calendars, rotates active strikes as contracts list and expire, and keeps underlyings priced across historical fills, backtests, and live runs.
- **Live sessions built to fail safe**: Startup checks reject unsupported feeds and misconfigured accounts before orders can fire, restarts reconcile open orders and positions, and live feeds record back to your catalog for future backtests and retrains.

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
