<!-- markdownlint-disable-next-line MD041 -->
<p align="center">
  <img src="docs/assets/banner.svg" alt="helix trader" width="100%">
</p>

# Helix trader

A systematic trading system in Rust built on [NautilusTrader](https://github.com/nautechsystems/nautilus_trader). The same strategy type runs in backtest, paper and live on Interactive Brokers, OKX, and IC Markets and Pepperstone (cTrader hedging accounts), and can read London Strategic Edge's market data, which trades nothing.

## Quick start

The build requires Rust (minimum in [Cargo.toml](Cargo.toml)), clang, cmake, mold and protoc; the linker is set in [.cargo/config.toml](.cargo/config.toml). Running live also needs Docker or Podman for IB Gateway and the live cache: see [live](src/live/README.md).

The maintained example uses IC Markets. Follow the [IC Markets setup](src/venues/ic/README.md) and create `.env` from [.env.example](.env.example) before filling its catalog.

```sh
cargo build --release
target/release/helix-trader fill-catalog ema --config config/ema.toml \
  --start 2026-01-01 --end 2026-10-01
target/release/helix-trader backtest ema --config config/ema.toml \
  --start 2026-02-01 --end 2026-10-01 \
  --commission-rate 0.00003 --balance "10000 USD"
```

The strategy config is the universe shared by `fill-catalog`, `backtest`, `live` and `train`, so check its venue requirements when changing instruments. Each command's `--help` lists what it does and its options.

Live trading can place real orders. Before running `live`, follow [live setup and the relevant venue guide](src/live/README.md), including account mode and credentials, and start on a demo account.

## Tests

Run `cargo test` for the unit tests and the integration tests that run a strategy, such as the golden rows. What a test must prove, and where it goes, is in [testing](docs/testing.md).

After changing a strategy, also run its unit tests, which `strategy-tests` enables (see [testing](docs/testing.md)):

```sh
cargo test --features strategy-tests --lib strategy::<name>::
```

Lint with `cargo clippy --all-targets --all-features`; `--all-features` is for clippy only.

Real-venue live tests are gated by `NAUTILUS_IB_RUN=1`, `NAUTILUS_OKX_RUN=1`, `NAUTILUS_CTRADER_RUN=ic` or `pepperstone`, or `NAUTILUS_LSE_RUN=1`. They can place orders or rotate tokens, so read the [live](src/live/README.md) and venue documentation first. Run one live module per process (see [testing](docs/testing.md)), for example:

```sh
NAUTILUS_CTRADER_RUN=ic cargo test --test live ctrader_demo:: -- --nocapture
```

## Documentation

- [Architecture](docs/architecture.md): design and process constraints.
- [Testing](docs/testing.md): the test seams, where expected values come from, and the live tests.
- [Documenting code](docs/documenting-code.md): comments, doc comments and their Rustdoc sections.
- [Releases](docs/releases.md): how release notes are kept.
- [Catalog](src/catalog/README.md): catalog filling.
- [Strategy](src/strategy/README.md): strategy authoring and configuration.
- [Model](src/model/README.md): model strategy internals.
- [Option series](src/option_series/README.md): option series sets and their fill.
- [Backtest](src/backtest/README.md): replay, costs and limitations.
- [Live](src/live/README.md): node operations.
- [Rolls](src/rolls/README.md): futures calendar and continuous bars.
- Venues, each with its history, live data and account setup: [IB](src/venues/ib/README.md), [IC Markets](src/venues/ic/README.md), [Pepperstone](src/venues/pepperstone/README.md), [OKX](src/venues/okx/README.md), [LSE](src/venues/lse/README.md), [Databento](src/venues/databento/README.md).
- Adapter crates: [cTrader](crates/ctrader/README.md), under IC Markets and Pepperstone; [LSE](crates/lse/README.md), a data client only.

## Disclaimer

A personal research project, not financial advice. Trading carries risk of loss; run live only what you have backtested and paper traded.
