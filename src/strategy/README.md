# Writing a strategy

Every strategy implements Nautilus' `Strategy` trait. Backtest, live, and CLI code are generic over `Strategy`, and one process runs one strategy.

The [example strategies](examples/README.md) demonstrate API mechanics only; read their disclaimer before running them or interpreting their outputs:

- **Plain strategy**: [`examples/ema/`](examples/ema/) and [`config/ema.toml`](../../config/ema.toml).
- **Model strategy**: [`examples/model_ema/`](examples/model_ema/) and [`config/model_ema.toml`](../../config/model_ema.toml).
- **Model with event filter**: [`examples/model_cross/`](examples/model_cross/) and [`config/model_cross.toml`](../../config/model_cross.toml).
- **Model with option series**: [`examples/model_option_flow/`](examples/model_option_flow/) and [`config/model_option_flow.toml`](../../config/model_option_flow.toml).

## Authoring

For model strategies (levels, features, labels, learners, calibration, stores, meta-labeling), read the [model guide](../model/README.md) first. See [Backtest](../backtest/README.md) for replay semantics and [Live](../live/README.md) for node operations.

1. **Create the strategy folder**: Put private strategies in `src/strategy/<name>/` and committed examples in `src/strategy/examples/<name>/`. Define a `Part` for strategy-specific config and validation (implementing `Part::features` when `TAKES_MODEL = true`), a constructor, thin Nautilus wiring, and pure decision logic. `Part::reads` must return the exact set of series the strategy subscribes to and feeds into indicators.
2. **Manage indicator state**: Keep indicator state in at least one Nautilus `ActorIndicator` fed through `Warmup::feeding` (do not register it with Nautilus' built-in strategy indicator registry):
   - Forward every bar from `on_bar` to `Warmup::on_bar` so live bars queue until warmup finishes (see [Warmup](#warmup)).
   - Gate plain strategy decisions on `!Warmup::is_warming()` and indicator initialization directly. Model strategies let `ModelHandle` gate decisions on their own features and target.
   - Keep decisions pure: no I/O, no lookahead, read timestamps from the strategy clock rather than system time, and seed randomness from config.
3. **Wire runtime helpers**: For model strategies, `ModelHandle` owns warmup, subscriptions, and rollers, and `model_data_hooks!` generates the data callbacks:
   - **Warmup**: Construct `Warmup` from `DataRequirements`, attach indicators, and forward historical responses.
   - **Subscriptions**: Use `subscriptions::Subscriptions` (`Subscriptions::live` for live nodes, matching `Warmup::live`), starting it from `on_start` with the timestamp returned by `Warmup::start`. Model subscriptions automatically include target ATR bars.
   - **Rollers**: If reading ticks or custom series on a futures root, attach `rolls::Roller` (`Roller::live` / `Roller::replayed` for ticks; `Roller::custom_roots` for custom series), start it at the same timestamp as subscriptions, and forward its transitions from `on_time_event` to `Subscriptions::roll` ([Rolls](../rolls/README.md#roller-and-subscriptions)).
   - **Orders**: Submit risk-sized trades through `strategy::orders::Trade` (see [Orders and positions](#orders-and-positions)), reject inverse instruments with `orders::refuse_inverse`, forward time events to `orders::on_time_event`, and call `orders::arm_open_trades` on start. Strategies with `Part::SIZES_BY_RISK = false` size orders directly via Nautilus' API.
   - **Lifecycle order**: `nautilus_strategy!` invokes `Strategy::on_start` first (reactivating GTD timers when `manage_gtd_expiry` is enabled), then `DataActor::on_start`, where strategy startup belongs.
4. **Export registration**: Implement `strategy::Runnable` (`Runnable::new` takes `StandardConfig<Self::Params>` and `strategy::Mode`; plain strategies reject `Mode::Dataset`) and export `pub fn visit<V: Visitor>(visitor: V) -> V::Output` from `mod.rs`, calling `visitor.visit::<S>()`. `build.rs` automatically discovers every `src/strategy/<name>/mod.rs` and `src/strategy/examples/<name>/mod.rs` as module `strategy::<name>` and CLI subcommand `<name>` (duplicate folder names fail the build). Plain strategies reject `train`.
5. **Test**: Unit-test pure decision logic and config validation, then verify wiring with a fixture backtest.

### Private strategies and formatting

Add private strategy folders to `.git/info/exclude` (`/src/strategy/<name>/`) rather than `.gitignore` so no tracked file references them. Checkouts without the folder build cleanly without the strategy.

Because `cargo fmt` does not traverse `build.rs`-generated `include!` files, run `rustfmt $(find src/strategy -name mod.rs)` after `cargo fmt`.

## Configuration and series

### Ownership and validation

`StandardConfig::load` parses and validates the strategy TOML before any node starts:

- `StandardConfig` owns `[base]`, `[data]`, `[indicators]`, `[trade]`, and (for model strategies) `[model]`, `[model.primary]`, and `[model.meta]` ([Levels and labels](../model/README.md#levels-and-labels)).
- `Part` owns top-level strategy fields, instrument count, model/risk-sizing flags, defaults, declared indicators, optional `Part::features`, and custom validation rules. `StandardConfig::blueprint` derives `Option<ModelBlueprint>` from `Part::TAKES_MODEL` and `Part::features`.
- Unknown TOML keys are rejected (except extra keys inside Nautilus' `bar_spec` deserializer). Parsing fails on the first syntax error; validation collects all rule violations.

`[base]` automatically appends `[trade].instruments` to its external order claims (leaving conversion pairs and feature-only instruments unclaimed). Return these claims from `Strategy::external_order_instrument_ids` (Nautilus defaults to none) so live startup registers them ([Live claims](../live/README.md#external-order-claims)).

### Series

`[data].series` must match `Part::reads` exactly: missing, extra, and duplicate series (including custom series) fail validation. Always consume `data_requirements()` rather than re-parsing config.

If no declared series prices a traded instrument (bars, quotes, or trades), `DataRequirements` automatically adds that instrument's quotes for execution pricing without requiring them in `[data].series`. Book depth, deltas, or custom data alone cannot price Nautilus market orders.

### Indicators

Declare indicator names and argument types in `Part::INDICATORS`, instantiate them from `config.indicators`, and reject undeclared tables. Model strategies declare features the same way and pass tables to `FeatureSetBuilder` without marking roles in TOML ([Model features](../model/README.md#features-and-data)). Argument types must implement `Deserialize` and `Serialize` because feature arguments enter the dataset fingerprint.

### Trade sizing

`[trade].instruments` lists instrument IDs only (`trade_size` is rejected in favor of `[trade].risk`). `[trade].risk` specifies per-trade risk as a percentage string between `0%` and `100%` exclusive (for example, `"0.5%"`).

Strategies that do not size by risk (such as target-weight rebalancers) set `Part::SIZES_BY_RISK = false`:

- `[trade].risk` and `[trade].conversions` are rejected as unknown keys, and `config.stake()` panics.
- Orders are sized and submitted directly via Nautilus' API (`portfolio().equity`, `cache()`, `order().market`, `submit_order`).

Model strategies must keep `SIZES_BY_RISK = true` because models are trained at a reference stake.

### Bars and ticks

- **Bars**: Strategy bars are time-aggregated `INTERNAL` bars. Specifying `from` builds composite bars from `EXTERNAL` source bars (`INTERNAL` source bars are rejected because live warmup cannot request them).
- **Ticks and books**: Supported tick series are quotes, trades, book depth, and book deltas. Custom data is configured separately below.
- **Book formats**: Each venue delivers books in its native live format (`venues::book_format`, `BookFormat` in [`../venues/mod.rs`](../venues/mod.rs)) in both backtest and live: LSE deltas are L3 MBO, OKX and IB deltas are L2 MBP, IB serves no depth snapshots, and cTrader serves no book. Delta features are therefore venue-specific.

### Custom series

Custom series declare a registered Nautilus custom data type in `[data].series` (`CustomSeries`):

```toml
{ data = "Custom:LseRow", identifier = "US10Y", metadata = { source = "bond_yields", symbol = "US10Y" } }
{ data = "Custom:DatabentoImbalance", identifier = "GCZ26.XCEC" }
```

- **No instrument**: Custom entries create no instrument definition or instrument request.
- **Identifier**: Required, user-chosen key used for catalog storage (`data/custom/<type_name>/<identifier>`) and message bus routing. Match the stored identifier when reading pre-populated data.
- **Rolling identifiers**: An identifier matching a roll calendar root (`GC.XCEC`) rolls across dated contracts automatically ([Rolls](../rolls/README.md)). Store non-rolling data under a distinct identifier.
- **Routing**: Types registered in `venues::CustomRow` (such as `LseRow`; see [LSE reference rows](../../crates/lse/README.md#reference-rows)) use their row's history and live sources. Types without a history source are treated as externally populated catalog data.

Config loading validates custom series in [`standard.rs`](standard.rs), rejecting:

- Empty, whitespace-only, slash-only, or backslash-containing identifiers (backslashes split catalog paths on write but not read).
- `identifier` or `metadata` on tick or bar series.
- Two entries of the same type colliding on the same catalog directory (e.g., `US/10Y` and `US10Y`).
- A dated contract listed alongside its rolling root with different metadata (`GCV26.XCEC` is allowed because `GC` never rolls through October; `GCZ26.XCEC` with conflicting metadata is rejected).
- Unregistered custom type names (Helix registers all compiled custom types at startup via `venues::register_custom_data`).
- Metadata rejected by the type's history source (`venues::serves_custom`).

Model strategies automatically receive custom series declared by their features via `on_data`, with root series rotating at rolls (`strategy::subscriptions`). Across commands: `fill-catalog` fills sourced custom series and skips catalog-only types; backtests and dataset runs replay per-slice at observation timestamps (warning on empty slices); live warmup fetches history as described in [Warmup custom data](#custom-data); live runs fail preflight if a custom type has no live stream (`venues::streams_custom`).

### Option series and futures roots

- **Option series**: Declare option underlyings via `option_underlying` in `[data].series`. See [Option series](../option_series/README.md#entry-format) for keys, validation, and rotation.
- **Futures roots**: Root bars must be internal `LAST` bars built from trades ([Rolls continuous bars](../rolls/README.md#continuous-bars)). Orders must target dated contracts, never roots. Root tick series, root custom series, and continuous bars require roll handling. Conversion pairs cannot be futures roots because futures lack a base currency for FX rate resolution.

## Bars and sessions

### Bar construction

- Internal `BID`, `ASK`, and `MID` bars aggregate from quotes; `LAST` bars aggregate from trades.
- Bars stamped at close contain events in `(open, close]`.
- Quote-bar volume sums quoted sizes rather than traded volume. `LAST` bars carry no spread.
- Composite bars aggregate external source bars, so high/low bounds reflect source-bar intervals.
- Empty time bars are disabled in both backtest and live: quiet intervals emit no bar rather than flat synthetic bars.

### Sessions

When a session is configured, only bars whose entire `[open, close]` span lies inside the local day's session window (in the configured IANA time zone) update indicators or trigger orders, including during warmup:

- Omit the session for 24/7 trading (`00:00` to `23:59` excludes bars closing at midnight).
- Sessions are incompatible with composite bars. Composite bars are built and stamped 5 seconds after close in backtest, dataset, and live runs to wait for external source bars.
- Quote-built bars incur no build delay unless the same strategy also uses composite bars (the delay applies engine-wide to all internally aggregated time bars).

## Orders and positions

### Trade construction

`Trade::new` builds an unsized trade from instrument, side, exits (`Bracket` take-profit/stop-loss or none for a market entry), reference price, and `one_r` (stop distance for brackets, or ATR for time-only trades). Fields are private to `orders` so exits and `one_r` remain immutable after construction.

- Time limits start at order submission, not fill. Forward `on_time_event` to `orders::on_time_event` and call `orders::arm_open_trades` on start so open positions recover time-exit timers across restarts.
- When the timer fires, it cancels open exit orders and closes remaining position size. Partial exits do not cancel the timer.
- Inverse instruments are rejected at startup because risk sizing assumes linear price-to-P&L scaling.

### Sizing

A strategy sets its risk budget via a `Stake`: `config.stake()` (1x `[trade].risk`) or `config.stake().times(k)` for positive `k`.

`trade.send(strategy, stake, rates)` reads account equity (see [Account and equity](#account-and-equity)), converts it into the instrument's P&L currency using `rates` (`config.rates()`), and sizes the order with Nautilus' `calculate_fixed_risk_position_size`:

- `quantity = floor_to_increment(min(max_qty, stake_money / one_r_per_unit))` without commission deduction.
- The stop used for sizing sits `one_r` away from the reference price, rounded away from entry on the tick grid so actual risk never exceeds `stake`.
- If size rounds to zero, nothing is submitted (logged as a warning). If equity conversion fails (missing conversion path or uncached FX rate), nothing is submitted (logged as an error). Nautilus' risk engine rejects quantities below minimum order size or exceeding free margin without stopping the run.
- Each entry is tagged with `one_r` in money (`orders::entry_risk`), stake multiple, and latest cached bid/ask (`orders::entry_quote`), which flow into [backtest trades output](../backtest/README.md#trades-file).

Model strategies submit `decision.trade().send(self, stake, rates)`, which also tags `EXPECTED_R`. Dataset targets share the same path at a fixed equity via `Trade::send_at` ([Model reference stake](../model/README.md#reference-stake-and-the-strategys-stake)).

### Account and equity

Sizing queries the same account Nautilus' risk engine validates against (`Cache::client_id_for_venue` -> `Cache::account_id_for_client`, falling back to the venue's account). Live nodes route cTrader and OKX to their own clients and IB as default (IB accounts are registered under venue `IB`, not `IBIS` or `IDEALPRO`); backtests route each simulated venue to itself.

Equity equals balance plus open P&L on the instrument's venue (excluding other venues and other processes). The source is selected per broker via `venues::equity_source`:

- **cTrader, OKX, and all backtests**: `Portfolio::equity` (balances exclude unrealized P&L).
- **Live IB**: Account balance totals only, because IB's `NetLiquidation` already includes unrealized P&L across all venues and processes ([IB equity](../venues/ib/README.md#equity)).

Base-currency accounts (cTrader) report equity in one currency, which is converted directly. Multi-currency accounts (OKX) convert each currency balance and open P&L entry and sum them (losses deduct from available equity).

### Conversions

`[trade].conversions` optionally lists FX pairs on a single venue used to convert account equity into traded instruments' P&L currencies (for example, `conversions = ["EURUSD.ICMARKETS"]` for a EUR account trading USD-quoted gold).

- **Series selection**: Each pair automatically enters `DataRequirements` in the lightest form its venue's history serves (`venues::rate_series`): 1-minute `BID` and `ASK` bars first (IB), then quotes (cTrader). Pair bars arrive in `on_bar` alongside strategy bars, so strategies must filter on their traded instruments.
- **Rate lookup**: `strategy::conversions` uses Nautilus' cached mid rates across the venue's pairs. Zero amounts require no rate. Converted equity passes into Nautilus' fixed-risk sizer at rate `1.0`, leaving the entry's `R` tag in the instrument's P&L currency.
- **Venue placement**: Brokers with base-currency accounts (cTrader) require conversion pairs on the traded instrument's venue so Nautilus can convert margins, commissions, and P&L. Multi-currency brokers (IB, OKX) convert only during sizing, so pairs can live on any single venue (e.g., `EUR/USD.IDEALPRO` for `XCEC` gold traded on IB).
- **Model datasets**: Dataset balances convert using the same rates at each decision timestamp.

Config validation rejects pairs whose venue serves neither 1-minute BID/ASK bars nor quotes (such as OKX), pairs spanning multiple venues, pairs on a different venue than the traded instrument for base-currency brokers, and `conversions` when `SIZES_BY_RISK = false`. Backtest startup additionally checks catalog definitions for base currencies and conversion reachability ([Backtest currencies](../backtest/README.md#currencies)); live runs log and skip trades when a required currency lacks a live rate.

### Positions

Leave `oms_type` unset so positions inherit the venue's account mode:

- **Netting venues (IB, OKX)**: Overlapping trades share one position; a single trade's time exit closes the entire netted position.
- **Hedging venues (IC Markets, Pepperstone)**: Each trade maintains an independent position.
- **Reduce-only**: Bracket exits and time closes use reduce-only everywhere except IB, whose adapter denies reduce-only flags and links bracket exits via native OCA groups ([IB bracket exits](../venues/ib/README.md#bracket-exits)).

## Warmup

Live runs fetch historical data over `[now - warmup, now]` at startup to hydrate indicators before processing live streams. Backtests replay `[start - warmup, end]` via `Backtest::run_after_warmup` and keep `Warmup::is_warming()` true until `start` (`Warmup::backtest`), matching live warmup and model dataset builds ([Model dataset builds](../model/README.md#building-datasets)).

`strategy::warmup::Warmup` manages historical requests and `strategy::subscriptions` starts live subscriptions at the exact timestamp where warmup ends. See [`warmup.rs`](warmup.rs) for request parameters.

### Requests

1. **Missing definitions**: Requests catalog-first definitions for any series instrument absent from the cache (using the venue's broker client, else live data client).
2. **Market series**: Requests history in 23-hour Nautilus time-range windows for every series served by its venue's history (`venues::serves`): composite bars request their external source bars, internal bars request quotes or trades, and tick/conversion series request themselves. Futures-root tick series split across contract slices over `[now - warmup, now]` (`TransitionTable::slices`), with transitions delivered in merged `ts_init` order at `roll.time - 1ns` (`RollIndicator`) and any live roll arriving during warmup held until history finishes. Empty windows do not abort a request. Series without venue history (such as OKX quotes) log a warning and start warming from live data.
3. **Book deltas**: The first delta window starts with a book snapshot when the catalog contains the UTC day start; subsequent windows continue incrementally.

### Custom data

Custom series are requested by data type (splitting futures-root identifiers across contract slices over `[now - warmup, now]`) without instrument definitions or venue history lookups:

- Sourced custom types request history from their row's live data client (catalog-first, with writeback).
- Catalog-only types query the catalog directly.
- Live custom subscriptions explicitly target the type's live client (`venues::custom_data_client`); backtests and dataset runs omit client IDs.

### Bars and decision gating

Built bars (including composite bars) feed indicators window by window in merged time order (see [Merge](#merge)). Bars closing after the warmup boundary from buffered live data join the held live queue.

Decisions stay disabled until indicators initialize; model strategies additionally wait for all warmup requests to complete. Historical callback errors log without stopping the node, while an unanswered request holds its group open indefinitely.

### Hold

Temporary: `Warmup` buffers incoming live ticks and bars until the final historical window arrives, then replays them in arrival order while deduplicating anything already covered by history by event time (bars by close time), because Nautilus currently holds live data only for individual bar aggregators (helix-trader#16; upstream nautilus_trader#5675; see [`warmup/hold.rs`](warmup/hold.rs)). Book depth and deltas follow the same hold path via `model_data_hooks!`. Conversion pairs and quotes not read by any feature bypass feature delivery.

### Merge

Temporary: Because each venue answers per-series windows asynchronously, `Warmup` merges historical data across series in `ts_init` order so multi-series features receive history in backtest replay order until Nautilus delivers cross-type ordered warmup (helix-trader#46; see [`warmup/merge.rs`](warmup/merge.rs)).

- **Ordering**: Sorts by `ts_init` (live deduplication uses `ts_event` per series). Built bars timestamp at the latest underlying tick that closed them. Ties break in backtest order: custom data, ticks in catalog series order, then built bars.
- **Completion and errors**: A series that completes or fails stops blocking others. The merge aborts warmup incomplete (naming the offending series) if buffered history exceeds the 2 GiB cap (`merge::HELD`) or if any series delivers out-of-order timestamps or windows.

Recursive indicators (such as EMA or Wilder ATR) retain decaying dependence on their initial state even after initialization; provide several periods of history when reproducibility matters ([Model warmup sizing](../model/README.md#building-datasets)).
