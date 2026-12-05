# Running live

`helix-trader live` runs one strategy in a Nautilus `LiveNode` against a live or paper/demo venue. Run only one live node per process because Nautilus owns process-wide logging and runtime state.

Validate on a paper or demo account and review venue restrictions before enabling real orders: [IB](../venues/ib/README.md), [IC Markets](../venues/ic/README.md), [Pepperstone](../venues/pepperstone/README.md), [OKX](../venues/okx/README.md). See [Strategy](../strategy/README.md) for configuration and warmup, and [Model](../model/README.md) for model strategy internals.

```sh
helix-trader live ema --config ema.toml
```

Run `helix-trader live --help` for CLI flags. The command loads `.env` without overriding existing environment variables; keep credentials out of source control. It starts or reuses Redis and (when needed) IB Gateway. Stop the node cleanly with `SIGINT` or `SIGTERM`.

## Running multiple processes

- Give each process a unique trader ID.
- Give each IB process a distinct client ID; IDs divisible by 1000 are rejected.
- Processes sharing one venue account must use distinct trader ID tags (the suffix after the final hyphen). Nautilus embeds only that tag in client order, order list, and position IDs, so `HELIX-001` and `OTHER-001` collide.

## Startup and routing

### Startup order

1. Recover the persistent staging instance identity.
2. Validate venue configs, accounts, and stream capabilities.
3. Prepare venue clients and start or reuse Redis.
4. Build the `LiveNode` and promote any recovered staging files before warmup.
5. Register the retrain actor (if `[model].retrain` is configured; see [Retraining](#retraining)), then the strategy.
6. Load the execution cache, connect clients, and run startup reconciliation.
7. Start the trader.

Startup reconciliation failures abort the run. Periodic open-order and position checks continue while the node runs.

### External order claims

The strategy claims external orders only for its traded instruments (`[trade].instruments`; see [Strategy configuration](../strategy/README.md#configuration-and-series)). Two claims on the same instrument conflict. Instruments read solely for `[trade].conversions` or features are not claimed, so manual or external orders on them are left untouched.

### Routing

Each instrument's venue selects its live data client and execution broker from the [routing table](../venues/mod.rs):

- **OKX, IC Markets, Pepperstone**: Both live data and execution route to their own clients.
- **`LSEDGE`, the CME Group venues (`XCME`, `XCBT`, `XNYM`, `XCEC`), `XNAS`, `OPRA`**: Live data routes to [LSE](../venues/lse/README.md). `LSEDGE` has no broker; the CME Group venues, `XNAS`, and `OPRA` execute through IB.
- **All other venues**: Live data routes to IB's data client by explicit venue route (`RoutingConfig::venues`), and execution routes to IB as the default execution client.

Helix does not configure a default data client. Nautilus' data engine assigns the first data client registered without venue routes as default in `HashMap` order, so nothing in Helix relies on default data routing: every venue has an explicit route, and client-targeted requests (warmup definitions, roller post-roll contracts) name their client directly. `src/venues/mod.rs` tests routing under both client registration orders.

### Definitions and position modes

- **Definitions**: For the CME Group venues, `XNAS`, and `OPRA`, IB loads contracts on connect and caches their definitions (including OPRA multipliers from IB contract details, 100 for standard contracts) before the strategy starts. Because LSE publishes no definitions, `LSEDGE` definitions come from the local catalog via warmup requests (`strategy::warmup`).
- **Position modes**: Live nodes inherit each broker's account mode (`venues::oms_type`): netting on IB and OKX, hedging on IC Markets and Pepperstone. Backtests mirror these modes.

### Series preflight check

Before connecting, `live` verifies every subscribed series (bar sources, tick series, traded instrument quotes, and conversion pairs) against what each venue's live data client actually streams (`venues::streams`). Unsupported series fail startup immediately instead of starting silently deaf (Nautilus' default `log_not_implemented` only logs a warning without notifying the strategy).

| Venue                                     | Streamed live data                                                                                         |
| ----------------------------------------- | ---------------------------------------------------------------------------------------------------------- |
| IC Markets, Pepperstone                   | Quotes only ([IC Markets](../venues/ic/README.md))                                                         |
| OKX                                       | Quotes, trades, candles, L2 book ([OKX](../venues/okx/README.md#live-data))                                |
| IB                                        | Quotes, trades, external time bars (>= 5s), L2 book deltas ([IB](../venues/ib/README.md#live-data))        |
| LSE (`LSEDGE`, CME Group, `XNAS`, `OPRA`) | See [LSE live](../venues/lse/README.md#live) (no candles; use `INTERNAL` bars built from quotes or trades) |

Book subscriptions use each venue's native format (`venues::book_format`; see [Strategy bars and ticks](../strategy/README.md#bars-and-ticks)). For example, IB book depth is rejected while IB deltas and OKX book depth/deltas are accepted.

Custom series are checked against their type's live source (`venues::streams_custom`). Because neither LSE nor catalog-only types stream custom data live, any live run subscribing to a custom series currently fails preflight. When `venues::live_clients` wires `LseRow` custom series for a node with no LSE-routed instruments, it attaches LSE's client with no venue routes and targets it by client ID.

### Option series and futures roots

- **Option series**: Preflight rejects option series whose live definitions client is unavailable (IB is required for the CME Group venues and `OPRA`, with unambiguous venue mappings; see [IB option series](../venues/ib/README.md#option-series)), missing LSE API keys, or CME Group sets exceeding the CME plan's stream limit (see [LSE stream limits](../venues/lse/README.md#stream-limits)). Contracts load once the node starts; see [Option series live](../option_series/README.md#live).
- **Futures roots**: Startup loads the current and next contracts; the strategy's roller requests upcoming contracts ahead of each roll from the live definitions client (IB for the CME Group venues). Live continuous root bars are rejected because future roll prices are unknown; use dated-contract bars or rolled root ticks instead. See [Rolls](../rolls/README.md).

## FX conversions

Strategies with `[trade].conversions` convert account equity into the traded instrument's P&L currency using Nautilus' cached FX rates (see [Strategy conversions](../strategy/README.md#conversions)):

- **Warmup and subscription**: Live clients load the conversion pairs automatically. Warmup fetches pair history (quotes on cTrader; 1-minute BID and ASK bars on IB) so rates are cached at startup, then subscribes live from the warmup boundary.
- **Rate lookup**: Nautilus caches every processed quote and bar; conversions read the latest quote, falling back to the closes of the latest BID and ASK bars.
- **Closed markets**: If warmup reaches back to the previous close, the strategy starts with that closing rate even when markets are closed.
- **Missing rate**: Before a pair's first quote or bar reaches the cache, trades requiring that rate are skipped and logged as errors; normal sizing resumes once a rate arrives.

## Redis and reconciliation

### Starting Redis

Pull the Redis image before your first live run (`live` creates the container but does not pull images):

```sh
docker pull docker.io/library/redis:7.4.11-alpine
```

Set `DOCKER_HOST` when using a non-default socket such as Podman. Redis binds to loopback port `6379` with no password.

### Cache scope and reconciliation limits

`helix-redis` persists execution cache entries on the `helix-redis-data` Docker volume, keyed by trader ID across runs and venues. Market data and strategy state are not persisted; warmup rebuilds them. Closed entries are purged from memory, not from Redis.

- **Open-order check**: Uses Nautilus' default open-only mode (`open_check_open_only`). Any cached open order missing from the venue's open-order list is queried individually (completed orders on IB, order ID lookup on OKX, order list since creation on cTrader). Orders the venue no longer reports (such as an IB order rejected while the node was down) remain open in cache and can stall a strategy waiting on them. Full-history mode stays disabled because cTrader's bulk reconciliation report lists open orders only.
- **Position check**: When local and venue positions diverge, Nautilus queries fills over the last 60 minutes (`position_check_lookback_mins`). Fills missed during longer outages are reconciled with synthetic fills rather than actual venue fills.
- **Lost entry orders**: If Redis loses an open position's entry order (deleted keys or crash before persistence), reconciliation imports it as an external order without Helix's time-limit tag. Close such positions manually.

### Resetting a trader's cache

Stop the trader first, then delete only that trader's Redis keys (substituting your trader ID):

```sh
docker exec helix-redis redis-cli --scan --pattern 'trader-HELIX-001:*' \
  | xargs -r docker exec -i helix-redis redis-cli del
```

This deletes execution history across all venues for that trader ID while leaving venue orders/positions, the catalog, staging files, and other traders untouched. Avoid full Redis flushes when multiple traders share `helix-redis`. Reconcile live account state before restarting.

## Recording and recovery

### Streaming and promotion

The live node streams incoming market data to `--staging` (outside the catalog), promotes completed files daily and on clean shutdown, and removes promoted staging files. Readers and retrains see streamed data only after promotion. Internally built bars are stored as external bars; warmup data is not streamed.

Rows sharing a `ts_init` reach the catalog together: each daily promotion holds back a data type's rows at its newest `ts_init` until a later row of that type arrives, from any instrument, or the node stops cleanly. An instrument alone in its type that goes quiet over a weekend keeps its last rows staged until its next row. See [`recording.rs`](recording.rs) and Nautilus' [interval-based promotion](https://github.com/nautechsystems/nautilus_trader/blob/c09af0cc46a627ebab1f16725307c98640ce32c9/docs/how_to/stream_parquet_catalog.md).

Do not run `consolidate_catalog` or `consolidate_data` on accumulated catalog files: consolidation merges gaps between files into single continuous spans that appear covered and are never refetched. The `_by_period` variants preserve gaps.

### Crash recovery

Each trader writes its persistent instance ID inside `--staging`. Restart with the same trader ID and staging directory so startup seals and promotes completed batches before warmup runs, preventing warmup writeback from overlapping unrecovered files.

- An empty identity file aborts startup rather than orphaning prior staging data.
- Up to the last unflushed second of streamed data can be lost on a hard crash.

### Refused staging files

If a staged file overlaps existing catalog data (for example, a late row at or before the last `ts_init` of a file already promoted, or rows a fill already wrote over the same window), promotion fails naming the file and Nautilus renames it with a `.feather.refused` suffix. Subsequent starts skip `.refused` files. To recover those rows:

1. Resolve the overlap in the catalog or staging file.
2. Remove the `.refused` suffix.
3. Restart the node.

### Coverage

Live catalog coverage does not guarantee gap-free data (see [Catalog](../catalog/README.md#fill-paths)): promotions, disconnects, and downtime all leave gaps. Warmup requests missing intervals from venues; certified cTrader and OKX responses write back to the catalog, while IB warmup responses do not. Backtests and retrains read through gaps.

## Retraining

If `[model].retrain` is omitted, no retrain actor or timer runs; the strategy trades on existing models in the store and picks up externally published model sets at the next decision (subject to bar-build delay; see [Bars and sessions](../strategy/README.md#bars-and-sessions)).

### Store validation at startup

Model strategies read their configured model store and train using `[model].dataset` (converting dataset balance at the live FX rate, while live orders size on live account equity; see [Targets and datasets](../model/README.md#targets-and-datasets)). Traded instruments and conversion pairs must exist in `--catalog`. Before building the node, startup:

- Fails if `--catalog` is missing or lacks a traded instrument or conversion pair.
- Fails if `[trade].conversions` cannot reach a traded instrument's P&L currency from the dataset balance currency.
- Warns if the store has no valid model yet (the strategy stays idle until a model is published).

### Retrain actor

When `[model].retrain` is configured, Helix registers a Nautilus actor named `RETRAIN-<strategy id>` before the strategy ([`launcher.rs`](../model/launcher.rs)). At each epoch-aligned grid timestamp `t`, it spawns `helix-trader train --at t` in a child process (required because Nautilus allows only one node per process). Even if execution is delayed, `t` remains both the data cutoff and the model set's `valid_from` timestamp (see [Model scheduling](../model/README.md#scheduling)).

Before launching `train --at t`, the actor checks `ParquetDataCatalog::query_last_timestamp` for every required bar source and tick series and waits until all reach at or past `t`:

- Quiet periods covered through `t` satisfy the check without requiring new ticks.
- Custom series and internal window gaps are not checked (see [Coverage](#coverage)).
- If any series lags `t`, the actor logs the first lagging series and retries every minute while the previous model set continues trading.

### Catch-up, concurrency, and logging

- **Startup catch-up**: On start, the actor trains the most recent grid timestamp `<= now` if missing from the store.
- **Single-flight**: Only one retrain runs per strategy at a time. A new trigger while training is in progress is skipped with a warning; a new trigger while waiting for data supersedes the waiting trigger with a warning. Skipped timestamps can be backfilled later with `train --from --to`.
- **Single writer**: Run only one training writer against a given model store at a time.
- **Logging**: Child `stdout` logs as `INFO` and `stderr` as `WARN` through the parent node's Nautilus logger (`NAUTILUS_LOG` controls child verbosity; no separate child log file is created). Completion logs `INFO` on publish/already-published and `ERROR` on failure, leaving the prior model active.
- **Activation and shutdown**: The next decision rescans the store and swaps to the latest valid model set. A child still running at node shutdown finishes independently.

See [Store, validity and versions](../model/README.md#store-validity-and-versions) for store contracts and [Backtest retraining](../backtest/README.md#model-retraining) for walk-forward alignment.

## Verification limits

- Real-venue live retraining has not been verified end to end; streaming gap replay and crash recovery have offline test coverage only.
- Live `OPRA` contract definitions and multipliers from IB contract details have not been verified against a live gateway.

## Tests

`tests/live/` contains real-venue end-to-end tests (gated by venue environment variables) plus the hermetic `streaming` module. Live client routing across LSE and IB registration orders is tested in `src/venues/mod.rs`.

Real-venue live tests may place orders even on demo or paper accounts; read the venue guide and test source before running them. Run each live test module in its own process due to Nautilus process-wide state.
