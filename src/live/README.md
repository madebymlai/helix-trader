# Running live

`helix-trader live` runs one strategy on a Nautilus live node, including for paper accounts. Run only one live module per process: Nautilus owns process-wide state and logging.

Start with a paper account and review the venue restrictions before enabling orders: [IB](../venues/ib/README.md), [IC Markets](../venues/ic/README.md), [Pepperstone](../venues/pepperstone/README.md), [OKX](../venues/okx/README.md). General strategy configuration and warmup are in [strategy](../strategy/README.md); model internals are in [model](../model/README.md).

```sh
helix-trader live ema --config ema.toml
```

Options are in `helix-trader live --help` and the maintained config. The command reads `.env` without overriding variables already in the environment; keep credentials out of code and git. It starts the IB gateway when needed and starts or reuses Redis. Stop it with SIGINT or SIGTERM.

## Running several processes

- Each process needs its own trader ID.
- IB processes need distinct client IDs, and a client ID divisible by 1000 is refused.
- Processes trading one venue account need distinct trader ID tags, the part after the final hyphen. Nautilus puts only the tag in client order, order list and position IDs, so `HELIX-001` and `OTHER-001` collide.

## Startup and routing

### Startup order

1. Recover the staging identity.
2. Validate venue configuration and accounts.
3. Prepare the clients and start Redis.
4. Build the node, promoting recovered staging data before strategy warmup.
5. Register the retrain actor of a retrained strategy (see [Retraining](#retraining)), then the strategy.
6. Load the cache, connect and reconcile.
7. Start the trader.

Reconciliation failure aborts startup. Periodic open-order and position checks continue while the node runs.

### Claims

The strategy claims the external orders of the instruments it trades (`[trade] instruments`); [strategy](../strategy/README.md#configuration-and-series) says how. Two claims on one instrument conflict. The pairs of `[trade] conversions` and the instruments its features read are not claimed, so an order or position on one of them, another strategy's or placed by hand, is not taken for the strategy's own.

### Routing

The instrument venue selects the source of its live data and its broker, each a part of its row in the [routing table](../venues/mod.rs).

- OKX, IC Markets and Pepperstone instruments route to their own clients for both.
- `LSEDGE`, `GLBX`, `XNAS` and `OPRA` live data is [LSE](../venues/lse/README.md)'s, with no execution client of LSE's.
- Every other venue's data routes to IB's data client by venue (`RoutingConfig::venues`), and every other order to IB's execution client, the default route of orders.

Helix makes no data client the default route. Nautilus' data engine makes the first data client registered on no venue the default itself (`DataEngine::register_client`, `set_default_client`), and the node builder registers its clients in `HashMap` order, so which one is the default is unspecified. Nothing depends on it, because every venue a run reads has a route, and requests naming a client, the warmup's definitions and the roller's post contracts, reach it whatever the routes. `src/venues/mod.rs` tests the routes with either client registering first.

### LSE-routed venues

What LSE streams and refuses live is in [LSE](../venues/lse/README.md). One refusal catches a common declaration: LSE streams no candles, so a `GLBX` or `XNAS` contract's external bars are refused live. Declare `INTERNAL` bars built from its quotes or trades instead.

`LSEDGE` has no broker. The broker of `GLBX`, `XNAS` and `OPRA` is IB, whose clients load their contracts for orders.

### Definitions

- IB's clients give the definitions of `GLBX`, `XNAS` and `OPRA` contracts live. The node puts what its data clients publish at connect in the cache before the strategy starts, so the warmup asks none of them.
- An `OPRA` contract's live definition is IB's, its multiplier from IB's contract details (100 for a standard contract), as the catalog's Databento definition's is.
- LSE publishes no definitions, so an `LSEDGE` instrument's come from the catalog. The warmup asks the definition of each instrument it warms up that the cache lacks, before its requests and the strategy's subscriptions, and the data engine answers from the catalog (see `strategy::warmup`).

### Position modes

Positions follow the execution client's account mode: IB and OKX net, IC Markets and Pepperstone hedge (`venues::oms_type`). Backtests simulate the same modes. Account checks and order restrictions are in the venue docs.

### Series check

Before anything connects, the start checks every series the run subscribes to against what its venue's live data client streams (`venues::streams`), and refuses one it does not stream, naming the series and why. Without the check the run would start deaf to the series: Nautilus' data clients answer a subscription they do not implement by logging "Handler not implemented" (`log_not_implemented`), and the data engine logs a failed subscription alone, so the strategy is never told.

The checked series are:

- the sources of the strategy's series: an internal bar type by the quotes or trades it is built from, a composite bar type by its external source bars;
- a traded instrument's quotes;
- a conversion pair's series.

What each client streams:

- cTrader brokers: quotes alone ([IC Markets](../venues/ic/README.md)).
- OKX: quotes, trades, candles and book ([OKX](../venues/okx/README.md#live-data)).
- IB: quotes, trades, its own time bars and book deltas ([IB](../venues/ib/README.md#live-data)).
- LSE: see [LSE](../venues/lse/README.md).

A run subscribes to a book in its venue's format (`venues::book_format`), the one its live data client streams, and the warmup requests the deltas' history at the same book type. The formats per venue are in [strategy](../strategy/README.md#configuration-and-series). A run reading IB's book depth is refused; one reading IB's deltas or OKX's book is not.

Custom data is of one kind, a custom series, an instrument's custom data under its id included. Each is checked against its type's row's live data source alone (`venues::streams_custom`), and a run reading any is refused, naming it: LSE's client streams none of its rows, and nothing streams a type with no row.

The node has LSE's client for a custom series of LSE's rows whether or not an instrument of the run routes to it. That client then streams no instrument and takes no venue's route, and the strategy's subscription to the series names it (see [strategy](../strategy/README.md#warmup)). LSE's rows are the only custom type a source serves; another source's client still comes from the run's instruments alone.

### Option series

An option series is checked before anything connects too; the live rules are in [option series](../option_series/README.md#live). The start refuses:

- a series whose definitions client cannot be asked: they are asked of the venue's live definitions client (`venues::option_definitions`, IB's for `GLBX` and `OPRA`), so the run needs the IB account and the series' IB symbols must map to their venues unambiguously (see [IB](../venues/ib/README.md#option-series));
- a missing key of its live data client, LSE's: the client is told the series' underlying, whose key the node reads when it builds the client, and the build fails naming the variable;
- for a `GLBX` series, a set beyond the CME key's plan, which is read from LSE to count the set against (see [LSE](../venues/lse/README.md)).

The strategy loads its contracts once the node runs.

### Futures roots

For a futures root, the live node loads the current and next contracts at startup. A strategy's roller (see [strategy](../strategy/README.md#configuration-and-series)) requests future contracts ahead of each roll, of the client its venue's definitions are asked of live (IB's for `GLBX`).

Live root bars are refused: the post-roll price is not yet known, and backward-adjusting existing bars would change a running strategy's frame. Read contract bars or root ticks instead.

Routing does not guarantee IB supports a particular instrument. See [instrument identity](../catalog/README.md#instrument-identity) for vendor IDs and [rolls](../rolls/README.md) for the calendar and transitions.

## FX conversions

A strategy whose `[trade] conversions` lists FX pairs sizes each trade on the account's equity converted at Nautilus' cached rates of the pairs; the rules are in [strategy](../strategy/README.md#orders-and-positions). Live, the rates behave as follows.

- Arrival: a live run reads the pairs with no step of the trader's. The clients of the pairs' venue load them, and the strategy's warmup requests each pair's history over the strategy's warmup in the form the strategy reads it (see [strategy](../strategy/README.md#configuration-and-series)): a cTrader pair's quotes, an IDEALPRO pair's 1-minute BID and ASK bars (see [IB](../venues/ib/README.md#trading-and-warmup)). The warmup builds nothing. The strategy then subscribes from where the warmup ends, through the subscriptions every strategy holds (`strategy::subscriptions`), the quotes as any tick series, the bars as any bar type.
- Source: Nautilus' data engine caches each quote and bar it processes, a response's among them, and the rates are read from the cache: a pair's latest quote, else the closes of its latest BID and ASK bars.
- Closed market: the warmup gives each pair its latest quote or bars at the start, however old, so a start while the market is closed has the rate of its close if the warmup reaches back to it.
- No rate: until a pair's first quote or bars reach the cache there is no rate through it, as after a warmup holding none of the pair. A trade sized then is not sent, and the strategy logs an error naming the instrument, the equity the account holds and the rates it was not converted at. The first trade after the quote is sized as usual.

## Redis and reconciliation

### Starting Redis

Pull the image before the first live start; startup creates the container but does not pull it:

```sh
docker pull docker.io/library/redis:7.4.11-alpine
```

Set `DOCKER_HOST` when using a non-default Docker socket, including Podman. Redis binds port 6379 to loopback only, without a password.

### What Redis holds

`helix-redis` persists execution cache entries on the `helix-redis-data` Docker volume, keyed by trader ID across runs and venues. Market data and strategy state are not persisted there; warmup rebuilds strategy state. Closed entries are purged from memory, not Redis.

Reconciliation can recover venue changes since the previous run. One case it can miss: an IB order rejected while the node was down may remain submitted if IB no longer reports it, and a strategy waiting for it can stall.

### Open orders

The open-order check keeps Nautilus' default open-only mode (`open_check_open_only`). An order the cache holds open that its venue no longer lists open is asked of its client alone, so an order closed while the node was down is reconciled:

- IB answers from its completed orders.
- OKX answers by the order's id.
- cTrader answers from its order list since the order's creation.

An order no venue reports, as that IB rejection, stays open.

Nautilus' full-history mode would reject it, but the mode asks each client's bulk order report for closed orders too, and cTrader's lists open orders alone (its reconcile request). The mode therefore stays off while cTrader is a live venue.

### Positions

On a position that differs from its venue's, the position check asks for the venue's fills of the last 60 minutes (`position_check_lookback_mins`, the default of Nautilus' `ExecutionManagerConfig`) and applies those the cache lacks. A missed fill older than the window, as after the venue was unreachable that long, is not applied; Nautilus aligns the position with a synthetic fill instead.

### A lost entry order

A position whose entry order the cache lost (its Redis keys deleted, or a crash before the order was written) is reconciled as an external order without the entry's time-limit tag, so no time close is armed for it. Close it by hand.

### Resetting a trader's cache

Stop the trader's node and delete only that trader's keys, substituting its ID:

```sh
docker exec helix-redis redis-cli --scan --pattern 'trader-HELIX-001:*' \
  | xargs -r docker exec -i helix-redis redis-cli del
```

- This destroys that trader's cached execution history across all venues.
- It leaves venue positions and orders, the catalog, staging files and other traders' keys alone.
- A full Redis flush destroys every trader's cache, so flush-on-start is no per-trader reset.
- Reconcile the actual account before resuming.

## Recording and recovery

### Streaming and promotion

The node streams market data to `--staging` outside the catalog, promotes it daily and on clean shutdown, and deletes each promoted staging file. Readers and retrains see streamed rows only after promotion. Built bars are stored as external bars; warmup data itself is not streamed.

Catalog files accumulate. Leave them unconsolidated: Nautilus' `consolidate_catalog` and `consolidate_data` merge a directory's files into one spanning the first start to the last end, across the slivers between them, which then count as covered and are never asked of the venue. The `_by_period` variants keep such holes.

### After a crash

Each trader's persistent instance ID is stored in staging. Restart with the same trader and staging directory: recovery seals complete batches and promotes them before warmup, so warmup write-back cannot overlap unrecovered data.

- An empty identity file fails startup rather than orphaning the old run.
- The last unflushed second can be lost.

### A refused staging file

A staged file overlapping catalog data fails the promotion that meets it, which names it, and Nautilus sets it aside as `.feather.refused`. Interval promotion can split OKX rows with the same timestamp across files and cause such an overlap. Later promotions skip the file, so the start after that failure goes on without its rows. To promote them:

1. Resolve the overlap.
2. Remove the `.refused` suffix.
3. Restart.

### Coverage

Catalog coverage is not proof of complete market data (see [catalog](../catalog/README.md#fill-paths)). Here, promotion leaves small interval gaps, downtime leaves gaps, and a disconnect within one file may look covered.

Warmup asks the venue for missing coverage. Certified cTrader and OKX responses can be written back; IB warmup responses are not. Backtests and retrains read stored rows through gaps.

## Retraining

Without `retrain` in `[model]`, a strategy has no retrain actor, timer or launch. It trades on the store as it is, picking up externally published models at the next decision, with the usual bar-build delay (see [strategy](../strategy/README.md#bars-and-sessions)).

### The store

A model strategy reads the store of its config. `[model] dataset` keys the store and its retrains' training, and the dataset balance is converted at the live rate (see [model](../model/README.md#targets-and-datasets)). The strategy's own trades are staked on the live account's equity.

The strategy's traded instruments and its conversion pairs must be in `--catalog`, which its models and retrains are built from. Startup, before any node is built:

- refuses a missing catalog, or a catalog lacking a traded instrument or a pair;
- refuses a dataset balance whose currency the pairs do not reach a traded instrument's P&L currency from;
- warns, naming the store, when it holds no model to trade on yet: the strategy makes no trade until `train` or a retrain publishes one there.

### The retrain actor

A retrained strategy has a Nautilus actor added before the strategy, named `RETRAIN-<strategy id>` (see [`launcher.rs`](../model/launcher.rs)). Its own clock sets the retrain time `t` on the epoch-aligned grid. It launches `train --at t` in a child process, because Nautilus cannot run a second node in the live process. Even if the launch is delayed, `t` remains both the data cutoff and the model set's timestamp (see [model](../model/README.md#scheduling)).

For each bar source and tick series at `t`, the actor asks Nautilus for the end of its latest catalog interval (`ParquetDataCatalog::query_last_timestamp`) and starts the train when every end is at or after `t`.

- A catalog covering a quiet period through `t` needs no further quote or trade.
- The check excludes custom series and gap detection in the training window (see [Coverage](#coverage)).
- If a series has no interval or its latest ends before `t`, the actor logs the first such series and checks again every minute. The previous model set keeps deciding while it waits.

### Catch-up and concurrency

- At its start the actor trains the latest retrain time, the last grid time not after the start, if the store holds no model set of it, as after the node was down then.
- Only one retrain per strategy runs at a time. A retrain due while another runs is skipped with a warning.
- A retrain due while another waits for its data replaces the waiting one, which is skipped with a warning.
- A skipped retrain time loses nothing a later `train --from --to` cannot rebuild.

Run one training writer against a model store at a time.

### Logging and outcome

- The child's standard output and standard error go through the node's Nautilus logger, so the node's log file holds the train's whole output, its report among it (see [scheduling](../model/README.md#scheduling)). Each output line is logged as info, each error line, its warnings and errors, as a warning.
- The child logs as `NAUTILUS_LOG` says, with plain lines and no log file of its own.
- The retrain logs its outcome on finishing, without waiting for a decision: info when its model set was published or already published, error with the reason when it published nothing, the previous model set deciding on.
- The next decision lists the store again and selects the latest model set valid at that decision time.
- A child still running at shutdown finishes independently.

See [model](../model/README.md#store-validity-and-versions) for validity and store contracts, and [backtest](../backtest/README.md#model-retraining) for walk-forward operation.

## Verification limits

- A real-venue live retrain has not been verified. Replay across streamed gaps and crash recovery have offline coverage, not a general guarantee of venue behavior.
- An `OPRA` contract's live definition and multiplier from IB's contract details are unverified on a live gateway.

## Tests

`tests/live/` holds end-to-end tests on real venues, each module gated by its own environment variables, and one hermetic module, `streaming`. The routing of a live node built with LSE's and IB's clients, whichever registers first, is tested in `src/venues/mod.rs`.

Venue end-to-end tests may place real orders, even on a demo or paper account; read the venue docs and test before enabling them. Run live-node tests in separate processes because of Nautilus process-wide state.
