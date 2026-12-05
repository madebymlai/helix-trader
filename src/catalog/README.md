# Catalog fills

`fill-catalog` downloads the instrument definitions and source data series required by a strategy config into a Nautilus Parquet catalog. Only definitions and raw source series are stored; internally aggregated strategy bars are built on the fly during replay or live runs.

See [Strategy](../strategy/README.md) for series configuration, [Rolls](../rolls/README.md) for futures contract transitions, [Option series](../option_series/README.md#fill) for option chain fills, and [Backtest](../backtest/README.md) for how backtests consume the catalog.

> **Note:** Stored coverage does not guarantee completeness. A non-empty response can mark an entire requested window as covered even if the provider returned only part of it. Verify source history depth before relying on a catalog, because rerunning `fill-catalog` skips intervals already marked covered.

## Sources

Each instrument's venue selects its definition source and history source from the [routing table](../venues/mod.rs):

| Venue                                                      | Definitions                                    | History                        |
| ---------------------------------------------------------- | ---------------------------------------------- | ------------------------------ |
| `OKX`                                                      | [OKX](../venues/okx/README.md)                 | OKX                            |
| `ICMARKETS`                                                | [IC Markets](../venues/ic/README.md)           | IC Markets                     |
| `PEPPERSTONE`                                              | [Pepperstone](../venues/pepperstone/README.md) | Pepperstone                    |
| `LSEDGE`                                                   | Manual catalog definitions only                | [LSE](../venues/lse/README.md) |
| CME Group (`XCME`, `XCBT`, `XNYM`, `XCEC`), `XNAS`, `OPRA` | [Databento](../venues/databento/README.md)     | LSE                            |
| All other venues                                           | [IB](../venues/ib/README.md)                   | IB                             |

A single fill can span multiple sources: `venues::fill_history` groups instruments by source and runs the Nautilus node fill first, then IB's direct fill.

Custom series (`Custom:<type name>` in `[data].series`, `DataRequirements::custom`) have no venue. Routing uses the type's `venues::CustomRow` entry (such as `lse::LseRow`). Types without a history source are treated as externally populated catalog data and skipped by `fill-catalog`.

## Preflight

Before connecting to any provider, `fill-catalog` validates every required series and exits on the first failure:

- **Venue support**: Every market series must be served by its venue's history source (`venues::serves`, the same rule used by [live warmup](../strategy/README.md#warmup)). Check each venue README for supported series.
- **Custom series**: Checked only against the type's history source (`venues::serves_custom`), ignoring any instrument venue. Catalog-only custom types are skipped.
- **IB small-bar limit**: Requests to IB for bars of 30 seconds or shorter older than six months (measured from the resume point) fail immediately. See [IB history](../venues/ib/README.md#history).

## Fill paths

### Node fill

Databento, cTrader brokers, OKX, and LSE fulfill historical requests through a Nautilus node ([`node_fill.rs`](node_fill.rs)). Every request explicitly targets a client ID so the data engine routes directly without venue routes, allowing two clients to share one venue (for example, Databento for `XCEC` definitions and LSE for `XCEC` history).

Key behaviors:

- **Definition order**: The node requests each instrument's definition before its data series. Nautilus checks the catalog first and only queries the client on a miss. Because LSE publishes no definitions, an undefined `LSEDGE` instrument fails immediately.
- **Definition caching**: Windowed definition requests bypass the cache, so after a definition is fetched, the node re-requests it without a window to load it from the catalog into the node cache for downstream history clients.
- **Sequential intervals**: Missing intervals are fetched sequentially and written back when complete. Requests have no client-side deadline; every client must reply with data or an error.
- **Uncertified windows**: If a client returns a payload without marking coverage complete (for example, LSE windows extending into days not yet loaded), the node leaves that window unwritten so the next run requests it again.
- **Failure handling**: Any failed request aborts the fill while preserving previously written files.

Market series use Nautilus time-range requests in their source's windows (`NodeFill::add`, `Windows`; see [`time_range.rs`](../time_range.rs)): windows are inclusive, each consecutive window starts 1 ns after the prior end, and adapters paginate internally. A source's windows are of one length, or grow over an empty stretch and start again after a window with data ([LSE fill windows](../venues/lse/README.md#fill-windows-and-quotas)). Two side effects to expect:

- The final envelope of a time-range request is empty by design, which causes Nautilus to log one empty-response warning per completed request.
- An empty response records coverage only when adjacent to existing stored data. Isolated empty windows are not marked covered and are retried on the next fill; a completely empty initial fill is not an error.

Custom series have no definitions and are requested whole per slice (the fill window, or per-contract slices for a futures root via `DataRequirements::custom_slices`), because Nautilus does not window custom data requests. Option series fill product definitions first, then contract trades per active slice; see [Option series fill](../option_series/README.md#fill).

### IB's direct writer

Temporary: IB uses the direct `fill_catalog` writer because Nautilus' IB client answers even a complete window as a payload-only response, which node writeback does not persist (nautilus_trader#5472 is closed, but IB still sends no completed envelope; helix-trader#4 removes this writer once it does). See [`fill_catalog.rs`](fill_catalog.rs) for internals.

User-facing rules:

- Resumes each series 1 ns after its stored end even if `--start` is later, and rejects `--start` earlier than the stored range. Use a fresh catalog to backfill earlier history.
- An empty initial response fails the fill; an empty resumed response writes no coverage and is retried next run.
- Records are sorted by `ts_init` before writing (one bar per `ts_init`; distinct ticks sharing a `ts_init` are kept because IB stamps historical ticks to the second). Overlapping catalog intervals are invalid.

## Instrument identity

Fills and backtest replays share the same resolved series keys: a Nautilus `BarType` for bars, or a data kind plus `InstrumentId` for ticks and books. Windows merge only for identical series keys (for example, declaring both a futures root and its December contract merges December trades, while keeping quotes and bars separate).

The data source, catalog, strategy config, and live broker must use matching instrument IDs. Changing source or venue requires updating config IDs and refilling the catalog.

When IB loads a contract by ID, it preserves the config's venue. A contract IB has not loaded, such as an option chain's, takes its exchange's MIC (`ESZ21.XCME` for IB's `CME`; `convert_exchange_to_mic_venue`), the venue Databento's and LSE's clients key CME Group contracts under ([IB instrument IDs](../venues/ib/README.md#instrument-ids)). A CME Group contract is keyed under its exchange's MIC, never `GLBX`.

## Tests

Catalog fill tests live in `src/catalog` and `tests/node_fill`. See the individual venue READMEs for gated live fill tests.
