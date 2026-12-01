# Catalog fills

`fill-catalog` loads the instruments and source series required by the strategy into a Nautilus Parquet catalog. Definitions and the source series are stored, not the internally aggregated strategy bars. Strategy requirements and bar authoring belong to [strategy](../strategy/README.md), contract transitions to [rolls](../rolls/README.md), and the backtest's use of the catalog to [backtest](../backtest/README.md).

Coverage is not completeness. A nonempty answer can mark the entire requested window covered even if the source had only part of it. Check source history depth and availability before relying on a catalog: a rerun will not necessarily retrieve missing observations inside covered windows.

## Sources

The instrument's venue selects the source of its definitions and of its history, both parts of its row in the [routing table](../venues/mod.rs). One source gives both for [OKX](../venues/okx/README.md) (`OKX`), [IC Markets](../venues/ic/README.md) (`ICMARKETS`), [Pepperstone](../venues/pepperstone/README.md) (`PEPPERSTONE`) and, for every other venue, [IB](../venues/ib/README.md). Two exceptions split them:

- `LSEDGE`: the definitions are the catalog's alone, written by hand, and the history is [LSE](../venues/lse/README.md)'s.
- `GLBX`, `XNAS` and `OPRA`: the definitions are [Databento](../venues/databento/README.md)'s and the history is LSE's.

A run may use several sources. `venues::fill_history` gives each its instruments and runs the node's fill, then IB's.

A custom series, such as an LSE reference series or an instrument's custom data under its id (a `Custom:<type name>` entry of `[data].series`, `DataRequirements::custom`), has no venue. Its type's row of the routing table (`venues::CustomRow`, LSE's `lse::LseRow`) names its history source, whatever its identifier. A type with no row, or a row with no history source, is the catalog's: it is written into the catalog from outside helix, and the fill hands it to no source and fills the config's other series. [Strategy](../strategy/README.md#configuration-and-series) owns the series' config.

## Preflight

Before anything connects, the fill checks every series and fails naming the first one that fails and why:

- A series is checked against what its venue's history serves (`venues::serves`), the rule a live warmup requests history by too (see [strategy](../strategy/README.md#warmup)). Each venue's README says what its history serves.
- A custom series, an instrument's custom data included, is checked against its type's history source alone (`venues::serves_custom`), never its venue's. One of a type with no source is the catalog's and skipped.
- A series asking IB for bars of 30 seconds or less older than six months, counted from where the fill resumes, fails naming that ([IB](../venues/ib/README.md#history) owns the limit).

## Fill paths

Databento, the cTrader brokers, OKX and LSE answer historical requests through a Nautilus node. Each request names the client that answers it, which Nautilus' data engine routes by before any venue route. The node's clients therefore take no venue routes, and two sources of one venue can share the node: a `GLBX`, `XNAS` or `OPRA` instrument's definition is asked of Databento's client, and its series of LSE's. [node_fill.rs](node_fill.rs) holds the mechanics.

The node behaves as follows:

- It asks a definition before its series, and the data engine answers a definition request from the catalog before asking the client. LSE publishes no definitions, so it fails the definition request of an instrument the catalog does not define, naming it.
- A definition asked over a window reaches no cache, so the node asks each definition again with no window once it is answered. The catalog answers that into the node's cache, where the clients answering the series read it.
- It requests missing intervals sequentially and writes completed responses back.
- It waits for each answer with no deadline, as Nautilus requests have none. Each client answers every request, a failed one with its failure, and a client that never answered would leave the fill waiting until interrupted.
- An answer its client does not report complete is counted as answered and written nowhere: its window stays missing and the next run asks for it again. LSE answers so a window reaching into the days it has not loaded yet ([LSE history](../venues/lse/README.md)).
- A failed request stops the fill, and previously written data remains.

Each series request is one Nautilus time-range request, windowed as [time_range.rs](../time_range.rs) describes: windows are inclusive, the next starts 1 ns later, and `durations_seconds` repeats the period once per window. Adapters page within a window. Two consequences are not obvious:

- The request's last envelope is empty by design, so Nautilus logs one empty-response warning as each request ends.
- An empty answer may record coverage when adjacent to stored data. An isolated empty window records nothing and is requested again. A wholly empty first fill is not an error.

A custom series has no definition and is asked whole over each of its slices, by its data type, as Nautilus' time-range pipeline windows no custom data request. The slice is the fill's window, but on a root each contract's series is asked over the slice it stands for the root (`DataRequirements::custom_slices`). Nautilus writes it back as custom data under its type and its data type's identifier, the one the config chose, a contract's id on a root.

An option series is filled from its products' definitions first, then over each contract's slices in the set alone ([option series](../option_series/README.md#fill)).

### IB's direct writer

Temporary: IB uses the direct `fill_catalog` writer because its client returns payloads without the completed response envelope node writeback requires (nautilus_trader#5472; helix-trader issue #4 removes the writer once Nautilus fixes it). [fill_catalog.rs](fill_catalog.rs) documents the writer. Two rules matter to a user:

- It resumes each series 1 ns after its stored end, even if the requested start is later, and refuses a start before the stored range. Use a new catalog to extend backwards.
- An empty first response is an error, and an empty resumed response writes no coverage and is requested again.

It sorts by `ts_init` before writing, one bar per `ts_init` and as many ticks of one `ts_init` as differ, IB stamping its historical ticks to the second. Overlapping catalog intervals are invalid.

## Instrument identity

Fill and replay use the same resolved source series: a Nautilus `BarType` for bars, or a data kind and `InstrumentId` for instrument-keyed data. Windows merge only for the same series. If a strategy asks for a futures root and its December contract explicitly, December trades are read once over the combined coverage, while its quotes and bars stay separate.

The source, catalog, strategy and live broker must agree on instrument IDs. Changing source or venue requires matching config IDs and a refilled catalog.

IB keeps the venue of an instrument it loads by ID, so a contract the config names under Databento's venue (`ESZ21.GLBX`) keeps it live. Only a contract IB has not loaded takes its exchange's venue (`ESZ21.CME`, Nautilus' `determine_venue`).

## Tests

Catalog fill tests are in `src/catalog` and `tests/node_fill`. Venue-specific test gates are in the linked venue READMEs.
