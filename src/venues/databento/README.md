# Databento definitions

`fill-catalog` downloads catalog instrument definitions for the CME Group venues (`XCME`, `XCBT`, `XNYM`, `XCEC`; CME Globex), `XNAS` (Nasdaq TotalView), and `OPRA` (US options) from Databento's `GLBX.MDP3`, `XNAS.ITCH`, and `OPRA.PILLAR` datasets through the [node fill](../../catalog/README.md). Each request targets Databento's client explicitly, and Nautilus' data engine writes responses back to the catalog.

Market history and live streams for these venues come from [LSE](../lse/README.md), and execution routes through [IB](../ib/README.md) (see the [routing table](../mod.rs)). Once a definition is stored in the catalog, Nautilus serves future requests locally without querying Databento.

Set `DATABENTO_API_KEY` in the environment or `.env`. Helix reads the key and queries each dataset's available range whenever a CME Group, `XNAS`, or `OPRA` series has missing data.

## Definition window

Before starting the node fill, Helix queries each dataset's available `[start, end)` range because Databento lags real time and rejects requests outside the dataset bounds. Every single-instrument definition request ends at the end of its UTC day (clamped before the dataset's end) and starts at UTC midnight at least `WEEKDAYS_BEFORE` (5) weekdays before that day (clamped to the dataset's start, keeping earlier starts intact). Because Databento publishes daily snapshots at Monday-to-Friday UTC midnight (and at session open on `OPRA.PILLAR`, skipping exchange holidays) and Nautilus returns the latest record in the window, this avoids empty answers on `+1 ns` post-midnight gaps, intraday slivers, weekends, and exchange holidays.

## Instrument IDs

Catalog and live instrument IDs must match (see [Instrument identity](../../catalog/README.md#instrument-identity)):

- **CME Group venues**: Databento's client and Helix's reads of its DBN files key each `GLBX.MDP3` instrument under its definition's exchange MIC (`use_exchange_as_venue`), the MIC IB's adapter gives its exchange and LSE's client is asked by. `XCME`, `XCBT`, `XNYM`, and `XCEC` resolve to `GLBX.MDP3` by Nautilus' default venue-to-dataset mappings. Databento's inter-exchange spread venues (`CBCM`, `NYUM`, `XFXS`) have no routing row.
- **Futures**: Dated contracts use Nautilus' two-digit year format (`GCZ26.XCEC`). Roots fill their dated contracts per slice; Databento continuous symbols (`GC.v.0.XCEC`) are rejected by LSE, so use calendar roots (`GC.XCEC`; see [Rolls](../../rolls/README.md)).
- **Equities (`XNAS`)**: Ticker under `XNAS` (`NVDA.XNAS`), with share classes separated by a space (`BRK B.XNAS`, matching Nautilus' default `share_class_space` because `.` separates symbol and venue). Stored as `Equity` in round lots (`min_lot_size_round_lot`). Nautilus returns the last record in the window and errors if none exists (`Instrument not found`).
- **OPRA options (`OPRA`)**: Padded OSI symbol under `OPRA` (`AAPL  261120C00355000.OPRA`). Because Databento OPRA records omit multiplier and tick size, Nautilus sets standard defaults of 100 shares (`decode_option_multiplier`) and `$0.01` tick. The underlying is the root Databento reports (`SPXW` for weeklies, `SPX` for monthlies).
- **CME Group options**: Two-digit future code, space, right, and strike (`OGF27 P3500.XCEC`, raw symbol `OGF7 P3500`), with the underlying set to the target dated future (`GCG27`) and multiplier from `unit_of_measure_qty`. Contracts without a defined multiplier are skipped.

## Option definitions

Option series definitions download before the node fill starts (`DatabentoHistory::write_option_definitions`). Because Nautilus' Databento data client cannot expand parent symbols via `request_instrument` without querying the entire dataset, Helix fetches daily parent-symbol DBN files (for example, `OG.OPT` on `GLBX.MDP3` or `SPXW.OPT` on `OPRA.PILLAR`) and decodes them with `DatabentoDataLoader` under the exchange MIC (`databento::read_options`), as the client keys them. Files stored under `databento/` are re-read under the MIC.

For each option contract (excluding user-defined spreads), Helix writes its earliest definition in the span unless an equally early definition already exists in the catalog, preserving earliest-listing `ts_init` semantics ([Option series replay](../../option_series/README.md#replay)).

### Relisted contracts

CME occasionally terminates a listing early and relists the same symbol with different terms (for example, `OGF27` strikes moved from `GCM7` to `GCG7` in February 2025). Databento emits terminated listings with an expiration earlier than the message timestamp.

`Listings` processes definitions chronologically and keeps the first definition of the latest active listing:

- Terminated definitions (`expiration < ts_sent`) end the prior listing and are not written.
- A subsequent definition with new terms replaces the ended listing; changed terms without a prior termination log a warning and keep the original listing.
- If a catalog already holds an ended listing and a later fill discovers a relisting, the fill fails naming the contract (because Nautilus cannot delete catalog definitions, remove that contract's directory under `option_contract/` and refill). Backfilling earlier dates preserves an already-stored relisting.

### Session-day lookback

Contracts join an active option set at the first midnight UTC refresh at or after their earliest definition ([Option series contract set](../../option_series/README.md#contract-set)). To catch contracts listed before `--start` (especially across weekends, holidays, or OPRA's morning definition release), Helix steps backward weekday by weekday until at least one product on the venue returns definitions, capped at `WEEKDAYS_BEFORE` weekdays (one week) without needing an exchange holiday calendar.

### Cached DBN files

Daily downloads cache at `databento/<dataset>/<parent_symbol>/<date>.definition.dbn.zst` inside the catalog directory (`DefinitionFiles`):

- Refills reuse cached files and only query Databento for missing days (delete a file to force a re-download).
- Empty non-session days (such as Saturdays) save as empty files so they are not re-queried; incomplete current days past dataset end are skipped until complete.
- Downloads write to a temporary sibling file and rename atomically on completion.
- Fills make two streaming passes (selecting definitions from lightweight metadata first, then batch-writing chosen definitions and querying only referenced contracts from the catalog) so memory scales at roughly 100 bytes per contract.
- Transient 5xx errors (such as `504`), timeouts, and connection drops retry with backoff via Nautilus' `RetryManager`; other errors abort the fill naming the day.

## Tests

Unit and fixture tests live in `src/venues/databento` (with captured definitions in `test_data/`). Mock-peer CME Group, `XNAS`, and `OPRA` fills live in `src/venues/lse`, option series tests in `src/option_series`, and IB-vs-Databento definition parity tests in `src/venues/ib`.
