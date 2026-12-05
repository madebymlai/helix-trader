# Option series

An option series tracks all calls and puts of configured option products on an underlying across its nearest expiries. Strategies declare option series in `[data].series` (`OptionSeries`; see [`config/model_option_flow.toml`](../../config/model_option_flow.toml)). A deterministic set rule selects active contracts over time, and `Rotator` notifies the strategy whenever the active set changes.

This module is venue-agnostic; contract naming and capabilities come from `OPTION_ROWS` in the [routing table](../venues/mod.rs).

## Entry format

In `[data].series`, `option_underlying` replaces `instrument_id` so the entry is treated strictly as an option series:

- **Futures root** (listed in the roll calendar, e.g., `GC.XCEC`): Tracks options whose underlying is any dated contract of that root.
- **Direct underlying** (e.g., `SPX.OPRA` or `SPXW.OPRA`): Tracks options directly on that underlying.

An option's underlying is the value written by Nautilus' Databento decoder. On OPRA, Databento sets the underlying to the option root itself, so `SPX.OPRA` (monthlies) and `SPXW.OPRA` (weeklies) are separate series; listing product `SPXW` under `SPX.OPRA` is rejected (verified on captured definitions in [`tests.rs`](tests.rs)).

Config validation rejects entries with empty or duplicate `products`, missing or zero `expiries`, invalid keys, unsupported venues, or data kinds other than `trades` (both the CME Group venues and `OPRA` serve option trades only; see [LSE](../venues/lse/README.md)).

Products must be listed explicitly because Databento parent symbology queries one product at a time (e.g., `OG.OPT`) rather than all products on an underlying:

- **CME Group venues** (`XCME`, `XCBT`, `XNYM`, `XCEC`): Product code precedes the month code and two-digit year (`OG1F27 C3700` -> `OG1`).
- **`OPRA`**: Product is the OCC root in the first six characters (`SPXW  261218C06000000` -> `SPXW`).

## Contract set

At any timestamp `t`, `set_at` selects every call and put across all strikes of the listed products in the nearest `expiries` distinct expiry timestamps strictly after `t`:

- **Shared expiries**: Contracts expiring at the exact same instant count as one expiry across all listed products. If fewer expiries exist than requested, all known expiries are included.
- **Listing refresh**: A contract becomes eligible at the first daily refresh (`REFRESH`, 00:00 UTC) at or after its earliest definition's `ts_init`. Strikes listed intraday join at the next midnight UTC in both backtest and live runs.
- **Underlying match**: Matches the named underlying or, for a futures root, any dated contract matching `rolls::dated_root_of` across all futures month codes (for example, `OG` September/October options exercise into `GCV`, even though `GC` never rolls through October).

Active contracts are filtered from Nautilus' cache (`Cache::instruments`) by venue, underlying, and expiry.

## Underlyings

For an option series on a futures root, Helix also subscribes to and replays trades for every dated future backing an active option (`OptionSeries::future_of`, `OptionSet::underlyings`, such as `GCV26` for October `OG` options). This keeps Nautilus' cache populated with the underlying price that `GreeksCalculator` reads (`Cache::price`, `PriceType::Mid` then `Last`), even when that future is not the roll calendar's front contract.

- Backing futures trades update the cache only; features attached to the option series receive option trades exclusively.
- Non-root underlyings (`SPX.OPRA`, `SPXW.OPRA`) do not auto-load an underlying series because no provider defines OPRA index/equity roots as traded instruments here. Declare a separate series if a feature needs the underlying price.

## Rotation

`Rotator` mirrors `Roller` ([Rolls](../rolls/README.md)). At strategy startup it returns the initial contract sets, then schedules alerts 1 ns before each expiry or midnight refresh (1 ns early because backtests deliver data before alerts at the same timestamp).

On each rotation, `ModelHandle` updates subscriptions and notifies features (`FeatureSet::rotate`):

- Subscriptions add newly joining options and backing futures and drop leaving ones, preserving any contract still used by another series. Root rolls also keep pre-roll futures subscribed while an option series still references them (`Rotator::reads`, `Subscriptions::roll`).
- Every feature or event filter reading an option series must implement `OptionSetHandler` (refused at build without one; see [Model features](../model/README.md#features-and-data)).
- Trades preserve provider aggressor sides where available; for unsigned feeds (such as LSE US options), use `model::features::TickRule`.
- Option series subscribe via plain trade subscriptions because Nautilus' built-in option chain carries quotes and Greeks only.

## Replay

Backtests and dataset runs read option definitions from the catalog and fail before building the node if a listed product has no definitions on the venue or maps to a different underlying.

Each contract replays over the slices where it belongs to the active set (ending 1 ns before departure), and backing futures replay over their merged slices (`DataRequirements::option_slices`). Contracts register at startup using their stored `ts_init`; slices without stored trades log warnings like any other series.

When multiple definitions exist for the same contract, the contract counts from its earliest `ts_init` (`OptionSeries::defined`). Nautilus registers definitions in `ts_init` order, deduplicating identical definitions and failing if two definitions for one contract differ in terms other than timestamps.

## Fill

`fill-catalog` populates option series in two phases (`venues::fill_history`):

1. **Definitions**: Fetches each product's definitions from Databento first so contracts listed prior to the fill window count from their earliest definition regardless of fill order (see [Databento option definitions](../venues/databento/README.md#option-definitions)).
2. **Trades**: Computes active contract and backing-future slices from the catalog (`DataRequirements::option_slices`) and fills each contract's trades over its active slices through the node fill (LSE for the CME Group venues and `OPRA`, an empty stretch in growing windows; see [LSE fill windows](../venues/lse/README.md#fill-windows-and-quotas)).

Products with no definitions or wrong underlyings fail before the node starts. Standard resume and quota rules apply ([Catalog](../catalog/README.md#fill-paths)), with three option-specific behaviors:

- Nautilus records empty coverage only adjacent to existing files (`record_empty_coverage`), so contracts with zero trades in a slice are re-requested on every refill.
- Strikes unlisted by LSE remain in the set with no trades; LSE warns once per fill and continues (backtests warn on the empty slice; live runs warn once and stream nothing for that strike).
- Because LSE returns "no rows" for dates prior to its option history start ([LSE exports](../../crates/lse/README.md#exports)), refills cannot distinguish missing history from zero-trade days and retry those contracts each run.

## Live

Live runs fetch option definitions from the venue's live definitions client (`venues::option_definitions`, IB for the CME Group venues and `OPRA`; see [IB option series](../venues/ib/README.md#option-series)).

At startup, a model strategy requests definitions (`Rotator::live`, `Rotator::request`). Once the response arrives (`ModelHandle::on_data_response`), Helix computes initial sets, runs catalog-first warmup for active contracts and backing futures, and subscribes to live trades on LSE (CME Group venues at CME Level 1; `OPRA` via underlying chains; see [LSE live](../venues/lse/README.md#option-series)). Decisions wait until warmup finishes.

### Start failures

Because definition loading completes asynchronously after `on_start` returns (where Nautilus would only log errors), fatal start failures explicitly shut down the node (`shutdown_system`):

- Definition request failure.
- A product whose contracts belong to a different underlying.
- A series with zero contracts across all listed products.
- An active set (plus backing futures and other venue series) exceeding LSE's CME Level 1 contract cap (`venues::StreamLimits`), either at startup, on rotation, or during a root roll that retains the pre-roll future.
- An index underlying (on `OPRA`, IB loads stock chains only, yielding zero contracts).

If one product in a multi-product series has no currently listed contracts (for example, a weekly product between cycles), it is logged and skipped until listed, unlike backtests which reject products with no definitions over the full window.

### Live listing timestamps

Because IB stamps contracts at fetch time rather than exchange listing time, live contracts count from the latest midnight refresh at startup and from the next midnight refresh for newly discovered strikes.

`Rotator` re-requests definitions `DEFINITIONS_LEAD` (15 minutes) before each midnight refresh so newly listed strikes join at midnight, matching backtests. Failed refreshes log an error and retry at the next cycle. If a response contains fewer than `expiries + 1` expiries, the query window doubles up to 366 days; beyond that, the rotator logs a warning and uses the available expiries.

Two minor backtest-vs-live differences remain for newly listed intraday strikes (affecting less than one day):

- At startup, a strike listed since the last midnight joins immediately rather than at the next midnight.
- A strike appearing within the 15-minute pre-refresh lead joins one refresh later.

### IB and Databento parity

Live IB definitions and catalog Databento definitions must agree on ID, strike, right, expiry, underlying, and multiplier (pinned by `drift_ib_and_databento_define_an_option_alike`):

- **CME Group options**: Exact match at the pinned Nautilus revision, IB's ID keyed under its exchange's MIC (`convert_exchange_to_mic_venue`) and Databento's under its definition's exchange (`use_exchange_as_venue`).
- **`OPRA` equity options**: Match except expiry timestamp: IB uses session close (21:15 UTC for `AAPL`) while Databento uses last trade (21:00 UTC), shifting live rotation by 15 minutes during a zero-trade window.
- **`OPRA` index options**: Incompatible: IB assigns `SPXW` options to `^SPX` while Databento assigns them to `SPXW` (see [IB option series](../venues/ib/README.md#option-series)).
