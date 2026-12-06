# Model strategies

Read the [strategy guide](../strategy/README.md) first for config structure, series declarations, sizing, bars, and warmup. See [Backtest](../backtest/README.md), [Live](../live/README.md), and [Rolls](../rolls/README.md) for runtime operations.

Reference examples (bound by the [examples disclaimer](../strategy/examples/README.md)):

- **Basic model**: [`model_ema/`](../strategy/examples/model_ema/) and [`config/model_ema.toml`](../../config/model_ema.toml).
- **Event filter**: [`model_cross/`](../strategy/examples/model_cross/) and [`config/model_cross.toml`](../../config/model_cross.toml).
- **Option series**: [`model_option_flow/`](../strategy/examples/model_option_flow/) and [`config/model_option_flow.toml`](../../config/model_option_flow.toml).

## Authoring and decisions

A model strategy's `Part` sets `TAKES_MODEL = true`, builds its `FeatureSet` via `Part::features`, and delegates `Part::reads` to `model::reads`. Implement `strategy::Runnable` (`Runnable::new` creates `ModelHandle::from_config(&config, &mode)`, which derives `StandardConfig::blueprint`) and export `visit` with `visitor.visit::<S>()`.

`ModelHandle` makes decisions but never submits orders directly. The strategy forwards order and time events to the handle (routing time events to `orders::on_time_event` first) and calls `orders::arm_open_trades` on start.

`ModelBlueprint` ([`blueprint.rs`](blueprint.rs)) owns the strategy ID, feature set, model config, and data requirements (keeping filesystem paths separate) and computes the dataset fingerprint. Every strategy instance and dataset replay requires fresh mutable feature state.

### Levels and labels

A model strategy has up to two levels configured under `[model]` (shared keys: `decision`, `target`, `retrain`, `dataset`). `[model.primary]` (required) and `[model.meta]` (optional) each specify `label`, `learner`, `window`, and `min_horizons` (see [`config.rs`](config.rs)):

```toml
[model.primary]
label = { net_r = { margin = { long = "any", short = "any" } } }
learner = { kind = "lightgbm" }
window = "720h"
min_horizons = 300

[model.meta]
label = { net_r = { margin = "0.2R" } }
learner = { kind = "lightgbm" }
window = "720h"
min_horizons = 100
```

Each level's `label` names the target quantity (`net_r`, realized net R) and embeds its decision rule via `margin`:

- **Primary (per-side table)**: `margin = { long = "...", short = "..." }` selects which side to trade. Omitting a side disables it. Both sides' models calibrate jointly (`Pair`; see [Training](#training)).
- **Meta (single threshold)**: `margin = "0.2R"` (a concrete R value, never `"any"`) accepts or rejects the primary's pick using one residual model calibrated by centered slope ([Meta-labeling](#meta-labeling)).

Only two level combinations are valid: a standalone primary with per-side `margin`, or that primary paired with a meta with a single `margin`. Invalid combinations or margin strings fail config load.

### Features and data

Features live in an ordered `FeatureSet` built with `FeatureSetBuilder` ([`features.rs`](features.rs)) from data sources, a feature-code version, and warmup duration. Every feature is a Nautilus indicator implementing `Feature::value`.

#### Declaration and delivery

- **Series list**: Declare each feature once (`FeatureSetBuilder::feature`) with the list of series it reads (bars, quotes, trades, depth, deltas, custom series, or option series across any instruments or roots).
- **Routing**: Features receive updates only for their declared series in Nautilus delivery order (using `Feature::custom_handler` for custom data). TOML tables pass arguments only; Rust code controls feature membership and series.
- **Rolls**: Series on a futures root read the front contract; at each roll, root series switch to the post-roll contract and call `Feature::on_roll` / `EventFilter::on_roll` once per slot with the rolling root and `Transition` (defaulting to a full `Indicator::reset`), while non-root series remain untouched ([Rolls](../rolls/README.md)).
- **Requirements and fingerprint**: Declared features and the target ATR determine the series checked against `[data].series`. Adding, removing, or reordering any feature or series changes the dataset fingerprint.

#### Option series

Features reading an [option series](../option_series/README.md) receive every trade of every active contract in delivery order (never the backing futures trades used to price the underlying in cache):

- Every feature or event filter reading an option series must supply `OptionSetHandler` (`Feature::option_set_handler`; build fails without it). The handler receives the active set at start and on each rotation (with `OptionContract` definitions cached) and drops state for departing contracts.
- Use `TickRule` to sign trades on unsigned feeds (such as LSE US options).

#### Feature level scoping

Features feed both levels by default unless scoped in code with `Declared::new("x").primary()` or `.meta()` (TOML never marks levels):

- Every feature is computed and stored in the dataset regardless of level scope, so one dataset supports any primary/meta split.
- Each level's input row contains shared features plus its own scoped features in declaration order, followed by rule-specific columns (`LevelFeatures` in [`features.rs`](features.rs)): a two-sided primary appends `mean_<p>` and `diff_<p>` payoff features; a one-sided primary appends that side's payoff features; a meta appends the picked side's payoff features plus `PICKED_FEATURES` ([Meta-labeling](#meta-labeling)).
- Scoping a feature to `.meta()` when `[model.meta]` is absent fails `ModelBlueprint::new`. Moving a feature between levels changes the fingerprint.

#### Event filter

A `FeatureSet` may declare one optional event filter (`FeatureSetBuilder::event_filter`) configured via `[indicators.<name>]` and implementing `EventFilter::is_event(previous, now)` (see [`model_cross/`](../strategy/examples/model_cross/)):

- Time-only filters (such as sessions) need no series; data-driven filters join the set's subscriptions, warmup, roll resets, and `[data].series` checks. Custom series require `EventFilter::custom_handler`, and bracket-aware filters use `EventFilter::over_bracket`.
- An event filter is never a model input (excluded from feature vectors and dataset columns). Declare the same indicator separately as a feature if the model should also read it.
- Event filters apply to both levels (cannot be scoped to primary or meta). Duplicate filters fail build. Its config table, arguments, and series enter the dataset fingerprint.

#### Features over the bracket

Indicators implementing `Feature::over_bracket` read the target's bracket width, cadence, and time limit via `FeatureSetBuilder::bracket`, sharing the target setter's ATR. Build fails if a bracket-dependent feature lacks a bracket width, if an unused bracket width is supplied, or if two widths are set.

#### Live warmup and custom data

Model features are not registered with Nautilus' strategy indicator registry; `Warmup` delivers their bars, ticks, books, and custom data directly ([Strategy warmup](../strategy/README.md#warmup)):

- Temporary: Until Nautilus holds live ticks/bars for actor indicators (helix-trader#16) and merges warmup history across data types in time order (helix-trader#46), `Warmup` buffers live data until the last historical window finishes and replays it in arrival order with event-time deduplication. Wire callbacks with `model_data_hooks!`.
- Because Nautilus' `Indicator` trait has no custom-data callback, features reading custom series must provide `Feature::custom_handler` (rejected at build otherwise). Use `LastValue` (`Declared<LastValueArgs<R>>` with an empty `[indicators.<name>]` table and a `ReadCustom` implementation `R`) to expose the latest value of a custom series.
- Every custom series read by features is checked symmetrically against `[data].series` and included verbatim in the dataset fingerprint. Features never query the cache for custom data.

### Cadence and decision

Decision timers align to epoch boundaries and fire after the shared bar-build delay plus a small safety margin ([Bars and sessions](../strategy/README.md#bars-and-sessions)).

A decision is eligible only when all three hold (otherwise no dataset row, target, score, or trade is emitted; stale or non-event ticks log at `DEBUG`):

1. Fresh market data arrived for the traded instrument since the previous grid point (custom data or other instruments do not count).
2. If an event filter is present, it is initialized and reports an event at this tick.
3. Every feature is initialized (rolls call `on_roll`, which defaults to resetting features and event filters until re-initialized on the new contract).

During backtest and live execution, the model skips new entries while the strategy has an open order or position on the traded instrument; once flat and clear, the next eligible decision can enter.

Use the event filter for every market-based decision about when to trade (time, session, regime, or signal) so the model trains and scores only on tradable events. Filter model outputs downstream strictly for account or execution state (open positions, loss limits, venue downtime, or cross-instrument prioritization).

#### Event times

Edge filters (crosses, sweeps, bursts) record event `ts_init` timestamps in `EventTimes` ([`features/event_times.rs`](features/event_times.rs)) and check whether an event occurred in `(previous_grid, decision_time]`. Consecutive grid ticks therefore tile time with zero gaps or double-counting and at most one grid interval of latency.

Pass the timer's scheduled `TimeEvent::ts_event` into `ModelHandle::decide` rather than reading the live wall clock (which drifts by callback lag). Minor live-vs-backtest differences remain:

- Data stamped `<= decision_time` still queued behind the timer arrives after the callback, missing that tick and excluded from the next window.
- Events arriving during callback lag (`> decision_time`) belong to the next decision without overwriting prior events.
- Features read during the callback can see a few milliseconds of post-grid data that backtests do not.

Make event filters depend solely on data within the warmup window and the grid so backtests and per-day dataset replays trigger identical events. Long-memory recursive filters (such as EMAs) can diverge on small gaps; [`cross.rs`](../strategy/examples/model_cross/cross.rs) uses simple averages to stay bounded. Finer grids incur roughly 0.5 us per non-event timer tick without improving timing past the event source's resolution.

### Decision rule

`ModelHandle` loads the latest valid primary `Pair` from a single train timestamp ([`store.rs`](store.rs)) and never mixes models from different trains or runs half of a two-sided pair. Live decisions also wait for all warmup requests to complete.

- **Two-sided primary**: Fits a level model for mean R (`C = (Y_L + Y_S) / 2`) and a side-call model for spread R (`D = Y_L - Y_S`) on the same feature row. After calibration (`Ksplit` in [`calibration.rs`](calibration.rs)), expected net R is `E'_long = C' + D'/2` and `E'_short = C' - D'/2` (`Pair::expect`).
- **One-sided primary**: Fits one model of that side's net R using level features plus that side's payoff features, calibrated by its level line alone.
- **Selection**: A side clears when its finite `E'` is `>=` its configured margin (`"any"` accepts any finite `E'`; non-finite values never clear). The higher clearing `E'` wins; exact ties produce no trade. On two-sided `{ long = "any", short = "any" }`, `C'` cancels so direction comes purely from `D' != 0`, and a flat or shrunk `beta_D == 0` ties both sides and skips trading. On one-sided `{ long = "any" }`, every finite `C'` passes even if `beta_C == 0`.
- **No-trade guards**: No valid model set, cold/zero ATR, an exit rounded onto the reference price, or zero reference size produce no trade. Missing instruments always error even without a model.
- **With a meta model**: Set primary margins to `"any"` so the meta controls the threshold ([Margins in sequence](#margins-in-sequence)).

Live execution, meta replay, and walk-forward scoring share this exact decision path.

### Reference stake and the strategy's stake

Models always train and compute payoff features at one **reference stake**: 1x `[trade].risk` applied to the fixed `[model].dataset` balance (converted to the instrument's P&L currency via `[trade].conversions` when currencies differ) using `Trade::size` / `calculate_fixed_risk_position_size`.

- Dataset rows and live payoff features never read live account equity, so model inputs stay invariant across account sizes, replay P&L, and strategy stake multipliers.
- Price moves, spreads, rate commissions, and per-quantity commissions cancel in R. Per-order fixed commissions, quote-size slippage, and minimum-size rounding depend on reference size, so setting a dataset balance much larger than live capital understates per-order commission drag in R.
- If reference size rounds to zero, dataset builds fail immediately (see [Denials fail the build](#denials-fail-the-build)), while live runs log a warning and skip the decision. Changing risk, dataset balance, or conversions changes the dataset fingerprint.

#### Strategy stake

`decision.trade()` returns an unsized trade with immutable instrument, side, exits, time limit, and `one_r`. The strategy submits it at its chosen stake via `decision.trade().send(self, stake, rates)` (or skips it):

- Entry orders are tagged with `EXPECTED_R` from the gating level (`meta_expected_r` when meta is configured, else primary `expected_r`), which appears in [backtest trades output](../backtest/README.md#trades-file).
- Because metrics are in R, scaling strategy stake keeps model scores valid (except for per-order fixed commission drift when staking far from the reference size). Changing instrument, exits, or holding time invalidates scores.
- On IB, exits and time closes are not reduce-only in datasets or live ([IB orders](../venues/ib/README.md#orders)).

## Targets and datasets

Configure one `[model].target`: either a `bracket` (requiring both take-profit and stop-loss) or a time-only target (requiring its own `atr` beside `limit`). Brackets own their own `atr` when using ATR distances; redundant or partial exits fail validation ([`targets.rs`](targets.rs)).

### ATR bar interval

Set `bar_interval` under `model.target.bracket.atr` (or `model.target.atr` for time-only targets) to decouple ATR bar length from decision cadence (for example, 14 x 15-minute ATR bars on 1-minute decisions):

- Omitting `bar_interval` defaults to decision-length bars; decision intervals below 1 minute require an explicit `bar_interval` so ATR does not shrink inside the spread.
- Intervals where an ATR bar can close within 10 ms after a decision grid tick are rejected at load.
- Warmup must cover at least `period * bar_interval` plus one extra bar for live mid-bar starts (history requests skip partial leading bars).

### Dataset runs

A dataset run opens both long and short target trades on every eligible decision on a simulated hedging venue at the reference stake:

- Exits may mix basis-point and ATR distances and round to the nearest tick. ATR bars derive from the traded instrument's quotes, trades, or source bars.
- Market/data edge cases (cold or zero ATR, missing reference price, exit rounded to reference price, missing FX conversion rate) leave the decision unsettled, logging a warning and omitting the row without failing the build.
- Inverse instruments, commissions outside the instrument's P&L currency, and unreachable dataset balance currencies fail startup before any build (`backtest::refuse_balance`).

#### Frozen account

Dataset venues enable Nautilus' `frozen_account` (balance never changes from simulated losses) and set maximum `Decimal` leverage so margin rounds to zero while keeping all other risk-engine checks active. Margin feasibility is verified later by actual backtests and live brokers, not during dataset generation.

#### Denials fail the build

If Nautilus' risk engine denies a target order (for example, quantity below minimum) or reference size rounds to zero, the dataset build immediately shuts down and fails naming the decision timestamp, side, reference stake, dataset balance, and `one_r`. Dropping high-volatility wide-stop hours silently would bias training; raise `[model].dataset` balance or `[trade].risk` instead.

### Dataset venue

`[model].dataset` defines the simulated execution environment baked into the dataset fingerprint (for example, `dataset = { commission = { per_quantity = "0.035 USD" }, balance = "10000 USD" }`):

- `commission` (`per_order`, `rate`, or `per_quantity` in the instrument's P&L currency) is netted out of targets and payoff features.
- `balance` sets the reference stake equity (in the P&L currency or reachable via `[trade].conversions`).
- Optional `latency` (positive duration, e.g., `"150ms"`) delays dataset order commands identically to `backtest --latency`.
- All three enter the fingerprint so `train`, `backtest`, and `live` share one consistent store; backtest CLI flags (`--commission`, `--balance`, `--latency`) affect only the simulated trading account.

#### Latency caveats

- **Settlement extension**: Delayed time closes settle up to `latency + 1m` past `limit`. Builds replay that tail past the last day and only cache a day once replay clears `day_end + limit + latency + 1m`. Configs with `limit < latency + 1m` are rejected so time alerts cannot fire while entries are still in flight.
- **Fast-move selection bias**: Bracket exits compute from the decision-time reference price. Under latency, if price crosses an exit before the delayed entry fills, the stop (via `reject_stop_orders`) or post-only take profit (cTrader/OKX) is rejected, unsettling the decision and dropping its row. Latency-built datasets therefore drop the fastest post-decision moves.
- `limit` may exceed decision cadence because the dataset hedging venue isolates overlapping decision targets.

### Payoff features and rows

Target payoff features are appended automatically without TOML declaration (`PayoffFeature` in [`targets.rs`](targets.rs)): `spread_r` and `commission_r` for all targets, plus `take_profit_r` and `stop_loss_r` for brackets, normalized by each side's unit. Longs enter at ask and exit at bid; shorts enter at bid and exit at ask (bars/trades without quotes incur zero spread and both commissions). Spread and commission stay separate because liquidity and price-to-unit scaling vary independently.

Each `DatasetRow` ([`dataset.rs`](dataset.rs)) is self-contained:

- Unit equals `exact_reference_qty * multiplier * one_r` in P&L currency (sub-cent units are valid); realized R is `realized_pnl / unit`.
- Rows record only after both sides close; rejected, unfilled, or end-of-run open targets produce no row. Bars-only fills are optimistic ([Backtest fill model](../backtest/README.md#fills-and-costs)).

### Building datasets

Datasets store by day keyed by strategy and fingerprint. Builds replay from `first_missing_day - warmup` through `last_day + limit (+ latency + 1m)` using existing catalog data (without fetching missing history), keeping `Warmup::is_warming()` true until `first_missing_day` (`Mode::Dataset { deciding_from }`) so no simulated target brackets open during the warmup prefix.

- **Warmup sizing**: Declare `FeatureSetBuilder::warmup` to cover the full causal dependency depth of every feature and event filter so replaying from `t - warmup` and from `t - warmup - Δ` agree at `t` (start-time invariance). Calendar-anchored or chained periodic refits must include the full anchor-plus-lookback depth, not just the inner lookback window. Recursive features (EMA, Wilder ATR) need roughly 5x to 10x their longest period to make start-state dependence negligible. Warmup is calendar time, so size it to cover required trading bars across the longest market closure (weekends/holidays). Longer warmups increase live history requests (one 23-hour request per series) and single-timestamp `train --at` replay time.
- **Maintenance**: Rebuilding deletes existing covered day files before rewriting. Never consolidate the dataset directory (consolidation destroys per-day intervals). Incomplete days at `train --at t` replay up to `t` without caching as complete. Never run concurrent writers (such as a backtest and live retraining) against the same catalog and store.

## Training

Primary models regress realized net R at the reference stake over decisions in window `W` ending at `t` that settled by `t` (`limit` must be shorter than both primary and meta windows):

- **One-sided primary**: Fits one model of that side's `Y_s`.
- **Two-sided primary**: Fits two models on each decision row sharing weights, folds, and re-basing: a **level model** of mean R `(Y_L + Y_S) / 2` (capturing path-symmetric costs and bracket swing payoff) and a **side-call model** of spread R `Y_L - Y_S` (capturing directional move while canceling shared costs). Separate per-side trees would entangle direction and cost in every split.

Validate any change to learner defaults against the synthetic calibration benchmarks in [`walk/calibrated.rs`](walk/calibrated.rs).

### Out-of-fold calibration

Every level calibrates out of fold across its entire window split into five contiguous time folds (`CALIBRATION_FOLDS`):

1. Each fold's models train on all other window rows whose trade spans do not overlap the fold's `[first_decision, last_settlement]` interval (purged to prevent label leakage).
2. To eliminate leave-one-fold-out base-score anti-correlation on drifting series, each fold model predicts all window rows (features only) and shifts its held-out predictions so its unweighted window mean matches the full-window model's unweighted window mean.
3. Unweighted calibration fits across all re-based out-of-fold predictions: `Ksplit` (level line + centered side-call slope) for two-sided primaries, level line alone for one-sided primaries, and centered slope alone for meta models.
4. Published models train on the full window so deployed weights stay maximally fresh.

### Slope calibration

Each calibration slope fits by least squares shrunk via its own t-statistic under a scale-invariant Horseshoe prior (global scale `2`, clamped at `>= 0` with no upper cap). This scales heavily regularized learners back to true R while shrinking chance-elevated slopes toward zero to guard against winner's curse.

- **Overlap-aware variance**: The t-statistic variance uses the Gram overlap kernel across trade spans (`Spans` in [`spans.rs`](spans.rs)), discounting overlapping rows. Windows with `<= 2` effective independent rows or a unit-leverage point fit no slope.
- **Centering**: Two-sided side-call slopes center on the window prediction mean with no intercept so direction reflects cross-decision ranking rather than reversible window drift. One-sided primaries keep a level intercept for structural drift.

### Uniqueness weights

Every model fit (folds, published primary, out-of-fold pair, and meta) weights each row by its span uniqueness (`Spans::uniqueness` in [`spans.rs`](spans.rs)): the average `1 / concurrent_spans` over its `[decision, settlement]` lifetime in `(0, 1]`.

- Weights are not rescaled: disjoint trades weigh `1`, `n` identical overlapping trades weigh `1/n` each, and total weight equals effective independent horizons (`Horizons`).
- Calibration remains unweighted because its HC2 overlap variance already accounts for span overlap.

### What a train publishes

Each model manifest stores its `ModelRole`, `ModelCalibration`, uniqueness-weighted training mean baseline (picked-trade R mean for meta), and 16 verification probes spanning the window (`train.rs`, `StoredModelSet` in [`store.rs`](store.rs)). There is no internal holdout or per-refit promotion filter; evaluate models out of sample via `backtest` ([Scores](#scores)).

A train fails atomically (publishing nothing) if:

- Any fold's training set has fewer effective horizons than its level's `min_horizons` (about 4/5 of `window` minus purge, counted in uniqueness-weighted horizons; meta out-of-fold pairs use the primary's `min_horizons`).
- A learner rejects its inputs (for example, Ridge encountering `inf`).
- Any in-window prediction or calibration parameter is non-finite.
- Reloading a saved model fails to reproduce its 16 probe predictions bit for bit.

### Learners

Select a learner per level via `learner = { kind = ... }` (`LearnerConfig` in [`learner/`](learner/mod.rs)): `ridge`, `lightgbm`, `perpetual`, or `baseline` (uniqueness-weighted training mean). Settings validate both at config load and inside `LearnerConfig::fit`.

| Learner     | Best for                                                                                         | Key trade-offs and guards                                                                                                                                                                                                |
| ----------- | ------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `ridge`     | Additive edges spread thinly across noisy/correlated features or modest horizon counts.          | Imputes NaNs to mean, rejects `inf`. L2 `lambda` scales invariant to window size/overlap; calibration un-shrinks raw scale. Extrapolates linearly; misses interactions.                                                  |
| `lightgbm`  | Nonlinear thresholds, regime/payoff interactions, informative missingness, fast training.        | Needs `2 * min_sum_hessian_in_leaf` horizons per fold (default leaf floor `200` horizons; `min_data_in_leaf` floor `20` raw rows). Warns on constant-model bounds; `bagging_fraction < 1.0` requires `bagging_freq > 0`. |
| `perpetual` | Single-knob boosted trees (`budget`, `memory_limit`, optional `iteration_limit`) without tuning. | Slower fits, larger model files, and less control over leaf weight floors than LightGBM.                                                                                                                                 |

#### Squared error vs. Huber loss

All learners default to squared error (`"l2"` / `"squared_loss"`), which targets conditional mean `E[Y | X]` needed for expected-R decisions under skewed tails or asymmetric brackets.

Opt into Huber loss for symmetric fat tails where rare outliers dominate squared-error variance (`{ huber = { alpha = 2.0 } }` on LightGBM, `{ huber_loss = { delta = 2.0 } }` on Perpetual, `{ huber = { delta = 2.0 } }` on Ridge). Calibration always fits unclipped realized R. Under LightGBM Huber loss, hessians remain row uniqueness weights so `min_sum_hessian_in_leaf` and `lambda_l2` still count horizons; under Perpetual Huber loss, hessians shrink beyond `delta`. Settings left at defaults are omitted from the model set key.

### Scores

Backtest scores evaluate pre-trained models out of sample over each active model set's period ([Backtest retraining](../backtest/README.md#model-retraining)):

- Uses the identical decision path; ties count for neither side.
- Side prediction metrics cover all eligible rows with a valid model set; meta prediction metrics cover picked rows; meta earnings count trades clearing the meta margin.
- Earnings report in R via Nautilus' `Expectancy` and `WinRate` (scale-invariant across account balances). Skill, mean `R - E'`, calibration slope, and top-decile gap live in `ExpectedScore` ([`score.rs`](score.rs)).
- Includes 1.5x commission sensitivity on the same picks and comparisons against each level's training mean R baseline. Rows with failing model sets are excluded.

Scores describe pure model decisions; strategy reports diverge only where execution or account state filters trades.

### Meta-labeling

A meta model filters trades selected by the primary (it never replaces the primary with a rule).

#### Out-of-fold pair

Training at `t` with meta window `Wm` first trains an unstored out-of-fold primary pair as of `t - Wm` over `[t - Wm - W, t - Wm)` using the primary's config and `min_horizons`:

- The out-of-fold pair decides every settled row in `[t - Wm, t)`; its picks form the meta's training rows (non-picks are excluded).
- The published primary then trains fresh as of `t` and ships alongside the meta (which records `out_of_fold` in its manifest).
- Because the out-of-fold pair never saw `[t - Wm, t)`, meta calibration folds stay leak-free while the traded primary remains fresh.

#### Meta input row

Built consistently by `LevelFeatures::meta_row` ([`features.rs`](features.rs)) across training, live decisions, and scoring: meta-level features, picked side's payoff features, and `PICKED_FEATURES`:

- `picked_side` (`s`): `+1` for long, `-1` for short.
- `signed_side_call_z`: `s * side_call_z` (`0` for one-sided primaries).
- `level_z`: standardized primary level signal.

Standardizing primary signals as `(x - center) / scale` over the primary's calibration window (0 when slope is 0 or predictions are constant) removes scale jumps between the `t - Wm` out-of-fold primary and the freshly refit `t` primary.

#### Residual target

The meta regresses the residual `r = Y - E'` over the out-of-fold primary's expected R and calibrates with a zero-intercept `CenteredSlope` across its own five purged folds. At decision time, `E'_meta = E' + beta_m * (f - center)` (`LoadedMeta::predict_delta`):

- Shrinking the residual slope toward zero falls back gracefully to the primary's `E'` instead of double-shrinking primary conviction. A constant or baseline meta reproduces `E'` exactly.
- Omitting an intercept keeps the fresh `t` primary in control of overall level rather than injecting stale `t - Wm` mean residual noise.
- Trade-off: weak noiseless regime filters shrink more conservatively than a direct-R meta would.
- Meta baselines and scores still evaluate `E'_meta` against realized picked-trade R.

#### Margins in sequence

Primary margins and the meta margin filter sequentially. Set primary margins to `"any"` when using a meta model so the primary does not starve the meta of horizons or drop decisions whose edge lives in meta-only features. An out-of-fold two-sided primary with `beta_D == 0` emits zero picks and fails meta `min_horizons` rather than passing arbitrary ties. Every model set of a meta-enabled strategy must publish both primary and meta atomically.

### Scheduling

Training runs exclusively via `helix-trader train` before backtesting (backtests never train):

- `train --at t` builds and publishes the model set valid from `t`.
- `train --from a --to b` (periodic strategies only) walks every grid timestamp in `[a, b)` matching a backtest over the same range (starting from the last grid time `<= a`). It pre-plans against the store, replays the missing dataset span once up to the latest unpublished retrain time (never past `b` and keeping unsettled tail days in memory), and streams each timestamp's fit. An upfront dataset replay error fails fast without publishing; a per-timestamp fitting failure logs and continues, exiting non-zero at the end listing all failures.
- Because training is deterministic, existing published model sets for the same fingerprint and model set key are skipped as already published.
- Model sets are fully self-contained and atomic: any primary, out-of-fold pair, or meta failure publishes nothing and preserves earlier model sets. Incomplete directories lacking `model_set.json` are ignored and retrained.
- **Periodic vs. never-retrained**: Omit `[model].retrain` for never-retrained strategies (`train --at` only; live nodes run no retrain actor and pick up externally published models at the next decision). Periodic live nodes spawn `train --at t` automatically via the retrain actor ([Live retraining](../live/README.md#retraining)).

#### Train report

`train` prints runtime diagnostics per timestamp ([`report.rs`](report.rs)), not trading performance (judge edge via `backtest` scores). Zero picks is valid calibration behavior (`grep -c ': 0 of'` counts silent model sets). On Unix, CPU time and high-water RSS come from `getrusage` (incremental wall/CPU per block across spans).

## Store, validity and versions

Datasets and model stores are isolated by two cryptographic fingerprints (`fingerprint` in [`dataset.rs`](dataset.rs) and [`store.rs`](store.rs)):

- **Dataset fingerprint**: Ordered feature names, series lists, level scopes, normalized feature arguments; custom series, option series, and event filter definitions; feature version and warmup; decision cadence and non-zero bar-build delay; target and ATR settings; `[trade].risk`; `dataset::VERSION`, `[model].dataset` commission/balance/latency; and ordered `[trade].conversions`. Strategy-only indicator tables are excluded.
- **Model set key**: Retrain interval (partitioning periodic from never-retrained), each level's label/margin, non-default learner settings, window, `min_horizons`, meta presence, and `store::VERSION`.

`ModelStore` lays out each model set in `<valid_from>/` containing process-scoped model files under `primary/` and `meta/` plus `model_set.json` (holding two-sided primary calibration). The manifest writes last via fsync + atomic rename as the commit marker so partial writes never become visible.

At each decision, `ModelHandle` rescans the store and swaps atomically to the latest valid model set (preserving the previous listing if a directory scan fails).

### Load checks and recovery

Before activating a model set, `ModelHandle` verifies its fingerprint, ordered feature names/width, expected `ModelCalibration` for its role, and bit-exact reproduction of all 16 raw pre-calibration probes.

If the newest model set fails any check, new entries halt (the handle does not silently fall back to an older model set), open trades finish on their exits, and the handle retries on subsequent decisions. To repair a broken model set:

1. Delete its `<valid_from>/` directory.
2. Re-run `train --at <valid_from>` (required because `train` skips existing published timestamps).

### Versions

- **Feature version**: Bump when feature math changes without changing names, warmup, or config arguments (value-preserving refactors need no bump).
- **`store::VERSION`**: Bump for model file, manifest, or serialization format changes (retrains models while reusing datasets).
- **`dataset::VERSION`**: Bump for row-altering changes (shared target/fill/indicator behavior or dataset manifest changes). Update and commit golden rows alongside any dataset change:

```sh
GOLDEN_ROWS=write cargo test --test backtest backtest_golden_rows::
```
