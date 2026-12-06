# Helix Trader 0.4.0

Released on TBD (UTC).

### Enhancements

- Added `ZN.XCBT`, `6E.XCME` and `6J.XCME` to the futures roll calendar with the `third-wednesday-of-delivery-month` IMM rule
- Added `Training::train_over` and `Dataset::prepare` so `train --from --to` replays missing dataset days once across a span with unsettled tail retention
- Added `Feature::on_roll` and `EventFilter::on_roll` default hooks so multi-root indicators can reset only the rolling root while preserving history
- Added live runs of option series whose IB symbols only start alike across venues, such as `GC.XCEC` beside `G.OPRA`
- Added live option series on any CME Group product, IB's chain asked on the exchange of the underlying's MIC rather than a product table
- Added `lse::CmeGroupVenue`, the MICs of CME, CBOT, NYMEX and COMEX, which helix's routing table and LSE's client take CME Globex contracts under
- Added index CFD support (`AssetClass::Index`, `base_currency: None`) to `ctrader` for cash and forward indices, refusing spread-betting and test symbols

### Breaking Changes

- Removed `PlainStrategy`, `ModelStrategy`, `ModelPart` and `Visitor::{plain,model}`; implement `Runnable`, `Part::features` and `Visitor::visit`
- Changed `Mode::Backtest` and `Mode::Dataset` to take `deciding_from: Timestamp`; pass the replay's decision start
- Changed CME Group contracts' venue from `GLBX` to their exchange's MIC (`GC.XCEC`); rewrite or refill the catalog's CME data, rebuild datasets and models
- Changed IB contracts loaded other than by id, such as an option chain's, to take their exchange's MIC (`NYSE` is `XNYS`); name such instruments by MIC
- Changed `StreamLimit::new` to take the venues a limit counts together; pass `vec![venue]` for one
- Changed calibration's Horseshoe prior global scale from 1 to 2; train again
- Changed the store version to 19 and `PICKED_FEATURES` to `picked_side`, `signed_side_call_z` and `level_z`; train again
- Changed `Line`, `CenteredSlope` and `Expected` to carry `center`, `scale`, `level_z` and `side_call_z`; update struct literals

### Fixes

- Fixed Databento definition requests during catalog fills to align to UTC midnight with a five-weekday lookback within each dataset's range
- Fixed `ctrader` and `lse` clients to verify live session readiness on `connect`, roll back partial starts and wait for recovering sessions
- Fixed dataset replays (`Mode::Dataset`) to suppress target brackets before `deciding_from` via `Warmup::backtest`
- Fixed backtests to warm up over `[start - warmup, end]`, suppress warmup decisions via `Warmup::backtest` and report returns from `--start`
- Fixed live warmup on futures roots to request historical contract slices and deliver rolls in `ts_init` order across `[now - warmup, now]`
- Fixed option fills keeping a listing CME ended and relisted under the same symbol, such as 234 `OGF27` strikes in February 2025
- Fixed option fills asking Databento again for empty days and stopping at a gateway 504: each day is kept as a DBN file in the catalog's `databento/`
- Fixed Ridge meta exploding expected R when an out-of-fold primary draws a tiny slope, and dropped rounding-noise-only columns in Ridge and calibration
- Fixed LSE fills asking an empty stretch, such as a strike that never traded, once a day on every refill: it is asked in windows doubling up to 32 days
- Fixed live recording refusing rows that share the last `ts_init` before a daily promotion: they now reach the catalog together

### Internal Improvements

- Changed the remaining out-of-line unit test files into inline `#[cfg(test)]` modules inside their parent source files
- Changed the Nautilus pin to `c09af0cc` (0.70.0), Rust to 1.100.1 and `bollard` to 0.22.0, the versions Nautilus takes
- Added `live::node::turn` and `lse::testing::node_turn`, held by a test while it builds a `LiveNode`: Nautilus now allows one a process
- Changed the workspace lints to Nautilus': `default_trait_access`, `doc_markdown`, `explicit_deref_methods`, `large_digit_groups` and the semicolon lints
- Changed CI to skip the rust job when every changed file builds no Rust, such as docs or tooling (`scripts/plan-ci.bash`)
- Improved option fills to hold each contract's terms and times alone, reading its definition files twice, and to ask the catalog for the contracts read alone
- Changed LSE's exports to ask a window in one export, halved when LSE refuses it as too wide, the last two UTC days and book or orders hours apart

### Documentation Updates

- Changed the root README to fold the workflow commands into Quick start using the `model_ema` example
- Changed the root README opening and "What Helix solves" bullet list into a prose Introduction section
- Changed the root README workflow snippet to fit within GitHub's code block width without horizontal scrolling
- Changed the README banner to the emerald and cyan helix, keeping the previous one as `docs/assets/banner-backup.svg`
- Changed the documented reasons IB keeps its own catalog writer, after Nautilus' changes in `c09af0cc`
- Changed LSE's documentation snapshot to LSE's docs of 5 December 2026 and documented the free plan's ten-year history window
- Renamed `docs/documenting-code.md` to `docs/documentation.md` and added README writing and maintenance rules
- Changed all module, venue, and adapter READMEs to match Nautilus' concise documentation style while preserving technical constraints and references
- Removed the backtest guide's advice to seed strategy randomness, which no option of helix acts on

---

# Helix Trader 0.3.0

Released on 2026-12-01 (UTC).

### Enhancements

- Added `backtest --trades <path>`, writing each position to Parquet with the R its trade was sent at, a model decision's expected R and the entry's bid and ask
- Added `FeatureSetBuilder::event_filter`: a model strategy's indicator that limits its decisions, dataset rows and trades to the grid ticks it marks as events
- Added `EventTimes`, the times an edge event filter records, so live keeps an event that a later one read before a late decision callback would replace
- Added the example strategy `model_cross`: `model_ema` with an event filter, a cross of the simple averages of Nautilus' MACD (`config/model_cross.toml`)
- Added option series to `[data] series`, `{ data, option_underlying, products, expiries }`, replayed by a backtest and a dataset run on GLBX and OPRA
- Added the dated futures an option series on a futures root sits on to what it reads, so Nautilus' cache holds each underlying's price
- Added `Rotator`, which moves a strategy's option series through their sets at each expiry and refresh, in a backtest and live
- Added `OptionSetHandler`, a feature's reset hook at each change of an option series' set, and `TickRule`, signing trades that carry no aggressor side
- Added CME Globex options to LSE's history: a `GLBX` option (`OGF27 P3500.GLBX`) is found in LSE's `cme_options` by name, right and expiry
- Added LSE's aggressor side to the trades of `GLBX` contracts and options and `XNAS` stocks; trades LSE gives no side keep none
- Added option series to `fill-catalog`: each product's definitions from Databento by parent symbol, then each contract's trades over its slices in the set
- Added the example strategy `model_option_flow`: gold options' premium signed by side and weighted by Nautilus' delta (`config/model_option_flow.toml`)
- Added option series to live runs: definitions from IB's option chain at the start and before each refresh, trades from LSE as each contract joins the set
- Added `option_underlyings` to LSE's client config: an OPRA underlying's chain and a GLBX underlying's options at Level 1, trades with their aggressor side
- Added `Declared::primary` and `Declared::meta`: a model strategy's feature read by one level alone, its level in the dataset fingerprint
- Added `LastValue`: a feature of the latest point of a custom series, declared from an empty `[indicators]` table and read by a `ReadCustom`
- Added a warning on a live or backtest decision not made for a reference size of none, naming the reference stake, the dataset balance and the one R
- Added the picked side's payoff features to a filtering meta's row, after its features and before `PICKED_FEATURES`
- Added `TrainingSet::weighted`, a weight per row that every learner fits by, and `model::spans`, each row's uniqueness and overlap kernel
- Added out-of-fold calibration: 5 purged, re-based folds over the whole window, with published models fitted on all of it
- Added shrinkage of each calibration slope by its t-statistic under a Horseshoe prior, its variance over the overlap of the rows' trades (`Spans`)
- Added LightGBM `min_sum_hessian_in_leaf` (default `200.0`, counting leaf horizons) and restored `min_data_in_leaf` default to `20` (raw rows)
- Added load-time and fit-time warnings when a LightGBM level cannot form two leaves and will fit a constant model
- Added `LevelFeatures::pair_names` and `pair_row`: a two-sided primary's row of its features, then `mean_<p>` and `diff_<p>` of the sides' payoffs
- Added `"any"` as a side's margin in `[model.primary]`'s per-side `margin` (`SideMargin::Any`), which any finite expected R clears
- Added LightGBM's `lambda_l2`, `bagging_fraction`, `bagging_freq`, `extra_trees`, `min_gain_to_split` and `max_depth`, each off by default
- Added an opt-in Huber `objective` to LightGBM (`huber`) and PerpetualBooster (`huber_loss`); squared loss stays the default
- Added load-time checks of PerpetualBooster's `memory_limit`, `budget`, `iteration_limit` and `objective`, and of any learner's at `LearnerConfig::fit`
- Added an average bag's rows and horizons to the LightGBM warnings of a level that cannot split, while it bags
- Added the `ridge` learner, `learner = { kind = "ridge", lambda = 1.0 }`: a penalized line on standardized features, on squared error or Huber's loss
- Added each calibrated level's picks to `train`'s report: the rows of its window its rule picks on its out-of-fold predictions

### Breaking Changes

- Changed `[model]` to share `decision`, `target`, `retrain` and `dataset`; move `window`, `min_horizons` (was `min_rows`) and `learner` to `[model.primary]`
- Changed `[model.meta]` to take a `label`; write `margin = "0.2R"` as `label = { net_r = { margin = "0.2R" } }`
- Changed `[model] margins` to the primary's label's `margin`; write `label = { net_r = { margin = { long = "0.5R" } } }` in `[model.primary]`
- Changed the store version to 18 and a model set to a directory per level, `primary/` and `meta/`; train again
- Changed `ModelConfig`, `StoredModelSet` and `ModelSet` to hold their levels in `Levels`, and replaced `MetaConfig` with `LevelConfig`; read each level there
- Removed `MetaMargin`; a meta's margin is the `R` of its `label`'s `Margin::Single`, taken at `R::reached_by`
- Renamed `Fits::sides`, `Reached::sides` and train's `Rows of the sides` to `primary`; match `Rows of the primary`
- Changed the dataset version to 13, so every dataset and model store is keyed anew; build the datasets and train again
- Replaced `side_names`, `side_row`, `meta_names` and `meta_row` with `LevelFeatures`'s; take a level's from `FeatureSet::level`
- Changed `DecidingModels::decide` to take each side's payoff features; read `DatasetRow::payoffs`
- Changed `ModelHandle::decide` to take the decision timer's `TimeEvent` and decide at its scheduled time; pass it the event `on_time_event` gets
- Changed a model target ATR without `bar_interval` to be refused on a decision interval under one minute; set its `bar_interval`
- Changed `Backtest` and `DataRequirements` to take `options` and `Series` to have `Options`; set `options: vec![]` where no option series is read
- Changed `Subscriptions::roll` to take what the option series read, kept on the pre contract; pass `Rotator::reads`, or `&[]` with no option series
- Changed `Mode::Live` to take `limits`, the contracts the run's live data streams at once; pass `venues::stream_limits`, or `StreamLimits::default()`
- Changed `LevelFeatures::meta_names` to take the picked side's payoff names and `meta_row` each side's payoff and the `Picked`; pass them
- Removed `FeatureSetBuilder::custom` and `FeatureSet::handled_custom`; declare a `LastValue` from its table and read `FeatureSet::custom`
- Changed the `warmup` of `config/model_ema.toml`, `model_cross.toml` and `model_option_flow.toml` to `336h`; build their datasets and train again
- Changed a dataset run to fail on a side whose reference size rounds to none, as on a denial; raise `[model] dataset`'s `balance` or `[trade] risk`
- Changed `NoTarget` to display its cause, carry its instrument and, on `NoSize`, the stake and balance; match the variants' new fields
- Changed `Targets::open` to take the run's `SettledRows`, which a size of none fails; pass the rows `on_order_denied` takes
- Changed the dataset balance of `model_ema`, `model_cross` and `model_option_flow` to 100,000 USD; build their datasets and train again
- Removed `calibration` from `[model.primary]` and `[model.meta]`, refused at load; remove the key, as a level is calibrated out of fold
- Renamed `min_rows` to `min_horizons` (refused at load), counting each fold's independent horizons (`Horizons`); rename and size against those
- Changed LightGBM's `min_data_in_leaf` default to `20` (raw rows) and moved the `200.0` floor to `min_sum_hessian_in_leaf` (horizons); set it for short windows
- Changed `PICKED_FEATURES` to `picked_side`, `expected_r`, `signed_side_call` and `level`; train again
- Replaced the payoff feature `entry_cost` with `spread_r` and `commission_r`, the round trip's spread and commission; build the datasets and train again
- Changed `Ksplit`'s side call to a `CenteredSlope` and `apply` to take both predictions, dropping `fit`; read `beta` and `center`, fit each part by its `fit`
- Changed `Reached` to hold `Rows` with `Slice` (rows and `Horizons`) and `min_horizons`, and `train` to report them; match the new lines
- Changed a two-sided primary to a level model on `(Y_L + Y_S) / 2` and a side-call model on `Y_L - Y_S`, in `level.json` and `side_call.json`; train again
- Changed `Pair` to an enum of `OneSide` and `Orthogonal`, as `StoredLevel` is, and `ModelManifest::side` to `role`; read `Pair::expect` and match `ModelRole`
- Removed `SideRow` and `DatasetRow::side`; build a level's row by `LevelFeatures::side_row` or `pair_row` from `DatasetRow::payoffs`
- Renamed `SideModel` to `ComponentModel`, removed `Pair::new` and `Pair::side`, and changed `StoredModel::load` to take its `ModelRole`; build a `Pair` variant
- Changed `DecidingModels::pick_among` to take the primary's features and each side's payoffs; pass `DatasetRow::payoffs`
- Changed `Margins` and `payoff::pick` to hold each side's margin as a `SideMargin`; write a margin `r` as `SideMargin::AtLeast(r)`
- Changed `LightGbmConfig` and `PerpetualConfig` to hold their regularization and `objective`; build them by `builder()` or add the fields to literals
- Changed `[model.meta]` to learn its pick's R less the primary's `E'`, calibrated by a `CenteredSlope`, and to expect `E'` plus it; train again
- Changed `ModelManifest::calibration` to a `ModelCalibration` and a meta's model to `LoadedMeta`; match its variant, load it by `StoredModel::load_meta`

### Fixes

- Fixed a `GLBX` book deltas fill or warmup from LSE failing at its orders' first trade row; LSE's trade and fill rows give no delta
- Fixed backtests dropping a fill's P&L when the account cannot book its commission's currency, now refused before the run, naming the pair that converts it
- Fixed the backtest report listing a converted commission as `Commission outside PnL`; each cost is in the currency its account books it in
- Fixed a staged file overlapping the catalog failing every later promotion and clean stop; it is set aside as `.feather.refused`
- Fixed a catalog path not in UTF-8 opening the catalog at its lossy conversion; it is now refused, naming the path
- Fixed a train weighing rows whose trades overlap as independent: each row of a fold or window fit is weighted by its uniqueness
- Fixed a filtering meta reading the primary's side call unsigned by the side picked, which its trees had to split on the side to read
- Fixed a model entry's `EXPECTED_R:` tag holding the primary's expected R when a meta took its trade; it holds the meta's
- Fixed `entry_cost` mixing the round trip's spread with one fill's commission, so one value held different drags on a time-only target
- Fixed a calibration slope clipped at 1.5, which held a regularized learner's expected R under what its predictions foresee

### Internal Improvements

- Changed the folders of the example strategies to `src/strategy/examples/<name>/`; their modules and command-line names stay as they were
- Changed `replayed_quotes` to document its batch read as Nautilus' own API rather than a `Temporary` workaround
- Changed the Nautilus pin to `067cfa2`
- Added gated live tests filling a day of a CME option's trades and of an option series from LSE, their definitions from Databento
- Added drift tests of IB's and Databento's definitions of a GLBX and an OPRA option and of IB's weekly expiry against LSE's listing, and a gated IB chain test
- Changed the files vendored from `nautilus_engineering` to `6d56c40`: markdownlint-cli2 0.24.2 and two rustfmt options
- Changed the Rust formatting check to `nautilus_engineering`'s `check-rust-formatting`, over whole files and module declaration order
- Changed the gated option series fill test to count each contract once, beside the definition recording its window's day as asked
- Added synthetic calibration scenarios at a cost drawn per decision and on 1R and 2R brackets, and the calibrated level's error against the true level
- Added synthetic calibration scenarios of a regularized LightGBM of 30 rounds, at a learning rate of 0.01 on an edge and of 0.001 on none
- Added synthetic calibration scenarios of a weak edge over 10 features, a small window, tail and fat-tailed edges, a tight margin, Huber and PerpetualBooster
- Added synthetic calibration scenarios of Ridge on fifteen features: a weak linear edge under normal and fat-tailed noise, Huber's loss on the latter, and none
- Added synthetic scenarios of a meta behind a primary of `"any"`: a regime-conditional edge, a meta feature of noise, and no edge

### Documentation Updates

- Added `src/strategy/examples/README.md`: the example strategies are reference implementations, not for production, and their results are no evidence
- Added to the model guide the measured cost of a one-second decision grid against one minute, in a train and in a backtest
- Changed the README's quick-start commands to wrap over several lines, so they read without scrolling
- Added to the LSE READMEs how Nautilus' `GreeksCalculator` takes a dividend yield for an option's cost of carry
- Changed the model guide's warmup to state the closure rule alone, each example config working out its own warmup in a comment
- Changed the model guide to describe a two-sided primary's level and side-call models, their payoff row, calibration, roles and files
- Added a `Learners` section to the model guide on linear vs. tree learners and squared vs. Huber loss, linked from the strategy guide
- Changed the module READMEs into short sections and lists, each fact in one home, probe results and capture history removed

---

# Helix Trader 0.2.0

Released on 2026-11-20 (UTC).

### Enhancements

- Added `bar_interval` to model target ATR tables for sizing trades on bars other than the decision cadence
- Added overlapping model dataset targets while executable model entries wait for the previous trade to clear
- Added `train --from --to`, training a periodic strategy at each retrain time of a span and listing the times that failed
- Added a live retrain at a node's start of the latest retrain time whose model set the store lacks
- Added a live retrain's `train` output to the node's Nautilus log, a log record per line
- Added run figures to `train`'s report per retrain time: wall and CPU time, peak memory, dataset days and each fit and calibration slice's rows
- Added features on any list of series, any kinds, instruments and futures roots, each update reaching a feature once, in the order it comes
- Added a live warmup handing features their series' history in time order as a replay does, built bars included, ending incomplete past 2 GiB or out of order

### Breaking Changes

- Removed `Backtest::venue_oms`: `run` uses the broker's position mode and `run_dataset` hedges on every venue; omit the field from Rust struct literals
- Changed the Rust target ATR fields to `Option<TargetAtrConfig>`; convert existing `AtrArgs` with `.into()` when setting them in struct literals
- Changed LSE WebSocket option-chain subscriptions to count references; match each successful `subscribe_options` call with one `unsubscribe_options` call
- Changed `SeriesSlice` to hold `CatalogSeries`, `from` and `to`; use `series.instrument_id()` for the contract and `series.key()` for the catalog key
- Removed `FillRequest::instrument_id`; pass the `InstrumentId` to non-bar `FillData` variants and use `request.data.instrument_id()` to read the target
- Changed `fill_catalog`, its fetch callback and `IbHistory::data` to use `CatalogSeries`; pass a slice to the writer and a series reference to each fetch
- Removed the holdout gate: a train fails only on `min_rows`, a non-finite output or a failed probe; judge a config's models by a backtest's scores
- Renamed `[model] holdout` and `[model.meta] holdout` to `calibration`, the window's last part, calibrated on and not fitted on; rename the key
- Removed `min_trades` and `min_expectancy` from `[model]` and `[model.meta]`; drop them
- Changed `[model]` and `[model.meta]` to require `min_rows`, the fewest rows of each fit and calibration slice; set it to at least 1
- Changed the model store to one model set per train, its sides, their calibration and its meta published together at its retrain time; train again
- Changed `backtest` of a model strategy to train nothing, refusing a store with no model set at its start; run `train` over the backtest's span first
- Changed `train`'s report to a block per retrain time, opening `the train at <t>:`, the set published, already published or failed; match the first line
- Changed a meta model to learn from an out-of-fold pair fitted a meta window before the retrain time, so a periodic strategy's meta ships from its first train
- Changed a newest model set failing its load checks to stop new entries, naming it, until it loads; remove its directory and train it again
- Changed a never-retrained `train --at t` to train a model set at `t` unless one is published there; train it only at the time it is to trade from
- Changed live retrains to wait for a catalog interval end at or after the cutoff for each bar source and tick series, skipping one due while another runs
- Changed `RetrainActor::new` to take the strategy's `ModelStore`; pass the store the strategy reads
- Renamed the store of a strategy's model sets to `ModelStore` and `ModelBlueprint::model_set` to `model_store`, `ModelSet` now naming one train's models
- Renamed `model::holdout` to `model::earnings`; import `Earnings`, `Trades`, `Trade`, `MetaMargin` and `STRESS` from it
- Renamed `Kept` to `Failure`, its `Failed` to `Error`, and `Outcome`'s `Kept` to `Failed` and `InUse` to `AlreadyPublished`; match the new names
- Removed `Holdout`, `Refusal`, `Minimums`, `PairCalibration`, `ModelCalibration`, `Step`, `Kept::Waiting` and `Retrain::in_use`, their concepts gone
- Removed `ModelManifest`'s `holdout`, `strategy_id` and `valid_from`; read a side's pair calibration from `StoredModelSet::calibration`
- Changed `Trained` to hold one `Outcome` of the model set, `Outcome::Published` its directory; read `trained.outcome` in place of each model's
- Changed `ModelStore::publish` to return the model set's directory, and `Dataset::settled` the days it read beside its rows
- Removed `WalkForward::prepare`, `Schedule::ensure_trades`, `Plan::fits` and `Plan::meta_after_sides`; train with `Training::train_at`
- Removed `DecidingModels::pick`; decide with `DecidingModels::decide`, or pick within a model set with `DecidingModels::pick_among`
- Removed `Models::iter`, `Models::as_ref` and `Models::map`; read the `long`, `short` and `meta` fields
- Removed the `fake` learner from builds without the `test-support` feature; use `baseline`, `lightgbm` or `perpetual`
- Removed `heartbeat` from `CTraderWebSocketClient::connect` and `CTraderSession::connect_to`; drop it, the session heartbeats every 10 s
- Removed `keepalive_secs` from `LseWebSocketClient::connect`; drop it, the client pings every 25 s
- Removed `Deserialize` from `TickSeries`; read tick series through a strategy config's `[data]` series
- Removed `Launcher::in_process` outside the crate's own tests
- Removed `FeatureSetBuilder`'s `quotes`, `trades`, `bars`, `depth`, `deltas`, `over_bracket`; use `feature` on a list of series, and `bracket` for the width
- Changed `OverBracket` to be a feature's `Feature::over_bracket`, handed the width `FeatureSetBuilder::bracket` takes; return `Some(self)` from it
- Changed `Warmup`'s `feeding`, `feeding_ticks`, `feeding_books` and `feeding_custom` to take the series their indicator reads; pass them first
- Changed `NodeFill::run` to take its node's clock factory, whose clock LSE's client reads the time from; pass `|| Rc::new(RefCell::new(LiveClock::default()))`
- Changed OPRA definitions from Databento to the standard contract's multiplier of 100, Nautilus' decoder default; fill a fresh catalog for stored contracts

### Security

- Fixed a crash during a publish leaving a model set listed with truncated model files: the files are synced to disk before the manifest is written

### Fixes

- Fixed a meta model deciding beside the sides of another train, as when a later train's meta waited or failed
- Fixed a train whose meta failed, or that stopped between its sides' publishes, leaving its sides published without the rest of its models
- Fixed IB quote and trade fills losing ticks at each page boundary and the window's last second, IB leaving out a request's end second

### Internal Improvements

- Changed the code's comments to `docs/documenting-code.md`'s standard, a third fewer words in shorter sentences, as Nautilus writes them
- Added issue templates: bug report, enhancement request and upstream tracking, each with its rules
- Changed the model feature set to supply its warmup inputs from feature declarations
- Changed walk-forward scoring to evaluate each side once per row and use the same meta verdict as trading decisions
- Added `check-release-entries`, a pre-commit hook capping each entry of the release in progress at one line of 160 characters
- Improved the LSE fill tests' run time, their mock called at 6000 calls a minute instead of 60
- Changed `cargo deny` to ignore the unmaintained `chrono`, `chrono-tz` and `humantime` advisories, transitive through Arrow, DataFusion and `object_store`
- Changed the dev and test builds to compile dependencies at `opt-level` 1, as Nautilus does, running the backtest tests 3 to 8 times faster
- Improved the slowest tests' run time: the streaming tests stop once data is staged or promoted, and the model tests skip unread trains and quotes
- Improved the tests to `docs/testing.md`'s standard: `#[case]` parametrization, duplicates removed, bounded waits and expected values worked by hand
- Added binary tests of the command line's refusals (`tests/backtest/cli.rs`) in place of in-process parses
- Changed the backtest fee model and live recording to set Nautilus' `charge_commission_once` and `promote_on_close` rather than rely on their defaults
- Removed `lse`'s `LseHttpClient::with_retry`, a test hook
- Changed the live warmup's hold of live data and the hooks feeding it to be marked `Temporary` at each site, citing helix-trader#16
- Changed the Nautilus pin to `2d844b3`, a catalog's book delta warmup opening with one snapshot at its start rather than one per window

### Documentation Updates

- Changed `docs/testing.md` to ask for test doc comments only where they clarify, as Nautilus does, and a test file's scenario in its module doc
- Added `docs/documenting-code.md`, Nautilus' standard for comments and doc comments adapted to helix
- Added the Apache-2.0 license, `LICENSE`, as the `license` of every crate
- Changed `docs/architecture.md` to state the architecture as rules, each naming the module that owns it
- Changed the live guide to distinguish a catalog interval's end from the time of its last row
- Changed the pull request template to cite upstream issues and pull requests without adding backlinks
- Changed the release steps to open the next release's version in `Cargo.toml` with its section, as Nautilus does
- Changed `docs/releases.md` to cap an entry at 160 characters, its how and why going in the pull request

---

# Helix Trader 0.1.0

Released on 2026-11-16 (UTC).

### Breaking Changes

- Changed `ModelHandle::new` to take `&ModelBlueprint` and `&Mode`; pass references
- Removed `venues::bracket_exits_tag`: IB links a bracket's exits in its own OCA group, so they carry Nautilus' tags alone; drop its calls
- Changed `ctrader` to deny a time in force cTrader does not honor: FOK, a stop market's IOC, a market order's `AT_THE_OPEN` or `AT_THE_CLOSE`, and bracket legs other than GTC; send market orders GTC, IOC or DAY, limits GTC, GTD or IOC, stop markets GTC or GTD, and legs GTC

### Fixes

- Fixed `ctrader` failing to build without its `test-support` feature; `TokenPair` and `SpotEvents` are public whatever the features
- Fixed `ctrader` reporting an order refused at execution as cancelled: an order cancelled unfilled with its deal rejected is rejected, with the deal's status and `rejectReason`
- Fixed `ctrader` leaving a limit IOC working as a GTC order: it goes as a `MARKET_RANGE` based at its price with no slippage, filled at the price or better or rejected

### Internal Improvements

- Added Nautilus' rustfmt, taplo, markdownlint, yamllint and spelling standards, vendored from `nautilus_engineering`, and the pre-commit hooks that run them
- Added Nautilus' workspace clippy lints and a clippy hook denying warnings
- Added `clippy.toml` bans on wall-clock reads, raw tokio spawns and raw sockets, pointing to Nautilus' clock, runtime and `nautilus_network`, tests included
- Added the `check-workarounds` hook: each workaround cites the `nautilus_trader` or `helix-trader` issue that retires it
- Added CI: the hooks, clippy and the tests on every push and pull request, and a weekly run against Nautilus' `develop`, the workarounds' issues and `nautilus_engineering`
- Added `RELEASES.md` and the release workflow that tags and publishes it
- Added a pull request template: summary, type of change, migration and the Nautilus-native, tests and release-notes checklist
- Added `cargo doc` with warnings denied, `cargo-machete` and a 3-day crate release cooldown to the hooks and CI
- Added Nautilus' commit message check: a capitalized subject of 60 characters at most, a body wrapped at 79
- Added `cargo-deny` with Nautilus' policy (advisories, licenses, duplicate crates, sources) to the hooks, CI and the weekly run
- Added the offline check that internal markdown links resolve (lychee)
- Changed CI to run the tests with `cargo-nextest`, a hung test failing after 10 minutes
- Added Nautilus' convention checks to the hooks: tests, `anyhow`, tokio, error and logging use, `std::fmt` and Nautilus imports, Rust formatting, `# Errors` and `# Panics` docs, `Cargo.toml` layout, hidden characters, Unicode typography and non-Latin text
- Added actionlint and yamlfmt to the hooks
- Changed every test to `#[rstest]`, as Nautilus writes its tests
- Changed the crates to share one version, in `[workspace.package]`
- Changed the pull request checklist to run the hooks against `develop`, as CI does, so the checks of changed lines read the branch's changes
- Changed the pull request checklist to ask for tests as `docs/testing.md` sets them
- Renamed the cTrader, Databento and OKX fixture folders `testdata/` to `test_data/`, as Nautilus and the LSE crate name them
- Changed the tests that pin a library behavior helix relies on into drift tests, `drift_*`, each citing what it pins, and removed the assertions that only re-proved a library

### Documentation Updates

- Added OKX's denial of a bracket to the OKX guide, until nautilus_trader#5668
- Renamed `docs/ARCHITECTURE.md` to `docs/architecture.md`
- Added `docs/releases.md`, the release notes standard and release steps
- Changed spelling to American English
- Changed the `# Errors` and `# Panics` sections to Nautilus' wording
- Added each crate's feature flags to its README
- Added `docs/testing.md`, Nautilus' testing standard adapted to helix: its testing policy, layers and conventions, and helix's seams from the binary's commands to the live tests
- Documented the LSE book stream's panic on a non-book series and the target exits' error on a non-finite ATR

---

<!-- markdownlint-configure-file { "MD001": false, "MD025": false } -->
