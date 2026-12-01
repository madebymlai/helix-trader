# Model strategies

Read the [strategy guide](../strategy/README.md) first for config, series, orders, bars and warmup. For operation see [backtest](../backtest/README.md), [live](../live/README.md) and [rolls](../rolls/README.md).

Examples, each bound by the [examples' disclaimer](../strategy/examples/README.md):

- [`model_ema/`](../strategy/examples/model_ema/) and [`config/model_ema.toml`](../../config/model_ema.toml): a model strategy.
- [`model_cross/`](../strategy/examples/model_cross/) and [`config/model_cross.toml`](../../config/model_cross.toml): a model strategy with an event filter.
- [`model_option_flow/`](../strategy/examples/model_option_flow/) and [`config/model_option_flow.toml`](../../config/model_option_flow.toml): a feature on an option series.

## Authoring and decisions

A model strategy's `Part` sets `TAKES_MODEL`, builds the shared `FeatureSet` through `ModelPart::features`, and delegates `Part::reads` to `model::reads`. Implement `ModelStrategy`: `blueprint` builds the model from config, and `with_blueprint` constructs `ModelHandle::new(&blueprint, &mode)` for each mode. Register the strategy in `main.rs` for dataset, train, backtest and live.

The handle decides; it does not submit orders. The strategy forwards order and time events to the handle, time events first to the order module, and rearms open trades on start.

The validated blueprint ([`blueprint.rs`](blueprint.rs)) owns the strategy ID, features, model config and data requirements; paths stay separate. It computes the one fingerprint that keys the dataset and the stores, which includes the [dataset venue](#dataset-venue) the config declares. Each strategy and each dataset replay needs fresh mutable features.

### Levels and labels

A model strategy has two levels of models. `[model]` holds what both share: `decision`, `target`, `retrain` and `dataset`. `[model.primary]` (required) and `[model.meta]` (optional) each hold one level's `label`, `learner`, `window` and `min_horizons`, validated under that level's table, such as `model.meta.window` for a window not longer than the target's limit. The two parse into one value, `Levels`, which the store, the train and a decision each branch on in one place. See `ModelConfig` and `LevelConfig` in [`config.rs`](config.rs).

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

A level's label is a table named after what the level learns, and it holds the rule the level decides by, so a rule cannot sit on a label it does not fit. `net_r` learns each trade's realized net R and has one key, `margin` (`Margin`), whose form is the rule:

- A per-side table, `margin = { long, short }`, makes the level pick the side. Its models of the sides' R are calibrated together (`Pair`, see [Training](#training)), and each side is held to its margin (`SideMargin`). A side left out is not traded.
- A single value in R, `margin = "0.2R"` (not `"any"`), makes the level take or leave the side picked: one model of the pick's residual over the primary's expected R, calibrated by its centered slope (see [Meta-labeling](#meta-labeling)).

`realized_vol` learns the realized volatility of the traded instrument's series over the target's limit after a decision, relative to the trailing one before it, from the dataset's columns `realized_vol` and `base_vol` (see [Realized volatility](#realized-volatility)). Its rule is a `band = { floor, ceiling }` of forecast volatility over one R: the level passes or holds a decision and picks no side.

A margin is a value in R written with its suffix, such as `"0.5R"`, or `"any"` where a side's margin allows it (see [Decision rule](#decision-rule)). Only three pairs of levels load:

- A primary with a per-side `margin` alone.
- A primary with a per-side `margin` and a meta with a single `margin`.
- A `realized_vol` primary and a meta with a per-side `margin`, which picks the side of what the primary passes.

Any other combination, margin form or key is refused at load, naming the field.

### Features and data

A model's features are an ordered `FeatureSet` built with `FeatureSetBuilder` ([`features.rs`](features.rs)) from sources, a feature-code version and a warmup. A feature is a Nautilus indicator exposing `Feature::value`. Built-in moving averages do so, and a custom indicator supplies its argument type.

#### Declaration and delivery

- A feature is declared once (`FeatureSetBuilder::feature`) on the list of series it reads: any number and mix of bar types, tick series (quotes, trades, depth or deltas) and custom series (`Series`), on any instruments or futures roots. A single series is a list of one.
- It gets each update of its series once, in the order Nautilus delivers it, through Nautilus' handler for the update's kind or, for custom data, its own (`Feature::custom_handler`). An update no feature reads reaches none.
- Tables supply arguments only. Code chooses membership and series, and a table cannot add or remove features. `FeatureSetBuilder` documents how features are named.
- The set's tick series, bar types and last updates (the freshness a decision reads) gather over every series of every feature, each once.
- A series on a root reads the front contract. At a roll each moves to the post contract and the feature resets once, while its series on other instruments stay as they are (see [rolls](../rolls/README.md)).
- Declared features and the target's ATR determine the series checked against `[data].series`. The traded instrument's quotes that shared data requirements add are not extra declared series.
- The fingerprint carries each feature's whole series list, so adding, removing or reordering a series rebuilds the dataset and the models (see [Store](#store-validity-and-versions)).

#### Option series

A feature may read an option series among its series (see [option series](../option_series/README.md)). It gets each trade of each contract in the series' set once, in delivery order with its other series, and none of the futures a series on a root reads beside them for the cache's price of the underlying.

- It must have a reset hook (`Feature::option_set_handler`, an `OptionSetHandler`), and a build without one is refused. The handler is told the set at the start and at each change, with Nautilus' cache holding each member's `OptionContract`, and drops what it held of the contracts that left. Nothing else resets it.
- A feature signing trades that carry no side uses the tick rule (`TickRule`).
- The option series are subscribed and checked against `[data].series` as the other series are.

#### Levels of a feature

A feature is read by both levels unless its declaration names one alone: `Declared::new("x").primary()` or `.meta()`, in code, with the TOML marking no level.

- Every feature, whatever its level, is in the feature vector and the dataset's feature columns, so one dataset serves any split of the features between the levels.
- A level's row is the features of both levels and its own, in the order declared, then extras of its label's rule: a pair appends `mean_<p>` and `diff_<p>` of the target's payoff features, a one-sided level appends that side's payoff features, and a meta appends the picked side's payoff features and the picked features (see [Meta-labeling](#meta-labeling)). See `LevelFeatures` in [`features.rs`](features.rs).
- Each level's model manifests name exactly its row's features, and a decision builds each level's row from the decision's vector.
- A feature of the meta alone in a model without `[model.meta]` is refused when the model is built (`ModelBlueprint::new`), naming each such feature, since nothing would read it.
- Moving a feature between levels changes the fingerprint, so it retrains.

#### Event filter

A set may declare one event filter beside its features (`FeatureSetBuilder::event_filter`), on its list of series and from its `[indicators.<name>]` table as a feature is. It is an indicator implementing `EventFilter::is_event(previous, now)`, which says whether the decision at `now` is an event, `previous` being the grid point before it (see [Cadence and decision](#cadence-and-decision)). [`model_cross/`](../strategy/examples/model_cross/) is the example.

- A filter of time alone, a session, reads no series.
- Its series join the set's, so they are subscribed, warmed live, reset at a roll and checked against `[data].series` as a feature's are.
- On a custom series it needs a handler of its own (`EventFilter::custom_handler`), and it may be formed over the bracket as a feature can (`EventFilter::over_bracket`).
- It is never a model input: its name and value are in neither the feature vector nor the dataset's feature columns, and a feature from the same table keeps its name. Declare the same indicator as a feature too for the model to read it.
- It has no level, since it decides when the strategy decides, for both levels. A filter declared for a level, a second filter, and a filter on a custom series without a handler are each refused at build.
- Its table, arguments and series are in the fingerprint. An indicator table that only the strategy's own logic reads stays out of it.

#### Features over the bracket

Reading over the target's bracket is a property of the indicator, not of its declaration: a feature formed over it (`Feature::over_bracket`, declared on any list of series) reads the decision's bracket width, cadence and limit from the width the builder takes once (`FeatureSetBuilder::bracket`). It shares the target setter's ATR, so its width matches the decision's target. A set is refused at build if a feature over the bracket has no width, a width is given that no feature reads, or a second width is given. An indicator panics, rather than reading NaN, on a width it was never handed.

#### Live warmup and custom data

The set is registered with none of Nautilus' indicators. Its bars, quotes and trades reach it through the warmup, as the target's ATR's bars reach the ATR. The warmup protocol, including the hold of live data and its merge in time order, is in the [strategy guide](../strategy/README.md#warmup).

- Temporary until Nautilus holds live ticks and bars for actor indicators (helix-trader#16) and hands a warmup's history in time order across data types (helix-trader#46): live ticks and bars are held until the last warmup response, then delivered in arrival order, dropping data the history already covers by event time within each series, a bar by its close. Book depth and deltas reach features through the strategy's handlers (`on_book_depth`, `on_book_deltas`) and are held and deduplicated as quotes and trades are. Wire the hooks with `model_data_hooks!`.
- Nautilus' `Indicator` has no custom-data handler, and Nautilus hands custom data to the actor's `on_data` and `on_historical_data` alone. A feature may list custom series only if it gives a handler of its own (`Feature::custom_handler`, a `CustomHandler`), and a feature without one is refused at build, naming the series.
- Such a feature gets each point once, in delivery order among its other series, live, replayed and from the warmup, held and deduplicated by event time within each data type. A custom series on a root reads the front contract's data type and moves at a roll as the tick series do.
- A custom series is named whole, with its type name, identifier and metadata (`CustomSeries`), and the fingerprint carries it as the config names it, the root's on a root.
- A feature of the latest point of a custom series is a `LastValue`, declared as `Declared<LastValueArgs<R>>` over an empty `[indicators.<name>]` table. The read is code, `R` (a `ReadCustom`), so the table holds no arguments. It is cold until a point comes, and a roll of its root resets it until the first point after.
- The strategy reads each custom series its features read (`model::reads`). This is checked against `[data].series` both ways, with each series whole, as the cache keys its points: a series read and not listed is refused under `data.series`, and one listed and read by no feature under `data.series[i]`, each named.
- No feature reads Nautilus' cache for custom data. The warmup still caches its responses' custom points for the strategy's own cache reads (`strategy::warmup`).

### Cadence and decision

The cadence is epoch-aligned and fires after the shared bar-build delay plus a small margin (see [bars and sessions](../strategy/README.md#bars-and-sessions)).

A decision needs all of the following, and otherwise makes no row, target, score or trade, so dataset, training, walk-forward and trading see the same decisions. A stale decision and one that is no event are logged at debug.

- Fresh market data of the traded instrument since the previous grid point. Custom data or another instrument's activity is insufficient.
- With an event filter, an initialized filter and an event at this grid tick.
- Every feature initialized. A roll resets features and the event filter, which must initialize on the new contract.

In backtest and live execution the model skips a new entry while its strategy has an outstanding order or open position on the traded instrument. A time limit schedules a close and does not confirm a fill. Once the trade is clear, the next eligible decision can enter.

Choose when the model is asked by the event filter, and filter its answer afterwards only for account or execution state:

- Every market-based choice of when to trade, by time, session, regime or signal, is an event filter. Filtering the answer for a market reason has the model learn and be scored on decisions it never trades.
- Only account or execution state filters the model's answer afterwards: an open position, a loss limit, a venue down, the choice among several instruments' decisions.

Behind a `realized_vol` primary, a decision passes only if its forecast over one R lies in the band, `floor ≤ base_vol · e^ŷ ≤ ceiling`, the ceiling only when set, `base_vol` being the `σ_base` the target setter reads at the decision, in units of one R (see [Realized volatility](#realized-volatility)). A forecast outside the band yields no trade.

- The meta's pair then picks the side as a primary pair does, its row then `volatility_forecast` (see [Meta-labeling](#meta-labeling)).
- The decision's expected R, its `EXPECTED_R:` tag, level and side call are those of the meta's pair, and its `meta_expected_r` is set only by a meta with a single `margin`.
- The decision carries the primary's forecast, `decision.volatility`, a `VolatilityForecast` a strategy may size by (see the [strategy guide](../strategy/README.md#sizing)). It is none behind a `net_r` primary.

#### Event times

An edge filter (a cross, a sweep, a burst) records the `ts_init` of each event in an `EventTimes` ([`features/event_times.rs`](features/event_times.rs)). It answers whether one lies after the previous grid point, the boundary freshness reads, and not after the decision's time. Consecutive decisions then tile the grid: an event between two grid points makes the next decision and none is counted twice. A session answers from the decision's time, and a regime from its own state. The delay from an event to its decision is at most one grid interval.

The decision's time is its timer's scheduled time, the `TimeEvent`'s `ts_event` that the strategy hands `ModelHandle::decide` from `on_time_event`. A backtest's clock reads that time in the callback. A live clock reads later by however long the callback waited, which would leave gaps and overlaps between consecutive decisions. Live and a backtest mark the same edge events, with these live differences:

- An event whose data, stamped by the decision's time, was still queued behind the decision's timer is read after the callback, so that decision is no event and the next window excludes it.
- A filter may read events after the decision's time, at most the callback's delay after it, before the callback ran. They are the next decision's and replace no event before them.
- The features are read in the callback, so they may read data that delay, a few milliseconds, after the decision's time, which a backtest's never do.

An event filter's answer must depend only on the data in its warmup and the grid. Then a backtest, whatever its start, marks the events its dataset days marked, each replayed from its own start, and otherwise it trades at a tick with no dataset row. An indicator that remembers where its replay started, such as an exponential average, breaks this when its event turns on a gap smaller than what is left of that start. [`cross.rs`](../strategy/examples/model_cross/cross.rs) gives the bound `model_cross` holds to with simple averages.

A finer grid costs its ticks that are no event, each still a timer event and a decision's checks: about 0.5 µs a tick (a probe's figure, not re-measured). A grid finer than the times its event filter's events can fall on decides at the same moments and only costs more.

### Decision rule

The handle decides from the latest valid primary of one train and valid-from time (`Pair`, [`store.rs`](store.rs)): a two-sided strategy's level and side-call models, or a one-sided strategy's model of its side.

- It never mixes the models of two trains and never uses one model of a two-sided pair alone. Live decisions wait for all warmup requests. The handle checks the event filter, initialized features and target ATR itself, so the strategy needs no check of its own.
- A two-sided primary's level model predicts the sides' mean R, `C`, and its side-call model the long's R less the short's, `D`, both from one row of the decision. Their calibration gives `C'` and `D'`, and each side's expected R `E'` is `C' + D'/2` for the long and `C' - D'/2` for the short (`Pair::expect`). A one-sided primary's model predicts its side's R from its level's features and that side's payoff features, calibrated by its level line alone. See `Ksplit` in [`calibration.rs`](calibration.rs) for the equations.
- Live, meta replay and walk-forward scores share this decision path.
- A side trades when its `E'` is at least its margin in R (`label = { net_r = { margin = { long = "0.5R", short = "0.5R" } } }` of `[model.primary]`). A margin of `"any"` has no floor: any finite `E'` clears it, however low. A non-finite `E'` clears no margin, `"any"` included. See `R` in [`strategy/risk.rs`](../strategy/risk.rs).
- The higher clearing `E'` wins and exact ties yield no trade, whatever the sides' units. A one-sided primary (`{ long = "any" }`) has no competing side, so every decision with a finite `C'` is picked even when `beta_C == 0`. On a two-sided primary (`{ long = "any", short = "any" }`) `C'` cancels between the sides, so the side with the larger `E'` (`D' != 0`) is picked, while a constant side-call model or a shrunk `beta_D == 0` ties both sides at `C'` and picks neither.
- No trade also follows from no valid pair, a cold or zero ATR, an exit rounded to the reference price, or a size of none at the reference stake. The target is set before model selection, so a missing instrument is an error even without a valid model.
- Behind a meta, set the primary's sides to `"any"` (see [Margins in sequence](#margins-in-sequence)).

### Reference stake and the strategy's stake

The model always works at one reference stake: the config's `[trade] risk`, multiple 1, of the dataset balance (`[model] dataset`) held as a constant equity, in the traded instrument's P&L currency. Each target side is sized there with the Nautilus function a strategy's send uses (`calculate_fixed_risk_position_size`, through `Trade::size`):

- The stake is divided over its one R: the stop's distance for a bracket, or the ATR for a time-only target, on the instrument's tick grid away from the reference price.
- The size is rounded down to the size increment and capped at the maximum quantity.
- Its unit is that R in money on that size, and its payoff features are at that size.
- Dataset rows and the handle's live payoff features are priced the same way, and the handle reads no equity. The model sees the same sizes in training and live whatever the account holds, whatever the dataset run's P&L, however the days were replayed and whatever the strategy stakes.

A balance in another currency is converted at each decision by the conversion module a strategy's send converts the account's equity with (`Rates::convert`), at Nautilus' cached mid rate of the pairs of `[trade] conversions`. A row's reference stake is of the balance at its decision's rate, a live decision's at the live rate, and its unit stays in the P&L currency. As for an account in the balance's currency, the reference size moves with the rate:

- What is proportional to the quantity cancels in R: price moves, the spread, rate and per-quantity commissions.
- What remains moves with the rate: a per-order commission's cost in R, slippage beyond a quote's size, and the thresholds of a size rounding to zero or below the instrument's minimum.
- A larger balance is therefore not R-neutral on every venue. A per-order commission's cost in R falls as the reference size grows, so a dataset balance above the account's capital overstates the R a smaller account trades at.

A side whose reference size rounds down to zero is no target. It fails a dataset run (see [A denial fails the run](#a-denial-fails-the-run)), and live the decision is not made, its reason logged as a warning naming the stake, the balance and the one R. Changing the risk, the dataset balance or the conversions changes the dataset fingerprint, so the model retrains.

#### The strategy's stake

A decision hands over its trade without a quantity. `decision.trade()` has the target's instrument, side, exits, time limit and one R, none of which the strategy can change. The strategy sends it at a stake of its own, `decision.trade().send(self, stake, rates)`, with the config's stake, `config.stake()`, or a multiple of it, `config.stake().times(k)`, picked by any rule of its own (the decision's `expected_r`, an `R`, and behind a volatility primary its `volatility`, among its inputs), and `config.rates()`. A strategy may also drop the trade.

- The send is sized on the equity of the account its orders are checked against, converted into the instrument's P&L currency at those rates, as every trade is (see the [strategy guide](../strategy/README.md)). Dataset targets use the same trade path at the reference stake (`Trade::send_at`).
- The send tags the entry with the expected net R of the level that gated it, `EXPECTED_R:0.42R` (read by `orders::entry_expected_r`): the meta's, `meta_expected_r`, when `[model.meta]` is configured, else the primary's `E'`, `expected_r`. A backtest's trades file carries it (see [backtest](../backtest/README.md#trades-file)).
- Changing the strategy's instrument, exits or holding time invalidates its models' scores. Its size does not, every figure being in R. With a commission per order, a strategy staking far from the reference trades at a different R than the model expected.
- IB exits and time closes are not reduce-only, in datasets as live (see [IB](../venues/ib/README.md#trading-and-warmup)).

## Targets and datasets

A strategy has one `[model]` target: a bracket with both take profit and stop, or a time-only trade.

- A time-only target requires its own ATR beside the limit. A bracket owns its ATR, and a redundant ATR beside it is refused. A lone exit, or an exit beside the limit, is rejected.
- The ATR must warm within the warmup. Read prices from the decision.
- See `Target` and `TargetConfig::validate` in [`targets.rs`](targets.rs) for the shapes and validation.

### ATR bar interval

With one-minute decisions, `model.target.bracket.atr = { period = 14, bar_interval = "15m" }` sizes the bracket from 14 completed quarter-hour bars. At 10:15 both the training label and the executable order use the ATR including the bar just closed, and at 10:16 they use the same ATR distance around the new entry reference. For a time-only target, set `bar_interval` in `model.target.atr` instead.

- Omitted, it uses decision-length bars. A decision interval under one minute refuses that at load, since bars of a second or so give an ATR inside the spread, so a stop the venue rejects.
- A distinct interval is refused if any ATR bar could close within 10 ms after a decision grid point, before the decision timer fires.
- The warmup must cover the period at the selected interval (3h30m in this example). Allow an extra bar when starting live between closes: a history request skips its partial first bar, and decisions wait if the ATR is still cold.

### Dataset runs

A dataset run opens long and short target trades at each decision on a simulated hedging venue, each at the reference stake of the dataset balance.

- Exits may mix basis-point and ATR distances and are rounded to the nearest tick. A bracket's ATR argument table is allowed only when an ATR distance is used. ATR bars derive from the traded instrument's declared quotes, trades or compatible source bars.
- A cold or zero ATR, no reference price, or an exit rounded to the reference price leaves the target unsettled. Each is a state of the market or the data, untradeable at any balance, so a dataset run logs the reason and goes on, while a live decision suppresses it. A missing instrument errors before orders.
- Inverse instruments, and commissions in a currency other than the instrument's P&L currency, fail dataset startup and error at live decisions, since a commission is not converted.
- A dataset balance in another currency is converted at each decision's rate (see [reference stake](#reference-stake-and-the-strategys-stake)). Dataset runs replay the pairs as the data requirements carry them, a cTrader pair's quotes or an IB pair's 1-minute BID and ASK bars, and keep no base currency.
- A decision with no rate, before a pair's first quote or, for an IB pair, its first BID and ASK bars, sets no target. A dataset run logs it and stores no row, so a day with no rate builds no rows, as a day with no data of the instrument does. Live, the decision is not made and its reason is logged.
- A dataset balance whose currency the pairs do not reach the P&L currency from fails dataset startup. The check is the one a backtest's `--balance` passes (`backtest::refuse_balance`, see [backtest](../backtest/README.md#model-retraining)). The backtest and `train` commands refuse it before any build, and `live` before any node is built, each naming the currency and the pairs read from the catalog.
- See [`targets.rs`](targets.rs) for order IDs and target mechanics.

#### The account is frozen

A dataset run's venues set Nautilus' `frozen_account`, so no trade of the run moves the balance: the long and short opened at every decision lose their spread and commission without draining it. Its leverage is the largest a `Decimal` holds, so under Nautilus' default margin model every order's margin rounds to nothing and the risk engine denies none for margin, while keeping its other checks. Nautilus offers no margin-free model to a `BacktestVenueConfig`.

A dataset run opens both sides at every decision, at all hours, which no account trades. Whether an account can margin a trade is checked by the strategy's backtest, at its balance and its instruments' margins, and by the live venue. Margin changes no row, only whether one exists, so dataset runs take no leverage and it keys nothing.

#### A denial fails the run

When Nautilus' risk engine denies a target's order (for a quantity below the instrument's minimum, say), or a side's reference size is none because its one R is worth more than the reference stake on the size increment, the run stops (`shutdown_system`) and the build fails with the first such reason. A size of none's reason names the decision's time, the side, the reference stake, the dataset balance and the one R.

A reference stake the venue would refuse, or that buys nothing in the hours of widest stops, is a config fault, and a missing row would bias training against those hours. Raise the dataset balance (`[model] dataset`) or the risk (`[trade] risk`), keeping in mind that a larger balance is not R-neutral (see [reference stake](#reference-stake-and-the-strategys-stake)).

### Dataset venue

`[model] dataset` declares the account of the config's dataset runs, such as `dataset = { commission = { per_quantity = "0.035 USD" }, balance = "10000 USD" }`.

- The commission (`per_order`, `rate` or `per_quantity`, read as the backtest's flags read them, see [backtest](../backtest/README.md#fills-and-costs)) is what the targets, the payoff features and a decision's are net of, in the traded instrument's P&L currency.
- The balance is what the reference stake is of, in that currency or one the pairs of `[trade] conversions` reach it from.
- An optional `latency`, such as `latency = "150ms"`, a positive duration as the config's others, delays each order command of the dataset runs by that much on its way to the venue, as a backtest's `--latency` does. An entry or a time close then fills on the first quote after its arrival. Left out, there is none.
- The three key the dataset and the stores, so `train`, a backtest's retrains and a live node with its retrains read the one store of the config. No flag takes them. A backtest's `--commission`, `--balance` and `--latency` charge, stake and delay its simulated account alone (see [backtest](../backtest/README.md#model-retraining)). Training for another account is another config.

#### Latency

At a latency, a decision settles later than its time limit: its time close reaches the venue the latency after the limit and is processed at the run's next settlement point, within a minute.

- A build replays its last day that much further, and a day is cached only once a replay has passed its end plus the limit, the latency and that minute, so a day's rows are those of every build replaying it.
- A limit shorter than the latency and that minute is refused at load. The time alert could fire while the entry is still on its way to the venue, which Nautilus counts neither open nor filled, so the alert would neither cancel nor close it and the entry would fill with no time limit (`config.rs`).
- The limit need not be shorter than the decision cadence, since the dataset's hedging venue keeps each decision's targets separate even when their lifetimes overlap. The executable entry check does not filter dataset rows.

At a latency, the fast moves leave no row. The exits are set at the decision, from its reference price, and reach the venue with the entry as one bracket. When the price has moved through an exit by the time the delayed entry fills, that exit is already in the market, and it is rejected: the stop as dataset venues keep Nautilus' `reject_stop_orders`, leaving the position unprotected until take profit or time limit, and on cTrader and OKX the post-only take profit as a taker. A rejected order unsettles its decision, so the decision stores no row. The decisions dropped are those the market moved fastest after, so a dataset built at a latency is biased against them and its models never learn from them. Without a latency the entry fills on the quote the exits were set from, so this does not occur.

### Payoff features and rows

The target appends each side's payoff features to the strategy features without declaration, and the meta model reads the strategy features without them.

- A bracket has `take_profit_r` and `stop_loss_r`. Every target, a bracket or a time-only one, has the round trip's `spread_r` and `commission_r`. See `PayoffFeature` and `TargetSetter::payoff` in [`targets.rs`](targets.rs) for the formulas.
- They are relative to each side's unit. A long enters at the ask and leaves at the bid, and a short enters at the bid and leaves at the ask. Trades or bars without quotes enter and leave at the reference price, so they have no spread but still pay both commissions.
- The spread and the commission are two features because they move apart, the spread with liquidity and the commission with the price over the unit, so one sum would put different drags at one value.

A dataset row is self-contained (`DatasetRow` in [`dataset.rs`](dataset.rs)). A payoff width mismatch is an error.

- Its unit is the exact, unrounded reference quantity × multiplier × one R in P&L currency: the stop distance for brackets, the ATR for time-only, as the entry's `R:` tag holds it. Sub-cent units are valid. Realized R is P&L divided by the unit.
- Under a `realized_vol` label it holds the label's columns, empty without one (see [Realized volatility](#realized-volatility)).
- A row settles only after both sides close and, under a `realized_vol` label, once its horizon has ended too. Rejected or unfilled entries and positions still open at run end leave no row, so inspect logs rather than assuming a row per decision.
- Bars-only fills are optimistic (see [backtest](../backtest/README.md#fills-and-costs)).

### Building datasets

Datasets are keyed by strategy and fingerprint and stored by day. A build replays from the feature warmup before the first missing day through the target limit after the last, storing only the requested decision days. Supply prior history in the catalog first: replay neither checks nor requests it.

Size the warmup against the features:

- Recursive features such as EMA or Wilder ATR never entirely forget their start. Roughly 5 to 10 times the longest recursive period makes the dependence negligible, not bit-identical. Running sums can also differ in their last bits.
- Periods count bars while warmup is calendar time, so the warmup must also cover the bars a market's closures leave out. A warmup reaching back over a weekend or a holiday holds only the bars of the hours the market traded, so size it by the bars it holds across the longest closure it can span, not by its hours.
- No validation ties warmup to periods, as their ratio depends on the market's schedule. Each example config works out its own in a comment beside its `warmup`.
- A longer warmup costs each build its replay before the first missing day and each live start its history requests, one per 23 hours of warmup a series (see the [strategy guide](../strategy/README.md#warmup)).

Operating on the dataset directory:

- Rebuilding deletes covered day files before writing, because the catalog skips existing files.
- Do not consolidate the dataset directory: that loses day intervals.
- A train at `t` uses decisions before `t` settled by `t`. Incomplete days are replayed to `t` and not cached complete.
- Concurrent builders can race on day files and the manifest. Do not backtest against a catalog and a store that a live node is retraining into at the same time.

### Realized volatility

A level labeled `realized_vol` (only the primary can be) learns from two columns of each row, built only under that label: `realized_vol`, `σ_fwd` over the decision's horizon `[t, t + limit]`, and `base_vol`, `σ_base` over the trailing window at the decision. Without the label both columns are empty, and a config pays no warmup and no replay for them.

```toml
[model.primary]
label = { realized_vol = { band = { floor = "0.5R", ceiling = "2R" }, sub_intervals = 30, trailing = "24h" } }
```

The estimator reads the traded instrument's series by the rule the target's ATR picks its series by (`TargetConfig::vol_series`):

- The mids of its quotes, else the prices of its trades, else the strategy's own bars of the instrument by their highs and lows (Parkinson's estimator), the shortest of them dividing the limit at least twice. Bars are fed through the warmup as the strategy's are, never through a composite, whose build delay every decision would wait.
- On ticks the limit is split into `sub_intervals` steps, 30 if left out. On bars a step is one bar, and setting `sub_intervals` is refused.
- The steps, the silence of 30 minutes or more that counts as a closure, and the trailing window of open-market time with no calendar of sessions are the estimator's (see [`realized_vol.rs`](realized_vol.rs)).

The target setter holds the trailing estimator beside the target's ATR, fed and warmed as the ATR is, and reads `σ_base` at each decision's scheduled time, live and in dataset runs alike, over the steps closed by then. A tick or bar stamped after it that a live callback's delay let in first is not counted, as long as the latest one delivered is stamped at most one step after the decision; a callback delayed by more counts the steps between. Until the window holds its steps, or while it sums to nought, as on a frozen feed, no target is set (`NoTarget::ColdVol`, `NoTarget::FlatVol`): no row and no live decision, logged at debug. Only dataset runs open a forward estimator at each decision, fed by the ticks or bars the handle receives.

Both columns are in units of one R: each σ is divided by `r`, one R over the reference price, one R being the target's distance before it goes on a tick, the same for both sides. So the label's ratio `realized_vol / base_vol` is the estimators' own. `realized_vol` is stored as measured, a closed horizon's at or near nought. A row of the label is published once both sides have closed and its horizon has ended, its `settled_at` the later of the two, so a train's cut on `settled_at` never reads a label not yet known.

Load refuses, each under its field of `model.primary.label.realized_vol`:

- A floor not positive, or a ceiling not above it.
- A trailing window shorter than the limit, longer than `[data] warmup`, or of more than 2²² steps.
- Sub-intervals below 2, or giving steps of no whole nanosecond.
- On bars alone, `sub_intervals` set, or no bars of the instrument dividing the limit at least twice.

The trailing window counts open-market time and the warmup calendar time, so the warmup must also cover the longest closure, or a dataset day's first decisions read a cold window and store no row: about 5 days for `trailing = "24h"` on FX or gold, about 7 on single-session equities. Live, a node started across a closure decides once the warmup and the stream since hold the window's steps of open-market time.

## Training

The primary's models regress realized net R at the reference stake, each side's `Y_s` its net P&L over its own unit, on the decisions of the window `W` ending at `t` settled by `t`. The target limit separates the window's decisions from the model's first use, and it must be shorter than both the training and the meta windows.

A primary trading one side fits one model of its `Y_s`. A primary trading both sides fits two models on one row of each decision (see [Features and data](#features-and-data)), sharing rows, weights, folds and re-basing: a level model of the sides' mean R, `(Y_L + Y_S) / 2`, and a side-call model of the long's R less the short's, `Y_L - Y_S`.

Both sides trade over the decision's one price path, so the move enters their R with opposite signs. The mean cancels it and keeps what the decision pays whichever side trades: its spread, its commission and, on a bracket, what the path's swings give both sides. The difference cancels what both sides pay alike and keeps the move. A model of each side's R alone would split on both at once, and no rotation of two such models' predictions afterwards takes apart what their trees mixed.

Judge any change to a learner's defaults on the synthetic streams of [`walk/calibrated.rs`](walk/calibrated.rs).

### Out-of-fold calibration

A level is calibrated out of fold over its whole window. The window's rows, in time order, split into five contiguous folds (`CALIBRATION_FOLDS`) of as many rows as can be. Each fold's models are fitted on the window's other rows whose trades share no time with the fold's, from its first decision to its last settlement, and predict its rows. That purge keeps a fold's prediction from reading its own trades' outcomes through an overlapping row.

A fold trained without a drifting slice inherits a base score shifted against that slice. So each fold model is evaluated on all rows of the window (using features alone, never the fold's labels), and its held predictions are re-based from that fold's unweighted window mean to the full-window model's unweighted window mean. This removes leave-one-fold-out base-score anti-correlation and aligns the calibration's center and intercept with the published models.

The folds' re-based predictions, one for each row of the window, calibrate the level unweighted, so the calibration reads every row and no model was fitted on the row it calibrates.

- A two-sided primary's calibration is fitted in its models' own coordinates (`Ksplit`): its level line on the level model's predictions against the sides' mean R, and its side call on the side-call model's against the long's R less the short's.
- A one-sided primary's model is calibrated by its level line alone, and the meta by its centered slope alone (see [Meta-labeling](#meta-labeling)). The meta calibrates its own window the same way.
- The models published are fitted on the whole window, so they are as fresh as the train.

### Slope calibration

Each slope is fitted by least squares shrunk by its own t-statistic, scale-invariant, under a Horseshoe prior (global scale 2), never below nought and with no ceiling. A learner whose predictions are a fraction of the R they foresee, as a heavily regularized one's are, is thus calibrated up to that R rather than held under it.

A pick fires where its expected R clears its margin, so it selects the slopes that came out high by chance. Shrinking each slope by how sure it is keeps that winner's curse off the picks, and a slope with no more than chance behind it shrinks toward just under half of itself or to nought.

The t-statistic's variance counts the overlap of the rows' trades over time, the Gram kernel of their spans (`Spans` in [`spans.rs`](spans.rs)), so rows trading over shared time count as fewer than their number. Spans overlapping so much that they count two rows or fewer fit no slope, nor does a row of full leverage.

A two-sided primary's side call is centered on the predictions' mean over the window with no intercept of its own. A two-sided primary trades its ranking of the decisions, not the window's drift, which a trend reversing after the window would turn against it. A one-sided strategy carries a structural drift in its level's intercept. See `Ksplit` in [`calibration.rs`](calibration.rs) for the equations and guards.

### Uniqueness weights

A row's trade spans its decision to its settlement. With a limit longer than the cadence, or an event filter firing in bursts, the spans overlap, and rows sharing time share one outcome of the market.

Every fit of a train weights each row by its uniqueness among that fit's training spans (`Spans::uniqueness`, see [`spans.rs`](spans.rs)): the mean over its span of one over the number of spans covering each instant, in `(0, 1]`. The fits are each fold's, the published full-window fit of the primary's models, the out-of-fold pair's and the meta's.

- The weights are not rescaled. Disjoint spans weigh 1 each and train as unweighted rows, `n` identical spans weigh `1/n` each, and a fit's sum of weights is its count of independent horizons (`Horizons`). A cluster of overlapping decisions counts once, not once per row, in the fit and in LightGBM's leaves.
- Calibration stays unweighted because the HC2 variance already accounts for overlap.
- See [Learners](#learners) and [`learner/`](learner/mod.rs) for how each learner takes the weights.

### What a train publishes

Each model's manifest carries its role (`ModelRole`), its own calibration (`ModelCalibration`), its baseline and its probes: 16 rows spread across its window with its predictions on them. The baseline is the uniqueness-weighted mean of the label on the window's rows, and the meta's is that of its picks' R rather than of their residual. A two-sided primary's calibration is the model set's, not either model's. A side's scores are read beside its training mean R: a one-sided model's baseline, or the level model's plus half the side-call model's for the long, less half for the short (`Pair::baseline`). See [`train.rs`](train.rs) and `StoredModelSet` in [`store.rs`](store.rs).

There is no holdout and no per-refit gate. Out-of-sample evidence is a backtest of already-trained models over a range the operator chooses (see [Scores](#scores)).

A train fails, the whole model set publishing nothing, when:

- A fold's training set holds fewer independent horizons, its rows' sum of uniqueness, than its level's `min_horizons` (required in `[model.primary]` and `[model.meta]`, at least 1; a meta's out-of-fold primary, see [Meta-labeling](#meta-labeling), is held to the primary's). Overlapping rows cannot pass it by their count. The error names the fold, its rows, its horizons, the time purged around it and the minimum, and the out-of-fold primary if it is its.
- A level's learner refuses a training set, as Ridge refuses a window holding an infinite feature.
- A model predicts no finite number on a row of its window, or the calibration or a smearing factor is not finite.
- A row of a `realized_vol` label lacks its columns.
- A model reloaded from what it saved does not reproduce its probes, the check a reader makes before use.

A fold fits on about four fifths of the window, fewer where the purge takes rows whose trades overlap the fold's, and it counts independent horizons where trades overlap, so size `min_horizons` against that.

### A volatility primary

A `realized_vol` primary learns `y = ln(max(realized_vol / base_vol, 0.1))` from each row's columns (see [Realized volatility](#realized-volatility)), by the learner's regression, which on the log of a volatility ratio approximates QLIKE, the standard loss of a volatility forecast.

- The floor is a fixed constant, not a setting. It bounds `y` at `ln 0.1 ≈ −2.3` on every venue whatever its tick, so a horizon into a closure, which sees no movement, is labeled rather than skipped without dominating the fit, the line or the smearing factors. A floor of one tick would tie the label to the tick (`y` near −5.6 on gold) and blow up `e^{−eᵢ}`. The columns stay raw, so changing it bumps `store::VERSION`, not the dataset.
- Its model is calibrated out of fold by its level line, `ŷ = α + β f̂(x)`, as a one-sided primary's is (see [Out-of-fold calibration](#out-of-fold-calibration)), which absorbs the estimator's finite-step bias in its intercept.
- Duan's smearing factors `mean(e^{2eᵢ})` and `mean(e^{−eᵢ})` are fitted, unweighted, on the residuals `eᵢ = yᵢ − ŷᵢ` of its calibrated out-of-fold predictions, so that sizing by the forecast assumes no Gaussian errors, which intraday jumps break (see `VolatilityForecast` in [`volatility.rs`](volatility.rs)).
- Line and factors are stored in its manifest, `primary/volatility.json`. Its picks in the train's report are the rows of its window whose calibrated out-of-fold forecast its band passes.

### Learners

Each level selects its learner independently through `learner = { kind = ... }` (`LearnerConfig`): `ridge` (linear), `lightgbm` and `perpetual` (gradient-boosted trees), and `baseline` (the uniqueness-weighted training mean, the benchmark scores are read against). Each adapter's settings and defaults are in [`learner/`](learner/mod.rs). They are checked at load under the level's `learner` and again at `LearnerConfig::fit`, so a config built in code is checked too.

#### Ridge or trees

Choose `ridge` when the edge is additive across many features, especially weak signals spread thinly across noisy or correlated features, or on modest horizon counts. There, tree learners searching axis-aligned splits over every feature fit noise.

- Ridge imputes missing values to the mean and refuses infinite features at fit (see [`learner/ridge.rs`](learner/ridge.rs) for the standardization).
- Its L2 penalty `lambda` is set against the loss averaged over the fit's weights, so `lambda` holds its strength regardless of window size or overlap.
- The penalty shrinks raw predictions below the R they rank, and the uncapped calibration scales them back.
- A line cannot learn nonlinear thresholds, feature interactions or informative missingness unless they are engineered into features. Unlike trees, whose predictions are bounded by leaf values, it extrapolates linearly on extreme out-of-range inputs.

Choose gradient-boosted trees (`lightgbm` or `perpetual`) when the edge lives in nonlinear responses, thresholds, regime or payoff interactions (such as a meta model combining picked-side conviction with regime features), or in missingness that itself carries signal.

#### LightGBM or Perpetual

Choose `lightgbm` for speed and precision: fast histogram boosting, compact saved models, and explicit control over tree regularization (`LightGbmConfig`).

- A split needs `2 * min_sum_hessian_in_leaf` horizons in a fold, about four fifths of the window scaled by `bagging_fraction`. At the default floor of 200 a short or sparse window fits constant models, and a 200-horizon leaf cannot isolate a feature's few percent of tail rows. Lower `min_sum_hessian_in_leaf` together with `lambda_l2`, bagging or `extra_trees`, not alone.
- `min_sum_hessian_in_leaf` holds each leaf's weight to that many independent horizons. `min_data_in_leaf` (minimum 20) holds raw rows alone.
- When a level cannot form two leaves and will fit a constant model, config validation warns on exact upper bounds: fold rows against `2 * min_data_in_leaf` and `2 * min_sum_hessian_in_leaf`, and for time-only targets `window / limit` against `2 * min_sum_hessian_in_leaf`. `LightGbmConfig::fit` warns at fit time on the training set's actual rows and total weight. While LightGBM bags, both warn on an average bag's, those bounds and that weight scaled by `bagging_fraction`, since LightGBM draws each row into a bag by chance and a larger bag can split.
- `bagging_fraction < 1.0` at `bagging_freq = 0` is refused, since LightGBM would ignore it.

Choose `perpetual` as the no-parameter-churn option: self-generalizing boosted trees governed by a single `budget` dial, plus a required `memory_limit` and an optional positive `iteration_limit` (`PerpetualConfig`). It avoids a multi-knob hyperparameter search when one complexity control is wanted, at the cost of much slower fits, much larger saved models and less control over leaf weight floors or tree structure.

#### Squared error or Huber loss

All three learners fit squared error by default (`objective = "l2"` for LightGBM and Ridge, `"squared_loss"` for Perpetual). Expected-R gating targets the conditional mean `E[Y | X]`, which matters when return tails are skewed, such as asymmetric crash risk or asymmetric brackets, where clipping adverse tails overstates expected R.

Opt into Huber loss when labels carry symmetric fat tails, such as heavy-tailed time-only moves or two-sided jumps, where rare outliers dominate squared-error variance. The spellings differ by learner: `{ huber = { alpha = 2.0 } }` for LightGBM, `{ huber_loss = { delta = 2.0 } }` for Perpetual and `{ huber = { delta = 2.0 } }` for Ridge.

- Calibration always fits unclipped realized R.
- Under Huber loss LightGBM's hessian stays each row's weight, so `min_sum_hessian_in_leaf` and `lambda_l2` count horizons as under L2. Perpetual's Huber hessian shrinks with the error beyond `delta`.
- LightGBM and Perpetual settings left at their defaults stay out of the model set key (see [Store, validity and versions](#store-validity-and-versions)).

### Scores

Backtest scores are out of sample on models already in the store, the evidence on a config's edge. Each period scores the model set in use in it, the latest valid at each decision, so a retrain time the store lacks scores the model set before it through its period (see [backtest](../backtest/README.md#model-retraining)).

- Scores use the same decision path. Each picked trade counts once for its side before meta, and ties count for neither.
- Each side's all-trades baseline and prediction metrics cover all eligible rows with a model set. Meta prediction metrics cover all rows with a side pick whose model set holds a meta model, and meta earnings count trades whose expected R passes its margin in R.
- Earnings are in R, each trade's net P&L over its unit, through Nautilus' `Expectancy` and `WinRate`, so they describe a model alike at any size or balance. Skill, mean `R - E'`, calibration slope and top-decile gap are defined by `ExpectedScore` in [`score.rs`](score.rs).
- Scores at 1.5 times commission use the same picks.
- Each side and the meta are scored beside their training mean R baselines (see [What a train publishes](#what-a-train-publishes)) on the same rows.
- Behind a volatility primary, the primary's `ŷ` is scored against its label `y` on every row with a model set, its mean error reported as `y - ŷ`, beside its mean label. Its every trade is the meta pair's pick on each row and its trades taken are those on the rows it passes, so its earnings show what its band adds to the meta's picks. The meta's sides are scored, and take their picks, on the rows it passes.
- The report names each model by its level: `Primary long model`, `Primary short model` and `Meta model` behind a `net_r` primary, and `Primary model`, `Meta long model` and `Meta short model` behind a volatility one.
- A row whose model set fails its load checks is scored by none, as the handle decides no trade there.

These figures describe the target decisions at events. The strategy's own report differs from them only where the strategy filters the model's answer on account or execution state.

### Meta-labeling

The primary's models are the decision. A meta model filters the trade they chose, for any target, and does not replace them with a rule primary. When the model is asked is the strategy's event filter, which the handle evaluates at the grid tick (see [Cadence and decision](#cadence-and-decision)).

#### The out-of-fold pair

A train at `t` with a meta of window `Wm` fits an out-of-fold pair: the primary's models as of `t−Wm`, as a train at `t−Wm` fits them. That is on `[t−Wm−W, t−Wm)` with the primary's settings, calibrated by its own folds and held to the primary's `min_horizons`.

- The pair decides every row of `[t−Wm, t)` settled by `t` through the decision path. Its picks, before any meta, are the meta's rows, and decisions with no pick are excluded.
- Then the primary is fitted as of `t`, and the model set ships it beside the meta.
- The pair is not stored, and the meta's manifest records its time (`out_of_fold`).
- The traded primary stays as fresh as a strategy's without a meta, at the cost of a meta learned from a primary up to a meta window older than the one it filters.
- The pair saw nothing at or after `t−Wm`, so the meta's folds leak none of the pair's fits into its calibration, and the meta keeps a window of its own.

#### The meta row

A meta's row holds its level's features (see [Features and data](#features-and-data)), the picked side's target payoff features in the target's payoff names and order, then the picked features:

- `picked_side`, `s`: 1 for a buy and -1 for a sell.
- `signed_side_call_z`: `s * side_call_z`, the primary side-call model's standardized signal signed by `s`.
- `level_z`: the primary level model's standardized signal.

Each standardized signal is `(x - center) / scale` over that primary's calibration window (0 when its slope shrank to 0 or its predictions did not vary), rather than the `beta`-scaled `C'` or `D'`. Because the meta regresses the residual `Y - E'` and adds it to `E'` outside the meta, standardizing removes the scale jump between the out-of-fold primary (`t−Wm`) and the freshly refit primary (`t`) when one draws a tiny calibration slope. `side_call_z` favors the long when positive, so `s * side_call_z` favors the side picked when positive; a one-sided primary has `side_call_z = 0` and carries its conviction in `level_z`. The decision, the train's meta replay and walk-forward scoring build this row through one function (`LevelFeatures::meta_row`, see [`features.rs`](features.rs)).

#### The residual target

The meta regresses the residual of the picked trade's net R over the out-of-fold pair's `E'` of it, `r = Y − E'`. It fits its own slope on it, centered on its mean prediction with no intercept (`CenteredSlope`), out of fold over its rows in folds of its own. So it learns only what its features add to the primary's expectation. At a decision it expects `E'_meta = E' + beta_m (f − center)`, the pick's `E'` from the primary of its own model set plus its calibrated residual (`LoadedMeta::predict_delta`).

- Regressing the trade's R directly, a meta would have to learn again the expectation the primary already calibrated, from the noisy R of its picks. Its slope, shrunk by its weak t-statistic toward its mean R, would shrink that expectation a second time and flatten the primary's ranking of its picks.
- The residual meta shrinks toward the primary's `E'` instead, keeping it at full weight. A meta whose features add nothing has its slope shrunk toward nought, so it expects about the pick's `E'` and does a working primary little harm. Its slope is exactly nought only where its predictions never vary, as a baseline meta's do, and then it expects the pick's `E'` to the bit.
- The trade-off is that a weak but noiseless filter by regime is shrunk along with the rest, so a meta regressing R directly can filter such a regime harder.
- The slope has no intercept because the primary fitted at `t` already sets the level of `E'`. The out-of-fold pair's mean residual over its picks would add a stale mean shift and its noise to it.
- The meta's baseline is the weighted mean R of its picks, not of their residual, so its scores read its `E'_meta` against the realized R beside that mean (see [Scores](#scores)).

#### Margins in sequence

The meta takes the decision's trade when `E'_meta` is at least its margin, in R (`label = { net_r = { margin = "0.2R" } }` of `[model.meta]`). How much the trade stakes is the strategy's.

The primary's margins and the meta's margin filter in turn. A pick must clear its side's margin before the meta sees it. A primary floor in R on a weak edge therefore leaves the meta few rows, failing its `min_horizons` and the train with it, and it drops the decisions whose edge a meta-only feature carries. Sides of `"any"` hand every pick to the meta and leave the threshold to its margin alone.

An out-of-fold two-sided primary with `beta_D == 0` still emits no picks and fails the meta's `min_horizons`, rather than passing arbitrary tie-broken sides.

A non-finite expectation means no trade, and a meta decides only beside the primary of its own model set. Every model set of a strategy with a meta holds one, from its first train on, and a publish without one is refused.

#### Behind a volatility primary

Behind a `realized_vol` primary the meta picks the side, by a per-side `margin` as a `net_r` primary does (see [Cadence and decision](#cadence-and-decision)), learned the same stacked way.

- The train fits an out-of-fold volatility primary as of `t−Wm`, as a train at `t−Wm` fits its primary, held to the primary's `min_horizons`.
- The meta's rows are the decisions of `[t−Wm, t)` settled by `t` that it passes, `floor ≤ base_vol · e^ŷ ≤ ceiling`, the ceiling only when set, read from the row alone.
- Each row is the meta's pair row (its features, then the sides' payoff features as a primary pair reads them), then `volatility_forecast`, the out-of-fold primary's `base_vol · e^ŷ` (`VolatilityForecast::geometric_mean`). The forecast is over one R rather than relative to the trailing window, since the trade's exits sit at multiples of one R: on basis-point brackets one `ŷ` is 0.5R on a calm day and 2R on a wild one.
- The pair regresses the sides' R itself, fitted and calibrated out of fold as a primary pair is, under the meta's own window and `min_horizons`. A volatility primary expects no R for it to take a residual over.
- Its models are stored under `meta/` as a primary pair's are under `primary/`, each manifest recording the out-of-fold primary's time, beside the volatility primary fitted at `t`.

### Scheduling

Training is the `train` command alone, a step of its own before any backtest. A backtest trains nothing, so it never trains over the range it judges, and it runs on what the store holds (see [backtest](../backtest/README.md#model-retraining)).

- `train --at t` trains at one time.
- `train --from a --to b`, for periodic strategies only, trains at each retrain time of `[a, b)` in time order, the same times a backtest from `a` to `b` trades on: the last on the grid not after `a`, then each before `b`.
- Each train is planned on the store the trains before it left, and reported as it ends. One that fails does not stop the next, and the command exits nonzero at the end, listing each failed time with its reason.
- A model set already published at a retrain time, under the same dataset fingerprint and model set key (see [Store](#store-validity-and-versions)), is not trained again and is reported as already published, since a train is deterministic. A second train over a span trains nothing, and one over a span starting earlier trains only the times added.

A train at `t`, periodic or never retrained alike, publishes the model set valid from `t` whole, or reports it already published, or publishes nothing. A model set holds the primary's models, a two-sided primary's calibration and the meta when configured.

- A failure of any of them, the meta's or its out-of-fold primary's included, publishes none and keeps the current model set.
- A model set is self-contained: its models are fixed as of its retrain time by that train, from the data and the config alone, none taken from or changed by another model set. A train reads nothing of the store but whether its model set is already published.
- An older model set in the store does not stop a train and still decides before `t`. A model set whose manifest is missing, from a train stopped before it, is not listed and is trained again.
- A train replays once from the earliest fit it needs, the out-of-fold primary's with a meta, or not at all if it keeps a model set. It exits successfully when all models are published or already published.

#### Retrained and never-retrained strategies

- Live, a retrained strategy's node trains each retrain time `t` as `train --at t` does. The model set is stamped `t` and its data cut there, so a backtest over the same span loads the very model sets live traded, and `train --from --to` rebuilds any live skipped. When a live train starts, and what decides until then, is the retrain actor's wait rule (see [live](../live/README.md#retraining)).
- Omit `retrain` for a never-retrained strategy. If present, the interval must be positive.
- A never-retrained strategy has no retrain times. It trains with `train --at` alone, and `train --from --to` refuses it. Its train at `t` is a periodic train's, and the operator chooses when to train it again. Its backtest's scores cover one period using each model's own baseline.
- Live, a never-retrained strategy has no retrain actor, timer or launched train. Externally published models are picked up at the next decision, subject to the usual bar delay.

#### The train report

`train` reports run figures, not performance figures, one block per retrain time ([`report.rs`](report.rs) defines the block). That keeps training and evaluation apart and lets a train be sized against its interval. A config's edge is judged by a backtest's scores (see [Scores](#scores)), and the fitted calibration stays in the model set's files.

- A count of none warns of nothing and fails nothing. A model set picking no row, or every row, is its calibration at work. `grep -c ': 0 of'` over a span's reports counts its silent model sets.
- The process figures are read once at a train's end. CPU time and peak memory come from `getrusage` of the process, on Unix alone, and are reported as not measured elsewhere.
- Over a span, a block's wall and CPU time are those since the block before, the first's since the command started. The peak memory is the process's high-water mark so far.

## Store, validity and versions

A strategy's dataset and model sets are keyed by two fingerprints.

The dataset fingerprint carries:

- The ordered feature names and sources, each feature's whole series list, the level of each feature declared for one alone, and the normalized parsed feature-table arguments.
- A custom series as the config names it, an option series as declared (its data kind, underlying, products in order and expiries), and the event filter's table, arguments and series.
- The feature version and warmup, the decision rule and its nonzero bar-build delay, the target and ATR inputs, and the risk of the reference stake.
- The dataset version, the normalized commission and balance of `[model] dataset`, and its latency when it declares one.
- The pairs of `[trade] conversions`, in their order, when it lists any.
- A `realized_vol` label's sub-intervals, or the bars it reads, its series and its trailing window, when a level has one. Its band shapes no column, so it keys the model sets alone.

A config without a level, latency, conversions or `realized_vol` label keeps its dataset and stores. Indicator tables used only by strategy logic are excluded.

The model set key carries:

- The retrain interval.
- Each level's label with its rule and settings (each margin in its R text, or `any`), learner (its regularization and objective only where set off their defaults), window and `min_horizons`, or no meta.
- `store::VERSION`.

Never-retrained stores are partitioned from periodic ones. Changing any of these selects another key rather than silently reusing incompatible results. See `fingerprint` in [`dataset.rs`](dataset.rs) and [`store.rs`](store.rs).

`ModelStore` owns the model sets, schemas, fingerprint and their listing. A model set is a directory `<valid from>/` holding:

- The models' files, in a directory named by the process and publish that wrote them, with a directory per level, `primary/` and `meta/`, and each file named after its model's role (`ModelRole`).
- `model_set.json`, its manifest, which holds the calibration of each level trading both sides. It is written last, once the models' files are synced to disk, and renamed into place.

The manifest is the commit marker. A model set without one is not listed, a crash or power loss never lists one whose model files are cut short, and concurrent publishers never mix their files.

- An unreadable store fails handle construction.
- The reader reads and loads each level by its label's rule in the config, not by what the manifests hold.
- At each decision the handle lists the model sets again and swaps to the latest valid at that boundary, its levels together, so no meta decides beside a primary of another train. A failed listing logs and retains the previous list, and a model set already listed can still swap in.

### Load checks and recovery

Before use, the handle checks each model of the model set: its fingerprint, its ordered feature names and width, and that it reproduces the stored raw pre-calibration prediction probes bit for bit. A model holding another calibration than its role's is refused (`ModelCalibration`): a two-sided primary's level and side-call models hold none, their pair's being the model set's, a one-sided primary's model holds its level line, a single `margin`'s holds its centered slope, and a volatility primary's holds its level line and smearing factors.

A newest model set failing any check stops new entries. The decision errs, naming the model set and the check, which Nautilus logs. The model set before it is not used either, and the model set is read again at the next decision, so it is used once it loads. Open trades finish on their exits. With no valid model set, no side trades.

To mend a model set that fails its checks:

1. Remove its `<valid from>/` directory.
2. Train it again. A train skips a model set already published at its time, so training alone leaves it as it is.

### Versions

- Bump the strategy's feature version when feature computation changes without a corresponding name, warmup or config change. Changed table arguments are already keyed, and a value-preserving rename or refactor needs no bump.
- Bump `store::VERSION` for model file, manifest or read-format changes. Models retrain, but datasets remain.
- Bump `dataset::VERSION` for shared row-producing changes, including Nautilus indicator, matching or fill changes, or dataset manifest changes.
- When rows or their version are affected, update and commit the golden snapshot with the version:

```sh
GOLDEN_ROWS=write cargo test --test backtest backtest_golden_rows::
```
