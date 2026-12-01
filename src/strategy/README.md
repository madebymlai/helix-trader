# Writing a strategy

A strategy implements Nautilus' `Strategy` trait. Backtest and live do not depend on a concrete strategy, and one process runs one strategy.

The [examples](examples/README.md) demonstrate mechanics alone: read their disclaimer before running one or citing its results. Each pairs a folder with a maintained config.

- Non-model: [`examples/ema/`](examples/ema/) and [`config/ema.toml`](../../config/ema.toml).
- Model: [`examples/model_ema/`](examples/model_ema/) and [`config/model_ema.toml`](../../config/model_ema.toml).
- Model with an event filter: [`examples/model_cross/`](examples/model_cross/) and [`config/model_cross.toml`](../../config/model_cross.toml).
- Model with an option series: [`examples/model_option_flow/`](examples/model_option_flow/) and [`config/model_option_flow.toml`](../../config/model_option_flow.toml).

## Authoring

For a model strategy (levels, features, decisions, labels, [learners](../model/README.md#learners), training, stores, meta-labeling, version bumps) read the [model guide](../model/README.md) first. For run orchestration see [backtest](../backtest/README.md), for live operations [live](../live/README.md).

1. Create `src/strategy/<name>/` (a private strategy) or `src/strategy/examples/<name>/` (a committed example) with a `Part` for strategy-specific config and rules, a constructor, thin Nautilus wiring, and pure decision modules. Make `Part::reads` answer exactly the series the strategy subscribes to and uses for indicators.
2. Keep state in at least one Nautilus indicator (`ActorIndicator`) fed by the warmup (`Warmup::feeding`). Register it with none of Nautilus' indicators of the strategy.
   - Hand the warmup each bar from `on_bar` (`Warmup::on_bar`); the warmup holds live bars while a live warmup is pending (see [Warmup](#warmup)).
   - Decide on a bar only once `Warmup::is_warming` is false and the indicator, read directly, is initialized, as the EMA does.
   - A model strategy's handle gates its decisions on its own features and target, none registered with Nautilus.
   - Keep decisions free of I/O and look-ahead, use the strategy clock rather than the system clock, and seed randomness from config.
3. Wire the pieces. A model strategy's handle holds the warmup, the subscriptions and the rollers, and its data hooks are `model_data_hooks!`, written once for all of them.
   - Warmup: build a `Warmup` from the data requirements, feed the indicators through it, and forward historical responses to it.
   - Subscriptions: `subscriptions::Subscriptions` owns every live subscription. Start it from `on_start` with the time the warmup's start returns. Build it `live()` where the strategy is built for a live node, as the warmup is (`Warmup::live`). A model strategy's subscriptions add its target ATR's bars, which no strategy declares.
   - Rollers: a strategy whose ticks or custom series on a root need roll handling (see [Futures roots](#futures-roots)) holds a `rolls::Roller`: `Roller::live` or `Roller::replayed` for the ticks' instruments, `Roller::custom_roots` for custom series' roots. Start it from the same time as the subscriptions, return its transition from `on_time_event`, and hand it to the subscriptions' `roll` (see [rolls](../rolls/README.md#roller-and-subscriptions)).
   - Orders: send trades with `strategy::orders::Trade` at a stake (see [Orders and positions](#orders-and-positions)), refuse an inverse traded instrument with `orders::refuse_inverse`, forward time events to `orders::on_time_event`, and call `orders::arm_open_trades` on start. A strategy that does not size by risk skips `Trade` (see [Trade sizing](#trade-sizing)).
   - Start: `nautilus_strategy!` calls `Strategy::on_start` (which reactivates GTD timers when `manage_gtd_expiry` is set), then `DataActor::on_start`, where the strategy's own start goes.
4. Export `pub fn visit<V: Visitor>(visitor: V) -> V::Output` from the folder's `mod.rs`, calling `visitor.plain::<S>()` for a strategy trading on no model (it implements `PlainStrategy`) or `visitor.model::<S>()` for a model strategy. Nothing else registers it. `build.rs` declares each folder of `src/strategy/` or `src/strategy/examples/` holding a `mod.rs` as the module `strategy::<name>` and as a command-line name, both the folder's name, a lowercase identifier. Two folders of one name fail the build. Non-model strategies refuse the train and dataset commands.
5. Test the pure decisions and config rules, then exercise the wiring on a fixture backtest.

### Private strategies and formatting

List a private strategy's folder in `.git/info/exclude` (`/src/strategy/<name>/`), never in `.gitignore`, so that no committed file names it. A checkout without the folder builds without the strategy.

`cargo fmt` does not follow the build script's generated `include!`. After `cargo fmt`, run `rustfmt $(find src/strategy -name mod.rs)`.

## Configuration and series

### Ownership and validation

`StandardConfig::load` parses and validates the strategy's TOML before a node starts.

- `StandardConfig` owns the common `[base]`, `[data]`, `[indicators]`, `[trade]` tables and, for model strategies, `[model]` with a model's levels in `[model.primary]` and `[model.meta]` (see [levels and labels](../model/README.md#levels-and-labels)).
- `Part` owns top-level strategy fields, instrument count, whether it trades on a model or sizes its trades by risk, the default base, declared indicators and additional rules.
- Unknown keys are rejected, except that Nautilus' `bar_spec` deserializer ignores extra keys.
- Parsing reports its first error. The validation after it collects violations.

`[base]` claims the external orders of the `[trade]` instruments, after any it declares, and no other instrument the strategy reads. A strategy returns its config's claims from `Strategy::external_order_instrument_ids` (Nautilus' default returns none), as `EmaCross` and `ModelEma` do. The live node registers them as it adds the strategy (see [live](../live/README.md)).

### Series

`[data].series` is exactly what `Part::reads` says the strategy reads. Missing, extra and duplicate series are errors, custom series included, so a strategy reading custom data in its `on_data` declares it in `Part::reads`.

When no series prices a traded instrument (its bars, quotes or trades), its quotes join the data requirements for execution, not `[data].series`. Nautilus prices a market order from quotes, trades or external bars, so depth, book deltas or a custom series under the instrument's id alone would have its orders denied.

Consumers use `data_requirements()` rather than reconstructing requirements from config.

### Indicators

Declare each indicator name and argument type in `Part::INDICATORS`, build it from `config.indicators`, and register it for its input. Indicator tables the strategy does not declare are rejected, and the shared config validates the declared arguments and strategy rules. A model strategy's features are declared the same way. Its code hands each feature's table to the feature set rather than building it, and the TOML marks no role (see the [model guide](../model/README.md)). An argument type is `Deserialize` and `Serialize`, since a feature's arguments enter the fingerprint.

### Trade sizing

`[trade].instruments` lists each instrument by `instrument_id` alone. A `trade_size` is refused at load, pointing to `[trade].risk`.

`[trade].risk` is the fraction of equity a trade risks at the config's stake, written as a percentage (`"0.5%"`) above 0% and below 100%.

A strategy that does not size its trades by risk, such as a rebalancer holding target weights, declares `Part::SIZES_BY_RISK` false.

- Its `[trade]` takes no `risk` (an unknown key), and `config.stake()` panics, as `config.model()` does for a strategy without a model.
- It sizes its orders itself through the plain Nautilus API (`portfolio().equity`, its positions from `cache()`, `order().market`, `submit_order`), not through `orders::Trade`.
- Its `[trade]` takes no `conversions` either (an unknown key).

Every other strategy keeps the default and requires `risk`. A model strategy must, its model being priced at the reference stake.

### Bars and ticks

Bars are time-aggregated internal bars. `from` makes them composite from external source bars. Internal source bars are rejected because a live warmup cannot request them.

Tick series are quotes, trades, book depth and book deltas. Custom data is no tick series, an instrument's included; it is a custom series (below). The strategy subscribes to its own tick and book streams; see the [catalog guide](../catalog/README.md) for source availability and the [backtest guide](../backtest/README.md) for replay.

A book comes in its venue's format, the one its live data streams (`venues::book_format`, `BookFormat` in [`../venues/mod.rs`](../venues/mod.rs)), in a backtest as live. Deltas are subscribed at the format's book type asking no depth, and depth snapshots carry the format's levels a side. The formats differ: LSE's deltas are L3 orders, OKX's and IB's are L2 levels or rows, IB streams no depth, and a cTrader broker has no book. A feature reading deltas is therefore not portable across venues as is.

### Custom series

A custom series is a `[data].series` entry written as the Nautilus data type it is (`CustomSeries`): `data = "Custom:<type name>"`, an `identifier`, and, if the type's source asks for any, `metadata`, as `DataType::try_new` takes them. Empty metadata is none.

```toml
{ data = "Custom:LseRow", identifier = "US10Y", metadata = { source = "bond_yields", symbol = "US10Y" } }
{ data = "Custom:DatabentoImbalance", identifier = "GCZ26.GLBX" }
```

- An entry brings no instrument, so nothing is defined, loaded or requested as an instrument for it.
- The identifier is required and the config's to choose. It keys the series in the catalog (`data/custom/<type_name>/<identifier>`) and on the message bus, so without one every series of a type would share a path. A config naming rows already stored writes the identifier they are stored under.
- The metadata says what the type's source asks for, which its client checks (LSE's rows take a `source` and a `symbol`; see [the adapter's reference rows](../../crates/lse/README.md#reference-rows)).
- An identifier naming a root of the roll calendar (`GC.GLBX`) rolls: the series is read on the contract standing for the root, as the root's other series are (see [rolls](../rolls/README.md)). Data stored literally under a root's id cannot be read as one series, so store it under another identifier.
- A type with no row in the routing table, or a row with no history source, is the catalog's: data written into the catalog from outside helix by a type compiled into helix and registered there. Otherwise the type's row alone routes the series (`venues::CustomRow`), naming its history source and its live data source separately.

Entries are refused at load, naming the entry. [`standard.rs`](standard.rs) holds the checks, and the errors name themselves. The ones that need a reason:

- An identifier the catalog cannot store as a folder of its own: a backslash, which Nautilus' catalog writes as a folder separator and reads back as a character, or an empty, blank or slashes-only one.
- A series of ticks or bars naming an `identifier` or `metadata`.
- An entry storing under the same catalog folder as an earlier entry of its type (`US/10Y` beside `US10Y`), whatever its metadata.
- A contract's series listed beside its root's, because a root's series is stored under the folder of each contract standing for it. It is accepted only as the root's own on that contract, with the root's metadata, read once: `GCZ26.GLBX` with other metadata beside `GC.GLBX` is refused, `GCV26.GLBX`, which never stands for GC, is not (`rolls::root_of`).
- A type Nautilus has no registration of, so a type-name typo surfaces at the config. Helix registers every custom type it compiles once as the process starts (`venues::register_custom_data`).
- A type whose row names a history source that does not serve it (`venues::serves_custom`), such as LSE's rows without their symbol.

A model strategy reads the custom series its features read (see [model features](../model/README.md#features-and-data)). Its `on_data` gets the rows without the strategy subscribing itself, and a root's series moves to the post contract at each roll (`strategy::subscriptions`). Each run reads the series as the data requirements carry them (`DataRequirements::custom`):

- fill-catalog fills it from its type's history source and skips the catalog's.
- A backtest and a dataset run replay it over slices of the window (`DataRequirements::custom_slices`): a root contract by contract, a contract's series listed beside its root's read once, each row when its values are known (a date's at its end). A slice the catalog holds nothing of warns and the run continues.
- A live warmup requests it as [Warmup](#custom-data) describes.
- A live run reading a series its type's live data does not stream is refused before anything connects, naming it (`venues::streams_custom`). LSE streams none, and nothing streams the catalog's.

### Option series

An option series is a `[data].series` entry of its own kind, naming an option underlying. The [option series guide](../option_series/README.md#the-entry) owns its keys, refusals and the set it reads. It brings no instrument by id. Data requirements carry each as declared (`DataRequirements::options`) and the config checks them against `[data].series` both ways, as for every series. A model strategy reads those its features read, and its handle's rotator moves the subscriptions to each new set.

### Futures roots

Root bars must be internal LAST bars built from trades (see [rolls](../rolls/README.md#continuous-bars)). Orders must name a contract, not a root. Root tick subscriptions, custom series on a root and continuous bars require roll handling. A conversion pair's quotes on a root need none: a futures contract has no base currency, so Nautilus' rates leave it out, rolled or not (see [Conversions](#conversions)).

## Bars and sessions

### Bar construction

Internal BID, ASK and MID bars are built from quotes, LAST bars from trades.

- A bar stamped at close contains ticks in `(open, close]`.
- Quote-bar volume sums quoted sizes, not trades. LAST bars carry no spread.
- Composite bars aggregate source bars, so their high and low reflect those source intervals.
- Backtest and live disable empty time bars: a period without a tick or source bar produces no bar rather than a stale flat bar.

### Sessions

A configured session accepts a bar only when its whole span lies within the local day's open and close in the configured IANA time zone. Outside bars neither update indicators nor trigger orders, including during warmup.

- Omit the session for 24/7 trading. `00:00` to `23:59` excludes the bar closing at midnight.
- Sessions are rejected with composite bars. Composite bars are built and stamped five seconds after close to allow source bars to arrive live, in a backtest and a dataset run as live.
- Quote-built bars have no such delay unless the strategy also reads composite bars: the delay is the data engine's, for every time bar it builds.

## Orders and positions

### Trade construction

A trade is built without a quantity. `Trade::new` takes its instrument, side, exits, the reference price its exits are set from, and one R: the price distance from that reference to its stop, or an ATR for a trade ended by its time alone. Its fields are the order module's, so no other code changes its exits or its R once it is built.

A trade's exits hold a `Bracket`, its take profit and stop loss, which produces a Nautilus bracket, or none, which produces a market entry. The time limit starts at send, not fill. Forward time events to `orders::on_time_event` and call `orders::arm_open_trades` on start so cached open trades regain their alerts after a restart. The alert cancels open orders and closes any remaining position. A partial exit does not end the remaining trade.

Inverse instruments are refused at start, since the sizer reads a P&L as a multiple of a distance in price.

### Sizing

A strategy owns how much it risks: the stake, the config's risk times a multiple, 1 at `config.stake()`, scaled by `stake.times(k)` for a positive `k`.

`trade.send(strategy, stake, rates)` reads the equity of the account its orders are checked against (see [Account and equity](#account-and-equity)), converts it into the instrument's P&L currency at `rates`, the config's (`config.rates()`), and sizes the trade with Nautilus' `calculate_fixed_risk_position_size`. The size is the stake's fraction of that equity over what the stop is worth on one unit, rounded down to the instrument's size increment and capped at its maximum quantity, with no commission counted. The stop it is sized at is one R from the reference on the instrument's tick grid, rounded away from the reference, so a size never risks more than its stake.

When a trade cannot go out:

- A size rounding down to zero sends nothing and logs a warning.
- An equity the rates do not convert, holding a currency no listed pair reaches or with no rate cached yet, sends nothing and logs an error.
- Nautilus' risk engine judges what is sent. A quantity below the instrument's minimum, or a margin beyond the free balance, is denied, and the run goes on.

Each entry is tagged with its R in money (`orders::entry_risk`), its stake's multiple, and the bid and ask of the instrument's latest cached quote if the cache holds one (`orders::entry_quote`). A backtest's trades file carries the tags (see [backtest](../backtest/README.md#trades-file)).

A model strategy sends its decision's trade the same way, at a stake and rates of its own: `decision.trade().send(self, stake, rates)`. The entry also carries the decision's expected R. The model itself is priced at the reference stake, sized at a fixed equity through `trade.send_at` (see [model strategies](../model/README.md#reference-stake-and-the-strategys-stake)).

A model decision behind a volatility primary also carries the forecast volatility of its trade's horizon, `decision.volatility`, a `VolatilityForecast` in units of one R (see [model strategies](../model/README.md#cadence-and-decision)). A strategy sizing by it picks its multiple `k` from the statistic its rule needs:

- `geometric_mean()`, `base_vol · e^ŷ`, the quantity the band passes, to read what the band read.
- `root_mean_square()`, `√E[σ² | x]`, to target a volatility, `k` the target over it.
- `inverse_mean()`, `E[1 / σ | x]`, to size inversely to volatility, `k` in proportion to it.

Each is corrected by the smearing factors fitted on the residuals of the calibrated out-of-fold predictions, so none assumes Gaussian errors, and none is exposed as a bare volatility. The models stay priced at the reference stake whatever `k`.

### Account and equity

The account is the one Nautilus' risk engine checks the orders against (Nautilus' execution guide, `concepts/execution`, "Account selection"). It is the account the cache registers for the execution client routed for the instrument's venue, else for the default client (`Cache::client_id_for_venue`, then `Cache::account_id_for_client`), else the account issued under the instrument's venue.

- A live node routes each cTrader broker's venue and OKX to their own clients and makes IB the default client. A backtest routes each simulated venue to its own.
- IB's account is issued under `IB`, not the exchanges its instruments name (`IBIS`, `IDEALPRO`), and is found through IB's client.

The equity is the account's balance plus the open P&L of its positions on the instrument's venue. Positions the same account holds on its broker's other venues are left out, as are other processes' positions, which the cache does not hold anyway: one process runs one strategy.

Where the equity is read from is the broker's answer in the venues table (`venues::equity_source`):

- `Portfolio::equity` for a cTrader broker, OKX and a backtest's simulated account, whose balances leave open positions out.
- The account's balance totals alone on IB, whose net liquidation already holds the open P&L and counts every position of the account, on any venue and of any process (see [IB](../venues/ib/README.md#trading-and-warmup)).

An account with a base currency, a cTrader account's, reports its equity in that currency alone, which the trade converts. An account without one, OKX's, holds each currency apart: the trade converts the balance and the open P&L each and sizes on their sum, a loss counting against the balance.

### Conversions

`[trade].conversions` is optional. It lists the FX pairs, by instrument id and all on one venue, through which the equity is converted into the traded instrument's P&L currency: `conversions = ["EURUSD.ICMARKETS"]` for an IC Markets account in EUR trading gold quoted in USD. Left out, nothing is converted and the requirements are as before.

Each pair joins the data requirements in one form, the first its venue's history serves (`venues::serves`): its 1-minute BID and ASK bars, then its quotes (`venues::rate_series`). Bars come first because a rate needs one recent value and bars are the lighter history. So an IB pair is read as bars, a cTrader pair as quotes, since cTrader's history is quotes alone. Fill-catalog fills the pair, a backtest replays it, a live warmup requests it, and a backtest reads the rate a live run reads.

The strategy subscribes to a pair's bars as to any bar type of the requirements, so its `on_bar` gets them beside its own bars and decides on its traded instrument's alone.

Conversion (`strategy::conversions`, whose module docs give the algorithm) reads Nautilus' own rates at the mid, through the venue's pairs, summing the converted amounts.

- An amount of zero needs no rate, so an empty balance or a flat P&L in a currency no pair reaches blocks no trade.
- Nautilus' fixed-risk sizer takes the converted equity at an exchange rate of 1, since its own rate converts one amount and an equity may hold several currencies. The entry's R tag stays in the P&L currency.
- Without conversions, an amount in another currency than the P&L's is not converted.
- Before a pair's first quote or bars are cached there is no rate through it, so a decision then sends nothing. A live strategy subscribes to the pairs at its start (see [live](../live/README.md#fx-conversions)).

Where the pairs sit depends on the account. A broker whose account has a base currency (a cTrader broker's, `venues::has_base_currency`) needs them on the traded instrument's venue, since Nautilus converts that account's margins, commissions and P&L into its base currency only through rates on that venue. For a broker whose account has none (IB's, OKX's) only the sizer converts, so the pairs may be on any one venue. Gold on GLBX, which lists no FX pairs, traded through IB on an account in EUR converts live through `conversions = ["EUR/USD.IDEALPRO"]`, its backtest taking a balance in USD.

A model strategy's dataset balance is converted the same way, at each decision's rate.

A config whose conversions can never work is refused before a run, naming why. The config's load refuses:

- a pair whose venue's history serves neither 1-minute BID and ASK bars nor quotes (an OKX pair), since no rate of it could be read;
- pairs on more than one venue, since a strategy converts at Nautilus' rates on one venue;
- for a broker whose account has a base currency, a pair on another venue than the traded instrument's;
- `conversions` on a strategy that does not size by risk, as an unknown key.

A backtest also refuses before its run, reading the definitions in its catalog: a pair whose definition has no base currency, a balance the pairs do not convert into a traded P&L currency, and, on brokers whose account has no base currency, a balance in another currency than the traded P&L currency. [Leverage and venues](../backtest/README.md#leverage-and-venues) owns these checks, a model's dataset balance and a live run being exempt. A live run has no definitions before it connects, so there a currency the pairs do not reach is a trade not sent, logged.

### Positions

Leave `oms_type` unset so positions follow the venue. On a netting venue overlapping trades share a position, and one trade's time exit closes the whole position, including the other trades' share. On a hedging venue each trade has its own position.

Bracket legs and the time close are reduce-only except on IB, whose execution client denies them. IB links the two legs of a bracket itself; see [IB](../venues/ib/README.md#trading-and-warmup) for how and what overlap still risks there, and [backtest](../backtest/README.md) for execution limitations.

## Warmup

Live requests history at start and hydrates indicators before the live stream. A backtest requests no warmup: it replays only its requested interval, and indicators initialize on that replay, so start earlier if decisions are needed at a particular time. A dataset build replays the features' warmup before its first day (see the [model guide](../model/README.md)).

`strategy::warmup::Warmup` owns the request protocol, and `strategy::subscriptions` the subscriptions, which start at the time the warmup's start returns, where its requests end. [`warmup.rs`](warmup.rs) documents the per-bar-type requests, the 23-hour windows and the request params.

### Requests

The warmup requests the history of every series of the data requirements that its venue's history serves (`venues::serves`, the rule fill-catalog checks its series by).

- A composite bar requests its external source bars, other bars the quotes or trades they are built from.
- Each tick series is requested as it is, whatever reads it: a feature, a conversion pair's rate or a traded instrument's prices.
- Nautilus caches the quotes and bars of each response, so a pair has its rate at the start, a start while the market is closed included if the warmup reaches back to its close.
- A series its venue's history does not serve, such as an OKX instrument's quotes, gets no history. The warmup logs a warning naming why, and the series, subscribed from the start as every series is, and the bars built from it start there.
- A series its venue's live data does not stream is refused before the node starts (see [live](../live/README.md#startup-and-routing)).

First the warmup asks the definition of each series instrument the cache lacks, from the client the venue's row names (its broker's, else its live data source's). The catalog answers first, so definitions the broker clients already cached are left as they are.

Every series is asked in windows of 23 hours through Nautilus' time-range requests, each answered and written back on its own. A run of empty windows does not end a request.

### Book deltas

The first window of a deltas request opens with a snapshot of the book at the request's start when the catalog holds the UTC day's start, and later windows continue that book with none. A feature reading deltas therefore sees one snapshot at the warmup's start, then the deltas as the venue's feed carries them.

### Custom data

A custom series is requested by its data type as read at the start, a root's the front contract's, asking no definition. A venue's history is never asked of custom data, an instrument's included.

- A type whose history serves it is asked of its row's live data client, catalog first and written back.
- A type that is the catalog's is asked of the catalog alone, which a client not serving it would fail.
- Live, the series is subscribed naming its data client, the live data source of its type's row (`venues::custom_data_client`, LSE's for LSE's rows), so that Nautilus routes the subscription by client id alone. The node has that client whether or not an instrument of the run routes to it (`venues::live_clients`).
- A type with no row, or a row with no live data source, names none. A backtest or a dataset run names none, its engine having no such client.

### Bars

The bars a request builds, composite bars included, reach indicators window by window. Nautilus builds each window's bars into the cache before it hands the window on, and the warmup reads those it has not read yet at each response, each once, merged in time order with the other series (see [Merge](#merge)). A bar built at a request's completion from the live data Nautilus held for it, closing after the warmup's end, is live and joins the live ticks held, in time order. The warmup keeps the subscription continuous across the request boundary and sizes the live cache for the requested bars.

Root continuous bars have a separate path, which live refuses (see [rolls](../rolls/README.md#continuous-bars)).

### Decision gating

A completed request does not itself enable decisions: indicator initialization does. A model strategy's decisions also wait for every warmup request to complete, as features reading ticks can be initialized on the older windows alone. Historical callback errors are logged rather than stopping the run, and a request left unanswered leaves its group unfinished, so decisions never enable.

### Hold

Live ticks start at the subscription while older windows are still being answered. Nautilus holds them for its bar aggregators alone, and a bar aggregator's only until its own request completes.

The warmup holds the live ticks and bars until the last window is answered, then hands them over in the order they came, dropping those the history already holds (a bar at or before the history's last of its bar type). Each feature reads its own series' ticks alone, so a pair's or a traded instrument's quotes no feature reads reach none. This hold stands in for Nautilus and is Temporary (helix-trader#16, upstream nautilus_trader#5675); [`warmup/hold.rs`](warmup/hold.rs) says when it goes.

### Merge

Each series' history comes in the windows of its own request, in the order its venue answers them. The warmup therefore merges its history across series, Temporary until Nautilus hands a warmup's history in time order across data types (helix-trader#46). It hands the indicators' series and a model strategy's feature series on in `ts_init` order, so a feature reading several series, bars among them, reads their history as a replay hands it. A conversion pair's or a traded instrument's quotes no feature reads go on as they come.

- Order is `ts_init`, the time a backtest replays by and Nautilus cuts a request's windows by. Live dedup stays on `ts_event` within a series, a live tick's `ts_init` being its receipt.
- A request's bars stand at the latest data it brought, since Nautilus builds a bar only once data past its close comes.
- A series whose request completes or fails holds the others back no longer, and the group's end hands on everything held.
- Ties at one `ts_init` go as a backtest hands them: custom data first, then ticks in the order of the strategy's catalog series, then built bars ([`warmup/merge.rs`](warmup/merge.rs) has the order).
- The merge goes with its own issue, apart from the hold of live ticks.

Two failures end the warmup incomplete, naming the series:

- The merge holds at most 2 GiB of history (`merge::HELD`, a budget of its own that no config sets, going with the merge). Past it, the rest of the history is left out, and the error names the series held back and those it waits on.
- The merge relies on each series answering in time order and checks it: a tick initialized before the latest its series brought, a response out of order or a window older than an earlier one ends the warmup.

Reproducibility: recursive indicators retain a decaying dependence on their initial state even after initialization, so allow several periods of history when reproducibility matters (see the [model guide](../model/README.md) for the dataset rule).
