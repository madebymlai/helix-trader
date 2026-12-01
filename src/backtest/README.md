# Backtesting

Backtest runs one strategy in a Nautilus `BacktestNode` over the configured catalog. See the [root quick start](../../README.md), the command's `--help` and [architecture](../../docs/architecture.md) for process constraints.

A commission (fixed per order, a rate on each fill's value, or an amount per unit of each fill's quantity) and a starting balance are required. Choose values appropriate to the venue and instrument. Seed strategy randomness.

## Replay and data

### Window

The inclusive `[start, end]` window is the entire replay. A backtest makes no warmup request, so start early enough for indicators to initialize. An off-boundary start can produce a partial first bar.

Catalog series feed both the strategy's bars and the venue's fills. Declared tick and custom series are replayed too, and stored book depth and funding are included where applicable. Roots expand into dated-contract slices; see [rolls](../rolls/README.md) for boundaries and continuous-bar restrictions.

### Custom series

A custom series is a `Custom:<type name>` entry of the strategy's `[data].series`, such as an LSE reference series. The slice mechanics are documented in [`mod.rs`](mod.rs) and [`node.rs`](node.rs); the behavior to rely on:

- It is replayed by its data type's identifier over the window: one slice, or one per contract on a root.
- It reaches the strategy by its data type. A row stored under the identifier as another data type fails the run, naming both.
- Each row is replayed at the time its values are known. An LSE daily row is known at its date's end, so a day's close reaches the strategy at the next day's 00:00 UTC.
- A type with no row in the routing table, written into the catalog from outside helix, is replayed as any other.
- Nautilus decodes a custom type by its registered name. A config naming a type with no registration is refused at load.

### Catalog coverage

The catalog is not checked for completeness before a run. Missing instruments can fail the node. Missing series, custom series included, only warn, and gaps replay as quiet periods: no data for an hour means no bar, not a synthetic flat bar. Inspect coverage before trusting results, including the earlier data a model's dataset warmup needs. What stored intervals do and do not prove is in [catalog](../catalog/README.md#fill-paths).

### Memory

Ordinary replay streams data in chunks. A run with custom data loads all series for the window at once, because Nautilus' streaming node cannot retain preloaded custom data across chunks. Large depth histories can exhaust memory; reduce the window or the data volume.

## Fills and costs

### Fill model and its limits

The default fill model adds no slippage.

- Bars: external LAST bars, including IB minute TRADES bars and OKX candles, drive fills without a quoted spread. A market order on a decision bar can fill at the last minute's close. The assumed open-high-low-close sequence decides which resting order fills first within a minute; it is not the observed intrabar order and can be optimistic. Minute volume can limit the amount filled at the close, with the remainder one tick worse. Thin or zero-volume periods are especially unreliable.
- Quotes: buys fill at the ask and sells at the bid of the last quote. Tick quotes give more detail than minute bars and leave the other limits in this list in place.
- Resting orders are checked on each replayed quote, external bar and trade tick (Nautilus' `bar_execution` and `trade_execution`, both on by default), so a crossing between them can be missed.
- A gap can leave a stale quote in use. With no earlier quote, an order is rejected.
- Quote sizes may be nominal rather than observed depth, and liquidity is not consumed across orders.

### Latency

Without `--latency`, an order command reaches the venue as it is sent, so a market order fills on the quote it was sent on. `--latency <duration>`, such as `150ms`, delays each submit, modify and cancel by that much. It is Nautilus' `StaticLatencyModel` of that base latency, with no extra per kind of command (`backtest::Latency`; the flag's description is in `--help`).

- A delayed command is processed at the first settlement point at or after its arrival; Nautilus' [execution flow](https://github.com/nautechsystems/nautilus_trader/blob/067cfa2022336651a674e0d28a08ab4dd6e64cc6/docs/concepts/backtesting/execution-flow.md#latency-delayed-commands) lists the points.
- A market order fills on the first quote of its instrument at or after send plus latency, not on the quote it was sent on. Between quotes, it fills on the last quote at the next timer.
- Only the command's way to the venue is delayed. The venue's fills and other events reach the strategy as they occur.
- One latency applies to every venue of the run.

### Commission

The commission is the run's one cost source (`backtest::Commission`), and the venues' fee model is made from it. The flags and their forms are in `--help`; for Pepperstone's per-lot charges see [Pepperstone](../venues/pepperstone/README.md#margins-and-costs).

- A fixed commission is charged on an order's first fill.
- A rate and an amount per unit of quantity are charged on every fill. The per-quantity charge is rounded per fill to the currency's precision, half to even, as Nautilus rounds money.
- No kind combines a rate with a minimum, so choose the approximation carefully for IB orders.

### Funding

Stored OKX funding is settled on open positions; absent funding is not checked or settled. The simulated settlement price and timing can differ from OKX's, including for orders placed at a funding boundary. See [OKX funding](../venues/okx/README.md#funding-and-margins) for availability.

## Leverage and venues

### Venues and accounts

Each simulated venue takes the position mode its broker has live, as [live](../live/README.md#startup-and-routing) lists them (`venues::oms_type`). A dataset run sets every venue to hedging, so its long and short targets settle independently. Callers choose the run, not a position mode.

- Each venue a broker trades starts with the specified balance, unless it is read only for the pairs of `[trade] conversions`.
- A venue no broker trades, only read, such as `LSEDGE`, starts with nothing in the balance's currency and uses Nautilus' default position mode in a trading run. It adds no money: the run ends with the balances and return statistics of the run without it, its empty account aside, which the report lists.
- A conversion pair on a venue the run reads nothing else on, such as IDEALPRO for GLBX traded through IB, is the same: simulated with its broker's position mode, empty at the start, listed in the report.
- A pair the strategy also trades, such as EURUSD on IC with a balance in EUR, is one of its instruments, and its venue starts with the balance.
- The same leverage and fee model apply to every venue in a multi-venue run.
- A dataset run's account is frozen at its starting balance, requires no margin and has no base currency (see [dataset runs](../model/README.md#targets-and-datasets)). It takes a dataset balance in any currency the pairs reach, and a live run is not refused on it, its broker booking its account.

A simulated venue keeps the account its broker keeps live:

- A cTrader broker (IC Markets, Pepperstone) keeps a base-currency account (`venues::has_base_currency`). The balance's currency is its base, and Nautilus books margins, commissions and P&L in it, converting at the rates of the pairs on the traded instrument's venue.
- IB and OKX accounts have no base currency and hold each currency apart.

### Currencies

A trade is sized on the equity converted into its instrument's P&L currency through the pairs of `[trade] conversions`; the conversion rules are in [orders](../strategy/README.md#orders-and-positions). A backtest refuses before its run, naming both currencies:

- A balance whose currency the pairs do not reach a traded instrument's P&L currency from. Without conversions, the balance must be in each traded P&L currency. Nautilus' exchange-rate path search reads the pairs, each at a rate of 1.
- On a broker with no base currency, a balance in another currency than the P&L currency of a traded instrument, naming the instrument, its venue and both currencies. Nautilus books such an account's fills only in a currency it holds: a loss or a commission in a currency the account does not hold is not booked while a gain is (`update_balance_multi_currency`, whose branches are ["intentionally asymmetric until cross-currency equity tracking is implemented"](https://github.com/nautechsystems/nautilus_trader/blob/067cfa2022336651a674e0d28a08ab4dd6e64cc6/crates/portfolio/src/manager.rs#L1160-L1166)). Gold on GLBX, traded through IB, is backtested on a balance in USD, where its conversions convert nothing.
- A commission the accounts cannot book, naming it, the instrument and both currencies, since Nautilus would book none of its fills. On IB and OKX that is a commission in another currency than the balance's, unless it is zero. On a cTrader broker it is one that no pair on the traded instrument's venue converts into the balance's: `--commission "3 EUR"` on gold in USD needs `EURUSD.ICMARKETS`.

A model strategy's dataset balance (`[model] dataset`) passes the same reach check, refused before any build, naming its currency. On a broker with no base currency only the backtest's balance must be in the traded P&L currency.

Fill the pairs with fill-catalog over the backtest's window. The run replays them as the data requirements carry them: a cTrader pair's quotes, an IB pair's 1-minute BID and ASK bars, which its rates are read from.

### Margins

Backtests run unleveraged under Nautilus' default margin model, so a position locks its notional times its instrument's margin.

- IC Markets and Pepperstone instruments carry the broker's margin.
- OKX instruments carry the account's leverage when their definitions were filled (see [OKX](../venues/okx/README.md#funding-and-margins)).
- IB instruments have zero margins and lock none in this simulation.

Orders exceeding the free initial margin can be denied. Liquidation is disabled, and the simulation does not reproduce venue liquidations.

## Report

Each figure of the report:

- PnL is realized and after commissions, including funding. Open positions can leave unrealized PnL outside it.
- Costs derive from fills, the last quote at or before each fill, and the commissions the run's accounts booked.
- Spread is the fill's distance from the quote mid, times quantity and multiplier. With no replayed quotes it is `n/a`, not zero.
- Cost per trade is total commission plus measured spread, over fills.
- Gross PnL adds commission and spread back to realized PnL, so an open position's opening spread makes it too high.
- A currency's commission is what the accounts booked in it, which its `PnL (total)`, the change of its balances, nets. A cTrader account books each commission converted into its base currency at the rate of its fill, so `--commission "3 EUR"` on a balance in USD is listed in USD.
- A currency's spread and fills are those of the fills its accounts book in it, each spread converted at the rate Nautilus books its fill at. Every figure of a currency, its gross PnL included, is in that currency alone.
- Inverse instruments are refused by this calculation.
- Max drawdown is a negative fraction. Some statistics can be unavailable with insufficient observations.

The calculation is in [`report.rs`](report.rs).

## Trades file

`--trades <path>` writes one Parquet row per position of the run, after the report, through Nautilus' Parquet writer. It creates the path's directory and replaces a file already there. The column semantics are in [`trades.rs`](trades.rs).

- Rows are the positions in the cache plus each closed cycle Nautilus archived as a snapshot before a fill reopened its ID, on a netting or a hedging venue. A snapshot's `position_id` is the position's ID and a UUID, so tell cycles apart by `is_snapshot`.
- Rows come in the order their opening fills were initialized (`ts_init`), with the columns of Nautilus' `encode_positions`, then `is_snapshot`.
- A position still open at the end has null `ts_closed`, `avg_px_close` and `closing_order_id`, and its realized P&L so far.
- The rows are the trades of the run, at its stake and costs. A model strategy's out-of-sample scores are on its dataset's rows instead (see [model scoring](../model/README.md#scores)).

Five columns follow `is_snapshot`, read from the opening entry's tags:

| Column                   | Meaning                                                                                                                                                                 | Null when                                                  |
| ------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------- |
| `r_amount`, `r_currency` | The R in money its trade was sent at.                                                                                                                                   | Below.                                                     |
| `expected_r`             | The expected net R of the model decision that sent it, the meta's when it has one (see [model strategies](../model/README.md#reference-stake-and-the-strategys-stake)). | No decision sent the trade.                                |
| `entry_bid`, `entry_ask` | The bid and ask of the instrument's latest quote in the cache when the entry was sent.                                                                                  | The cache held no quote, as on a run replaying bars alone. |

All five are null on a position that holds no one trade whole: on a netting venue, one that another entry added to, or the cycle the rest of a flipping entry opened.

A position's net R is `realized_pnl_amount` over `r_amount`. Nautilus nets a commission into a position's P&L only when it is charged in the position's settlement currency, so a commission charged in another is in no `realized_pnl_amount`.

## Model retraining

For model strategies, `--models` selects the shared store. Dataset runs use the commission, balance and latency of the config's `[model] dataset` (see [targets and datasets](../model/README.md#targets-and-datasets)), so `--commission`, `--balance` and `--latency` charge, stake and delay the simulated account alone, and backtests at any account size, commission or latency trade the one model of the config. The report names the run's costs (`Run at:`) and those its models were trained at (`Models trained at:`), each with its latency when it has one. The dataset balance is the equity of the model's reference stake (see [reference stake](../model/README.md#reference-stake-and-the-strategys-stake)); [Currencies](#currencies) holds its currency check.

A backtest trains nothing: it runs on the model sets `train` published, so it never trains over the range it judges (see [scheduling](../model/README.md#scheduling)). Each decision uses the latest valid model set, as live does (see [store](../model/README.md#store-validity-and-versions)):

- A retrain time the store lacks leaves the earlier model set deciding through its period.
- A model set failing its checks takes no trade until it loads.

Before any replay, a backtest refuses a store with no valid model set at its start, as a live start warns of it. The error names the retrain time at its start (the last on the grid not after it, or the start itself if never retrained) and the `train` command that fills it, at that time or over the backtest's span.

Otherwise it builds the missing dataset days of its span, for its scores, in its own process: each dataset run is a Nautilus node of its own, disposed before the next starts. A failed dataset build stops the backtest.

### Scores

Scores after the report compare out-of-sample predictions and economics against baselines for each side and, where configured, the meta model. Periods without a model or enough observations have unavailable statistics. The metrics and their populations are in [model scoring](../model/README.md#scores).

### Optimism

Backtest models are valid from their scheduled training time, whereas live models become valid only after training finishes. Backtest results are optimistic by that difference.

See [live retraining](../live/README.md#retraining) for the live side.

## Tests

Run `cargo test --test backtest` for integration coverage; unit tests live with their modules. [`docs/testing.md`](../../docs/testing.md) owns the testing standard, and the [root README](../../README.md) the full test command and live venue gates.
