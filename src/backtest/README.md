# Backtesting

`helix-trader backtest` replays one strategy in a Nautilus `BacktestNode` over a local Parquet catalog. See the [root README](../../README.md) for quick start, `helix-trader backtest --help` for CLI options, and [Architecture](../../docs/architecture.md) for process constraints.

Every backtest requires a starting balance and a commission model (fixed per order, rate on fill notional, or amount per unit of quantity). Choose values that match your target venue and instrument.

## Replay and data

### Window

The inclusive `[start, end]` range is the entire replay for plain strategies: they perform no warmup request, so start early enough for indicators to initialize. Model strategies automatically prepend their declared warmup (`[start - warmup, end]`), suppress decisions before `--start`, and compute return statistics from `--start` so flat warmup days do not dilute daily returns, matching `dataset`, `live`, `train --from`/`--to`, and `WalkForward::scores`. Starting mid-bar can produce a partial first bar.

Catalog series feed both strategy bars and simulated venue fills. Declared tick, book, funding, and custom series are also replayed. Futures roots expand into dated-contract slices; see [Rolls](../rolls/README.md) for transition boundaries and continuous-bar rules.

### Custom series

Custom series (`Custom:<type name>` in `[data].series`) follow these replay rules (implementation details in [`mod.rs`](mod.rs) and [`node.rs`](node.rs)):

- Replayed by data-type identifier over the window (one slice, or one per contract on a futures root).
- Delivered to the strategy by registered data type; if the catalog holds a different type under the same identifier, the run fails naming both.
- Each row replays at the timestamp its values are known (for example, an LSE daily row replays at 00:00 UTC the next day).
- Externally populated custom types with no routing row replay normally as long as the type is registered with Nautilus at startup; unregistered types fail config load.

### Catalog coverage

Backtests do not pre-verify catalog completeness. Missing instruments can fail node startup. Missing data series (including custom series) emit warnings, and gaps replay as quiet periods with no synthetic flat bars. Verify coverage before trusting results, including earlier history required for a model's dataset warmup. See [Catalog](../catalog/README.md#fill-paths) for coverage caveats.

### Memory

Standard replays stream data in chunks. Runs that include custom data load the entire window into memory at once, because Nautilus' streaming node does not retain preloaded custom data across chunks. Large book-depth histories can also exhaust RAM; shorten the window or reduce depth volume when needed.

## Fills and costs

### Fill model and limits

The default Nautilus fill model adds no slippage:

- **External bars**: LAST bars (such as IB minute TRADES bars and OKX candles) fill without a quoted spread. A market order sent on a decision bar can fill at that minute's close. Resting orders resolve using Nautilus' assumed OHLC path, which can be optimistic compared to observed intrabar order. Minute volume can cap fills at the close with the remainder filled one tick worse; thin or zero-volume bars are unreliable.
- **Quotes**: Buys fill at the last ask and sells fill at the last bid. Tick quotes add spread realism while keeping the remaining limits below.
- **Resting orders**: Checked on every replayed quote, external bar, and trade tick (`bar_execution` and `trade_execution` are both enabled by default), so price crossings between events can be missed.
- **Gaps**: Data gaps leave stale quotes active. If no prior quote exists, the order is rejected.
- **Liquidity**: Quote sizes may be nominal (synthetic) rather than real depth, and liquidity is not depleted across orders.

### Latency

Without `--latency`, order commands reach the simulated venue immediately, so market orders fill on the triggering quote. Passing `--latency <duration>` (for example, `150ms`) applies Nautilus' `StaticLatencyModel` with that base delay to every submit, modify, and cancel command (`backtest::Latency`):

- Delayed commands process at the first settlement point at or after arrival (see Nautilus' [execution flow](https://github.com/nautechsystems/nautilus_trader/blob/c09af0cc46a627ebab1f16725307c98640ce32c9/docs/concepts/backtesting/execution-flow.md#latency-delayed-commands)).
- Market orders fill on the first quote at or after `send_time + latency` (or on the last quote at the next timer if no quote arrives).
- Only outbound order commands are delayed; fills and venue events return immediately.
- One latency value applies to all venues in the run.

### Commission

Commission is the run's explicit fee model (`backtest::Commission`). See `--help` for flags and [Pepperstone](../venues/pepperstone/README.md#margins-and-costs) for per-lot fee conversion:

- **Fixed per order**: Charged once on the order's first fill.
- **Rate or per-quantity**: Charged on every fill. Per-quantity charges round per fill to the currency's precision using half-to-even rounding.
- No model combines a percentage rate with a minimum fee, so approximate IB tiered/minimum commissions carefully.

### Funding

Stored OKX funding rates settle automatically on open positions; missing funding intervals are neither checked nor settled. Simulated settlement prices and timing can differ from OKX's live settlement, especially for orders placed near a funding boundary. See [OKX funding and margins](../venues/okx/README.md#funding-and-margins).

## Leverage and venues

### Venues and accounts

Each simulated venue uses the position mode of its live broker (`venues::oms_type`: netting for IB and OKX, hedging for IC Markets and Pepperstone). Dataset runs force hedging on every venue so long and short targets settle independently.

- **Traded venues**: Start with the configured `--balance`, unless the venue is read solely for `[trade].conversions` FX pairs.
- **Read-only venues** (such as `LSEDGE`) and **conversion-only venues** (such as `IDEALPRO` when trading `XCEC` gold through IB): Start with a zero balance. They appear in the report as empty accounts without altering trading balances or return statistics.
- **Shared FX venues**: If a conversion pair is also traded (for example, `EURUSD.ICMARKETS` with a EUR balance), its venue starts with the configured balance.
- **Account structure**: cTrader brokers (`venues::has_base_currency`) use single base-currency accounts where Nautilus converts margins, commissions, and P&L into the balance currency using pairs on that venue. IB and OKX use multi-currency accounts holding each currency separately.
- **Multi-venue runs**: All simulated venues share the same leverage and commission model.
- **Dataset accounts**: Frozen at the dataset balance with no base currency and no margin requirements. See [Targets and datasets](../model/README.md#targets-and-datasets).

### Currencies

Trades are sized on account equity converted into the traded instrument's P&L currency using `[trade].conversions` (see [Strategy orders and sizing](../strategy/README.md#orders-and-positions)). Before running, `backtest` rejects:

- **Unreachable P&L currency**: A balance currency with no conversion path to a traded instrument's P&L currency (checked via Nautilus' exchange-rate path search). Without `conversions`, the balance currency must match every traded instrument's P&L currency.
- **Multi-currency mismatch**: On brokers without a base currency (IB, OKX), a balance currency different from a traded instrument's P&L currency. Nautilus' `update_balance_multi_currency` only books losses and commissions in currencies the account already holds while still booking gains ([upstream note](https://github.com/nautechsystems/nautilus_trader/blob/c09af0cc46a627ebab1f16725307c98640ce32c9/crates/portfolio/src/manager.rs#L1160-L1166)). For example, backtest `XCEC` gold through IB with a USD balance.
- **Unbookable commission**: A non-zero commission currency the simulated account cannot book (on IB/OKX, any currency other than the balance currency; on cTrader, any currency with no conversion path on the traded venue into the balance currency).

A model strategy's `[model].dataset` balance passes the same reachability check before any dataset build, though brokers without a base currency only enforce the P&L-currency match on the backtest `--balance`.

Fill conversion pairs with `fill-catalog` over the backtest window (quotes on cTrader; 1-minute BID and ASK bars on IB).

### Margins

Backtests run at 1x leverage under Nautilus' default margin model, locking `notional * instrument_margin`:

- **IC Markets and Pepperstone**: Use the broker margins stored on the instrument definition.
- **OKX**: Uses `1 / leverage` captured from the account when the definition was filled (see [OKX](../venues/okx/README.md#funding-and-margins)).
- **IB**: Instrument margins are zero, so simulated IB positions lock no margin.

Orders exceeding free initial margin are denied. Liquidation is disabled and not simulated.

## Report

Report metrics are computed in [`report.rs`](report.rs):

- **PnL**: Realized P&L net of commissions and funding. Open positions at run end leave unrealized P&L excluded.
- **Spread**: Fill distance from the latest quote mid multiplied by quantity and contract multiplier. Reports `n/a` when no quotes were replayed.
- **Cost per trade**: `(total commission + measured spread) / fills`.
- **Gross PnL**: Realized P&L plus commissions and spread (overstated if a position remains open at run end because its opening spread is added back).
- **Per-currency figures**: Commissions reflect what accounts booked in that currency (cTrader converts commissions into its base currency at fill time). Spreads and fill counts group by the booking currency with spreads converted at Nautilus' fill rate.
- **Limits**: Inverse instruments are rejected. Max drawdown is reported as a negative fraction; metrics with insufficient observations show as unavailable.

## Trades file

Passing `--trades <path>` writes one Parquet row per position after the report via Nautilus' Parquet writer, creating parent directories and overwriting any existing file. See [`trades.rs`](trades.rs) for exact column schemas.

- Includes open/closed positions in the cache plus closed cycles archived as snapshots before an ID reopened (on both netting and hedging venues). Snapshots append a UUID to `position_id`; distinguish them with `is_snapshot`.
- Ordered by opening fill `ts_init`, starting with Nautilus' `encode_positions` columns followed by `is_snapshot`.
- Positions still open at run end have null `ts_closed`, `avg_px_close`, and `closing_order_id`, and show realized P&L to date.
- Reflects the run's actual stake and costs. For out-of-sample model predictions at the reference stake, see [Model scores](../model/README.md#scores).

Five extra columns follow `is_snapshot`, parsed from the opening entry's order tags:

| Column                   | Description                                                                                                                                           | Null when                                                  |
| ------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------- |
| `r_amount`, `r_currency` | One R in money at trade submission.                                                                                                                   | Multi-entry or flipped netting position (see below).       |
| `expected_r`             | Expected net R of the gating model level (meta if configured, else primary; see [Model](../model/README.md#reference-stake-and-the-strategys-stake)). | Trade was not generated by a model decision.               |
| `entry_bid`, `entry_ask` | Latest cached quote bid and ask when the entry was submitted.                                                                                         | No quote was in the cache (for example, bars-only replay). |

All five columns are null for netting positions that do not correspond to a single whole trade (positions scaled into by another entry, or a new cycle opened by the remainder of a flipping entry).

Net R for a position is `realized_pnl_amount / r_amount`. Because Nautilus only nets commissions charged in the position's settlement currency into `realized_pnl_amount`, commissions in another currency are excluded from that ratio.

## Model retraining

For model strategies, `--models` selects the shared model store. Dataset builds always use the commission, balance, and latency declared in `[model].dataset` (see [Targets and datasets](../model/README.md#targets-and-datasets)), while `--commission`, `--balance`, and `--latency` apply only to the backtest's simulated account. The report prints both `Run at:` and `Models trained at:` costs (including latency when set).

Backtests never train models; they trade whatever model sets `train` has already published (see [Scheduling](../model/README.md#scheduling)) and load the latest valid model set at each decision boundary (see [Store, validity and versions](../model/README.md#store-validity-and-versions)):

- If a scheduled retrain time is missing from the store, the previous valid model set continues deciding.
- If the newest model set fails validation checks, the strategy halts new entries until a valid model set loads.
- Before replay begins, `backtest` fails if no valid model set exists at `--start`, printing the required timestamp and the exact `train` command to populate it.
- Any missing dataset days within the backtest span are built sequentially in-process (one disposed `BacktestNode` per build) so out-of-sample scores can be computed. Any dataset build failure aborts the backtest.

### Scores

Post-report scores evaluate out-of-sample predictions and economics against baselines for each side and, if configured, the meta model. See [Model scores](../model/README.md#scores) for metric definitions and populations.

### Optimism

Backtest models become active at their scheduled timestamp `t`, whereas live retrains only become active after training finishes. Backtest results are optimistic by that training latency. See [Live retraining](../live/README.md#retraining).

## Tests

Run `cargo test --test backtest` for backtest integration tests; unit tests sit beside their modules. See [Testing](../../docs/testing.md) for the test standard and the [root README](../../README.md#tests) for live venue test commands.
