# Example strategies

The strategies in this folder are reference implementations of helix's strategy API, each exercising one mechanism, with tests that pin its behavior. The [strategy guide](../README.md) owns the API they demonstrate. Build a strategy of your own in `src/strategy/<name>/` (see [Authoring](../README.md#authoring)).

## Disclaimer

The examples specify mechanics; they are not trading systems. Their instruments, parameters, sizing, risk settings, features and labels are chosen to make a mechanism observable on a fixture or in a short backtest, and none has been validated for live trading. Run them in backtests, dataset builds and on paper or demo accounts only.

Nothing in this folder, in the example configs or in their outputs is investment, financial or trading advice, or a recommendation to buy, sell or hold any instrument. The code is provided as is, without warranty of any kind, under the repository's [license](../../../LICENSE), and any use of it with real capital is at the user's own risk.

### Results

Do not cite an example's results, good or poor, to support or reject a research claim or a production strategy's design (an idea, feature, indicator, label, venue or the harness).

Its features and labels come from no thesis about who trades and why, and its parameters were neither selected nor tested out of sample. Its backtest P&L, dataset statistics and model metrics are therefore indistinguishable from noise, and any reading of them is exposed to data snooping and selection bias.

Test a claim with a strategy built from its own thesis and evaluated out of sample on the data it is meant to trade.
