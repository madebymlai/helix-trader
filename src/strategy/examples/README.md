# Example strategies

The strategies in this folder are reference implementations of helix's strategy API: the Nautilus wiring, the `[data]`, `[trade]` and `[model]` configuration, the warmup, the subscriptions, the order handling and the model harness' seams. Each one exists to exercise a mechanism, and its tests pin that mechanism's behavior. Read them to learn how a strategy is built, and build a strategy of your own in `src/strategy/<name>/` (see the [strategy guide](../README.md)).

## Disclaimer

The examples specify mechanics; they are not trading systems. Their instruments, parameters, sizing, risk settings, features and labels are chosen to make a mechanism observable on a fixture or in a short backtest, and none has been validated for live trading. Run them in backtests, dataset builds and on paper or demo accounts only.

Nothing in this folder, in the example configs or in their outputs is investment, financial or trading advice, or a recommendation to buy, sell or hold any instrument. The code is provided as is, without warranty of any kind, under the repository's [license](../../../LICENSE), and any use of it with real capital is at the user's own risk.

An example's results carry no evidence about a market hypothesis. Its features and labels come from no thesis about who trades and why, and its parameters were neither selected nor tested out of sample, so its backtest P&L, dataset statistics and model metrics are indistinguishable from noise, and any reading of them is exposed to data snooping and selection bias. A poor result shows nothing against an idea, feature, indicator, label, venue or the harness, and a good one shows nothing for it: cite neither to support or reject a research claim or a production strategy's design. Test a claim with a strategy built from its own thesis and evaluated out of sample on the data it is meant to trade.

An example's results never set code. A calibration, a prior, a default, a threshold or any other choice anywhere in the repository tuned to an example's backtest, dataset, model metrics or a probe of them is fitted to noise, and fits the code to the examples rather than to every strategy and config it supports. Derive such a choice from the method it implements, pin it with tests on fixtures, and weigh it on a strategy built from its own thesis.
