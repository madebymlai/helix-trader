# Example strategies

The strategies in this folder are minimal reference implementations of Helix's strategy API, each exercising one mechanism with pinned tests. See the [strategy guide](../README.md) for the API contract, and place custom strategies in `src/strategy/<name>/` (see [Authoring](../README.md#authoring)).

## Disclaimer

These examples verify software mechanics only; they are not trading systems. Their instruments, parameters, sizing, features, and labels are chosen to make mechanisms observable in fixtures or short backtests and have never been validated for live capital. Run them only in backtests, dataset builds, or paper/demo accounts.

Nothing in this folder, its configs, or its outputs constitutes investment or trading advice. Code is provided as is without warranty under the repository [license](../../../LICENSE); any live use is strictly at your own risk.

### Results

Never cite an example strategy's results (positive or negative) to support or reject a research hypothesis or production design. Their features and labels reflect no market thesis, and their parameters were never selected or evaluated out of sample, so their P&L and model metrics are indistinguishable from noise and exposed to selection bias. Evaluate research claims only with purpose-built strategies tested out of sample on target data.
