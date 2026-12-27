# TransAlpha stock-selection experiment

This experiment compares a LightGBM regressor with TransAlpha's portable causal
sequence encoder over the same daily cross-sectional factor panel. `full_16f` uses the 16 base factors and
the fixed 2018–2022 / 2023 / 2024–2026 split; `l2_18f` additionally uses OFI and
trade-imbalance, with the fixed 2025 Q1 / May / June split.

The target for a decision made on day *t* is the adjusted `t+1 open → t+2 open`
return. It is never an input feature. Features are dynamically universe-filtered,
then cross-sectionally winsorised, median-filled and z-scored; industry/size
neutralisation is applied only when those metadata columns exist. Correlated
features are greedily dropped above the configured absolute Pearson threshold.

Data must be available beneath `$QUANT_DATA_ROOT/asset/` through `DataAPI`:
daily stock bars plus the named factor parquet datasets. The CLI reads those
datasets, trains both models, and writes only experiment metrics/configuration:

```bash
uv run python -m strategies.stock.transalpha.train --mode full_16f --experiment-id transalpha_full_16f
uv run python -m strategies.stock.transalpha.train --mode l2_18f --experiment-id transalpha_l2
```

The shared `research.ml.transalpha` model is not yet present in this repository;
the experiment's local encoder uses only each ticker's history through its
decision date, so it can be swapped for that model without changing the training
or execution boundary.

For execution validation, pass precomputed `[date, ticker, score]` frames to
`run_backtest_comparison`. Both score sets pass through `MLSignalAdapter` and the
same `CrossSectionalBacktest(SimBroker(...))` route, with equal-weight long-only
Top-K targets and T+1-open fills.
