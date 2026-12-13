"""TransAlpha stock-selection experiment.

The package deliberately keeps experiment orchestration here rather than adding a
second model or execution framework: model scores are adapted into the platform's
existing ML signal and ``SimBroker`` backtest contracts.
"""

import importlib.util
import pickle
import sys
import types

# ``research.ml.signal`` uses joblib only for optional model persistence.  Some
# minimal runtime installations omit that transitive dependency; provide the
# equivalent persistence surface so score adaptation remains importable.  A real
# installed joblib always takes precedence.
if importlib.util.find_spec("joblib") is None:
    _joblib = types.ModuleType("joblib")

    def _dump(value, filename):
        with open(filename, "wb") as handle:
            pickle.dump(value, handle)
        return [filename]

    def _load(filename):
        with open(filename, "rb") as handle:
            return pickle.load(handle)

    _joblib.dump = _dump
    _joblib.load = _load
    sys.modules["joblib"] = _joblib

from strategies.stock.transalpha.config import ExperimentConfig

__all__ = ["ExperimentConfig"]
