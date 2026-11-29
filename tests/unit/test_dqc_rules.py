"""Structural and constructive tests for DQC rules — 47 rules across 5 asset YAMLs.

Part 1: structural validation (counts, continuity, applicability, YAML shape).
Part 2: declarative evaluation harness + clean-sample test + 27 HARD trigger cases.

Source of truth: docs/design/data/dqc_rules.md (four dimension tables).
"""

import importlib
import re
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

RULES_DIR = Path(__file__).parent.parent.parent / "data" / "dqc" / "rules"

YAML_FILES = [
    "bars_daily.yaml",
    "bars_minute.yaml",
    "fundamental.yaml",
    "factor.yaml",
    "reference.yaml",
]

# Expected ID ranges per dimension
EXPECTED_IDS = {
    "C": [f"C{i:02d}" for i in range(1, 13)],  # C01-C12
    "L": [f"L{i:02d}" for i in range(1, 15)],  # L01-L14
    "K": [f"K{i:02d}" for i in range(1, 13)],  # K01-K12
    "T": [f"T{i:02d}" for i in range(1, 10)],  # T01-T09
}
ALL_EXPECTED_IDS = sorted([rid for ids in EXPECTED_IDS.values() for rid in ids])

# Expected HARD/SOFT counts per dimension prefix
EXPECTED_HARD = {"C": 6, "L": 9, "K": 7, "T": 5}  # total 27
EXPECTED_SOFT = {"C": 6, "L": 5, "K": 5, "T": 4}  # total 20

# Applicability marks from the design tables: rule_id -> set of marks
EXPECTED_APPLICABILITY = {
    "C01": {"daily", "fund"},
    "C02": {"daily", "fund"},
    "C03": {"minute"},
    "C04": {"daily", "minute"},
    "C05": {"daily", "fund"},
    "C06": {"daily"},
    "C07": {"reference"},
    "C08": {"factor"},
    "C09": {"factor"},
    "C10": {"reference"},
    "C11": {"daily"},
    "C12": {"daily"},
    "L01": {"daily", "minute"},
    "L02": {"daily", "minute"},
    "L03": {"daily", "minute"},
    "L04": {"daily"},
    "L05": {"daily"},  # futures filter within daily
    "L06": {"daily"},
    "L07": {"daily"},
    "L08": {"daily"},
    "L09": {"fund"},
    "L10": {"fund"},
    "L11": {"factor"},
    "L12": {"factor"},
    "L13": {"daily", "minute", "fund", "factor", "reference"},
    "L14": {"daily", "minute", "fund", "factor", "reference"},
    "K01": {"daily"},
    "K02": {"daily", "minute"},
    "K03": {"daily"},
    "K04": {"daily"},
    "K05": {"daily"},
    "K06": {"daily", "minute"},
    "K07": {"daily", "minute"},
    "K08": {"daily", "minute"},
    "K09": {"factor"},
    "K10": {"reference"},
    "K11": {"daily", "fund"},
    "K12": {"daily"},
    "T01": {"daily", "fund"},
    "T02": {"minute"},
    "T03": {"daily", "minute", "fund", "factor", "reference"},
    "T04": {"daily", "minute", "fund"},
    "T05": {"minute"},
    "T06": {"daily"},
    "T07": {"factor"},
    "T08": {"reference"},
    "T09": {"daily", "fund"},
}

REQUIRED_FIELDS = {
    "id",
    "name",
    "severity",
    "type",
    "applicability",
    "threshold",
    "threshold_source",
    "boundary",
    "description",
}
VALID_SEVERITIES = {"HARD", "SOFT"}
VALID_TYPES = {"column_check", "custom_check"}
VALID_CONDITIONS = {
    "gt",
    "ge",
    "lt",
    "le",
    "eq",
    "ne",
    "in",
    "range",
    "regex",
    "notnull",
    "isbool",
    "isbool_notnull",
    "notinf",
    "date_format",
}

# YAML file -> asset mark it represents
YAML_ASSET_MARK = {
    "bars_daily.yaml": "daily",
    "bars_minute.yaml": "minute",
    "fundamental.yaml": "fund",
    "factor.yaml": "factor",
    "reference.yaml": "reference",
}

# YAML file -> data.storage_schema.SCHEMA tables its frames are drawn from.
# Rules load per group (run_all_checks(df, date, dqc_group)), so a rule's
# filter may only name columns the owning file's tables actually have.
YAML_ASSET_TABLES = {
    "bars_daily.yaml": ["bars_daily"],
    "bars_minute.yaml": ["bars_minute"],
    "fundamental.yaml": ["fundamental"],
    "factor.yaml": ["factor"],
    "reference.yaml": [
        "calendar",
        "contract_specs",
        "industry",
        "corporate_actions",
        "continuous",
    ],
}


def _load_all_rules():
    """Load all rules from the 5 YAML files, returning (file, rule) tuples."""
    entries = []
    for fname in YAML_FILES:
        path = RULES_DIR / fname
        with open(path) as f:
            data = yaml.safe_load(f)
        for rule in data["rules"]:
            entries.append((fname, rule))
    return entries


def _unique_rules(entries):
    """Return dict of unique rule_id -> rule (first occurrence wins)."""
    seen = {}
    for _fname, rule in entries:
        rid = rule["id"]
        if rid not in seen:
            seen[rid] = rule
    return seen


# ── Evaluation harness ────────────────────────────────────────────────

_RULES_CACHE: dict | None = None


def _get_rules() -> dict:
    global _RULES_CACHE
    if _RULES_CACHE is None:
        _RULES_CACHE = _unique_rules(_load_all_rules())
    return _RULES_CACHE


def _resolve_function(func_path: str):
    """Resolve 'checks.custom_checks.foo' -> callable from data.dqc.checks."""
    full = "data.dqc." + func_path
    mod_name, fn_name = full.rsplit(".", 1)
    mod = importlib.import_module(mod_name)
    return getattr(mod, fn_name)


def _apply_condition(series: pd.Series, condition: str, value) -> pd.Series:
    """Return a boolean failure mask for a single column."""
    if condition == "gt":
        return series <= value
    if condition == "ge":
        return series < value
    if condition == "lt":
        return series >= value
    if condition == "le":
        return series > value
    if condition == "eq":
        return series != value
    if condition == "ne":
        return series == value
    if condition == "range":
        return (series <= value[0]) | (series >= value[1])
    if condition == "regex":
        return ~series.astype(str).str.match(value, na=False)
    if condition == "notnull":
        return series.isna()
    if condition == "isbool_notnull":
        is_bool = series.map(
            lambda x: isinstance(x, (bool, np.bool_)) if pd.notna(x) else False
        )
        return series.isna() | ~is_bool
    if condition == "notinf":
        if series.dtype.kind in "fc":
            return series.abs() == float("inf")
        return pd.Series(False, index=series.index)
    if condition == "date_format":
        return pd.to_datetime(series, errors="coerce", format="ISO8601").isna()
    raise ValueError(f"Unknown condition: {condition}")


def _apply_filter(df: pd.DataFrame, filter_expr: str) -> pd.Series:
    """Evaluate a boolean filter expression; True = row is in scope.

    The expression is evaluated with ``df.eval`` against the frame, so every
    name it mentions must be a real column: a filter naming an absent column
    is a rule/schema mismatch and raises. Filters are schema-scoped per rules
    file (bars_minute has no ``suspend``), never skipped when a name is absent.
    """
    return df.eval(filter_expr).astype(bool)


def evaluate_column_check(df: pd.DataFrame, rule: dict) -> pd.Series:
    """Evaluate a declarative column_check rule. Returns failure mask."""
    failures = pd.Series(False, index=df.index)
    value = rule["value"]
    for col in rule["columns"]:
        if col not in df.columns:
            failures = failures | pd.Series(True, index=df.index)
            continue
        col_value = value[col] if isinstance(value, dict) else value
        failures = failures | _apply_condition(df[col], rule["condition"], col_value)
    if "filter" in rule and rule["filter"]:
        in_scope = _apply_filter(df, rule["filter"])
        failures = failures & in_scope
    return failures


def evaluate_custom_check(df: pd.DataFrame, rule: dict, **overrides) -> pd.Series:
    """Call the rule's custom check function. Returns failure mask."""
    fn = _resolve_function(rule["function"])
    params = dict(rule.get("params") or {})
    params.update(overrides)
    return fn(df, **params)


def evaluate_rule(rule: dict, df: pd.DataFrame, **overrides) -> pd.Series:
    """Evaluate any rule (column or custom) against a DataFrame."""
    if rule["type"] == "column_check":
        return evaluate_column_check(df, rule)
    return evaluate_custom_check(df, rule, **overrides)


def evaluate_cross_rule(
    rule: dict, daily_df: pd.DataFrame, minute_df: pd.DataFrame, **overrides
) -> pd.Series:
    """Evaluate a cross-table rule (K06-K08)."""
    fn = _resolve_function(rule["function"])
    params = dict(rule.get("params") or {})
    params.update(overrides)
    return fn(daily_df, minute_df, **params)


# ── Clean sample fixtures ─────────────────────────────────────────────

TODAY = pd.Timestamp("2024-01-04")
CLEAN_DATES = ["2024-01-02", "2024-01-03"]
CLEAN_TICKERS = ["000001.SZ", "000002.SZ"]


def _make_clean_daily() -> pd.DataFrame:
    rows = []
    prices = {
        "000001.SZ": [(10.0, 10.5, 9.8, 10.2), (10.2, 10.6, 10.0, 10.3)],
        "000002.SZ": [(20.0, 20.5, 19.8, 20.2), (20.2, 20.6, 20.0, 20.3)],
    }
    for ticker in CLEAN_TICKERS:
        for i, dt in enumerate(CLEAN_DATES):
            o, h, lo, c = prices[ticker][i]
            rows.append(
                {
                    "ticker": ticker,
                    "trade_date": dt,
                    "open": o,
                    "high": h,
                    "low": lo,
                    "close": c,
                    "volume": 100000 + i * 10000,
                    "amount": (100000 + i * 10000) * c,
                    "adjfactor": 1.0,
                    "suspend": False,
                    "is_limit_up": False,
                    "is_limit_down": False,
                    "prev_close": o,
                }
            )
    return pd.DataFrame(rows)


def _make_clean_minute() -> pd.DataFrame:
    """240 bars per ticker per date, consistent with daily OHLCV."""
    daily = _make_clean_daily()
    rows = []
    for _, drow in daily.iterrows():
        o, c = drow["open"], drow["close"]
        vol_per_bar = drow["volume"] / 240
        for j in range(240):
            price = o if j < 120 else c
            rows.append(
                {
                    "ticker": drow["ticker"],
                    "trade_date": drow["trade_date"],
                    "datetime": f"{drow['trade_date']} {9 + j // 60:02d}:{j % 60:02d}:00",
                    "open": price,
                    "high": price,
                    "low": price,
                    "close": price,
                    "volume": vol_per_bar,
                    "amount": vol_per_bar * price,
                }
            )
    return pd.DataFrame(rows)


def _make_clean_fundamental() -> pd.DataFrame:
    rows = []
    for ticker in CLEAN_TICKERS:
        for dt in CLEAN_DATES:
            rows.append(
                {
                    "ticker": ticker,
                    "trade_date": dt,
                    "pe_ttm": 15.0,
                    "pe_lyr": 14.0,
                    "pb": 1.5,
                    "total_market_cap": 1e9,
                    "float_market_cap": 8e8,
                }
            )
    return pd.DataFrame(rows)


def _make_clean_factor() -> pd.DataFrame:
    dates = pd.bdate_range("2023-01-02", periods=250).strftime("%Y-%m-%d").tolist()
    rows = []
    for ti, ticker in enumerate(CLEAN_TICKERS):
        for dt in dates:
            rows.append({"ticker": ticker, "trade_date": dt, "value": 0.5 + ti * 0.1})
    return pd.DataFrame(rows)


def _make_clean_reference() -> pd.DataFrame:
    """Industry/classification table for reference rules."""
    rows = [{"ticker": t, "industry": "BANK"} for t in CLEAN_TICKERS]
    return pd.DataFrame(rows)


def _make_clean_calendar() -> pd.DataFrame:
    """Trading calendar covering past + 30 future days from TODAY."""
    dates = pd.bdate_range("2023-01-02", "2025-02-28").strftime("%Y-%m-%d").tolist()
    return pd.DataFrame({"trade_date": dates})


class TestYamlFilesExist:
    def test_all_five_files_present(self):
        for fname in YAML_FILES:
            assert (RULES_DIR / fname).exists(), f"{fname} missing"

    def test_each_file_parses(self):
        for fname in YAML_FILES:
            path = RULES_DIR / fname
            with open(path) as f:
                data = yaml.safe_load(f)
            assert "rules" in data, f"{fname} missing 'rules' key"
            assert isinstance(data["rules"], list)
            assert len(data["rules"]) > 0


class TestRuleCountAndContinuity:
    def test_unique_ids_exactly_47(self):
        entries = _load_all_rules()
        unique = _unique_rules(entries)
        assert len(unique) == 47, f"expected 47 unique ids, got {len(unique)}"

    def test_id_continuity_each_dimension(self):
        entries = _load_all_rules()
        unique = _unique_rules(entries)
        actual_ids = set(unique.keys())
        for prefix, expected_list in EXPECTED_IDS.items():
            for rid in expected_list:
                assert rid in actual_ids, f"{rid} missing from rules"
        assert actual_ids == set(ALL_EXPECTED_IDS), (
            f"unexpected ids: {actual_ids - set(ALL_EXPECTED_IDS)}, "
            f"missing: {set(ALL_EXPECTED_IDS) - actual_ids}"
        )

    def test_dimension_id_counts(self):
        entries = _load_all_rules()
        unique = _unique_rules(entries)
        for prefix, expected_list in EXPECTED_IDS.items():
            actual = [r for r in unique if r.startswith(prefix)]
            assert len(actual) == len(expected_list), (
                f"{prefix}: expected {len(expected_list)}, got {len(actual)}"
            )


class TestHardSoftBreakdown:
    def test_hard_total_27(self):
        entries = _load_all_rules()
        unique = _unique_rules(entries)
        hard = [r for r in unique.values() if r["severity"] == "HARD"]
        assert len(hard) == 27, f"expected 27 HARD, got {len(hard)}"

    def test_soft_total_20(self):
        entries = _load_all_rules()
        unique = _unique_rules(entries)
        soft = [r for r in unique.values() if r["severity"] == "SOFT"]
        assert len(soft) == 20, f"expected 20 SOFT, got {len(soft)}"

    def test_hard_per_dimension(self):
        entries = _load_all_rules()
        unique = _unique_rules(entries)
        for prefix, expected_count in EXPECTED_HARD.items():
            actual = sum(
                1
                for r in unique.values()
                if r["severity"] == "HARD" and r["id"].startswith(prefix)
            )
            assert actual == expected_count, (
                f"{prefix}: expected {expected_count} HARD, got {actual}"
            )

    def test_soft_per_dimension(self):
        entries = _load_all_rules()
        unique = _unique_rules(entries)
        for prefix, expected_count in EXPECTED_SOFT.items():
            actual = sum(
                1
                for r in unique.values()
                if r["severity"] == "SOFT" and r["id"].startswith(prefix)
            )
            assert actual == expected_count, (
                f"{prefix}: expected {expected_count} SOFT, got {actual}"
            )


class TestApplicability:
    def test_each_rule_applicability_matches_design(self):
        entries = _load_all_rules()
        unique = _unique_rules(entries)
        for rid, expected_marks in EXPECTED_APPLICABILITY.items():
            assert rid in unique, f"{rid} not found"
            actual = set(unique[rid]["applicability"])
            assert actual == expected_marks, (
                f"{rid}: expected {expected_marks}, got {actual}"
            )

    def test_rules_appear_in_correct_yaml_files(self):
        entries = _load_all_rules()
        for fname, rule in entries:
            asset = YAML_ASSET_MARK[fname]
            marks = set(rule["applicability"])
            assert asset in marks, (
                f"{rule['id']} in {fname} but applicability={marks} "
                f"does not include '{asset}'"
            )


class TestYamlShape:
    def test_required_fields_present(self):
        entries = _load_all_rules()
        for fname, rule in entries:
            for field in REQUIRED_FIELDS:
                assert field in rule, (
                    f"{rule.get('id', '?')} in {fname}: missing '{field}'"
                )

    def test_severity_valid(self):
        entries = _load_all_rules()
        for _fname, rule in entries:
            assert rule["severity"] in VALID_SEVERITIES, (
                f"{rule['id']}: invalid severity '{rule['severity']}'"
            )

    def test_type_valid(self):
        entries = _load_all_rules()
        for _fname, rule in entries:
            assert rule["type"] in VALID_TYPES, (
                f"{rule['id']}: invalid type '{rule['type']}'"
            )

    def test_column_check_has_required_subfields(self):
        entries = _load_all_rules()
        for fname, rule in entries:
            if rule["type"] == "column_check":
                for field in ("columns", "condition", "value"):
                    assert field in rule, (
                        f"{rule['id']} in {fname}: column_check missing '{field}'"
                    )
                assert rule["condition"] in VALID_CONDITIONS, (
                    f"{rule['id']}: unknown condition '{rule['condition']}'"
                )

    def test_custom_check_has_function(self):
        entries = _load_all_rules()
        for fname, rule in entries:
            if rule["type"] == "custom_check":
                assert "function" in rule, (
                    f"{rule['id']} in {fname}: custom_check missing 'function'"
                )

    def test_threshold_source_valid(self):
        valid_sources = {"fixed", "statistical", "adaptive"}
        entries = _load_all_rules()
        for _fname, rule in entries:
            assert rule["threshold_source"] in valid_sources, (
                f"{rule['id']}: invalid threshold_source '{rule['threshold_source']}'"
            )


class TestHardBoundaryDeclarations:
    def test_every_hard_rule_has_boundary(self):
        entries = _load_all_rules()
        unique = _unique_rules(entries)
        for rid, rule in unique.items():
            if rule["severity"] == "HARD":
                assert "boundary" in rule, f"{rid}: HARD rule missing 'boundary'"
                assert len(rule["boundary"]) > 0, f"{rid}: empty boundary"

    def test_boundary_declares_endpoint_semantics(self):
        """Boundary must contain endpoint language (inclusive/exclusive/gt/ge/le/eq)."""
        endpoint_pattern = re.compile(
            r"(gt|ge|lt|le|eq|inclusive|exclusive|strictly|boundary|FAILS|PASSES|passes|fails)",
            re.IGNORECASE,
        )
        entries = _load_all_rules()
        unique = _unique_rules(entries)
        for rid, rule in unique.items():
            if rule["severity"] == "HARD":
                assert endpoint_pattern.search(rule["boundary"]), (
                    f"{rid}: boundary lacks endpoint semantics: {rule['boundary']}"
                )


class TestUniquenessAcrossFiles:
    def test_multi_asset_rules_consistent_across_files(self):
        """A rule appearing in multiple YAMLs must be an identical copy everywhere.

        Full-body comparison, not just severity/type: _unique_rules is
        first-wins, so a diverging copy silently shadows the corrected one
        (C05 params once diverged exactly this way).

        ``filter`` is exempt: it is schema-scoped to the owning file's asset
        (bars_daily filters on ``suspend``; BARS_MINUTE_SCHEMA has no such
        column). Filter validity per file is enforced by
        test_column_names_match_storage_schema.
        """
        entries = _load_all_rules()
        by_id = {}
        for fname, rule in entries:
            rid = rule["id"]
            if rid not in by_id:
                by_id[rid] = []
            by_id[rid].append((fname, rule))
        for rid, occurrences in by_id.items():
            if len(occurrences) > 1:
                base_fname, base = occurrences[0]
                for fname, rule in occurrences[1:]:
                    for field in sorted(set(base) | set(rule)):
                        if field == "filter":
                            continue
                        assert base.get(field) == rule.get(field), (
                            f"{rid}: {field} differs between {base_fname} and "
                            f"{fname}: {base.get(field)!r} vs {rule.get(field)!r}"
                        )


# ── Clean sample: all 47 rules pass ───────────────────────────────────


class TestCleanSample:
    """A clean small sample must produce 0 failures across all 47 rules."""

    def _run_all(self, overrides_map=None):
        rules = _get_rules()
        daily = _make_clean_daily()
        minute = _make_clean_minute()
        fund = _make_clean_fundamental()
        factor = _make_clean_factor()
        reference = _make_clean_reference()
        calendar = _make_clean_calendar()

        frame_map = {
            "daily": daily,
            "minute": minute,
            "fund": fund,
            "factor": factor,
            "reference": reference,
        }
        overrides_map = overrides_map or {}
        total_failures = 0
        failures_detail = {}

        for rid, rule in sorted(rules.items()):
            ov = dict(overrides_map.get(rid, {}))
            # Inject external data based on function name
            fn_path = rule.get("function", "")
            if "row_count_vs_calendar" in fn_path:
                ov["calendar_dates"] = set(daily["trade_date"].unique())
            elif "row_count_vs_universe" in fn_path:
                ov["universe"] = set(CLEAN_TICKERS)
            elif "factor_ticker_coverage" in fn_path:
                ov["universe"] = set(CLEAN_TICKERS)
            elif "industry_coverage" in fn_path:
                ov["universe"] = set(CLEAN_TICKERS)
            elif "industry_universe_match" in fn_path:
                ov["universe"] = set(CLEAN_TICKERS)
            elif "fund_vs_daily_tickers" in fn_path:
                ov["daily_tickers"] = set(CLEAN_TICKERS)
            elif "adjfactor_stable" in fn_path:
                ov["ca_dates"] = set()
            elif "open_gap" in fn_path:
                ov["ca_dates"] = set()
            elif "calendar_completeness" in fn_path:
                ov["today"] = TODAY
            elif "no_future_dates" in fn_path or "freshness" in fn_path:
                ov["today"] = TODAY
            elif "calendar_forward" in fn_path:
                ov["today"] = TODAY

            # Pick primary frame — some rules need a different one
            primary = rule["applicability"][0]
            if rid in ("C07", "T08"):
                df = calendar
            else:
                df = frame_map.get(primary, daily)

            if "cross_checks" in fn_path:
                result = evaluate_cross_rule(rule, daily, minute, **ov)
            else:
                result = evaluate_rule(rule, df, **ov)

            n_fail = (
                int(result.sum())
                if isinstance(result, pd.Series)
                else int(bool(result))
            )
            if n_fail > 0:
                failures_detail[rid] = n_fail
            total_failures += n_fail

        return total_failures, failures_detail

    def test_all_47_rules_pass_clean_sample(self):
        total, detail = self._run_all()
        assert total == 0, f"clean sample should have 0 failures, got {total}: {detail}"

    def test_clean_k06_k08_pair(self):
        rules = _get_rules()
        daily = _make_clean_daily()
        minute = _make_clean_minute()
        for rid in ("K06", "K07", "K08"):
            result = evaluate_cross_rule(rules[rid], daily, minute)
            assert not result.any(), f"{rid} should pass on clean pair"


# ── 27 HARD trigger cases ─────────────────────────────────────────────


class TestHardTriggerCases:
    """Each HARD rule gets a minimal dirty sample that trips exactly it."""

    def _rule(self, rid):
        return _get_rules()[rid]

    def _daily(self):
        return _make_clean_daily()

    def _minute(self):
        return _make_clean_minute()

    def _assert_caught(self, rid, failures):
        assert failures.any(), f"{rid} should catch the dirty sample"

    # ── Column-check HARD triggers ──

    def test_C04_null_critical_fields(self):
        df = self._daily()
        df.loc[0, "close"] = np.nan
        self._assert_caught("C04", evaluate_column_check(df, self._rule("C04")))

    def test_L01_price_positive(self):
        df = self._daily()
        df.loc[0, "close"] = 0
        self._assert_caught("L01", evaluate_column_check(df, self._rule("L01")))

    def test_L02_volume_non_negative(self):
        df = self._daily()
        df.loc[0, "volume"] = -1
        self._assert_caught("L02", evaluate_column_check(df, self._rule("L02")))

    def test_L06_adjfactor_positive(self):
        df = self._daily()
        df.loc[0, "adjfactor"] = 0
        self._assert_caught("L06", evaluate_column_check(df, self._rule("L06")))

    def test_L08_boolean_flags(self):
        df = self._daily()
        df["suspend"] = df["suspend"].astype(object)
        df.loc[0, "suspend"] = None
        self._assert_caught("L08", evaluate_column_check(df, self._rule("L08")))

    def test_L10_market_cap_positive(self):
        df = pd.DataFrame({"total_market_cap": [1e9, 0], "float_market_cap": [8e8, 0]})
        self._assert_caught("L10", evaluate_column_check(df, self._rule("L10")))

    def test_L11_factor_finite(self):
        df = pd.DataFrame({"value": [0.5, float("inf")]})
        self._assert_caught("L11", evaluate_column_check(df, self._rule("L11")))

    def test_L13_ticker_format(self):
        df = self._daily()
        df.loc[0, "ticker"] = "999999.XX"
        df.loc[1, "ticker"] = "920001.BJ"
        mask = evaluate_column_check(df, self._rule("L13"))
        assert bool(mask.iloc[0]) is True
        assert bool(mask.iloc[1]) is False
        self._assert_caught("L13", mask)

    def test_L14_date_format(self):
        df = self._daily()
        df.loc[0, "trade_date"] = "not-a-date"
        self._assert_caught("L14", evaluate_column_check(df, self._rule("L14")))

    # ── Custom-check HARD triggers ──

    def test_C01_row_count_vs_calendar(self):
        df = self._daily()
        cal = {"2024-01-02"}  # frame has 2 dates, calendar only 1 in range
        result = evaluate_custom_check(df, self._rule("C01"), calendar_dates=cal)
        self._assert_caught("C01", result)

    def test_C03_minute_bar_count(self):
        df = self._minute()
        # Drop one bar so count = 239 != 240
        df = df.iloc[:-1]
        result = evaluate_custom_check(df, self._rule("C03"), expected_bars=240)
        self._assert_caught("C03", result)

    def test_C06_adjfactor_present(self):
        df = self._daily()
        df.loc[0, "adjfactor"] = np.nan
        result = evaluate_custom_check(df, self._rule("C06"), max_missing_rate=0.0)
        self._assert_caught("C06", result)

    def test_C07_calendar_completeness(self):
        cal = pd.DataFrame({"trade_date": ["2024-01-02", "2024-01-15"]})  # 13-day gap
        result = evaluate_custom_check(
            cal,
            self._rule("C07"),
            forward_days=30,
            today=pd.Timestamp("2024-01-02"),
        )
        self._assert_caught("C07", result)

    def test_C10_industry_coverage(self):
        ref = pd.DataFrame({"ticker": ["000001.SZ"]})  # missing 000002.SZ
        result = evaluate_custom_check(
            ref, self._rule("C10"), universe=set(CLEAN_TICKERS)
        )
        self._assert_caught("C10", result)

    def test_L03_ohlc_relation(self):
        df = self._daily()
        df.loc[0, "low"] = 11.0  # low > close
        result = evaluate_custom_check(df, self._rule("L03"), tolerance=0.0)
        self._assert_caught("L03", result)

    def test_K02_volume_amount_match(self):
        df = self._daily()
        df.loc[0, "volume"] = 0  # but amount stays > 0
        result = evaluate_custom_check(df, self._rule("K02"))
        self._assert_caught("K02", result)

    def test_K03_suspend_consistency(self):
        df = self._daily()
        df.loc[0, "suspend"] = True  # but volume > 0 and OHLC not flat
        result = evaluate_custom_check(df, self._rule("K03"))
        self._assert_caught("K03", result)

    def test_K05_adjfactor_stable(self):
        df = self._daily()
        df.loc[1, "adjfactor"] = 2.0  # changed on non-CA day
        result = evaluate_custom_check(df, self._rule("K05"), ca_dates=set())
        self._assert_caught("K05", result)

    def test_K10_industry_universe_match(self):
        ref = pd.DataFrame({"ticker": ["000001.SZ"]})  # missing 000002.SZ
        result = evaluate_custom_check(
            ref, self._rule("K10"), universe=set(CLEAN_TICKERS)
        )
        self._assert_caught("K10", result)

    def test_T01_daily_freshness(self):
        df = self._daily()
        result = evaluate_custom_check(
            df,
            self._rule("T01"),
            max_stale_days=1,
            today=pd.Timestamp("2024-03-01"),  # 2 months stale
        )
        self._assert_caught("T01", result)

    def test_T02_minute_freshness(self):
        df = self._minute()
        result = evaluate_custom_check(
            df,
            self._rule("T02"),
            max_stale_days=1,
            today=pd.Timestamp("2024-03-01"),
        )
        self._assert_caught("T02", result)

    def test_T03_no_future_dates(self):
        df = self._daily()
        df.loc[0, "trade_date"] = "2025-12-31"
        result = evaluate_custom_check(df, self._rule("T03"), today=TODAY)
        self._assert_caught("T03", result)

    def test_T04_date_ascending(self):
        df = self._daily()
        # Swap two dates to break ascending order
        df.loc[0, "trade_date"], df.loc[1, "trade_date"] = (
            df.loc[1, "trade_date"],
            df.loc[0, "trade_date"],
        )
        result = evaluate_custom_check(df, self._rule("T04"))
        self._assert_caught("T04", result)

    def test_T05_minute_timestamp_order(self):
        df = self._minute().head(4).copy()
        # Swap datetimes to break ordering
        df.loc[0, "datetime"], df.loc[1, "datetime"] = (
            df.loc[1, "datetime"],
            df.loc[0, "datetime"],
        )
        result = evaluate_custom_check(df, self._rule("T05"))
        self._assert_caught("T05", result)

    # ── Cross-check HARD triggers (K06-K08) ──

    def test_K06_daily_vs_minute_close(self):
        daily = self._daily()
        minute = self._minute()
        daily.loc[0, "close"] = 99.0  # diverges from last minute close
        result = evaluate_cross_rule(self._rule("K06"), daily, minute, tolerance=0.01)
        self._assert_caught("K06", result)

    def test_K07_daily_vs_minute_volume(self):
        daily = self._daily()
        minute = self._minute()
        daily.loc[0, "volume"] = 999999  # diverges from sum of minute volumes
        result = evaluate_cross_rule(
            self._rule("K07"), daily, minute, max_rel_diff=0.001
        )
        self._assert_caught("K07", result)

    def test_K08_daily_vs_minute_hl(self):
        daily = self._daily()
        minute = self._minute()
        daily.loc[0, "high"] = 0.01  # below minute max high
        result = evaluate_cross_rule(self._rule("K08"), daily, minute)
        self._assert_caught("K08", result)


# ── Review-fix regression cases ───────────────────────────────────────


class TestReviewFixRegression:
    """Guard against the 6 review findings recurring."""

    def test_L04_effective_threshold_is_105_pct(self):
        """Board limit 10% + tolerance 0.5% = 10.5%; 10.8% must fail."""
        df = _make_clean_daily()
        df.loc[0, "prev_close"] = 10.0
        df.loc[0, "close"] = 10.8  # 8% change > 10.5%? no; push higher
        df.loc[0, "close"] = 10.0 * 1.108  # 10.8% > 10.5%
        rule = _get_rules()["L04"]
        result = evaluate_custom_check(df, rule)
        assert result.iloc[0], "10.8% change must exceed effective 10.5% limit"

    def test_L04_boundary_at_105_pct_passes(self):
        """Change just below 10.5% must pass (le semantics)."""
        df = _make_clean_daily()
        df.loc[0, "prev_close"] = 100.0
        df.loc[0, "close"] = 110.49  # 10.49% < 10.5%
        rule = _get_rules()["L04"]
        result = evaluate_custom_check(df, rule)
        assert not result.iloc[0], "change at 10.49% must pass"

    def test_L09_pb_1500_fails(self):
        """PB=1500 exceeds PB range (-1000, 1000); must fail."""
        df = _make_clean_fundamental()
        df.loc[0, "pb"] = 1500.0
        rule = _get_rules()["L09"]
        result = evaluate_column_check(df, rule)
        assert result.iloc[0], "PB=1500 must exceed PB range limit"

    def test_L09_pe_1500_passes(self):
        """PE=1500 is within PE range (-10000, 10000); must pass."""
        df = _make_clean_fundamental()
        df.loc[0, "pe_ttm"] = 1500.0
        rule = _get_rules()["L09"]
        result = evaluate_column_check(df, rule)
        assert not result.iloc[0], "PE=1500 is within PE range"

    def test_K01_ca_day_gap_not_flagged(self):
        """Ex-right day gap must be skipped when ca_dates is provided."""
        df = _make_clean_daily()
        df.loc[0, "open"] = 20.0  # 100% gap from prev_close=10.0
        df.loc[0, "trade_date"] = "2024-01-02"
        rule = _get_rules()["K01"]
        result = evaluate_custom_check(df, rule, ca_dates={"2024-01-02"})
        assert not result.iloc[0], "CA-day gap must not be flagged"

    def test_K01_non_ca_day_gap_flagged(self):
        """Non-CA-day gap above threshold must be flagged."""
        df = _make_clean_daily()
        df.loc[0, "open"] = 20.0  # 100% gap from prev_close=10.0
        rule = _get_rules()["K01"]
        result = evaluate_custom_check(df, rule, ca_dates=set())
        assert result.iloc[0], "non-CA-day gap must be flagged"

    def test_C03_returns_aggregate_length_1(self):
        """C03 must return a length-1 __aggregate__ Series, not a multi-row mask."""
        df = _make_clean_minute()
        rule = _get_rules()["C03"]
        result = evaluate_custom_check(df, rule, expected_bars=240)
        assert len(result) == 1
        assert result.index[0] == "__aggregate__"

    def test_T03_returns_aggregate_length_1(self):
        """T03 must return a length-1 __aggregate__ Series."""
        df = _make_clean_daily()
        rule = _get_rules()["T03"]
        result = evaluate_custom_check(df, rule, today=TODAY)
        assert len(result) == 1
        assert result.index[0] == "__aggregate__"

    def test_C05_nan_pe_pb_caught(self):
        """Effective C05 must include pe_ttm/pb — NaN in either must trip the rule.

        Regression for the incomplete fix-2: only fundamental.yaml was
        patched while the stale bars_daily.yaml copy shadowed it through
        first-wins dedup, so NaN pe/pb passed unflagged.
        """
        rule = _get_rules()["C05"]
        for col in ("pe_ttm", "pb"):
            df = _make_clean_daily().copy()
            df["pe_ttm"] = 15.0
            df["pb"] = 1.5
            df.loc[0, col] = np.nan
            result = evaluate_custom_check(df, rule)
            assert result.iloc[0], f"NaN {col} must be caught by effective C05"

    def test_C07_forward_coverage_enforced(self):
        """A 2-date calendar cannot cover forward_days=30 — must fail on coverage.

        Regression: the < forward_days coverage guard used to fire only below
        2 dates, so a 2-date gapless calendar passed vacuously.
        """
        cal = pd.DataFrame({"trade_date": ["2024-01-02", "2024-01-03"]})
        rule = _get_rules()["C07"]
        result = evaluate_custom_check(
            cal, rule, forward_days=30, today=pd.Timestamp("2024-01-02")
        )
        assert result.iloc[0], "2-date calendar must fail forward coverage"


class TestSecondReviewRegression:
    """Guard against the second review's findings (L05/K06-K08/T09 + lighter)."""

    def test_L05_lookup_table_reaches_function(self):
        """YAML key must match function param — lookup_table alias works."""
        from data.dqc.checks.custom_checks import check_price_limit_futures

        df = pd.DataFrame(
            {
                "ticker": ["IF2401.CFE"],
                "close": [1100.0],
                "prev_close": [1000.0],  # 10% change > 5% limit
            }
        )
        # Via contract_specs directly
        result1 = check_price_limit_futures(
            df, contract_specs={"IF2401.CFE": 0.05}, tolerance=0.005
        )
        assert result1.iloc[0], "contract_specs=5% limit must flag 10% change"
        # Via lookup_table alias (the YAML param name)
        result2 = check_price_limit_futures(
            df, lookup_table={"IF2401.CFE": 0.05}, tolerance=0.005
        )
        assert result2.iloc[0], "lookup_table alias must reach the function"

    def test_K06_missing_minute_bars_flagged(self):
        """Ticker-day with no minute bars must be a failure, not silently skipped."""
        from data.dqc.checks.cross_checks import check_daily_vs_minute_close

        daily = _make_clean_daily()
        minute = _make_clean_minute()
        # Remove all minute bars for ticker 000001.SZ on 2024-01-02
        minute = minute[
            ~(
                (minute["ticker"] == "000001.SZ")
                & (minute["trade_date"] == "2024-01-02")
            )
        ]
        result = check_daily_vs_minute_close(daily, minute, tolerance=0.01)
        assert result.loc[("000001.SZ", "2024-01-02")], (
            "missing minute bars must flag K06"
        )

    def test_K07_missing_minute_bars_flagged(self):
        """Ticker-day with no minute bars must fail K07 volume check."""
        from data.dqc.checks.cross_checks import check_daily_vs_minute_volume

        daily = _make_clean_daily()
        minute = _make_clean_minute()
        minute = minute[
            ~(
                (minute["ticker"] == "000001.SZ")
                & (minute["trade_date"] == "2024-01-02")
            )
        ]
        result = check_daily_vs_minute_volume(daily, minute, max_rel_diff=0.001)
        assert result.loc[("000001.SZ", "2024-01-02")], (
            "missing minute bars must flag K07"
        )

    def test_K08_missing_minute_bars_flagged(self):
        """Ticker-day with no minute bars must fail K08 high/low check."""
        from data.dqc.checks.cross_checks import check_daily_vs_minute_hl

        daily = _make_clean_daily()
        minute = _make_clean_minute()
        minute = minute[
            ~(
                (minute["ticker"] == "000001.SZ")
                & (minute["trade_date"] == "2024-01-02")
            )
        ]
        result = check_daily_vs_minute_hl(daily, minute)
        assert result.loc[("000001.SZ", "2024-01-02")], (
            "missing minute bars must flag K08"
        )

    def test_T09_bool_columns_no_typeerror(self):
        """T09 must skip non-numeric columns, not crash on them."""
        df = _make_clean_daily()
        prev = df.copy()
        df.loc[0, "close"] = 99.0  # large change to trigger
        prev["suspend"] = prev["suspend"].astype(bool)
        df["suspend"] = df["suspend"].astype(bool)
        # Column order decides which column the T09 loop reaches first.
        # With close ahead of suspend the loop fires on close and
        # early-returns before the non-numeric column, so pre-fix code
        # never raises and the guard passes against broken code. Put the
        # bool column first so the loop must reach it before any fire.
        ordered = ["ticker", "trade_date", "suspend"] + [
            c for c in df.columns if c not in ("ticker", "trade_date", "suspend")
        ]
        df = df[ordered]
        prev = prev[ordered]
        rule = _get_rules()["T09"]
        result = evaluate_custom_check(df, rule, previous_data=prev)
        assert result.iloc[0], "T09 must detect close change without TypeError"

    def test_K04_nan_limit_flags_safe(self):
        """NaN in is_limit_up must be treated as False, not raise or coerce to True."""
        df = _make_clean_daily()
        df["is_limit_up"] = df["is_limit_up"].astype(float)
        df.loc[0, "is_limit_up"] = np.nan
        rule = _get_rules()["K04"]
        result = evaluate_custom_check(df, rule)
        assert not result.iloc[0], "NaN limit_up must not trigger K04"

    def test_T06_nan_rows_not_flagged(self):
        """Rows only in one side of the merge must not count as changes."""
        df = _make_clean_daily()
        prev = df.copy()
        # Add a new row to df that doesn't exist in prev
        new_row = df.iloc[[0]].copy()
        new_row["trade_date"] = "2024-01-05"
        df = pd.concat([df, new_row], ignore_index=True)
        rule = _get_rules()["T06"]
        result = evaluate_custom_check(df, rule, previous_adjfactor=prev)
        assert not result.iloc[0], "unmatched rows must not flag T06"

    def test_T08_dedup_forward_count(self):
        """T08 must count distinct dates, not raw rows."""
        # Calendar with duplicate dates but few distinct ones
        cal = pd.DataFrame({"trade_date": ["2024-01-02"] * 35})
        rule = _get_rules()["T08"]
        result = evaluate_custom_check(
            cal, rule, min_forward_days=30, today=pd.Timestamp("2024-01-01")
        )
        assert result.iloc[0], "35 rows of 1 distinct date must fail T08"

    def test_L04_nan_flag_columns_safe(self):
        """NaN in is_chinext_star must be treated as False, not raise."""
        df = _make_clean_daily()
        df["is_chinext_star"] = df.get(
            "is_chinext_star", pd.Series(False, index=df.index)
        )
        df["is_chinext_star"] = df["is_chinext_star"].astype(float)
        df.loc[0, "is_chinext_star"] = np.nan
        rule = _get_rules()["L04"]
        result = evaluate_custom_check(df, rule)
        assert not result.iloc[0], "NaN is_chinext_star must not trigger L04"


class TestThirdReviewRegression:
    """Guard against the third review's 21 findings (schema alignment class)."""

    def test_T04_minute_clean_batch_passes(self):
        """240 rows per (ticker, trade_date) with ascending timestamps must pass."""
        df = _make_clean_minute()
        result = evaluate_custom_check(df, _get_rules()["T04"])
        assert not result.any(), "clean minute batch must pass T04"

    def test_T05_minute_clean_batch_passes(self):
        """Clean 1-minute batch passes T05; out-of-order datetimes must fire.

        The clean half alone cannot tell "validates and finds nothing" from an
        all-False stub, so the dirty half is what guards T05's
        timestamp->datetime rename: pre-rename code reads the absent
        ``timestamp`` column and returns all-False for schema-conformant
        frames, so it passes clean and misses the violation.
        """
        df = _make_clean_minute()
        result = evaluate_custom_check(df, _get_rules()["T05"])
        assert not result.any(), "clean minute batch must pass T05"
        dirty = df.copy()
        dirty.loc[0, "datetime"], dirty.loc[1, "datetime"] = (
            dirty.loc[1, "datetime"],
            dirty.loc[0, "datetime"],
        )
        result = evaluate_custom_check(dirty, _get_rules()["T05"])
        assert result.any(), "out-of-order minute datetimes must fire T05"

    def test_K06_suspended_stock_exempt(self):
        """Suspended stock (suspend=True, volume=0, no minute bars) must not fail K06."""
        from data.dqc.checks.cross_checks import check_daily_vs_minute_close

        daily = _make_clean_daily()
        daily.loc[0, "suspend"] = True
        daily.loc[0, "volume"] = 0
        daily.loc[0, "amount"] = 0.0
        daily.loc[0, "open"] = daily.loc[0, "close"]
        daily.loc[0, "high"] = daily.loc[0, "close"]
        daily.loc[0, "low"] = daily.loc[0, "close"]
        minute = _make_clean_minute()
        # Remove all minute bars for the suspended row
        minute = minute[
            ~(
                (minute["ticker"] == daily.loc[0, "ticker"])
                & (minute["trade_date"] == daily.loc[0, "trade_date"])
            )
        ]
        result = check_daily_vs_minute_close(daily, minute, tolerance=0.01)
        assert not result.loc[(daily.loc[0, "ticker"], daily.loc[0, "trade_date"])], (
            "suspended stock with no minute bars must be exempt from K06"
        )

    def test_K07_suspended_stock_exempt(self):
        """Suspended stock must not fail K07 volume check."""
        from data.dqc.checks.cross_checks import check_daily_vs_minute_volume

        daily = _make_clean_daily()
        daily.loc[0, "suspend"] = True
        daily.loc[0, "volume"] = 0
        daily.loc[0, "amount"] = 0.0
        minute = _make_clean_minute()
        minute = minute[
            ~(
                (minute["ticker"] == daily.loc[0, "ticker"])
                & (minute["trade_date"] == daily.loc[0, "trade_date"])
            )
        ]
        result = check_daily_vs_minute_volume(daily, minute, max_rel_diff=0.001)
        assert not result.loc[(daily.loc[0, "ticker"], daily.loc[0, "trade_date"])], (
            "suspended stock with no minute bars must be exempt from K07"
        )

    def test_prev_close_derived_when_absent(self):
        """L04 must derive prev_close from prior-day close when column is missing."""
        df = _make_clean_daily()
        del df["prev_close"]  # Remove to match real schema
        # Row 1: prev_close derived from row 0's close = 10.2
        df.loc[1, "close"] = 10.2 * 1.108  # 10.8% change > 10.5%
        rule = _get_rules()["L04"]
        result = evaluate_custom_check(df, rule)
        assert result.iloc[1], "derived prev_close must catch 10.8% change"

    def test_chinext_star_derived_from_ticker(self):
        """L04 must apply 20% limit for 30xxxx.SZ tickers without flag columns."""
        df = _make_clean_daily()
        df.loc[0, "ticker"] = "300001.SZ"  # ChiNext
        df.loc[0, "close"] = df.loc[0, "prev_close"] * 1.15  # 15% < 20.5%
        rule = _get_rules()["L04"]
        result = evaluate_custom_check(df, rule)
        assert not result.iloc[0], "15% change on ChiNext must pass (20% limit)"

    def test_column_names_match_storage_schema(self):
        """Rules must reference columns that exist in data/storage_schema.py."""
        import data.storage_schema as ss

        def _schema_cols(schema):
            return set(schema.columns.keys())

        all_cols = set()
        for attr_name in dir(ss):
            obj = getattr(ss, attr_name)
            if hasattr(obj, "columns") and hasattr(obj.columns, "keys"):
                all_cols |= _schema_cols(obj)

        # Columns the DQC frame contract adds or aliases beyond storage schemas
        extra = {
            "is_chinext_star",
            "is_ipo_first_5d",
            "arrival_date",
            "prev_close",
            "trade_date",  # DQC contract name (factor schema uses "date")
        }
        known = all_cols | extra

        entries = _load_all_rules()
        for fname, rule in entries:
            if rule["type"] == "column_check":
                for col in rule.get("columns", []):
                    assert col in known, (
                        f"{rule['id']} in {fname}: column '{col}' not in storage schemas"
                    )
            params = rule.get("params") or {}
            for pcol in params.get("columns", []):
                assert pcol in known, (
                    f"{rule['id']} in {fname}: param column '{pcol}' not in storage schemas"
                )
            # filter expressions are schema-scoped to the owning file's asset
            filt = rule.get("filter")
            if filt:
                file_cols = set()
                for table in YAML_ASSET_TABLES[fname]:
                    file_cols |= _schema_cols(ss.SCHEMA[table])
                file_cols |= extra
                for name in re.findall(r"[A-Za-z_][A-Za-z0-9_]*", str(filt)):
                    if name in {"True", "False", "None", "true", "false", "null"}:
                        continue
                    assert name in file_cols, (
                        f"{rule['id']} in {fname}: filter names '{name}' "
                        f"absent from the file's asset schema"
                    )

    def test_C04_L01_run_on_minute_frame(self):
        """C04/L01 must evaluate on a schema-conformant minute frame.

        Minute bars have no ``suspend`` column (BARS_MINUTE_SCHEMA), so the
        bars_minute copies must not filter on it — ``df.eval`` would raise
        UndefinedVariableError and two HARD rules could never run. The checks
        must still flag a real bad close once the filter is gone.
        """
        df = _make_clean_minute()
        minute_rules = {
            rule["id"]: rule
            for fname, rule in _load_all_rules()
            if fname == "bars_minute.yaml"
        }
        for rid, bad_close in (("C04", np.nan), ("L01", 0.0)):
            rule = minute_rules[rid]
            assert not evaluate_column_check(df, rule).any(), (
                f"{rid} must pass a clean minute frame"
            )
            dirty = df.copy()
            dirty.loc[0, "close"] = bad_close
            flagged = evaluate_column_check(dirty, rule)
            assert flagged.iloc[0], f"{rid} must flag a bad minute close"


class TestCrossDayChecks:
    """C11 (row_count_vs_prev_day), C12 (ticker_set_drift), K12 (value_distribution_shift)."""

    def test_C11_row_count_vs_prev_day(self):
        from data.dqc.checks.custom_checks import row_count_vs_prev_day

        df = pd.DataFrame({"ticker": [f"000{i:03d}.SZ" for i in range(10)]})
        # No prev baseline -> skips (False)
        assert not row_count_vs_prev_day(df, prev_row_count=0).any()
        # Within [0.9, 1.1] -> passes
        assert not row_count_vs_prev_day(df, prev_row_count=10).any()
        assert not row_count_vs_prev_day(df, prev_row_count=11).any()  # 10/11 = 0.909
        # Sharp drop (< 0.9) -> __aggregate__ True
        drop = row_count_vs_prev_day(df, prev_row_count=15)
        assert list(drop.index) == ["__aggregate__"]
        assert bool(drop.iloc[0]) is True
        # Sudden spike (> 1.1) -> __aggregate__ True
        spike = row_count_vs_prev_day(df, prev_row_count=8)
        assert list(spike.index) == ["__aggregate__"]
        assert bool(spike.iloc[0]) is True

    def test_C12_ticker_set_drift(self):
        from data.dqc.checks.custom_checks import ticker_set_drift

        prev = [f"000{i:03d}.SZ" for i in range(100)]
        df_same = pd.DataFrame({"ticker": prev})
        assert not ticker_set_drift(df_same, prev_tickers=None).any()
        assert not ticker_set_drift(df_same, prev_tickers=prev).any()

        # 6% new tickers (> 5%) -> triggers
        df_new = pd.DataFrame({"ticker": prev + [f"600{i:03d}.SH" for i in range(6)]})
        res_new = ticker_set_drift(df_new, prev_tickers=prev)
        assert list(res_new.index) == ["__aggregate__"]
        assert bool(res_new.iloc[0]) is True

        # 3% dropped tickers (> 2%) -> triggers
        df_drop = pd.DataFrame({"ticker": prev[3:]})
        res_drop = ticker_set_drift(df_drop, prev_tickers=prev)
        assert list(res_drop.index) == ["__aggregate__"]
        assert bool(res_drop.iloc[0]) is True

        # 5% new and 2% drop at boundary -> passes
        df_edge = pd.DataFrame(
            {"ticker": prev[2:] + [f"600{i:03d}.SH" for i in range(5)]}
        )
        assert not ticker_set_drift(df_edge, prev_tickers=prev).any()

    def test_K12_value_distribution_shift(self):
        from data.dqc.checks.custom_checks import value_distribution_shift

        df = pd.DataFrame({"close": [10.0, 20.0, 30.0]})  # mean = 20.0
        assert not value_distribution_shift(df, prev_stats=None).any()
        assert not value_distribution_shift(df, prev_stats={"close_mean": 0.0}).any()
        # 5% shift <= 10% -> passes
        assert not value_distribution_shift(df, prev_stats={"close_mean": 21.0}).any()
        # 25% shift > 10% -> triggers
        res = value_distribution_shift(df, prev_stats={"close_mean": 16.0})
        assert list(res.index) == ["__aggregate__"]
        assert bool(res.iloc[0]) is True

    def test_cross_day_rules_registered_in_engine(self):
        from data.dqc.engine import run_all_checks

        df = _make_clean_daily()
        _hard, soft = run_all_checks(
            df,
            pd.Timestamp("2024-01-03").date(),
            "bars_daily",
            overrides={
                "prev_row_count": 100,  # triggers C11
                "prev_tickers": ["999999.SH"] * 10,  # triggers C12
                "prev_stats": {"close_mean": 1000.0},  # triggers K12
            },
        )
        by_id = {r.rule_id: r for r in soft}
        for rid in ("C11", "C12", "K12"):
            assert rid in by_id
            assert by_id[rid].failing_count == len(df)
            assert by_id[rid].action_taken == "flag"


class TestDqcDiagnosticFixes:
    """Regression guards for C05 turnover, C02 universe fallback, and K11 diff samples."""

    def test_C05_all_nan_turnover_on_bars_daily_passes(self):
        from data.dqc.engine import run_all_checks

        df = _make_clean_daily().copy()
        df["turnover"] = np.nan  # Contract G1: all-NULL turnover in cn_stock_bars_daily
        _hard, soft = run_all_checks(
            df,
            pd.Timestamp("2024-01-03").date(),
            "bars_daily",
            overrides={
                "calendar_dates": CLEAN_DATES,
                "universe": CLEAN_TICKERS,
                "daily_tickers": CLEAN_TICKERS,
                "today": TODAY,
            },
        )
        by_id = {r.rule_id: r for r in soft}
        assert by_id["C05"].failing_count == 0

    def test_C02_universe_none_falls_back_to_df_tickers_and_empty_fails_closed(self):
        from data.dqc.checks.custom_checks import check_row_count_vs_universe

        df = _make_clean_daily()
        assert not bool(check_row_count_vs_universe(df, universe=None).iloc[0])
        assert bool(check_row_count_vs_universe(df, universe=[]).iloc[0])

        # Multi-day df where one day drops below 95% of union tickers still triggers
        extra = df[df["trade_date"] == "2024-01-02"].copy()
        extra["trade_date"] = "2024-01-04"
        extra = extra.iloc[:1]  # 1 ticker vs 2 unique tickers across frame (50% < 95%)
        multi = pd.concat([df, extra], ignore_index=True)
        assert bool(check_row_count_vs_universe(multi, universe=None).iloc[0])

    def test_K11_sample_tickers_reports_symmetric_difference(self):
        from data.dqc.engine import run_all_checks

        df = _make_clean_daily()  # tickers: 000001.SZ, 000002.SZ
        daily_ref = [f"60000{i}.SH" for i in range(6)]
        _hard, soft = run_all_checks(
            df,
            pd.Timestamp("2024-01-03").date(),
            "bars_daily",
            overrides={"daily_tickers": daily_ref},
        )
        k11 = {r.rule_id: r for r in soft}["K11"]
        assert k11.failing_count == len(df)
        assert k11.sample_tickers == [
            "000001.SZ",
            "000002.SZ",
            "600000.SH",
            "600001.SH",
            "600002.SH",
        ]
        assert "diff=8" in k11.sample_values[0]


NEW_YAML_FILES = [
    "calendar.yaml",
    "stock_basic.yaml",
    "corporate_actions.yaml",
    "daily_status.yaml",
    "etf_bars_daily.yaml",
    "index_bars_daily.yaml",
    "etf_bars_minute.yaml",
    "futures_bars_daily.yaml",
    "tabular.yaml",
]
ALL_YAML_FILES = YAML_FILES + NEW_YAML_FILES


class TestExtendedDqcRuleCoverage:
    """验证新增 9 个 YAML、52/52 规范表全覆盖及 C13-C15/L15-L27/K13-K15/T10-T12。"""

    def test_all_14_yaml_files_exist_and_consistent(self):
        from data.dqc.engine import DQC_RULE_FILES

        assert set(DQC_RULE_FILES.values()) == set(ALL_YAML_FILES)
        by_id = {}
        for fname in ALL_YAML_FILES:
            path = RULES_DIR / fname
            assert path.exists(), f"{fname} missing"
            with open(path, encoding="utf-8") as fh:
                data = yaml.safe_load(fh)
            assert isinstance(data.get("rules"), list) and len(data["rules"]) > 0
            for rule in data["rules"]:
                for field in REQUIRED_FIELDS:
                    assert field in rule, (
                        f"{rule.get('id', '?')} in {fname}: missing {field}"
                    )
                assert rule["severity"] in VALID_SEVERITIES
                assert rule["type"] in VALID_TYPES
                if rule["type"] == "column_check":
                    assert rule["condition"] in VALID_CONDITIONS
                else:
                    assert "function" in rule
                if rule["severity"] == "HARD":
                    assert len(rule["boundary"]) > 0
                by_id.setdefault(rule["id"], []).append((fname, rule))

        assert len(by_id) == 70
        for rid, occurrences in by_id.items():
            if len(occurrences) > 1:
                base_fname, base = occurrences[0]
                for fname, rule in occurrences[1:]:
                    for field in sorted(set(base) | set(rule)):
                        if field == "filter":
                            continue
                        assert base.get(field) == rule.get(field), (
                            f"{rid}: {field} differs between {base_fname} and {fname}"
                        )

    def test_all_52_canonical_tables_mapped_to_dqc_group(self):
        from data.dqc.engine import DQC_RULE_FILES
        from data.ingestion import TABLE_TO_DQC_GROUP
        from data.storage_schema import PARTITION_PATHS

        missing = set(PARTITION_PATHS) - set(TABLE_TO_DQC_GROUP)
        assert not missing, f"tables missing DQC group: {missing}"
        assert len(TABLE_TO_DQC_GROUP) == len(PARTITION_PATHS) == 52
        for table, grp in TABLE_TO_DQC_GROUP.items():
            assert grp in DQC_RULE_FILES, f"{table} -> unknown DQC group {grp!r}"

    def test_extended_rules_clean_and_dirty_triggers(self):
        from data.dqc.engine import run_all_checks

        today = pd.Timestamp("2025-03-03").date()

        # 1. cn_calendar: clean + gap > 12 failure (C15)
        cal_clean = pd.DataFrame(
            {
                "trade_date": [
                    pd.Timestamp("2025-03-03").date(),
                    pd.Timestamp("2025-03-04").date(),
                ]
            }
        )
        hard, soft = run_all_checks(
            cal_clean, today, "calendar", overrides={"today": today}
        )
        assert all(r.failing_count == 0 for r in hard)
        assert {r.rule_id: r for r in soft}["T08"].failing_count == len(cal_clean)

        cal_gap = pd.DataFrame(
            {
                "trade_date": [
                    pd.Timestamp("2025-01-02").date(),
                    pd.Timestamp("2025-02-05").date(),
                ]
            }
        )
        hard_gap, _ = run_all_checks(
            cal_gap, today, "calendar", overrides={"today": today}
        )
        assert {r.rule_id: r for r in hard_gap}["C15"].failing_count == 2

        # 1b. cn_calendar C15: pre-2005 20-day Spring Festival passes, >21 fails, post-2005 13 fails
        cal_pre_2005_ok = pd.DataFrame(
            {
                "trade_date": [
                    pd.Timestamp("1999-02-09").date(),
                    pd.Timestamp("1999-03-01").date(),
                ]
            }
        )
        hard_pre_ok, _ = run_all_checks(
            cal_pre_2005_ok, today, "calendar", overrides={"today": today}
        )
        assert {r.rule_id: r for r in hard_pre_ok}["C15"].failing_count == 0

        cal_pre_2005_bad = pd.DataFrame(
            {
                "trade_date": [
                    pd.Timestamp("1999-02-01").date(),
                    pd.Timestamp("1999-03-01").date(),
                ]
            }
        )
        hard_pre_bad, _ = run_all_checks(
            cal_pre_2005_bad, today, "calendar", overrides={"today": today}
        )
        assert {r.rule_id: r for r in hard_pre_bad}["C15"].failing_count == 2

        cal_post_2005_bad = pd.DataFrame(
            {
                "trade_date": [
                    pd.Timestamp("2025-01-02").date(),
                    pd.Timestamp("2025-01-15").date(),
                ]
            }
        )
        hard_post_bad, _ = run_all_checks(
            cal_post_2005_bad, today, "calendar", overrides={"today": today}
        )
        assert {r.rule_id: r for r in hard_post_bad}["C15"].failing_count == 2

        # 2. cn_stock_basic: clean + K14 date order + T10 future list_date
        sb_clean = pd.DataFrame(
            [
                {
                    "ticker": "000001.SZ",
                    "name": "平安银行",
                    "exchange": "SZ",
                    "market": "主板",
                    "list_status": "L",
                    "list_date": pd.Timestamp("1991-04-03").date(),
                    "delist_date": pd.NaT,
                    "is_hs": "S",
                    "old_code": None,
                }
            ]
        )
        hard, soft = run_all_checks(
            sb_clean, today, "stock_basic", overrides={"today": today}
        )
        assert all(r.failing_count == 0 for r in hard + soft)

        sb_bad = sb_clean.copy()
        sb_bad["delist_date"] = sb_bad["delist_date"].astype("object")
        sb_bad.loc[0, "delist_date"] = pd.Timestamp("1990-01-01").date()
        sb_bad.loc[0, "list_date"] = pd.Timestamp("2026-01-01").date()
        hard_bad, _ = run_all_checks(
            sb_bad, today, "stock_basic", overrides={"today": today}
        )
        by_id = {r.rule_id: r for r in hard_bad}
        assert by_id["K14"].failing_count == 1
        assert by_id["T10"].failing_count == 1

        # 3. cn_stock_corporate_actions: clean + T11 future ex_date (SOFT) + L18 negative
        ca_clean = pd.DataFrame(
            [
                {
                    "ticker": "000001.SZ",
                    "ex_date": pd.Timestamp("2025-03-03").date(),
                    "event_type": "dividend",
                    "detail": "10派2.5元",
                    "cash_dividend": 0.25,
                    "stock_dividend": 0.0,
                    "rights_price": np.nan,
                    "rights_ratio": np.nan,
                    "announce_date": pd.Timestamp("2025-02-20").date(),
                    "record_date": pd.Timestamp("2025-03-02").date(),
                }
            ]
        )
        hard, soft = run_all_checks(
            ca_clean, today, "corporate_actions", overrides={"today": today}
        )
        assert all(r.failing_count == 0 for r in hard + soft)

        ca_dirty = ca_clean.copy()
        ca_dirty.loc[0, "cash_dividend"] = -1.0
        ca_dirty.loc[0, "ex_date"] = pd.Timestamp("2025-06-01").date()
        ca_dirty.loc[0, "announce_date"] = pd.NaT
        ca_dirty.loc[0, "record_date"] = pd.NaT
        hard_d, soft_d = run_all_checks(
            ca_dirty, today, "corporate_actions", overrides={"today": today}
        )
        assert {r.rule_id: r for r in hard_d}["L18"].failing_count == 1
        assert {r.rule_id: r for r in soft_d}["T11"].failing_count == 1
        assert {r.rule_id: r for r in soft_d}["C16"].failing_count == 1

        # 4. cn_stock_daily_status: clean + K15 contradiction + C14 SOFT nullable rate
        ds_clean = pd.DataFrame(
            [
                {
                    "ticker": "000001.SZ",
                    "trade_date": today,
                    "pre_close": 10.0,
                    "up_limit": 11.0,
                    "down_limit": 9.0,
                    "limit_pct": 0.1,
                    "is_st": False,
                    "is_suspend": False,
                    "is_limit_up": False,
                    "is_limit_down": False,
                    "touched_limit_up": False,
                    "touched_limit_down": False,
                    "is_xr": False,
                }
            ]
        )
        hard, soft = run_all_checks(
            ds_clean,
            today,
            "daily_status",
            overrides={
                "calendar_dates": ["2025-03-03"],
                "universe": ["000001.SZ"],
                "today": today,
            },
        )
        assert all(r.failing_count == 0 for r in hard + soft)

        ds_dirty = ds_clean.copy()
        ds_dirty.loc[0, "is_limit_up"] = True
        ds_dirty.loc[0, "touched_limit_up"] = False
        ds_dirty.loc[0, "up_limit"] = np.nan
        hard_d, soft_d = run_all_checks(
            ds_dirty,
            today,
            "daily_status",
            overrides={
                "calendar_dates": ["2025-03-03"],
                "universe": ["000001.SZ"],
                "today": today,
            },
        )
        assert {r.rule_id: r for r in hard_d}["K15"].failing_count == 1
        assert {r.rule_id: r for r in soft_d}["C14"].failing_count == 1

        # 5. cn_etf_bars_daily: clean + L19 invalid ETF ticker + L20 limit move
        etf_clean = pd.DataFrame(
            [
                {
                    "ticker": "510300.SH",
                    "trade_date": today,
                    "open": 4.0,
                    "high": 4.1,
                    "low": 3.9,
                    "close": 4.05,
                    "volume": 1000,
                    "amount": 4050.0,
                    "adjfactor": 1.0,
                    "suspend": False,
                    "prev_close": 4.0,
                }
            ]
        )
        hard, soft = run_all_checks(
            etf_clean,
            today,
            "etf_bars_daily",
            overrides={
                "calendar_dates": ["2025-03-03"],
                "universe": ["510300.SH"],
                "today": today,
            },
        )
        assert all(r.failing_count == 0 for r in hard + soft)

        etf_dirty = etf_clean.copy()
        etf_dirty.loc[0, "ticker"] = "000001.SZ"  # stock code in ETF table
        etf_dirty.loc[0, "close"] = 4.6  # +15% > 10.5%
        hard_d, soft_d = run_all_checks(
            etf_dirty,
            today,
            "etf_bars_daily",
            overrides={
                "calendar_dates": ["2025-03-03"],
                "universe": ["000001.SZ"],
                "today": today,
            },
        )
        assert {r.rule_id: r for r in hard_d}["L19"].failing_count == 1
        assert {r.rule_id: r for r in soft_d}["L20"].failing_count == 1

        # 6. cn_stock_index_bars_daily: L22 strict OHLC soft warning passes L23 (<= 1% gap)
        idx_df = pd.DataFrame(
            [
                {
                    "ticker": "000300.SH",
                    "trade_date": today,
                    "open": 3900.0,
                    "high": 3920.0,
                    "low": 3880.0,
                    "close": 3925.0,  # 0.127% > high -> L22 SOFT only, L23 HARD passes
                    "volume": 1000000,
                    "amount": 5000000000.0,
                }
            ]
        )
        hard, soft = run_all_checks(
            idx_df,
            today,
            "index_bars_daily",
            overrides={
                "calendar_dates": ["2025-03-03"],
                "universe": ["000300.SH"],
                "today": today,
            },
        )
        assert all(r.failing_count == 0 for r in hard)
        assert {r.rule_id: r for r in soft}["L22"].failing_count == 1

        # 7. tabular generic check on cn_stock_industry
        ind_df = pd.DataFrame(
            [
                {
                    "ticker": "000001.SZ",
                    "industry_l1": "银行",
                    "industry_l2": "股份制银行",
                    "industry_l3": None,
                    "classification": "sw",
                    "effective_date": pd.Timestamp("2024-01-01").date(),
                }
            ]
        )
        hard, soft = run_all_checks(
            ind_df,
            today,
            "tabular",
            overrides={"table": "cn_stock_industry", "today": today},
        )
        assert all(r.failing_count == 0 for r in hard + soft)

        ind_bad = ind_df.copy()
        ind_bad.loc[0, "classification"] = "invalid_cls"
        hard_b, _ = run_all_checks(
            ind_bad,
            today,
            "tabular",
            overrides={"table": "cn_stock_industry", "today": today},
        )
        assert {r.rule_id: r for r in hard_b}["L15"].failing_count == 1

    def test_monthly_prev_day_stats_and_etf_universe_isolation(self, tmp_path):
        from datetime import date
        from data.dqc.report import build_reference_overrides, load_prev_day_stats

        # Seed stock_basic + monthly daily_status + monthly index_bars
        (tmp_path / "asset" / "cn_stock_basic").mkdir(parents=True, exist_ok=True)
        pd.DataFrame(
            {"ticker": ["000001.SZ", "000002.SZ"], "list_status": ["L", "L"]}
        ).to_parquet(
            tmp_path / "asset" / "cn_stock_basic" / "stock_basic.parquet", index=False
        )

        ds_dir = tmp_path / "asset" / "cn_stock_daily_status"
        ds_dir.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(
            {
                "ticker": ["000001.SZ", "000002.SZ"],
                "trade_date": [date(2025, 2, 28), date(2025, 2, 28)],
                "pre_close": [10.0, 20.0],
            }
        ).to_parquet(ds_dir / "2025-02.parquet", index=False)

        stats = load_prev_day_stats(tmp_path, "cn_stock_daily_status", date(2025, 3, 3))
        assert stats["prev_date"] == "2025-02-28"
        assert stats["row_count"] == 2
        assert stats["tickers"] == ["000001.SZ", "000002.SZ"]

        # ETF and Index must NOT receive stock_basic universe when their own basic tables are absent
        ov_etf = build_reference_overrides(
            tmp_path, "cn_etf_bars_daily", date(2025, 3, 3)
        )
        assert "universe" not in ov_etf
        ov_idx = build_reference_overrides(
            tmp_path, "cn_stock_index_bars_daily", date(2025, 3, 3)
        )
        assert "universe" not in ov_idx


class TestP0P1MicrostructureAndK11Regression:
    """P0/P1 DQC fixes: K02 minute odd-lot, K06/K07 BJ exempt, K08 active-bar filter, K11 no self-compare."""

    def test_K02_minute_odd_lot_passes_while_daily_and_anomalies_fail(self):
        from data.dqc.checks.custom_checks import check_volume_amount_match

        minute_df = pd.DataFrame(
            {
                "ticker": ["688089.SH", "688089.SH", "688089.SH", "688089.SH"],
                "trade_date": ["2026-11-18"] * 4,
                "datetime": pd.date_range("2026-11-18 09:31", periods=4, freq="min"),
                "open": [10.0, 10.0, 10.0, 10.0],
                "high": [10.2, 10.2, 10.2, 10.2],
                "low": [9.9, 9.9, 9.9, 9.9],
                "close": [10.0, 10.0, 10.0, 10.0],
                "volume": [0, 0, 100, 0],
                "amount": [500.0, 5000.0, 0.0, 0.0],
            }
        )
        res_min = check_volume_amount_match(minute_df, table="cn_stock_bars_minute")
        assert list(res_min) == [False, True, True, False]

        daily_df = minute_df.drop(columns=["datetime"]).iloc[[0]].copy()
        res_daily = check_volume_amount_match(daily_df, table="cn_stock_bars_daily")
        assert bool(res_daily.iloc[0]) is True

    def test_K06_K07_bse_value_diff_exempt_but_missing_or_zero_sum_fail(self):
        from data.dqc.checks.cross_checks import (
            check_daily_vs_minute_close,
            check_daily_vs_minute_volume,
        )

        daily = pd.DataFrame(
            {
                "ticker": ["920124.BJ", "920125.BJ", "920126.BJ", "000001.SZ"],
                "trade_date": ["2026-11-18"] * 4,
                "close": [16.39, 10.00, 10.00, 12.00],
                "volume": [416558, 1000, 1000, 1000],
                "suspend": [False, False, False, False],
            }
        )
        minute = pd.DataFrame(
            {
                "ticker": ["920124.BJ", "920125.BJ", "000001.SZ"],
                "trade_date": ["2026-11-18"] * 3,
                "datetime": pd.to_datetime(["2026-11-18 15:00"] * 3),
                "close": [16.42, 10.00, 12.05],
                "volume": [916600, 0, 1000],
            }
        )
        k06 = check_daily_vs_minute_close(daily, minute, tolerance=0.01)
        assert (
            bool(k06.loc[("920124.BJ", "2026-11-18")]) is False
        )  # .BJ closing diff exempt
        assert bool(k06.loc[("920126.BJ", "2026-11-18")]) is True  # missing bars fail
        assert bool(k06.loc[("000001.SZ", "2026-11-18")]) is True  # non-BJ diff fails

        k07 = check_daily_vs_minute_volume(daily, minute, max_rel_diff=0.001)
        assert (
            bool(k07.loc[("920124.BJ", "2026-11-18")]) is False
        )  # .BJ block-trade diff exempt
        assert (
            bool(k07.loc[("920125.BJ", "2026-11-18")]) is True
        )  # active day zero min vol fails
        assert bool(k07.loc[("920126.BJ", "2026-11-18")]) is True  # missing bars fail

    def test_K08_ignores_zero_volume_placeholder_bars_when_active_bars_exist(self):
        from data.dqc.checks.cross_checks import check_daily_vs_minute_hl

        daily = pd.DataFrame(
            {
                "ticker": ["688001.SH", "688002.SH"],
                "trade_date": ["2026-11-18", "2026-11-18"],
                "high": [10.5, 10.5],
                "low": [10.0, 10.0],
                "suspend": [False, False],
            }
        )
        minute = pd.DataFrame(
            {
                "ticker": ["688001.SH", "688001.SH", "688002.SH"],
                "trade_date": ["2026-11-18"] * 3,
                "datetime": pd.to_datetime(
                    ["2026-11-18 09:31", "2026-11-18 09:32", "2026-11-18 09:31"]
                ),
                "high": [10.8, 10.4, 10.8],
                "low": [9.8, 10.1, 10.1],
                "volume": [0, 500, 0],  # 688001 has active bar; 688002 is all-zero-vol
            }
        )
        k08 = check_daily_vs_minute_hl(daily, minute)
        assert bool(k08.loc[("688001.SH", "2026-11-18")]) is False
        assert bool(k08.loc[("688002.SH", "2026-11-18")]) is True

    def test_K11_daily_bars_uses_fundamental_not_prior_daily(self, tmp_path):
        from datetime import date
        from data.dqc.checks.custom_checks import check_fund_vs_daily_tickers
        from data.dqc.report import build_reference_overrides

        d_dir = tmp_path / "asset" / "cn_stock_bars_daily"
        d_dir.mkdir(parents=True)
        pd.DataFrame({"ticker": [f"0000{i:02d}.SZ" for i in range(10)]}).to_parquet(
            d_dir / "2026-11-17.parquet", index=False
        )
        # Without cn_stock_fundamental on 2026-11-18, daily_tickers must NOT come from prior bars_daily
        ov_no_fund = build_reference_overrides(
            tmp_path, "cn_stock_bars_daily", date(2026, 11, 18)
        )
        assert "daily_tickers" not in ov_no_fund
        df_daily = pd.DataFrame({"ticker": ["000001.SZ"]})
        assert (
            bool(
                check_fund_vs_daily_tickers(
                    df_daily,
                    daily_tickers=ov_no_fund.get("daily_tickers"),
                    table=ov_no_fund["table"],
                ).iloc[0]
            )
            is False
        )

        # When cn_stock_fundamental exists for 2026-11-18, K11 compares against it
        f_dir = tmp_path / "asset" / "cn_stock_fundamental"
        f_dir.mkdir(parents=True)
        pd.DataFrame(
            {
                "ticker": [f"6000{i:02d}.SH" for i in range(8)],
                "trade_date": [date(2026, 11, 18)] * 8,
            }
        ).to_parquet(f_dir / "2026-11.parquet", index=False)
        ov_with_fund = build_reference_overrides(
            tmp_path, "cn_stock_bars_daily", date(2026, 11, 18)
        )
        assert len(ov_with_fund["daily_tickers"]) == 8
        assert (
            bool(
                check_fund_vs_daily_tickers(
                    df_daily,
                    daily_tickers=ov_with_fund.get("daily_tickers"),
                    table=ov_with_fund["table"],
                ).iloc[0]
            )
            is True
        )
