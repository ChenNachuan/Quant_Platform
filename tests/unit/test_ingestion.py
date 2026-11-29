"""Unit tests for data.ingestion (QUANT-40, S10-T1 + 51-table expansion).

Three groups per the issue deliverables — tolerance five tiers, adjfactor
always warns, fallback source_tag in Parquet metadata — plus the tiered
response (AC4) and the trigger hook / config loader coverage.

Run: ``uv run pytest tests/unit/test_ingestion.py -q``
"""

from __future__ import annotations

import logging
from datetime import date, datetime, timedelta

import pandas as pd
import pyarrow.parquet as pq
import pytest

from data.dqc.engine import ingest_with_dqc
from data.ingestion import (
    NUMERIC_FIELDS,
    _is_exempt,
    _match_patterns,
    backfill_source_tag,
    cross_source_check,
    cross_source_check_aggregate,
    get_field_overrides,
    get_primary_source,
    get_source_priority,
    load_exemptions,
    load_source_priority,
    raw_exists,
    respond,
    response_level,
    run_cross_check_for_date,
    should_cross_check,
    tolerance_for,
    write_asset,
)
from data.raw import raw_path
from data.storage_ops import DiskFullError
from data.storage_schema import PARTITION_PATHS

TRADE_DATE = date(2024, 6, 14)


# ---------------------------------------------------------------------------
# Frame builders — post-Normalizer shaped cross-sections
# ---------------------------------------------------------------------------
def _bars_frame(n: int = 200, **cols) -> pd.DataFrame:
    """A bars_daily cross-section of *n* tickers, one field overridden per kwarg."""
    df = pd.DataFrame(
        {
            "ticker": [f"{i:06d}" for i in range(1, n + 1)],
            "trade_date": [TRADE_DATE] * n,
            "open": [10.0] * n,
            "high": [10.5] * n,
            "low": [9.5] * n,
            "close": [10.0] * n,
            "volume": [1_000_000] * n,
            "amount": [10_200_000.0] * n,
            "adjfactor": [1.05] * n,
            "turnover": [0.5] * n,
        }
    )
    for name, value in cols.items():
        df[name] = value
    return df


def _fundamental_frame(n: int = 200, **cols) -> pd.DataFrame:
    """A fundamental cross-section of *n* tickers."""
    df = pd.DataFrame(
        {
            "ticker": [f"{i:06d}" for i in range(1, n + 1)],
            "trade_date": [TRADE_DATE] * n,
            "total_market_cap": [1.0e10] * n,
            "float_market_cap": [5.0e9] * n,
            "pe_ttm": [30.0] * n,
            "pe_lyr": [28.0] * n,
            "pb": [1.5] * n,
            "ps_ttm": [4.0] * n,
            "total_shares": [1_000_000_000] * n,
            "float_shares": [500_000_000] * n,
        }
    )
    for name, value in cols.items():
        df[name] = value
    return df


def _mismatch_rows(
    df: pd.DataFrame, field: str, delta: float, rows: int
) -> pd.DataFrame:
    """A copy of *df* with *field* shifted by *delta* on its first *rows* rows."""
    out = df.copy()
    out.loc[out.index[:rows], field] = out.loc[out.index[:rows], field] + delta
    return out


# ---------------------------------------------------------------------------
# AC1 — tolerance five tiers
# ---------------------------------------------------------------------------
class TestToleranceFiveTiers:
    """price 0.01 abs / volume,amount 0.001 rel / adjfactor 1e-6 /
    pe_pb 0.02 / default 0.001 — one discriminating case per tier."""

    def test_price_is_absolute_001(self):
        # diff 0.008 on a 0.5 price: 1.6% relative but inside the 0.01
        # absolute tick-size tolerance -> matched.  diff 0.02 -> mismatched.
        primary = _bars_frame(close=[0.5] * 200)
        close_enough = _bars_frame(close=[0.508] * 200)
        result = cross_source_check(primary, close_enough, "bars_daily")
        assert "close" not in result.mismatched_fields

        too_far = _bars_frame(close=[0.52] * 200)
        result = cross_source_check(primary, too_far, "bars_daily")
        detail = result.mismatched_fields["close"]
        assert detail.mismatch_count == 200
        assert detail.mismatch_rate == pytest.approx(1.0)
        assert detail.max_abs_diff == pytest.approx(0.02, abs=1e-9)
        assert detail.sample_tickers == [f"{i:06d}" for i in range(1, 6)]

    def test_volume_amount_are_relative_0001(self):
        # diffs of 500 / 5100 are huge absolutely but 0.05% relative -> matched.
        primary = _bars_frame()
        close_enough = _bars_frame(
            volume=[1_000_500] * 200, amount=[10_205_100.0] * 200
        )
        result = cross_source_check(primary, close_enough, "bars_daily")
        assert "volume" not in result.mismatched_fields
        assert "amount" not in result.mismatched_fields

        too_far = _bars_frame(volume=[1_005_000] * 200, amount=[10_251_000.0] * 200)
        result = cross_source_check(primary, too_far, "bars_daily")
        assert result.mismatched_fields["volume"].mismatch_count == 200
        assert result.mismatched_fields["amount"].mismatch_count == 200
        assert result.mismatched_fields["volume"].mismatch_rate == pytest.approx(1.0)

    def test_adjfactor_is_near_exact_1e_6(self):
        primary = _bars_frame()
        close_enough = _bars_frame(adjfactor=[1.05 + 5e-7] * 200)
        result = cross_source_check(primary, close_enough, "bars_daily")
        assert "adjfactor" not in result.mismatched_fields

        too_far = _bars_frame(adjfactor=[1.05 + 5e-6] * 200)
        result = cross_source_check(primary, too_far, "bars_daily")
        assert result.mismatched_fields["adjfactor"].mismatch_count == 200

    def test_pe_pb_is_relative_02(self):
        # diff 0.5 on a PE of 30 = 1.67% relative -> inside the 2% band.
        primary = _fundamental_frame()
        close_enough = _fundamental_frame(pe_ttm=[30.5] * 200)
        result = cross_source_check(primary, close_enough, "fundamental")
        assert "pe_ttm" not in result.mismatched_fields

        too_far = _fundamental_frame(pe_ttm=[31.0] * 200)
        result = cross_source_check(primary, too_far, "fundamental")
        assert result.mismatched_fields["pe_ttm"].mismatch_count == 200

    def test_default_is_relative_0001(self):
        # turnover is unlisted in TOLERANCE_CLASS -> default 0.001 relative.
        primary = _bars_frame()
        close_enough = _bars_frame(turnover=[0.5004] * 200)  # 0.08% relative
        result = cross_source_check(primary, close_enough, "bars_daily")
        assert "turnover" not in result.mismatched_fields

        too_far = _bars_frame(turnover=[0.501] * 200)  # 0.2% relative
        result = cross_source_check(primary, too_far, "bars_daily")
        assert result.mismatched_fields["turnover"].mismatch_count == 200

    def test_tolerance_table_five_tiers(self):
        assert tolerance_for("close") == (0.01, "absolute")
        assert tolerance_for("volume") == (0.001, "relative")
        assert tolerance_for("amount") == (0.001, "relative")
        assert tolerance_for("adjfactor") == (1e-6, "absolute")
        assert tolerance_for("pe_ttm") == (0.02, "relative")
        assert tolerance_for("turnover") == (0.001, "relative")

    def test_missing_ticker_counts_and_coverage(self):
        primary = _bars_frame(n=3)
        secondary = _bars_frame(n=3).iloc[:2]  # one ticker absent in backup
        extra = pd.DataFrame(
            {
                "ticker": ["999999"],
                "trade_date": [TRADE_DATE],
                "open": [10.0],
                "high": [10.5],
                "low": [9.5],
                "close": [10.0],
                "volume": [1_000_000],
                "amount": [10_200_000.0],
                "adjfactor": [1.05],
                "turnover": [0.5],
            }
        )
        secondary = pd.concat([secondary, extra], ignore_index=True)
        result = cross_source_check(primary, secondary, "bars_daily")
        assert result.total_rows == 4
        assert result.matched_rows == 2
        assert result.missing_in_secondary == 1
        assert result.missing_in_primary == 1
        assert result.mismatched_fields == {}
        assert result.mismatch_rate == 0.0


# ---------------------------------------------------------------------------
# AC2 — adjfactor mismatch always warns
# ---------------------------------------------------------------------------
class TestAdjfactorAlwaysWarns:
    def test_single_row_adjfactor_mismatch_warns_below_silent_band(self, caplog):
        # 1/2000 = 0.05% — a plain field would be silently recorded, but the
        # adjfactor rule forbids suppression.
        primary = _bars_frame(n=2000)
        secondary = _mismatch_rows(_bars_frame(n=2000), "adjfactor", 1e-5, rows=1)
        result = cross_source_check(primary, secondary, "bars_daily")
        assert result.mismatched_fields["adjfactor"].mismatch_rate == pytest.approx(
            0.0005
        )
        with caplog.at_level(logging.INFO, logger="data.ingestion"):
            assert respond(result) == "WARNING"
        assert any(
            r.levelname == "WARNING" and "adjfactor" in r.message
            for r in caplog.records
        )

    def test_plain_field_below_silent_band_is_not_suppressed_up(self, caplog):
        # The control case: same 0.05% band, non-adjfactor field -> silent.
        primary = _bars_frame(n=2000)
        secondary = _mismatch_rows(_bars_frame(n=2000), "turnover", 0.002, rows=1)
        result = cross_source_check(primary, secondary, "bars_daily")
        assert result.mismatched_fields["turnover"].mismatch_rate == pytest.approx(
            0.0005
        )
        with caplog.at_level(logging.INFO, logger="data.ingestion"):
            assert respond(result) == "silent"
        assert not any(
            r.levelname == "WARNING" and r.name == "data.ingestion"
            for r in caplog.records
        )


# ---------------------------------------------------------------------------
# One-sided-NaN comparison semantics (review finding 1): a value present on
# one side only is a mismatch; both sides null matches.
# ---------------------------------------------------------------------------
class TestOneSidedNaNSemantics:
    def test_one_sided_nan_is_mismatch_and_adjfactor_elevates(self, caplog):
        # A backup NaN adjfactor cell must not pass as matched — dropping
        # `bad | one_missing` would silently disable the suspend-adjfactor
        # catch (§21.3).  1/2000 = 0.05% is below the silent band, so the
        # WARNING can only come from the adjfactor rule.
        primary = _bars_frame(n=2000)
        secondary = _bars_frame(n=2000)
        secondary.at[0, "adjfactor"] = float("nan")
        result = cross_source_check(primary, secondary, "bars_daily")
        detail = result.mismatched_fields["adjfactor"]
        assert detail.mismatch_count == 1
        assert detail.mismatch_rate == pytest.approx(0.0005)
        assert detail.sample_tickers == ["000001"]
        with caplog.at_level(logging.INFO, logger="data.ingestion"):
            assert respond(result) == "WARNING"
        assert any(
            r.levelname == "WARNING" and "adjfactor" in r.message
            for r in caplog.records
        )

    def test_both_null_matches(self):
        primary = _bars_frame(n=3)
        secondary = _bars_frame(n=3)
        primary.at[0, "adjfactor"] = float("nan")
        secondary.at[0, "adjfactor"] = float("nan")
        result = cross_source_check(primary, secondary, "bars_daily")
        assert result.mismatched_fields == {}
        assert result.matched_rows == 3
        assert result.mismatch_rate == 0.0

    def test_zero_volume_ohlc_nan_vs_close_fill_is_exempt_when_close_matches(self):
        primary = _bars_frame(n=2)
        secondary = _bars_frame(n=2)
        # 000001：零成交，主源 OHL 为 NaN，备源用 close 填充且收盘价一致 -> 豁免
        primary.loc[0, ["open", "high", "low", "volume", "amount"]] = [
            float("nan"),
            float("nan"),
            float("nan"),
            0,
            0.0,
        ]
        c0 = float(primary.at[0, "close"])
        secondary.loc[0, ["open", "high", "low", "close", "volume", "amount"]] = [
            c0,
            c0,
            c0,
            c0,
            0,
            0.0,
        ]
        res = cross_source_check(primary, secondary, "cn_stock_bars_daily")
        assert res.mismatched_fields == {}

        # 反例1：有成交（volume > 0）时单边缺少 open 仍报不一致
        nz_a = primary.copy()
        nz_b = secondary.copy()
        nz_a.at[0, "volume"] = 100
        nz_b.at[0, "volume"] = 100
        res_nz = cross_source_check(nz_a, nz_b, "cn_stock_bars_daily")
        assert "open" in res_nz.mismatched_fields

        # 反例2：零成交但备源填充的 open != close 仍报不一致
        bad_fill_b = secondary.copy()
        bad_fill_b.at[0, "open"] = c0 + 0.5
        res_bad_fill = cross_source_check(primary, bad_fill_b, "cn_stock_bars_daily")
        assert "open" in res_bad_fill.mismatched_fields

        # 反例3：零成交但双源 close 不一致，OHLC 也不豁免
        bad_close_b = secondary.copy()
        bad_close_b.at[0, "close"] = c0 + 0.5
        res_bad_close = cross_source_check(primary, bad_close_b, "cn_stock_bars_daily")
        assert {"open", "high", "low", "close"} <= set(res_bad_close.mismatched_fields)


# ---------------------------------------------------------------------------
# AC3 — fallback backfill: source_tag in Parquet metadata, not data column
# ---------------------------------------------------------------------------
class TestFallbackSourceTag:
    def test_backfill_source_tag_format(self):
        assert backfill_source_tag("qdc") == "qdc:backfill"

    def test_backfill_tag_lands_in_metadata_not_columns(self, tmp_path):
        df = _bars_frame(n=5)
        tag = backfill_source_tag("qdc")
        path = write_asset(df, "bars_daily", TRADE_DATE, tag, data_root=tmp_path)
        assert path == tmp_path / "asset" / "cn_stock_bars_daily" / "2024-06-14.parquet"
        assert path.exists()

        written = pd.read_parquet(path)
        assert "source_tag" not in written.columns
        assert list(written.columns) == list(df.columns)
        assert len(written) == 5

        meta = pq.read_schema(path).metadata
        assert meta[b"source_tag"].decode("utf-8") == "qdc:backfill"
        datetime.fromisoformat(meta[b"ingest_time"].decode("utf-8"))

    def test_normal_ingest_tag_round_trips(self, tmp_path):
        df = _bars_frame(n=3)
        path = write_asset(df, "bars_daily", TRADE_DATE, "tushare", data_root=tmp_path)
        meta = pq.read_schema(path).metadata
        assert meta[b"source_tag"].decode("utf-8") == "tushare"
        assert "source_tag" not in pd.read_parquet(path).columns


# ---------------------------------------------------------------------------
# AC4 — tiered response: silent / WARNING / ERROR
# ---------------------------------------------------------------------------
class TestTieredResponse:
    def test_silent_below_point_one_percent(self, caplog):
        primary = _bars_frame(n=2000)
        secondary = _mismatch_rows(_bars_frame(n=2000), "close", 0.5, rows=1)
        result = cross_source_check(primary, secondary, "bars_daily")
        assert result.mismatched_fields["close"].mismatch_rate == pytest.approx(0.0005)
        with caplog.at_level(logging.INFO, logger="data.ingestion"):
            assert respond(result) == "silent"

    def test_warning_between_point_one_and_one_percent(self, caplog):
        primary = _bars_frame(n=1000)
        secondary = _mismatch_rows(_bars_frame(n=1000), "close", 0.5, rows=5)
        result = cross_source_check(primary, secondary, "bars_daily")
        assert result.mismatched_fields["close"].mismatch_rate == pytest.approx(0.005)
        with caplog.at_level(logging.INFO, logger="data.ingestion"):
            assert respond(result) == "WARNING"
        assert any(
            r.levelname == "WARNING" and r.name == "data.ingestion"
            for r in caplog.records
        )

    def test_error_above_one_percent(self, caplog):
        primary = _bars_frame(n=1000)
        secondary = _mismatch_rows(_bars_frame(n=1000), "close", 0.5, rows=20)
        result = cross_source_check(primary, secondary, "bars_daily")
        assert result.mismatched_fields["close"].mismatch_rate == pytest.approx(0.02)
        with caplog.at_level(logging.INFO, logger="data.ingestion"):
            assert respond(result) == "ERROR"
        assert any(
            r.levelname == "ERROR" and r.name == "data.ingestion"
            for r in caplog.records
        )

    def test_response_level_band_edges(self):
        assert response_level(0.0) == "silent"
        assert response_level(0.0009) == "silent"
        assert response_level(0.001) == "WARNING"  # 0.1% is in the WARNING band
        assert response_level(0.01) == "WARNING"  # 1% is still WARNING
        assert response_level(0.0101) == "ERROR"  # strictly above 1%


# ---------------------------------------------------------------------------
# source_priority.yaml loaders + trigger hook
# ---------------------------------------------------------------------------
class TestSourcePriorityConfig:
    def test_all_asset_tables_present(self):
        cfg = load_source_priority()
        asset_tables = {k for k in PARTITION_PATHS if k != "factor"}
        assert len(asset_tables) == 55
        missing = asset_tables - (set(cfg) - {"cross_check"})
        assert not missing, f"missing in source_priority.yaml: {sorted(missing)}"

    def test_global_source_order_and_tushare_supplement_policy(self):
        cfg = load_source_priority()
        global_rank = {
            "straightflush": 0,
            "qdc": 1,
            "amazingdata": 2,
            "tushare": 3,
        }
        daily_history_primary_overrides = {"cn_stock_fundamental", "cn_etf_bars_daily"}
        static_metadata_primary = {"cn_stock_basic", "cn_stock_index_basic"}
        for table, entry in cfg.items():
            if table == "cross_check":
                continue
            priority = entry["priority"]
            assert priority, f"{table}: empty priority"
            if table in static_metadata_primary:
                assert priority[0] == "tushare", (
                    f"{table}: static metadata primary must be tushare"
                )
            else:
                assert priority[0] != "tushare", f"{table}: tushare must not be primary"
                if table in daily_history_primary_overrides:
                    assert priority[0] == "qdc", (
                        f"{table}: daily-history override must use qdc as primary"
                    )
                else:
                    ranks = [global_rank[s] for s in priority]
                    assert ranks == sorted(ranks), (
                        f"{table}: priority {priority} violates straightflush->qdc->amazingdata->tushare order"
                    )
            allowed_tushare_overrides = {("cn_etf_bars_daily", "adjfactor")}
            overrides = entry.get("field_override") or {}
            for field, src in overrides.items():
                if (table, field) in allowed_tushare_overrides and src == "tushare":
                    continue  # ETF pro.fund_adj 非 A 股 1次/小时 限频接口，且为唯一 ETF 复权因子来源
                assert src != "tushare", (
                    f"{table}: field_override {field} must not depend on rate-limited tushare"
                )

    def test_loaders_canonical_and_legacy_aliases(self):
        assert get_primary_source("cn_stock_bars_daily") == "straightflush"
        assert get_primary_source("bars_daily") == "straightflush"
        assert get_source_priority("cn_stock_bars_daily") == [
            "straightflush",
            "qdc",
            "amazingdata",
        ]
        assert get_source_priority("cn_stock_basic") == [
            "tushare",
            "amazingdata",
            "straightflush",
        ]
        assert get_field_overrides("cn_stock_basic") == {"old_code": "amazingdata"}
        assert get_source_priority("fundamental") == ["qdc", "tushare"]
        assert get_field_overrides("bars_daily") == {"adjfactor": "qdc"}
        assert get_field_overrides("cn_etf_bars_daily") == {
            "volume": "amazingdata",
            "amount": "amazingdata",
            "adjfactor": "tushare",
        }
        assert get_field_overrides("fundamental") == {}
        assert get_field_overrides("bars_minute") == {}
        assert get_source_priority("reference", "calendar") == [
            "straightflush",
            "qdc",
            "amazingdata",
            "tushare",
        ]
        assert get_primary_source("cn_stock_fundamental_consensus") == "qdc"
        assert get_primary_source("cn_stock_tick") == "qdc"
        assert get_primary_source("cn_etf_tick") == "qdc"
        assert get_primary_source("cn_etf_bars_daily") == "qdc"

    def test_source_capabilities_yaml_valid(self):
        from pathlib import Path
        import yaml

        cap_path = (
            Path(__file__).resolve().parents[2] / "config" / "source_capabilities.yaml"
        )
        data = yaml.safe_load(cap_path.read_text(encoding="utf-8"))
        assert set(data["source_capabilities"]) == {
            "straightflush",
            "qdc",
            "amazingdata",
            "tushare",
        }
        assert data["decision_framework"]["steps"]

    def test_field_override_source_must_be_in_priority(self, tmp_path):
        bad = tmp_path / "source_priority.yaml"
        bad.write_text(
            "cn_stock_bars_daily:\n"
            "  priority: [straightflush, qdc]\n"
            "  field_override:\n"
            "    adjfactor: amazingdata\n",
            encoding="utf-8",
        )
        with pytest.raises(ValueError, match="not in priority"):
            get_field_overrides("bars_daily", path=bad)


class TestShouldCrossCheckHook:
    def test_fires_only_when_primary_done_and_all_backups_raw_arrived(self, tmp_path):
        backups = ["qdc", "amazingdata"]
        assert not should_cross_check(
            "straightflush", "bars_daily", TRADE_DATE, data_root=tmp_path
        )

        # Partial backups still do not trigger
        first = raw_path(backups[0], "bars_daily", TRADE_DATE, tmp_path)
        first.parent.mkdir(parents=True, exist_ok=True)
        first.touch()
        assert not should_cross_check(
            "straightflush", "bars_daily", TRADE_DATE, data_root=tmp_path
        )

        for b in backups[1:]:
            p = raw_path(b, "bars_daily", TRADE_DATE, tmp_path)
            p.parent.mkdir(parents=True, exist_ok=True)
            p.touch()

        assert should_cross_check(
            "straightflush", "bars_daily", TRADE_DATE, data_root=tmp_path
        )
        assert raw_exists("qdc", "bars_daily", TRADE_DATE, data_root=tmp_path)

    def test_backup_ingest_never_triggers(self, tmp_path):
        for b in ("qdc", "amazingdata"):
            p = raw_path(b, "bars_daily", TRADE_DATE, tmp_path)
            p.parent.mkdir(parents=True, exist_ok=True)
            p.touch()
        assert not should_cross_check(
            "qdc", "bars_daily", TRADE_DATE, data_root=tmp_path
        )

    def test_single_source_asset_never_cross_checks(self, tmp_path, monkeypatch):
        single = tmp_path / "source_priority.yaml"
        single.write_text(
            "cn_stock_bars_minute:\n  priority: [qdc]\n",
            encoding="utf-8",
        )
        monkeypatch.setattr(
            "data.ingestion._resolve_source_priority_path", lambda path=None: single
        )
        assert not should_cross_check(
            "qdc", "bars_minute", TRADE_DATE, data_root=tmp_path
        )


# ---------------------------------------------------------------------------
# Cross-check edge-case regression cases
# ---------------------------------------------------------------------------
class TestOcrRegressions:
    def test_should_cross_check_unarbitrated_types_return_false(self, tmp_path):
        # factor / bare reference are not arbitrated by the YAML; futures
        # without arrived backup raw also answers False instead of raising.
        assert not should_cross_check(
            "tushare", "factor", TRADE_DATE, data_root=tmp_path
        )
        assert not should_cross_check(
            "straightflush", "bars_daily_futures", TRADE_DATE, data_root=tmp_path
        )
        assert not should_cross_check(
            "straightflush", "reference", TRADE_DATE, data_root=tmp_path
        )

    def test_zero_matched_rows_is_inconclusive_not_clean(self, caplog):
        # An empty backup compares nothing; "silent" would read as success
        # (finding 2).
        primary = _bars_frame(n=3)
        result = cross_source_check(primary, _bars_frame(n=3).iloc[0:0], "bars_daily")
        assert result.matched_rows == 0
        assert result.total_rows == 3
        with caplog.at_level(logging.INFO, logger="data.ingestion"):
            assert respond(result) == "WARNING"
        assert any(
            r.levelname == "WARNING" and r.name == "data.ingestion"
            for r in caplog.records
        )

    def test_zero_overlap_tickers_is_inconclusive_not_clean(self):
        primary = _bars_frame(n=3)
        secondary = _bars_frame(n=3)
        secondary["ticker"] = ["999001", "999002", "999003"]
        result = cross_source_check(primary, secondary, "bars_daily")
        assert result.matched_rows == 0
        assert result.total_rows == 6
        assert respond(result) == "WARNING"

    def test_partial_tolerances_mapping_without_default(self):
        # table[cls] must be looked up lazily: a caller-supplied map with the
        # class present but no "default" key used to raise KeyError (finding 3).
        assert tolerance_for("close", {"price": 0.02}) == (0.02, "absolute")
        assert tolerance_for("volume", {"volume": 0.005}) == (0.005, "relative")

    def test_write_asset_refuses_critical_capacity(self, tmp_path, monkeypatch):
        # the asset-layer write must honor the CRITICAL disk tier (finding 7)
        monkeypatch.setattr("data.ingestion.check_capacity", lambda _p: "CRITICAL")
        with pytest.raises(DiskFullError):
            write_asset(
                _bars_frame(n=3),
                "bars_daily",
                TRADE_DATE,
                "tushare",
                data_root=tmp_path,
            )


def test_numeric_fields_cover_the_multi_source_tables():
    # The participating-field lists (§41 open item) must exist for every
    # asset table and preserve legacy aliases.
    for table in (
        "bars_daily",
        "bars_minute",
        "fundamental",
        "cn_stock_bars_daily",
        "cn_etf_bars_daily",
        "cn_etf_fundamental",
        "cn_fund_nav",
        "cn_stock_fundamental_income",
        "option_basic",
    ):
        assert table in NUMERIC_FIELDS
    assert "adjfactor" in NUMERIC_FIELDS["bars_daily"]
    assert "adjfactor" not in NUMERIC_FIELDS["bars_minute"]
    assert "adjfactor" in NUMERIC_FIELDS["cn_etf_bars_daily"]
    assert "adjfactor" not in NUMERIC_FIELDS["cn_etf_bars_minute"]


class TestMonthlyPartitionWrite:
    def test_write_asset_merges_monthly_fundamental_and_preserves_metadata(
        self, tmp_path
    ):
        d1 = date(2024, 6, 14)
        d2 = date(2024, 6, 17)
        f1 = _fundamental_frame(n=2, trade_date=d1, pe_ttm=20.0)
        f1["ticker"] = ["000001.SZ", "600519.SH"]
        f2 = _fundamental_frame(n=2, trade_date=d2, pe_ttm=22.0)
        f2["ticker"] = ["000001.SZ", "600519.SH"]

        p1 = write_asset(f1, "fundamental", d1, "qdc", data_root=tmp_path)
        p2 = write_asset(f2, "fundamental", d2, "tushare", data_root=tmp_path)

        assert p1 == p2
        assert p1 == tmp_path / "asset" / "cn_stock_fundamental" / "2024-06.parquet"
        table = pq.read_table(p1)
        assert table.schema.metadata[b"source_tag"] == b"tushare"
        stored = table.to_pandas()
        assert len(stored) == 4

        # Re-writing d1 replaces only d1 rows, keeping d2 intact.
        f1_updated = _fundamental_frame(n=2, trade_date=d1, pe_ttm=35.0)
        f1_updated["ticker"] = ["000001.SZ", "600519.SH"]
        write_asset(f1_updated, "fundamental", d1, "qdc", data_root=tmp_path)
        stored2 = pd.read_parquet(p1)
        assert len(stored2) == 4
        d1_rows = stored2[pd.to_datetime(stored2["trade_date"]).dt.date == d1]
        d2_rows = stored2[pd.to_datetime(stored2["trade_date"]).dt.date == d2]
        assert d1_rows["pe_ttm"].tolist() == pytest.approx([35.0, 35.0])
        assert d2_rows["pe_ttm"].tolist() == pytest.approx([22.0, 22.0])

    def test_ingest_with_dqc_lands_fundamental_in_monthly_parquet(
        self, tmp_path, monkeypatch
    ):
        monkeypatch.setattr(
            "data.dqc.engine.run_all_checks", lambda *args, **kwargs: ([], [])
        )
        d1 = date(2024, 6, 14)
        d2 = d1 + timedelta(days=3)
        for day, pe in ((d1, 20.0), (d2, 21.0), (d1, 25.0)):
            df = _fundamental_frame(n=2, trade_date=day, pe_ttm=pe)
            df["ticker"] = ["000001.SZ", "600519.SH"]
            ingest_with_dqc(df, day, "fundamental", data_root=tmp_path)
        month_file = tmp_path / "asset" / "cn_stock_fundamental" / "2024-06.parquet"
        assert month_file.exists()
        stored = pd.read_parquet(month_file)
        assert len(stored) == 4
        d1_rows = stored[pd.to_datetime(stored["trade_date"]).dt.date == d1]
        d2_rows = stored[pd.to_datetime(stored["trade_date"]).dt.date == d2]
        assert d1_rows["pe_ttm"].tolist() == pytest.approx([25.0, 25.0])
        assert d2_rows["pe_ttm"].tolist() == pytest.approx([21.0, 21.0])


class TestCalendarCrossCheck:
    def test_calendar_matches_within_overlap_window(self):
        primary = pd.DataFrame(
            {
                "trade_date": [
                    date(2026, 11, 11),
                    date(2026, 11, 12),
                    date(2026, 11, 13),
                ]
            }
        )
        secondary = pd.DataFrame({"trade_date": [date(2026, 11, 13)]})
        res = cross_source_check(
            primary,
            secondary,
            "cn_calendar",
            TRADE_DATE,
            secondary_source="amazingdata",
        )
        assert res.matched_rows == 1
        assert res.total_rows == 1
        assert res.missing_in_primary == 0
        assert res.missing_in_secondary == 0
        assert res.mismatched_fields == {}
        assert respond(res) == "silent"

    def test_calendar_disagreement_inside_overlap_triggers_warning_or_error(self):
        primary = pd.DataFrame(
            {"trade_date": [date(2026, 11, 11), date(2026, 11, 12), date(2026, 11, 13)]}
        )
        secondary = pd.DataFrame(
            {"trade_date": [date(2026, 11, 11), date(2026, 11, 13)]}
        )
        res = cross_source_check(
            primary,
            secondary,
            "calendar",
            date(2026, 11, 13),
            secondary_source="amazingdata",
        )
        assert res.matched_rows == 2
        assert res.total_rows == 3
        assert res.missing_in_secondary == 1
        assert "trade_date" in res.mismatched_fields
        assert res.mismatched_fields["trade_date"].sample_tickers == ["2026-11-12"]
        assert respond(res) == "ERROR"

    def test_calendar_disjoint_or_missing_column_handled(self):
        primary = pd.DataFrame({"trade_date": [date(2026, 11, 12)]})
        secondary = pd.DataFrame({"trade_date": [date(2026, 11, 13)]})
        res = cross_source_check(
            primary,
            secondary,
            "cn_calendar",
            date(2026, 11, 13),
            secondary_source="amazingdata",
        )
        assert res.matched_rows == 0
        assert res.total_rows == 2
        assert respond(res) == "WARNING"

        with pytest.raises(ValueError, match="trade_date"):
            cross_source_check(
                pd.DataFrame({"ticker": ["000001.SZ"]}),
                secondary,
                "cn_calendar",
            )


class TestTieredCrossCheckTolerancesAndExemptions:
    def test_tolerance_for_subclass_overrides(self):
        # Stock bars daily has no overrides -> base tolerances
        assert tolerance_for(
            "close", asset_type="cn_stock_bars_daily", ticker="000001.SZ"
        ) == (
            0.01,
            "absolute",
        )
        # Equity index -> equity tier
        assert tolerance_for(
            "close", asset_type="cn_stock_index_bars_daily", ticker="000300.SH"
        ) == (0.05, "absolute")
        assert tolerance_for(
            "volume", asset_type="cn_stock_index_bars_daily", ticker="000300.SH"
        ) == (0.005, "relative")
        # Bond index -> bond tier (matched before equity despite 000 prefix)
        assert tolerance_for(
            "close", asset_type="cn_stock_index_bars_daily", ticker="000012.SH"
        ) == (0.20, "absolute")
        assert tolerance_for(
            "volume", asset_type="cn_stock_index_bars_daily", ticker="000012.SH"
        ) == (0.05, "relative")
        # Cross-border index -> cross_border tier
        assert tolerance_for(
            "close", asset_type="cn_stock_index_bars_daily", ticker="HSI.HK"
        ) == (0.50, "absolute")

    def test_index_cross_check_skips_ti_and_exempts_known_fields(self):
        primary = pd.DataFrame(
            {
                "ticker": [
                    "885001.TI",
                    "899050.BJ",
                    "399001.SZ",
                    "399002.SZ",
                    "000012.SH",
                    "000101.SH",
                    "000170.SH",
                    "000300.SH",
                ],
                "trade_date": [TRADE_DATE] * 8,
                "open": [1000.0, 900.0, 10000.0, 4000.0, 200.0, 120.0, 5000.0, 4000.0],
                "high": [1010.0, 910.0, 10100.0, 4010.0, 201.0, 121.0, 5050.0, 4020.0],
                "low": [990.0, 890.0, 9900.0, 3990.0, 199.0, 119.0, 4950.0, 3980.0],
                "close": [1005.0, 905.0, 10050.0, 4005.0, 200.5, 120.2, 5010.0, 4010.0],
                "volume": [1e6, 2e5, 5e10, 2e10, 1e6, 5e5, 8e6, 1e9],
                "amount": [1e9, 3e6, 6e11, 3e11, 2e8, 1e8, 9e8, 2e11],
            }
        )
        secondary = pd.DataFrame(
            {
                "ticker": [
                    "399001.SZ",
                    "399002.SZ",
                    "000012.SH",
                    "000101.SH",
                    "000170.SH",
                    "000300.SH",
                ],
                "trade_date": [TRADE_DATE] * 6,
                "open": [10000.0, 4000.0, 200.0, 120.0, 5000.4, 4000.0],
                "high": [10100.0, 4010.0, 201.0, 121.0, 5200.0, 4020.0],
                "low": [9900.0, 3990.0, 199.0, 119.0, 4800.0, 3980.0],
                # 000012.SH close diff=0.15 <= bond 0.20; 000300.SH diff=0.03 <= equity 0.05
                # 000170.SH close/high/low/volume/amount all exempted (cross-border)
                "close": [10050.02, 4005.01, 200.65, 120.30, 5150.0, 4010.03],
                "volume": [1e9, 5e8, 1e8, 9e7, 1e4, 1e9 * 1.003],
                "amount": [1e10, 8e9, 2e8, 1e8, 2e5, 2e11],
            }
        )
        res = cross_source_check(
            primary,
            secondary,
            "cn_stock_index_bars_daily",
            TRADE_DATE,
            secondary_source="amazingdata",
        )
        assert res.missing_in_secondary == 0  # .TI & 899*.BJ skipped before join
        assert res.missing_in_primary == 0
        assert res.total_rows == 6
        assert res.matched_rows == 6
        assert res.mismatched_fields == {}
        assert respond(res) == "silent"

    def test_wildcard_skip_and_full_index_exemptions_config(self):
        tickers = pd.Series(["885001.TI", "899050.BJ", "000300.SH", "399003.SZ"])
        assert _match_patterns(tickers, ("*.TI", "899*.BJ")).tolist() == [
            True,
            True,
            False,
            False,
        ]
        exemptions = load_exemptions("cn_stock_index_bars_daily")
        for sz_full in (
            "399001.SZ",
            "399002.SZ",
            "399003.SZ",
            "399006.SZ",
            "399289.SZ",
        ):
            assert exemptions[sz_full] == {"volume", "amount"}
        for bond_idx in (
            "000012.SH",
            "000022.SH",
            "000061.SH",
            "000101.SH",
            "000116.SH",
            "399298.SZ",
            "399299.SZ",
            "399301.SZ",
            "399302.SZ",
            "399481.SZ",
        ):
            assert exemptions[bond_idx] == {"volume", "amount"}
        for cb_idx in ("000170.SH", "000867.SH", "000869.SH"):
            assert exemptions[cb_idx] == {"close", "high", "low", "volume", "amount"}
            assert tolerance_for(
                "open", asset_type="cn_stock_index_bars_daily", ticker=cb_idx
            ) == (0.50, "absolute")
        assert _is_exempt(
            pd.Series(["399002.SZ", "000300.SH"]), "volume", {"399*.SZ": {"volume"}}
        ).tolist() == [True, False]

    def test_bond_index_volume_and_amount_exemptions_silent(self):
        bond_tickers = [
            "000012.SH",
            "000022.SH",
            "000061.SH",
            "000101.SH",
            "000116.SH",
            "399298.SZ",
            "399299.SZ",
            "399301.SZ",
            "399302.SZ",
            "399481.SZ",
        ]
        n = len(bond_tickers)
        primary = pd.DataFrame(
            {
                "ticker": bond_tickers,
                "trade_date": [TRADE_DATE] * n,
                "open": [200.0] * n,
                "high": [201.0] * n,
                "low": [199.0] * n,
                "close": [200.5] * n,
                "volume": [1e6] * n,
                "amount": [2e8] * n,
            }
        )
        secondary = primary.copy()
        secondary["volume"] = [5e7] * n
        secondary["amount"] = [9e9] * n
        res = cross_source_check(
            primary,
            secondary,
            "cn_stock_index_bars_daily",
            TRADE_DATE,
            secondary_source="amazingdata",
        )
        assert res.mismatched_fields == {}
        assert respond(res) == "silent"

    def test_index_relative_ohl_and_date_scoped_exemptions(self):
        # Equity index: open/high/low use 0.5% relative; close stays 0.05 abs (or 0.5% rel pre-2022-09)
        for field in ("open", "high", "low"):
            assert tolerance_for(
                field, asset_type="cn_stock_index_bars_daily", ticker="000300.SH"
            ) == (0.005, "relative")
        assert tolerance_for(
            "close", asset_type="cn_stock_index_bars_daily", ticker="000300.SH"
        ) == (0.05, "absolute")
        assert tolerance_for(
            "close",
            asset_type="cn_stock_index_bars_daily",
            ticker="000300.SH",
            trade_date="2018-06-15",
        ) == (0.005, "relative")
        # Bond and cross-border indices preserve absolute tolerances
        assert tolerance_for(
            "open", asset_type="cn_stock_index_bars_daily", ticker="000012.SH"
        ) == (0.20, "absolute")
        assert tolerance_for(
            "close",
            asset_type="cn_stock_index_bars_daily",
            ticker="000012.SH",
            trade_date="2018-06-15",
        ) == (0.20, "absolute")

        # Mixed-mode check in one cross-section: bond open uses 0.20 abs, equity open uses 0.5% rel
        primary = pd.DataFrame(
            {
                "ticker": ["000012.SH", "000300.SH", "000139.SH"],
                "trade_date": [date(2026, 3, 2)] * 3,
                "open": [200.0, 4000.0, 300.0],
                "high": [201.0, 4020.0, 305.0],
                "low": [199.0, 3980.0, 295.0],
                "close": [200.5, 4010.0, 302.0],
                "volume": [1e6, 1e9, 1e9],
                "amount": [2e8, 2e11, 2e10],
            }
        )
        secondary = primary.copy()
        secondary.loc[0, "open"] = 200.15  # 0.15 <= 0.20 bond abs
        secondary.loc[1, "open"] = 4010.0  # 0.25% <= 0.5% equity rel
        secondary.loc[2, "volume"] = 1e6  # 000139.SH volume exempted (unit quirk)
        res_ok = cross_source_check(
            primary,
            secondary,
            "cn_stock_index_bars_daily",
            date(2026, 3, 2),
            secondary_source="tushare",
        )
        assert res_ok.mismatched_fields == {}

        # Exceeding bond abs (0.25 > 0.20) or equity rel (25/4000 > 0.5%) or 000139.SH amount must flag
        secondary_bad = secondary.copy()
        secondary_bad.loc[0, "open"] = 200.25
        secondary_bad.loc[1, "high"] = 4050.0  # 30/4020 = 0.75% > 0.5%
        secondary_bad.loc[2, "amount"] = 2.5e10
        res_bad = cross_source_check(
            primary,
            secondary_bad,
            "cn_stock_index_bars_daily",
            date(2026, 3, 2),
            secondary_source="tushare",
        )
        assert set(res_bad.mismatched_fields) == {"open", "high", "amount"}
        assert res_bad.mismatched_fields["open"].sample_tickers == ["000012.SH"]

        # Date-scoped exemptions: 000688.SH (<=2025-04-30), 000849.SH (2021-11-22..2025-12-31), 399005.SZ (<=2016-12-31)
        pre_day = date(2025, 4, 7)
        df_pre = pd.DataFrame(
            {
                "ticker": ["000688.SH", "000849.SH"],
                "trade_date": [pre_day, pre_day],
                "open": [1000.0, 10000.0],
                "high": [1020.0, 10100.0],
                "low": [980.0, 9900.0],
                "close": [1010.0, 10050.0],
                "volume": [4e8, 5e8],
                "amount": [2e10, 1e10],
            }
        )
        df_pre_qdc = df_pre.copy()
        df_pre_qdc.loc[0, ["high", "volume", "amount"]] = [1035.0, 1e9, 6e10]
        df_pre_qdc.loc[1, ["open", "high", "low"]] = [9850.0, 10250.0, 9800.0]
        res_pre = cross_source_check(
            df_pre,
            df_pre_qdc,
            "cn_stock_index_bars_daily",
            pre_day,
            secondary_source="qdc",
        )
        assert res_pre.mismatched_fields == {}
        # Post-cutoff (2026-01-05): both 000688.SH and 000849.SH are checked strictly
        post_day = date(2026, 1, 5)
        res_post = cross_source_check(
            df_pre.assign(trade_date=post_day),
            df_pre_qdc.assign(trade_date=post_day),
            "cn_stock_index_bars_daily",
            post_day,
            secondary_source="qdc",
        )
        assert set(res_post.mismatched_fields) == {
            "open",
            "high",
            "low",
            "volume",
            "amount",
        }


class TestCrossSourceCheckAggregate:
    def test_aggregate_matches_minute_totals_without_row_join(self):
        df_a = pd.DataFrame(
            {
                "ticker": ["000001.SZ", "000001.SZ", "600519.SH", "600519.SH"],
                "datetime": [
                    "2024-06-14 09:31",
                    "2024-06-14 09:32",
                    "2024-06-14 09:31",
                    "2024-06-14 09:32",
                ],
                "volume": [1000, 2000, 500, 500],
                "amount": [10000.0, 20000.0, 800000.0, 800000.0],
            }
        )
        # Different intraday bar split, identical daily totals per ticker
        df_b = pd.DataFrame(
            {
                "ticker": ["000001.SZ", "600519.SH", "600519.SH"],
                "datetime": [
                    "2024-06-14 09:31",
                    "2024-06-14 09:31",
                    "2024-06-14 09:33",
                ],
                "volume": [3000, 400, 600],
                "amount": [30000.0, 640000.0, 960000.0],
            }
        )
        res = cross_source_check_aggregate(
            df_a,
            df_b,
            "cn_stock_bars_minute",
            TRADE_DATE,
            secondary_source="amazingdata",
        )
        assert res.matched_rows == 2
        assert res.total_rows == 2
        assert res.mismatched_fields == {}
        assert respond(res) == "silent"

    def test_aggregate_detects_mismatch_and_handles_missing_and_all_nan(self):
        df_a = pd.DataFrame(
            {
                "ticker": ["000001.SZ", "000001.SZ", "000002.SZ", "600000.SH"],
                "volume": [1000, 1000, float("nan"), 500],
                "amount": [10000.0, 10000.0, float("nan"), 5000.0],
            }
        )
        df_b = pd.DataFrame(
            {
                "ticker": ["000001.SZ", "000002.SZ", "300750.SZ"],
                "volume": [2500, float("nan"), 900],
                "amount": [20000.0, float("nan"), 9000.0],
            }
        )
        res = cross_source_check_aggregate(
            df_a,
            df_b,
            "cn_stock_bars_minute",
            TRADE_DATE,
            secondary_source="amazingdata",
        )
        assert res.matched_rows == 2  # 000001.SZ & 000002.SZ (both-NaN matches)
        assert res.missing_in_secondary == 1  # 600000.SH
        assert res.missing_in_primary == 1  # 300750.SZ
        assert set(res.mismatched_fields) == {"volume"}
        assert res.mismatched_fields["volume"].sample_tickers == ["000001.SZ"]
        assert respond(res) == "ERROR"

    def test_run_cross_check_for_date_uses_aggregate_for_minute_table(
        self, tmp_path, monkeypatch
    ):
        from data.raw import save_raw

        qdc_min = pd.DataFrame(
            {
                "ticker": ["000001.SZ", "000001.SZ"],
                "trade_date": [TRADE_DATE, TRADE_DATE],
                "datetime": ["2024-06-14 09:31", "2024-06-14 09:32"],
                "open": [10.0, 10.1],
                "high": [10.2, 10.2],
                "low": [9.9, 10.0],
                "close": [10.1, 10.15],
                "volume": [1000, 2000],
                "amount": [10050.0, 20250.0],
            }
        )
        ad_min = pd.DataFrame(
            {
                "ticker": ["000001.SZ"],
                "trade_date": [TRADE_DATE],
                "datetime": ["2024-06-14 09:31"],
                "open": [10.0],
                "high": [10.2],
                "low": [9.9],
                "close": [10.15],
                "volume": [3000],
                "amount": [30300.0],
            }
        )
        save_raw(qdc_min, "qdc", "cn_stock_bars_minute", TRADE_DATE, tmp_path)
        save_raw(ad_min, "amazingdata", "cn_stock_bars_minute", TRADE_DATE, tmp_path)
        monkeypatch.setattr(
            "data.normalizers.get_normalizer", lambda _src: lambda _ds, df: df
        )

        levels = run_cross_check_for_date(
            "cn_stock_bars_minute", TRADE_DATE, data_root=tmp_path
        )
        assert levels == {"amazingdata": "silent"}

    def test_etf_open_is_exempt_in_cross_check(self):
        for defect_day in (date(2022, 8, 22), date(2022, 8, 31), date(2022, 11, 9)):
            qdc_df = pd.DataFrame(
                {
                    "ticker": ["511830.SH", "510300.SH"],
                    "trade_date": [defect_day, defect_day],
                    "open": [99.995, 4.000],
                    "high": [100.0, 4.050],
                    "low": [99.990, 3.980],
                    "close": [99.995, 4.020],
                    "volume": pd.Series([10, 1000], dtype="Int64"),
                    "amount": [1000.0, 4020.0],
                }
            )
            ad_df = qdc_df.copy()
            ad_df.loc[0, "open"] = 0.0
            res = cross_source_check(
                qdc_df,
                ad_df,
                "cn_etf_bars_daily",
                defect_day,
                secondary_source="amazingdata",
            )
            assert res.matched_rows == 2
            assert res.mismatched_fields == {}
            assert respond(res) == "silent"

        # 非历史缺陷段（如最新日期）不豁免 open，应正常报出不一致
        qdc_normal = qdc_df.copy()
        qdc_normal["trade_date"] = TRADE_DATE
        ad_normal = qdc_normal.copy()
        ad_normal.loc[0, "open"] = 0.0
        res_normal = cross_source_check(
            qdc_normal,
            ad_normal,
            "cn_etf_bars_daily",
            TRADE_DATE,
            secondary_source="amazingdata",
        )
        assert set(res_normal.mismatched_fields) == {"open"}

    def test_apply_field_overrides_preserves_int64_and_skips_missing_raw(
        self, tmp_path
    ):
        from data.ingestion import _apply_field_overrides
        from data.raw import save_raw

        primary_df = pd.DataFrame(
            {
                "ticker": ["511950.SH", "510300.SH"],
                "trade_date": [TRADE_DATE, TRADE_DATE],
                "close": [100.0, 4.0],
                "volume": pd.Series([1200, 5000], dtype="Int64"),
                "amount": [120000.0, 20000.0],
            }
        )
        # 无备源 raw（如 2012 年无 AD）时保持主源原值而不抛 FileNotFoundError
        unchanged = _apply_field_overrides(
            primary_df,
            "qdc",
            "cn_etf_bars_daily",
            date(2012, 1, 4),
            data_root=tmp_path,
            from_raw=True,
        )
        assert list(unchanged["volume"]) == [1200, 5000]
        assert str(unchanged["volume"].dtype) == "Int64"

        # 仅覆盖重合标的，未覆盖标的保留主源值且 volume 维持 Int64
        ad_raw = pd.DataFrame(
            {
                "code": ["511950.SH"],
                "kline_time": [TRADE_DATE.isoformat()],
                "open": [100.0],
                "high": [100.1],
                "low": [99.9],
                "close": [100.0],
                "volume": [1263],
                "amount": [126300.45],
            }
        )
        save_raw(ad_raw, "amazingdata", "cn_etf_bars_daily", TRADE_DATE, tmp_path)
        merged = _apply_field_overrides(
            primary_df,
            "qdc",
            "cn_etf_bars_daily",
            TRADE_DATE,
            data_root=tmp_path,
            from_raw=True,
        )
        assert list(merged["volume"]) == [1263, 5000]
        assert str(merged["volume"].dtype) == "Int64"
        assert list(merged["amount"]) == [
            pytest.approx(126300.45),
            pytest.approx(20000.0),
        ]


class TestEtfK02RepairAndExemption:
    @staticmethod
    def _sample_tushare_etf_raw() -> pd.DataFrame:
        return pd.DataFrame(
            {
                "ts_code": [
                    "159910.SZ",
                    "510300.SH",
                    "000001.SZ",
                    "161725.SZ",
                    "501001.SH",
                ],
                "trade_date": ["20140505"] * 5,
                "open": [0.692, 2.20, 1.0, 1.0, 1.0],
                "high": [0.692, 2.22, 1.0, 1.0, 1.0],
                "low": [0.692, 2.18, 1.0, 1.0, 1.0],
                "close": [0.692, 2.21, 1.0, 1.0, 1.0],
                "vol": [0.01, 1000.0, 50.0, 50.0, 50.0],
                "amount": [0.0007, 2210.0, 5.0, 5.0, 5.0],
                "adj_factor": [1.0, 1.1, 1.0, 1.0, 1.0],
            }
        )

    def test_tushare_etf_normalizer_filters_non_etf_tickers_and_scales_units(self):
        from data.normalizers import normalize

        ts_raw = self._sample_tushare_etf_raw()
        ts_norm = normalize("tushare", ts_raw, dataset="etf")
        assert list(ts_norm["ticker"]) == ["159910.SZ", "510300.SH"]
        assert int(ts_norm.loc[ts_norm["ticker"] == "159910.SZ", "volume"].iloc[0]) == 1
        assert float(
            ts_norm.loc[ts_norm["ticker"] == "159910.SZ", "amount"].iloc[0]
        ) == pytest.approx(0.7)

    def test_repair_etf_k02_patches_only_mismatched_rows_from_tushare(self, tmp_path):
        from data.ingestion import _repair_etf_k02_from_tushare
        from data.raw import save_raw

        defect_day = date(2014, 5, 5)
        save_raw(
            self._sample_tushare_etf_raw(),
            "tushare",
            "cn_etf_bars_daily",
            defect_day,
            tmp_path,
        )
        df = pd.DataFrame(
            {
                "ticker": ["159910.SZ", "510300.SH"],
                "trade_date": [defect_day, defect_day],
                "open": [0.692, 2.20],
                "high": [0.692, 2.22],
                "low": [0.692, 2.18],
                "close": [0.692, 2.21],
                "volume": pd.Series([1, 123456], dtype="Int64"),
                "amount": [0.0, 272837.76],
                "adjfactor": [1.0, 1.05],
            }
        )
        repaired = _repair_etf_k02_from_tushare(
            df, defect_day, data_root=tmp_path, from_raw=True
        )
        assert str(repaired["volume"].dtype) == "Int64"
        assert list(repaired["volume"]) == [1, 123456]
        assert list(repaired["amount"]) == [
            pytest.approx(0.7),
            pytest.approx(272837.76),
        ]
        # Prices and adjfactor remain from primary (QDC)
        assert list(repaired["adjfactor"]) == [pytest.approx(1.0), pytest.approx(1.05)]

    def test_etf_amount_is_exempt_on_configured_defect_date(self):
        defect_day = date(2014, 5, 5)
        primary_df = pd.DataFrame(
            {
                "ticker": ["159910.SZ", "510300.SH"],
                "trade_date": [defect_day, defect_day],
                "open": [0.692, 2.20],
                "high": [0.692, 2.22],
                "low": [0.692, 2.18],
                "close": [0.692, 2.21],
                "volume": pd.Series([1, 123456], dtype="Int64"),
                "amount": [0.7, 272837.76],
                "adjfactor": [1.0, 1.05],
            }
        )
        ad_df = primary_df.copy()
        ad_df.loc[ad_df["ticker"] == "159910.SZ", "amount"] = 0.0
        res_ok = cross_source_check(
            primary_df,
            ad_df,
            "cn_etf_bars_daily",
            defect_day,
            secondary_source="amazingdata",
        )
        assert res_ok.mismatched_fields == {}
        assert respond(res_ok) == "silent"

        # Non-exempt date still flags amount mismatch
        primary_other = primary_df.copy()
        primary_other["trade_date"] = TRADE_DATE
        ad_other = ad_df.copy()
        ad_other["trade_date"] = TRADE_DATE
        res_err = cross_source_check(
            primary_other,
            ad_other,
            "cn_etf_bars_daily",
            TRADE_DATE,
            secondary_source="amazingdata",
        )
        assert set(res_err.mismatched_fields) == {"amount"}


class TestDailyStatusAndFundamentalCrossCheckFixes:
    def test_daily_status_both_suspended_and_limit_pct_exempt(self):
        df_qdc = pd.DataFrame(
            {
                "ticker": ["000001.SZ", "000002.SZ", "000003.SZ"],
                "trade_date": [TRADE_DATE] * 3,
                "pre_close": [float("nan"), 10.0, float("nan")],
                "up_limit": [float("nan"), 11.0, 11.0],
                "down_limit": [float("nan"), 9.0, 9.0],
                "limit_pct": [float("nan"), 0.10, 0.10],
                "is_suspend": [True, False, False],
            }
        )
        df_ad = pd.DataFrame(
            {
                "ticker": ["000001.SZ", "000002.SZ", "000003.SZ"],
                "trade_date": [TRADE_DATE] * 3,
                "pre_close": [15.0, 10.0, 10.0],
                "up_limit": [float("nan"), 11.0, 11.0],
                "down_limit": [float("nan"), 9.0, 9.0],
                "limit_pct": [float("nan"), 0.1005, 0.10],
                "is_suspend": [True, False, False],
            }
        )
        res = cross_source_check(
            df_qdc,
            df_ad,
            "cn_stock_daily_status",
            TRADE_DATE,
            secondary_source="amazingdata",
        )
        # 000001.SZ both suspended -> pre_close NaN vs 15.0 ignored;
        # 000002.SZ limit_pct diff exempted in source_priority.yaml;
        # 000003.SZ active stock missing pre_close in one side still flagged.
        assert set(res.mismatched_fields) == {"pre_close"}
        assert res.mismatched_fields["pre_close"].sample_tickers == ["000003.SZ"]

    def test_fundamental_negative_pe_pb_vs_nan_treated_equivalent(self):
        df_qdc = pd.DataFrame(
            {
                "ticker": ["000001.SZ", "000002.SZ", "000003.SZ"],
                "trade_date": [TRADE_DATE] * 3,
                "pe_ttm": [-15.2, 25.0, 12.0],
                "pe_lyr": [-20.0, float("nan"), 10.0],
                "pb": [1.5, 2.0, 1.2],
                "ps_ttm": [float("nan"), 3.0, 2.5],
                "total_market_cap": [1e10, 2e10, 3e10],
                "float_market_cap": [8e9, 1.5e10, 2.5e10],
                "total_shares": [1e9, 1e9, 1e9],
                "float_shares": [8e8, 8e8, 8e8],
            }
        )
        df_ts = df_qdc.copy()
        df_ts.loc[0, "pe_ttm"] = float("nan")
        df_ts.loc[0, "pe_lyr"] = float("nan")
        df_ts.loc[0, "ps_ttm"] = -3.4
        # Positive pe_ttm vs NaN on 000002.SZ must still be flagged
        df_ts.loc[1, "pe_ttm"] = float("nan")

        res = cross_source_check(
            df_qdc,
            df_ts,
            "cn_stock_fundamental",
            TRADE_DATE,
            secondary_source="tushare",
        )
        assert set(res.mismatched_fields) == {"pe_ttm"}
        assert res.mismatched_fields["pe_ttm"].sample_tickers == ["000002.SZ"]

    def test_fundamental_tiered_tolerances_and_exemptions(self):
        # Suffixed A-share tickers use cn_stock_fundamental overrides; bare tickers stay at base.
        assert tolerance_for(
            "total_market_cap", asset_type="cn_stock_fundamental", ticker="600519.SH"
        ) == (0.02, "relative")
        assert tolerance_for(
            "total_shares", asset_type="cn_stock_fundamental", ticker="000001.SZ"
        ) == (0.02, "relative")
        assert tolerance_for(
            "pe_ttm", asset_type="cn_stock_fundamental", ticker="600519.SH"
        ) == (0.05, "relative")
        assert tolerance_for(
            "ps_ttm", asset_type="cn_stock_fundamental", ticker="600519.SH"
        ) == (0.10, "relative")
        assert tolerance_for("pe_ttm") == (0.02, "relative")

        clean_day = date(2026, 11, 20)
        df_qdc = pd.DataFrame(
            {
                "ticker": ["600519.SH", "000001.SZ"],
                "trade_date": [clean_day, clean_day],
                "total_market_cap": [2.0e12, 2.0e11],
                "float_market_cap": [2.0e12, 1.8e11],
                "total_shares": [1.25e9, 1.9e10],
                "float_shares": [1.25e9, 1.7e10],
                "pe_ttm": [20.0, 6.0],
                "pe_lyr": [21.0, 6.5],
                "pb": [5.0, 0.5],
                "ps_ttm": [8.0, 1.5],
            }
        )
        # Inside configured tolerances (1% cap/shares, 3% pe, 7% ps) + exempted float_* -> silent
        df_ts_ok = df_qdc.copy()
        df_ts_ok.loc[0, "total_market_cap"] *= 1.01
        df_ts_ok.loc[0, "total_shares"] *= 1.01
        df_ts_ok.loc[0, "pe_ttm"] *= 1.03
        df_ts_ok.loc[0, "ps_ttm"] *= 1.07
        df_ts_ok.loc[1, "float_market_cap"] *= 1.50
        df_ts_ok.loc[1, "float_shares"] *= 1.50
        res_ok = cross_source_check(
            df_qdc,
            df_ts_ok,
            "cn_stock_fundamental",
            clean_day,
            secondary_source="tushare",
        )
        assert res_ok.mismatched_fields == {}
        assert respond(res_ok) == "silent"

        # Post-2026-06-12 pb > 5% and total_shares > 2% must still be flagged
        df_ts_bad = df_ts_ok.copy()
        df_ts_bad.loc[0, "pb"] *= 1.08
        df_ts_bad.loc[0, "total_shares"] *= 1.05
        res_bad = cross_source_check(
            df_qdc,
            df_ts_bad,
            "cn_stock_fundamental",
            clean_day,
            secondary_source="tushare",
        )
        assert set(res_bad.mismatched_fields) == {"pb", "total_shares"}

        # Pre-2026-06-12 pb is exempted, while total_shares > 2% is still checked
        pre_pb_day = date(2025, 7, 1)
        res_pre_pb = cross_source_check(
            df_qdc.assign(trade_date=pre_pb_day),
            df_ts_bad.assign(trade_date=pre_pb_day),
            "cn_stock_fundamental",
            pre_pb_day,
            secondary_source="tushare",
        )
        assert set(res_pre_pb.mismatched_fields) == {"total_shares"}

        # Q3 filing batch-sync window (2026-10-15..2026-11-06) exempts valuation ratios,
        # while total_shares remains active.
        lag_day = date(2026, 11, 2)
        df_ts_lag = df_ts_bad.assign(trade_date=lag_day).copy()
        df_ts_lag.loc[0, "pe_ttm"] *= 1.50
        res_lag = cross_source_check(
            df_qdc.assign(trade_date=lag_day),
            df_ts_lag,
            "cn_stock_fundamental",
            lag_day,
            secondary_source="tushare",
        )
        assert set(res_lag.mismatched_fields) == {"total_shares"}

    def test_synthetic_adjfactor_is_skipped_while_real_adjfactor_is_checked(self):
        from data.normalizers import normalize

        sf_raw = pd.DataFrame(
            {
                "thscode": ["000001.SZ"],
                "date": ["2025-03-03"],
                "open_price": [10.0],
                "high_price": [10.2],
                "low_price": [9.8],
                "close_price": [10.1],
                "volume": [100000],
                "turnover": [1010000.0],
            }
        )
        ts_no_adj = pd.DataFrame(
            {
                "ts_code": ["000001.SZ"],
                "trade_date": ["20250303"],
                "open": [10.0],
                "high": [10.2],
                "low": [9.8],
                "close": [10.1],
                "vol": [1000.0],
                "amount": [1010.0],
            }
        )
        primary_real = normalize(
            "tushare", ts_no_adj.assign(adj_factor=12.34), dataset="stock"
        )
        backup_synth = normalize("straightflush", sf_raw, dataset="stock")
        backup_real = normalize(
            "tushare", ts_no_adj.assign(adj_factor=12.00), dataset="stock"
        )
        assert backup_synth.attrs.get("synthetic_adjfactor") is True
        assert primary_real.attrs.get("synthetic_adjfactor") is False

        res_skip = cross_source_check(
            primary_real, backup_synth, "cn_stock_bars_daily", TRADE_DATE
        )
        assert res_skip.mismatched_fields == {}
        res_cmp = cross_source_check(
            primary_real, backup_real, "cn_stock_bars_daily", TRADE_DATE
        )
        assert set(res_cmp.mismatched_fields) == {"adjfactor"}


class TestBseOldCodeCrossCheckAlignment:
    def test_minute_cross_check_aligns_ad_bse_old_code_via_data_root(self, tmp_path):
        import json

        from data.ingestion import cross_check_path
        from data.raw import save_raw

        trade_day = date(2025, 7, 2)
        sb_path = tmp_path / "asset" / "cn_stock_basic" / "stock_basic.parquet"
        sb_path.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame({"ticker": ["920017.BJ"], "old_code": ["430017.BJ"]}).to_parquet(
            sb_path, index=False
        )

        primary_df = pd.DataFrame(
            {
                "ticker": ["920017.BJ"],
                "trade_date": [trade_day],
                "datetime": [datetime(2025, 7, 2, 9, 31)],
                "open": [10.0],
                "high": [10.2],
                "low": [9.9],
                "close": [10.1],
                "volume": [1000],
                "amount": [10100.0],
            }
        )
        ad_raw = pd.DataFrame(
            {
                "code": ["430017.BJ"],
                "kline_time": ["2025-07-02 09:31:00"],
                "open": [10.0],
                "high": [10.2],
                "low": [9.9],
                "close": [10.1],
                "volume": [1000],
                "amount": [10100.0],
            }
        )
        save_raw(ad_raw, "amazingdata", "cn_stock_bars_minute", trade_day, tmp_path)

        levels = run_cross_check_for_date(
            "cn_stock_bars_minute",
            trade_day,
            primary_df=primary_df,
            data_root=tmp_path,
            sources=["amazingdata"],
        )
        assert levels == {"amazingdata": "silent"}
        payload = json.loads(
            cross_check_path("cn_stock_bars_minute", trade_day, tmp_path).read_text(
                encoding="utf-8"
            )
        )
        cmp = payload["comparisons"]["amazingdata"]
        assert cmp["matched_rows"] == 1
        assert cmp["missing_in_primary"] == 0
        assert cmp["missing_in_secondary"] == 0

    def test_minute_cross_check_exempts_star_volume_before_2026_07_only(self):
        pre_day = date(2025, 9, 25)
        post_day = date(2026, 7, 1)
        df_a = pd.DataFrame(
            {
                "ticker": ["688466.SH", "000001.SZ"],
                "trade_date": [pre_day, pre_day],
                "datetime": [datetime(2025, 9, 25, 9, 31)] * 2,
                "volume": [818600, 100000],
                "amount": [17283330.0, 1100000.0],
            }
        )
        df_b = df_a.copy()
        df_b.loc[0, "volume"] = 832774  # QDC 整百向下截断导致约 1.7% volume 差

        res_pre = cross_source_check_aggregate(
            df_a, df_b, "cn_stock_bars_minute", pre_day, secondary_source="amazingdata"
        )
        assert res_pre.mismatched_fields == {}

        # 同日科创板 amount 若超差仍必须报出
        df_b_amt = df_b.copy()
        df_b_amt.loc[0, "amount"] = 18000000.0
        res_amt = cross_source_check_aggregate(
            df_a,
            df_b_amt,
            "cn_stock_bars_minute",
            pre_day,
            secondary_source="amazingdata",
        )
        assert set(res_amt.mismatched_fields) == {"amount"}

        # 2026-07-01 起不再豁免 688*.SH volume
        res_post = cross_source_check_aggregate(
            df_a.assign(trade_date=post_day),
            df_b.assign(trade_date=post_day),
            "cn_stock_bars_minute",
            post_day,
            secondary_source="amazingdata",
        )
        assert set(res_post.mismatched_fields) == {"volume"}

    def test_etf_adjfactor_override_inherits_prev_day_on_zero_volume(self, tmp_path):
        from data.ingestion import _apply_field_overrides
        from data.raw import save_raw
        from data.storage_ops import write_parquet_atomic

        prev_day = date(2026, 11, 19)
        trade_day = date(2026, 11, 20)
        prev_asset = pd.DataFrame(
            {
                "ticker": ["510090.SH", "510300.SH"],
                "trade_date": [prev_day, prev_day],
                "open": [2.0, 4.0],
                "high": [2.0, 4.0],
                "low": [2.0, 4.0],
                "close": [2.0, 4.0],
                "volume": pd.Series([100, 1000], dtype="Int64"),
                "amount": [200.0, 4000.0],
                "adjfactor": [1.35, 1.25],
                "turnover": [float("nan"), float("nan")],
                "suspend": [False, False],
                "is_limit_up": [False, False],
                "is_limit_down": [False, False],
                "quality_flag": [0, 0],
            }
        )
        write_parquet_atomic(
            prev_asset,
            tmp_path / "asset" / "cn_etf_bars_daily" / f"{prev_day:%Y-%m-%d}.parquet",
            table="cn_etf_bars_daily",
            source_tag="qdc",
        )
        ts_raw = pd.DataFrame(
            {
                "ts_code": ["510300.SH"],
                "trade_date": [trade_day.strftime("%Y%m%d")],
                "open": [4.0],
                "high": [4.0],
                "low": [4.0],
                "close": [4.0],
                "vol": [10.0],
                "amount": [4.0],
                "adj_factor": [1.26],
            }
        )
        save_raw(ts_raw, "tushare", "cn_etf_bars_daily", trade_day, tmp_path)

        primary_df = pd.DataFrame(
            {
                "ticker": ["510090.SH", "510300.SH"],
                "trade_date": [trade_day, trade_day],
                "close": [2.0, 4.0],
                "volume": pd.Series([0, 1000], dtype="Int64"),
                "amount": [0.0, 4000.0],
                "adjfactor": [1.0, 1.0],
            }
        )
        primary_df.attrs["synthetic_adjfactor"] = True
        merged = _apply_field_overrides(
            primary_df,
            "qdc",
            "cn_etf_bars_daily",
            trade_day,
            data_root=tmp_path,
            from_raw=True,
        )
        assert merged["adjfactor"].tolist() == pytest.approx([1.35, 1.26])
        assert merged.attrs.get("synthetic_adjfactor") is False

    def test_etf_cross_check_min_abs_diff_filters_small_rounding_noise(self):
        df_a = pd.DataFrame(
            {
                "ticker": ["517170.SH", "510300.SH"],
                "trade_date": [date(2025, 5, 28)] * 2,
                "close": [0.87, 4.0],
                "volume": [400, 1000000],
                "amount": [347.4, 4000000.0],
            }
        )
        df_b = df_a.copy()
        df_b.loc[0, "amount"] = (
            347.0  # Tushare 千元保留 3 位小数带来的 0.4 元小额尾差应豁免
        )
        res = cross_source_check(
            df_a,
            df_b,
            "cn_etf_bars_daily",
            date(2025, 5, 28),
            secondary_source="tushare",
        )
        assert res.mismatched_fields == {}

        # 大额真实差异（>0.1% 且 >1 元）仍严格报出
        df_b.loc[1, "amount"] = 4020000.0
        res_big = cross_source_check(
            df_a,
            df_b,
            "cn_etf_bars_daily",
            date(2025, 5, 28),
            secondary_source="tushare",
        )
        assert set(res_big.mismatched_fields) == {"amount"}

        # 2012 年 QDC 整百股截断尾差（<=100 股）豁免，2013 年起不再豁免
        df_2012_a = pd.DataFrame(
            {
                "ticker": ["159906.SZ"],
                "trade_date": [date(2012, 7, 31)],
                "close": [0.75],
                "volume": [6800],
                "amount": [5162.25],
            }
        )
        df_2012_b = df_2012_a.assign(volume=[6899])
        res_2012 = cross_source_check(
            df_2012_a,
            df_2012_b,
            "cn_etf_bars_daily",
            date(2012, 7, 31),
            secondary_source="tushare",
        )
        assert res_2012.mismatched_fields == {}
        res_2013 = cross_source_check(
            df_2012_a.assign(trade_date=date(2013, 1, 4)),
            df_2012_b.assign(trade_date=date(2013, 1, 4)),
            "cn_etf_bars_daily",
            date(2013, 1, 4),
            secondary_source="tushare",
        )
        assert set(res_2013.mismatched_fields) == {"volume"}
