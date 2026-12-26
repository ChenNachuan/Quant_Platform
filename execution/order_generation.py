"""目标权重与当前持仓对比生成订单列表。

链路为 ``target_weights -> compute_order_diff -> generate_orders``。
本模块不执行撮合、计费或盘前风控（均在 ``broker.submit_orders()`` 中完成），
也不导入 ``research/`` 或 broker。行情读取复用 :mod:`execution.market_data`，
整手取整复用 :func:`execution.portfolio_construction.floor_to_lot`。
"""

from __future__ import annotations

import logging
import math
from collections.abc import Mapping
from datetime import date

import pandas as pd

from execution.market_data import get_daily_volume, get_latest_price
from execution.portfolio_construction import floor_to_lot

logger = logging.getLogger(__name__)

TARGET_WEIGHT_COLUMNS = ("ticker", "weight")
ORDER_KEYS = ("ticker", "side", "shares", "limit_price")
SIDES = ("BUY", "SELL")


def compute_order_diff(
    target_weights: pd.DataFrame,
    account,
    nav: float,
    bars: pd.DataFrame,
    asof: date | str,
    *,
    lot_size: int = 100,
) -> list[dict]:
    """根据目标权重与当前持仓的差额生成 BUY/SELL 订单列表。

    按 ``asof`` 当日原始收盘价计算 ``target_shares = floor_to_lot(w * nav / price, lot_size)``。
    无有效价格（如停牌）的标的直接跳过；股数差为 0 不生成订单；
    已有持仓但未出现在 ``target_weights`` 中的标的视为清仓（目标权重 0）。
    ``account`` 通过 ``.holdings``（``Mapping[str, int]``）鸭子类型读取。
    非法权重、非正或非有限 ``nav``、负/小数持仓及缺列均抛出 ``ValueError``。
    """
    _validate_lot_size(lot_size)
    nav = _validate_nav(nav)
    target = _weight_map(target_weights)
    holdings = _holdings_map(account)

    orders: list[dict] = []
    for ticker in _diff_tickers(target_weights, target, holdings):
        price = get_latest_price(bars, ticker, asof, field="close")
        if price is None:
            continue
        raw_quantity = target.get(ticker, 0.0) * nav / price
        target_shares = floor_to_lot(raw_quantity, lot_size) if raw_quantity > 0 else 0
        diff = target_shares - holdings.get(ticker, 0)
        if diff == 0:
            continue
        side = "BUY" if diff > 0 else "SELL"
        orders.append(
            {
                "ticker": ticker,
                "side": side,
                "shares": int(abs(diff)),
                "limit_price": price,
            }
        )
    return orders


def generate_orders(
    target_weights: pd.DataFrame,
    account,
    nav: float,
    bars: pd.DataFrame,
    asof: date | str,
    *,
    lot_size: int = 100,
    scores: Mapping[str, float] | None = None,
    fee_model=None,
    max_weight: float | None = None,
    recheck_cash: bool = False,
    confirmed_cash_only: bool = True,
) -> list[dict]:
    """完整订单生成：计算差额 -> 流动性告警（仅记录日志） -> 先卖后买排序。

    卖单按名义金额降序排列（先回笼资金），买单若提供 ``scores`` 则按得分降序，
    否则按目标权重降序；同分按代码字典序保证结果确定性。
    ``check_split_needed`` 仅记录告警，绝不拦截、丢弃或重排订单。
    """
    weights = _weight_map(target_weights)
    _validate_scores(scores)
    orders = compute_order_diff(
        target_weights, account, nav, bars, asof, lot_size=lot_size
    )
    for order in orders:
        for tag in check_split_needed(order, bars, asof):
            logger.warning("order check: %s %s", tag, order)

    def notional(order: dict) -> float:
        return order["shares"] * order["limit_price"]

    sells = sorted(
        (o for o in orders if o["side"] == "SELL"),
        key=lambda o: (-notional(o), o["ticker"]),
    )
    if scores is None:
        buys = sorted(
            (o for o in orders if o["side"] == "BUY"),
            key=lambda o: (-weights.get(o["ticker"], 0.0), o["ticker"]),
        )
    else:
        buys = sorted(
            (o for o in orders if o["side"] == "BUY"),
            key=lambda o: (
                -scores.get(o["ticker"], float("-inf")),
                -weights.get(o["ticker"], 0.0),
                o["ticker"],
            ),
        )
    combined = sells + buys
    if recheck_cash and hasattr(account, "cash"):
        return round_to_lots_and_recheck_cash(
            combined,
            account,
            nav,
            bars,
            asof,
            fee_model=fee_model,
            max_weight=max_weight,
            lot_size=lot_size,
            confirmed_cash_only=confirmed_cash_only,
        )
    return combined


def round_to_lots_and_recheck_cash(
    orders: list[dict],
    account,
    nav: float,
    bars: pd.DataFrame,
    asof: date | str,
    *,
    fee_model=None,
    max_weight: float | None = None,
    lot_size: int = 100,
    asset_type: str = "stock",
    confirmed_cash_only: bool = False,
    submission_sellable: Mapping[str, int] | None = None,
) -> list[dict]:
    """Round orders to lots, enforce tradability/caps/sellable holdings, and recheck cash."""
    del asset_type
    _validate_nav(nav)
    _validate_lot_size(lot_size)
    if fee_model is None:
        from execution.fee_model import FeeModel

        fee_model = FeeModel()

    asof_date = pd.Timestamp(asof).date()
    bar_by_ticker: dict[str, dict] = {}
    if (
        bars is not None
        and not bars.empty
        and {"date", "ticker"}.issubset(bars.columns)
    ):
        day_mask = pd.to_datetime(bars["date"]).dt.date == asof_date
        day_bars = bars.loc[day_mask]
        for row in day_bars.to_dict("records"):
            bar_by_ticker[str(row["ticker"])] = row

    holdings = _holdings_map(account) if hasattr(account, "holdings") else {}
    locked_raw = getattr(account, "locked_holdings", None) or {}
    sellable_remaining: dict[str, int] = {
        t: max(0, int(qty) - int(locked_raw.get(t, 0))) for t, qty in holdings.items()
    }
    approved_buy_shares: dict[str, int] = {}

    # Pre-pass: normalize & merge duplicate SELL fill reports BEFORE reserving or budgeting.
    # Same fill identity merges all missing fact fields symmetrically (fee/commission aliases
    # unified), upgrades already_settled monotonically (True wins regardless of order), and
    # raises ValueError on conflicting qty/price/fee/ticker/submitted shares/snapshot.
    def _extract_fee(record: dict) -> float | None:
        raw_f = record.get("fee")
        raw_c = record.get("commission")
        val_f: float | None = None
        val_c: float | None = None
        if raw_f is not None:
            val_f = float(raw_f)
            if not math.isfinite(val_f) or val_f < 0.0:
                raise ValueError(f"Invalid fee ({raw_f!r}) on fill report")
        if raw_c is not None:
            val_c = float(raw_c)
            if not math.isfinite(val_c) or val_c < 0.0:
                raise ValueError(f"Invalid commission ({raw_c!r}) on fill report")
        if val_f is not None and val_c is not None and abs(val_f - val_c) > 1e-9:
            raise ValueError(
                f"Conflicting fee ({raw_f!r}) and commission ({raw_c!r}) on fill report"
            )
        return val_f if val_f is not None else val_c

    def _merge_sell_records(dst: dict, src: dict, key_label: object) -> None:
        src_fee = _extract_fee(src)
        src_status_u = str(src.get("status", "")).upper()
        for fld in ("ticker", "order_id", "fill_id", "exec_id"):
            pv = dst.get(fld)
            cv = src.get(fld)
            if pv is not None and cv is not None and str(pv) != str(cv):
                raise ValueError(
                    f"Conflicting fill report payload for key={key_label!r} "
                    f"field={fld!r}: {pv!r} vs {cv!r}"
                )
            if pv is None and cv is not None:
                dst[fld] = cv
        for fld in (
            "shares",
            "limit_price",
            "filled_shares",
            "fill_price",
            "cumulative_filled_shares",
            "sellable_at_submit",
        ):
            pv = dst.get(fld)
            cv = src.get(fld)
            if pv is not None and cv is not None:
                pvf = float(pv)
                cvf = float(cv)
                if not (math.isfinite(pvf) and math.isfinite(cvf)):
                    raise ValueError(
                        f"Invalid numeric value for key={key_label!r} "
                        f"field={fld!r}: {pv!r} vs {cv!r}"
                    )
                if abs(pvf - cvf) > 1e-9:
                    raise ValueError(
                        f"Conflicting fill report payload for key={key_label!r} "
                        f"field={fld!r}: {pv!r} vs {cv!r}"
                    )
            elif pv is None and cv is not None:
                dst[fld] = cv
        dst_fee = _extract_fee(dst)
        if (
            dst_fee is not None
            and src_fee is not None
            and abs(dst_fee - src_fee) > 1e-9
        ):
            raise ValueError(
                f"Conflicting fill report payload for key={key_label!r} "
                f"field='fee': {dst_fee!r} vs {src_fee!r}"
            )
        if dst_fee is None and src_fee is not None:
            dst["fee"] = src_fee
        dst["already_settled"] = bool(dst.get("already_settled", False)) or bool(
            src.get("already_settled", False)
        )
        dst_s = str(dst.get("status", "")).upper()
        if _STATUS_RANK.get(src_status_u, 0) > _STATUS_RANK.get(dst_s, 0):
            dst["status"] = src.get("status")

    normalized_orders: list[dict | None] = []
    merged_by_id: dict[tuple, int] = {}
    merged_by_cum: dict[tuple, int] = {}
    _STATUS_RANK = {"": 0, "PENDING": 1, "PARTIAL": 2, "PARTIAL_FILLED": 2, "FILLED": 3}
    for raw in orders:
        o = dict(raw)
        if o.get("side") == "SELL":
            _extract_fee(o)
            order_id = o.get("order_id")
            oid = str(order_id) if order_id is not None else None
            ticker_s = str(o.get("ticker", ""))
            fill_uid = o.get("fill_id", o.get("exec_id"))
            id_key: tuple | None = (
                ("id", oid or ticker_s, str(fill_uid)) if fill_uid is not None else None
            )
            if oid is not None and o.get("cumulative_filled_shares") is not None:
                raw_cum_key = o["cumulative_filled_shares"]
                cum_key_val = float(raw_cum_key)
                if not math.isfinite(cum_key_val):
                    raise ValueError(
                        f"Invalid cumulative_filled_shares ({raw_cum_key!r}) for SELL {ticker_s}"
                    )
                cum_key: tuple | None = ("cum", oid, cum_key_val)
            else:
                cum_key = None

            id_match: int | None = (
                merged_by_id.get(id_key) if id_key is not None else None
            )
            cum_match: int | None = None
            if cum_key is not None and cum_key in merged_by_cum:
                cand_idx = merged_by_cum[cum_key]
                cand = normalized_orders[cand_idx]
                assert cand is not None
                cand_uid = cand.get("fill_id", cand.get("exec_id"))
                if (
                    cand_uid is None
                    or fill_uid is None
                    or str(cand_uid) == str(fill_uid)
                ):
                    cum_match = cand_idx

            key_label = id_key if id_key is not None else cum_key
            if id_match is not None and cum_match is not None and id_match != cum_match:
                target_idx = min(id_match, cum_match)
                retired_idx = max(id_match, cum_match)
                target_rec = normalized_orders[target_idx]
                retired_rec = normalized_orders[retired_idx]
                assert target_rec is not None and retired_rec is not None
                _merge_sell_records(target_rec, retired_rec, key_label)
                _merge_sell_records(target_rec, o, key_label)
                normalized_orders[retired_idx] = None
                for k, v in list(merged_by_id.items()):
                    if v == retired_idx:
                        merged_by_id[k] = target_idx
                for k, v in list(merged_by_cum.items()):
                    if v == retired_idx:
                        merged_by_cum[k] = target_idx
                if id_key is not None:
                    merged_by_id[id_key] = target_idx
                if cum_key is not None:
                    merged_by_cum[cum_key] = target_idx
                continue

            match_idx = id_match if id_match is not None else cum_match
            if match_idx is not None:
                prev = normalized_orders[match_idx]
                assert prev is not None
                _merge_sell_records(prev, o, key_label)
                if id_key is not None:
                    merged_by_id[id_key] = match_idx
                if cum_key is not None and cum_key not in merged_by_cum:
                    merged_by_cum[cum_key] = match_idx
                continue

            new_idx = len(normalized_orders)
            if id_key is not None:
                merged_by_id[id_key] = new_idx
            if cum_key is not None and cum_key not in merged_by_cum:
                merged_by_cum[cum_key] = new_idx
        normalized_orders.append(o)

    normalized_orders_clean: list[dict] = [
        entry for entry in normalized_orders if entry is not None
    ]
    normalized_orders = normalized_orders_clean

    # Separate SELL fill reports from new SELL orders and BUY orders.
    # Phase A: Validate all SELL fill reports (historical & unsettled) and deduct
    # ONLY unsettled fills from current sellable_remaining BEFORE approving any new sell.
    sellable_now: dict[str, int] = dict(sellable_remaining)
    unsettled_filled_by_ticker: dict[str, float] = {}
    batch_snapshot_filled_by_ticker: dict[str, float] = {}

    def _is_sell_fill_report(order: dict) -> bool:
        return order.get("side") == "SELL" and (
            order.get("filled_shares") is not None
            or order.get("cumulative_filled_shares") is not None
        )

    def _bar_is_tradable(order: dict) -> tuple[bool, dict | None]:
        ticker = str(order["ticker"])
        bar = bar_by_ticker.get(ticker)
        if bar is None:
            return False, None
        vol = bar.get("volume", None)
        if vol is not None:
            vol_num = pd.to_numeric(vol, errors="coerce")
            if pd.isna(vol_num) or float(vol_num) <= 0.0:
                return False, None
        if bool(bar.get("suspended", False)) or bool(bar.get("is_suspended", False)):
            return False, None
        if order["side"] == "BUY" and bool(bar.get("limit_up", False)):
            return False, None
        if order["side"] == "SELL" and bool(bar.get("limit_down", False)):
            return False, None
        return True, bar

    # Collect tradable SELL fill reports grouped by order_id (None -> single-item group).
    fill_groups: list[tuple[str | None, list[dict]]] = []
    group_idx_by_oid: dict[str, int] = {}
    for raw in normalized_orders:
        o = dict(raw)
        if not _is_sell_fill_report(o):
            continue
        status = str(o.get("status", "")).upper()
        if status in ("REJECTED", "CANCELLED"):
            continue
        tradable, _ = _bar_is_tradable(o)
        if not tradable:
            continue
        submitted_shares = int(o["shares"])
        rounded_shares = int(submitted_shares // lot_size) * lot_size
        if rounded_shares <= 0 or float(o["limit_price"]) <= 0:
            continue
        oid = str(o["order_id"]) if o.get("order_id") is not None else None
        if oid is not None:
            if oid in group_idx_by_oid:
                fill_groups[group_idx_by_oid[oid]][1].append(o)
            else:
                group_idx_by_oid[oid] = len(fill_groups)
                fill_groups.append((oid, [o]))
        else:
            fill_groups.append((None, [o]))

    checked_fills: list[dict] = []
    recovered_delta_by_obj_id: dict[int, float] = {}
    for oid, group_items in fill_groups:
        # Validate individual raw_filled / raw_cum fields first.
        for o in group_items:
            ticker = str(o["ticker"])
            submitted_shares = int(o["shares"])
            raw_filled = o.get("filled_shares")
            raw_cum = o.get("cumulative_filled_shares")
            if raw_filled is not None:
                rf = float(raw_filled)
                if not math.isfinite(rf) or rf < 0:
                    raise ValueError(
                        f"Invalid filled_shares ({raw_filled!r}) for SELL {ticker}"
                    )
                if rf > submitted_shares + 1e-9:
                    raise ValueError(
                        f"Sell filled_shares ({rf}) exceeds submitted order quantity "
                        f"({submitted_shares}) for {ticker}"
                    )
            if raw_cum is not None:
                rc = float(raw_cum)
                if not math.isfinite(rc) or rc < 0:
                    raise ValueError(
                        f"Invalid cumulative_filled_shares ({raw_cum!r}) for SELL {ticker}"
                    )
                if rc > submitted_shares + 1e-9:
                    raise ValueError(
                        f"Cumulative sell filled_shares ({raw_cum!r}) exceeds submitted order "
                        f"quantity ({submitted_shares}) for {ticker}"
                    )

        all_have_cum = all(
            o.get("cumulative_filled_shares") is not None for o in group_items
        )
        all_have_filled = all(o.get("filled_shares") is not None for o in group_items)

        # Recover incremental deltas WITHOUT mutating o["filled_shares"] (preserves Y02).
        deltas: list[tuple[dict, float]] = []
        if all_have_cum:
            ordered = sorted(
                group_items, key=lambda x: float(x["cumulative_filled_shares"])
            )
            prev_cum = 0.0
            seen_unsettled_cum_only = False
            for o in ordered:
                ticker = str(o["ticker"])
                cum_val = float(o["cumulative_filled_shares"])
                raw_filled = o.get("filled_shares")
                is_settled = bool(o.get("already_settled", False))
                if raw_filled is not None:
                    delta = float(raw_filled)
                    if abs((prev_cum + delta) - cum_val) > 1e-6:
                        raise ValueError(
                            f"Inconsistent filled_shares and cumulative_filled_shares for "
                            f"order_id={oid!r}: {prev_cum} + {delta} != {cum_val}"
                        )
                else:
                    delta = cum_val - prev_cum
                    if delta < -1e-9 or (prev_cum > 0.0 and abs(delta) <= 1e-9):
                        raise ValueError(
                            f"Cannot reliably recover incremental fill from non-increasing or "
                            f"duplicate cumulative_filled_shares ({cum_val}) for order_id={oid!r}"
                        )
                    if is_settled and seen_unsettled_cum_only:
                        raise ValueError(
                            f"Ambiguous non-monotonic settlement status across cumulative-only "
                            f"fill reports for order_id={oid!r}"
                        )
                    if not is_settled:
                        seen_unsettled_cum_only = True
                deltas.append((o, delta))
                prev_cum = cum_val
        elif not all_have_filled:
            raise ValueError(
                f"Cannot combine incremental-only and cumulative-only fill reports "
                f"for order_id={oid!r}"
            )
        else:
            running_cum = 0.0
            for o in group_items:
                delta = float(o["filled_shares"])
                running_cum += delta
                if o.get("cumulative_filled_shares") is not None:
                    cum_reported = float(o["cumulative_filled_shares"])
                    if abs(running_cum - cum_reported) > 1e-6:
                        raise ValueError(
                            f"Inconsistent filled_shares and cumulative_filled_shares for "
                            f"order_id={oid!r}: {running_cum} != {cum_reported}"
                        )
                deltas.append((o, delta))

        # Resolve per-order snapshot vs shared batch submission_sellable (isolated scopes).
        distinct_order_snaps = {
            float(o["sellable_at_submit"])
            for o in group_items
            if o.get("sellable_at_submit") is not None
        }
        if len(distinct_order_snaps) > 1:
            raise ValueError(
                f"Conflicting sellable_at_submit for order_id={oid!r}: "
                f"{sorted(distinct_order_snaps)}"
            )
        group_ticker = str(group_items[0]["ticker"])
        if len(distinct_order_snaps) == 1:
            order_snapshot: float | None = next(iter(distinct_order_snaps))
            uses_shared_batch_snapshot = False
        elif submission_sellable is not None and group_ticker in submission_sellable:
            order_snapshot = float(submission_sellable[group_ticker])
            uses_shared_batch_snapshot = True
        else:
            order_snapshot = None
            uses_shared_batch_snapshot = False

        # Order-level & ticker-level cap checks (preserving B3, isolating B5 snapshots,
        # and supporting snapshot-free mixed settlement for B7).
        order_settled_filled = sum(
            delta for o, delta in deltas if bool(o.get("already_settled", False))
        )
        order_total_filled = 0.0
        for o, delta in deltas:
            ticker = str(o["ticker"])
            submitted_shares = int(o["shares"])
            rounded_shares = int(submitted_shares // lot_size) * lot_size
            is_settled = bool(o.get("already_settled", False))

            cur_sellable_f = float(sellable_now.get(ticker, 0))
            if order_snapshot is not None:
                order_cap_f = min(
                    float(rounded_shares),
                    float((int(order_snapshot) // lot_size) * lot_size),
                )
                if delta > order_snapshot + 1e-9:
                    raise ValueError(
                        f"Sell filled_shares ({delta}) exceeds sellable quantity "
                        f"({order_snapshot}) for {ticker}"
                    )
                if o.get("cumulative_filled_shares") is not None:
                    rc = float(o["cumulative_filled_shares"])
                    if rc > order_snapshot + 1e-9:
                        raise ValueError(
                            f"Cumulative sell filled_shares ({rc}) exceeds sellable quantity "
                            f"({order_snapshot}) for {ticker}"
                        )
            else:
                order_cap_f = float(rounded_shares)
                if not is_settled and delta > cur_sellable_f + 1e-9:
                    raise ValueError(
                        f"Sell filled_shares ({delta}) exceeds sellable quantity "
                        f"({cur_sellable_f}) for {ticker}"
                    )
                if o.get("cumulative_filled_shares") is not None:
                    rc = float(o["cumulative_filled_shares"])
                    implied_cap = cur_sellable_f + order_settled_filled
                    if rc > implied_cap + 1e-9:
                        raise ValueError(
                            f"Cumulative sell filled_shares ({rc}) exceeds sellable quantity "
                            f"({implied_cap}) for {ticker}"
                        )

            order_total_filled += delta
            if order_total_filled > order_cap_f + 1e-9 or (
                order_total_filled > submitted_shares + 1e-9
            ):
                raise ValueError(
                    f"Cumulative sell filled_shares ({order_total_filled}) exceeds approved "
                    f"order quantity ({min(order_cap_f, float(submitted_shares))}) "
                    f"for order_id={oid!r}"
                )

            if not is_settled:
                unsettled_filled_by_ticker[ticker] = (
                    unsettled_filled_by_ticker.get(ticker, 0.0) + delta
                )
                if unsettled_filled_by_ticker[ticker] > cur_sellable_f + 1e-9:
                    raise ValueError(
                        f"Total unsettled sell filled_shares ({unsettled_filled_by_ticker[ticker]}) "
                        f"exceeds current sellable quantity ({cur_sellable_f}) for {ticker}"
                    )
                sellable_remaining[ticker] = max(
                    0,
                    int(round(cur_sellable_f - unsettled_filled_by_ticker[ticker])),
                )

            if order_cap_f <= 0:
                continue
            o["shares"] = int(round(order_cap_f))
            recovered_delta_by_obj_id[id(o)] = delta
            checked_fills.append(o)

        # Cross-order batch snapshot check ONLY for orders using shared submission_sellable.
        if uses_shared_batch_snapshot and order_snapshot is not None:
            batch_snapshot_filled_by_ticker[group_ticker] = (
                batch_snapshot_filled_by_ticker.get(group_ticker, 0.0)
                + order_total_filled
            )
            if batch_snapshot_filled_by_ticker[group_ticker] > order_snapshot + 1e-9:
                raise ValueError(
                    f"Total sell filled_shares ({batch_snapshot_filled_by_ticker[group_ticker]}) "
                    f"exceeds shared submission sellable snapshot ({order_snapshot}) "
                    f"for {group_ticker}"
                )

    # Phase B: Approve NEW sell orders strictly against remaining current sellable_remaining
    # (NEVER boosted by submission_sellable!).
    checked_new: list[dict] = []
    for raw in normalized_orders:
        o = dict(raw)
        if _is_sell_fill_report(o):
            continue
        status = str(o.get("status", "")).upper()
        if status in ("REJECTED", "CANCELLED"):
            continue
        tradable, _ = _bar_is_tradable(o)
        if not tradable:
            continue
        ticker = str(o["ticker"])
        submitted_shares = int(o["shares"])
        rounded_shares = int(submitted_shares // lot_size) * lot_size
        if rounded_shares <= 0:
            continue
        price = float(o["limit_price"])
        if price <= 0:
            continue

        if o["side"] == "SELL":
            avail_sell = sellable_remaining.get(ticker, 0)
            allowed_sell = (avail_sell // lot_size) * lot_size
            approved_sell = min(rounded_shares, allowed_sell)
            if approved_sell <= 0:
                continue
            sellable_remaining[ticker] = avail_sell - approved_sell
            o["shares"] = approved_sell
            checked_new.append(o)
        elif o["side"] == "BUY":
            exec_px_raw = o.get("execution_price")
            if exec_px_raw is not None:
                exec_px = float(exec_px_raw)
                if not math.isfinite(exec_px) or exec_px <= 0:
                    continue
                if bool(o.get("strict_limit", False)) and exec_px > price + 1e-12:
                    continue
            if max_weight is not None:
                cur_shares = int(holdings.get(ticker, 0)) + approved_buy_shares.get(
                    ticker, 0
                )
                max_total_shares = (max_weight * nav) / price
                allowed_buy = max(0.0, max_total_shares - cur_shares)
                rounded_shares = min(
                    rounded_shares, int(allowed_buy // lot_size) * lot_size
                )
                if rounded_shares <= 0:
                    continue
            approved_buy_shares[ticker] = (
                approved_buy_shares.get(ticker, 0) + rounded_shares
            )
            o["shares"] = rounded_shares
            checked_new.append(o)

    checked = checked_fills + checked_new

    available_cash = float(getattr(account, "cash", 0.0))
    for o in checked:
        if o["side"] == "SELL":
            if bool(o.get("already_settled", False)):
                continue
            status_u = str(o.get("status", "")).upper()
            has_recovered_delta = id(o) in recovered_delta_by_obj_id
            if confirmed_cash_only:
                if status_u not in ("FILLED", "PARTIAL", "PARTIAL_FILLED"):
                    continue
                raw_filled_shares = o.get("filled_shares")
                raw_fill_price = o.get("fill_price")
                if raw_filled_shares is None or raw_fill_price is None:
                    continue
                exec_shares = float(raw_filled_shares)
                exec_price = float(raw_fill_price)
                if not (math.isfinite(exec_shares) and math.isfinite(exec_price)):
                    continue
            elif has_recovered_delta:
                exec_shares = recovered_delta_by_obj_id[id(o)]
                if status_u in ("PARTIAL", "PARTIAL_FILLED") and (
                    o.get("fill_price") is None
                ):
                    continue
                exec_price = (
                    float(o["fill_price"])
                    if o.get("fill_price") is not None
                    else float(o["limit_price"])
                )
                if not (math.isfinite(exec_shares) and math.isfinite(exec_price)):
                    continue
            elif status_u in ("PARTIAL", "PARTIAL_FILLED"):
                continue
            else:
                exec_shares = float(o["shares"])
                exec_price = float(o.get("fill_price", o["limit_price"]))
            if exec_shares <= 0 or exec_price <= 0:
                continue
            raw_fee = _extract_fee(o)
            if raw_fee is not None:
                fee = raw_fee
            else:
                fee = float(
                    fee_model.compute(
                        "SELL", exec_price, int(exec_shares), str(o["ticker"])
                    )
                )
            notional = exec_shares * exec_price
            available_cash += max(0.0, notional - fee)

    def _buy_cost(order: dict) -> float:
        if int(order["shares"]) <= 0:
            return 0.0
        buy_px = float(order.get("execution_price", order["limit_price"]))
        notional = order["shares"] * buy_px
        fee = float(
            fee_model.compute(
                "BUY",
                buy_px,
                int(order["shares"]),
                str(order["ticker"]),
            )
        )
        return notional + fee

    buy_indices = [i for i, o in enumerate(checked) if o["side"] == "BUY"]
    total_buy = sum(_buy_cost(checked[i]) for i in buy_indices)
    for idx in reversed(buy_indices):
        while total_buy > available_cash + 1e-9 and checked[idx]["shares"] >= lot_size:
            checked[idx]["shares"] -= lot_size
            total_buy = sum(_buy_cost(checked[i]) for i in buy_indices)

    return [o for o in checked if o["shares"] > 0]


def check_split_needed(
    order: dict,
    bars: pd.DataFrame,
    asof: date | str,
    *,
    max_volume_share: float = 0.01,
) -> list[str]:
    """检查订单股数是否超过当日成交量的 ``max_volume_share``（仅告警，不拆单）。

    超限时返回 ``["liquidity:<ticker>"]``，否则返回 ``[]``。
    契约：绝不抛出异常、不丢弃且不修改 ``order``；缺量或异常输入仅静默返回 ``[]``。
    """
    try:
        ticker = order.get("ticker")
        shares = order.get("shares")
        if not isinstance(ticker, str) or not ticker:
            return []
        if isinstance(shares, bool) or not isinstance(shares, (int, float)):
            return []
        if not (shares > 0):
            return []
        if not (max_volume_share >= 0):
            return []
        volume = get_daily_volume(bars, ticker, asof)
        if volume is None or not (volume > 0):
            return []
        if shares > max_volume_share * volume:
            return [f"liquidity:{ticker}"]
    except Exception:  # noqa: BLE001 — 仅告警契约：绝不向订单路径抛异常
        return []
    return []


# --- 内部辅助函数 ---


def _diff_tickers(
    target_weights: pd.DataFrame,
    target: dict[str, float],
    holdings: Mapping[str, int],
) -> list[str]:
    """优先保持目标权重表行序，再追加需清仓的现有持仓。"""
    seen = set(target)
    extras = sorted(t for t in holdings if t not in seen)
    return list(target_weights["ticker"]) + extras


def _weight_map(target_weights: pd.DataFrame) -> dict[str, float]:
    """校验 ``target_weights``（需含 ``ticker``/``weight``、无重复且权重有限非负）并返回映射。"""
    if not isinstance(target_weights, pd.DataFrame):
        raise TypeError(
            f"target_weights must be a pandas DataFrame, got "
            f"{type(target_weights).__name__}"
        )
    missing = [c for c in TARGET_WEIGHT_COLUMNS if c not in target_weights.columns]
    if missing:
        raise ValueError(
            f"target_weights must carry columns {list(TARGET_WEIGHT_COLUMNS)}, "
            f"missing {missing}"
        )
    target: dict[str, float] = {}
    for ticker, weight in zip(target_weights["ticker"], target_weights["weight"]):
        if not isinstance(ticker, str) or not ticker:
            raise ValueError(f"ticker must be a non-empty string, got {ticker!r}")
        if ticker in target:
            raise ValueError(f"duplicate ticker row in target_weights: {ticker!r}")
        if isinstance(weight, bool) or not isinstance(weight, (int, float)):
            raise ValueError(f"weight for {ticker!r} must be a float, got {weight!r}")
        if not (weight >= 0) or not math.isfinite(weight):
            raise ValueError(
                f"weight for {ticker!r} must be finite and >= 0 (NaN refused), "
                f"got {weight!r}"
            )
        target[ticker] = float(weight)
    return target


def _holdings_map(account) -> Mapping[str, int]:
    """校验 ``account.holdings`` 为非负整数股数映射。"""
    holdings = getattr(account, "holdings", None)
    if not isinstance(holdings, Mapping):
        raise TypeError(
            f"account must expose a .holdings Mapping[str, int], got "
            f"{type(holdings).__name__}"
        )
    for ticker, quantity in holdings.items():
        if not isinstance(ticker, str) or not ticker:
            raise ValueError(
                f"holding ticker must be a non-empty string, got {ticker!r}"
            )
        if isinstance(quantity, bool) or not isinstance(quantity, (int, float)):
            raise ValueError(
                f"holding quantity for {ticker!r} must be an int of shares, "
                f"got {quantity!r}"
            )
        if (
            not (quantity >= 0)
            or not math.isfinite(quantity)
            or int(quantity) != quantity
        ):
            raise ValueError(
                f"holding quantity for {ticker!r} must be a non-negative integer "
                f"of shares (NaN refused), got {quantity!r}"
            )
    return holdings


def _validate_nav(nav: float) -> float:
    if isinstance(nav, bool) or not isinstance(nav, (int, float)):
        raise ValueError(f"nav must be a float, got {nav!r}")
    if not (nav > 0) or not math.isfinite(nav):
        raise ValueError(
            f"nav must be strictly positive and finite (NaN refused), got {nav!r}"
        )
    return float(nav)


def _validate_lot_size(lot_size: int) -> None:
    if not isinstance(lot_size, int) or isinstance(lot_size, bool) or lot_size <= 0:
        raise ValueError(f"lot_size must be a positive int, got {lot_size!r}")


def _validate_scores(scores: Mapping[str, float] | None) -> None:
    if scores is None:
        return
    if not isinstance(scores, Mapping):
        raise TypeError(
            f"scores must be a Mapping[str, float] or None, got {type(scores).__name__}"
        )
    for ticker, score in scores.items():
        if isinstance(score, bool) or not isinstance(score, (int, float)):
            raise ValueError(f"score for {ticker!r} must be a float, got {score!r}")
        if not math.isfinite(score):
            raise ValueError(
                f"score for {ticker!r} must be finite (NaN refused), got {score!r}"
            )
