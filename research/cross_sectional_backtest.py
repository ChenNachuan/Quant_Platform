"""截面回测主链（按调仓日遍历时间模型）。

策略通过 ``BaseCrossStrategy.on_rebalance`` 仅输出目标权重，经由
``execution.order_generation.generate_orders`` 生成订单并交由 ``broker.submit_orders``
完成风控、撮合与记账，确保回测与实盘共用同一执行路径。
"""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from datetime import date, timedelta

import pandas as pd

# 统一复用 execution.market_data 行情接口，避免在此处重复实现
from execution.market_data import (  # noqa: F401
    get_daily_volume,
    get_latest_price,
    get_prices,
)

# 统一复用 execution.order_generation 生成订单
from execution.order_generation import generate_orders

logger = logging.getLogger(__name__)

__all__ = [
    "BaseCrossStrategy",
    "CrossSectionalBacktest",
]

# 支持的调仓频率（周频/月频默认取各自首个交易日）
REBALANCE_FREQS = ("daily", "weekly", "monthly")


class BaseCrossStrategy(ABC):
    """截面策略抽象基类，仅负责在调仓日输出目标权重 ``{ticker: weight}``。"""

    @abstractmethod
    def on_rebalance(
        self,
        date: date,
        bars: pd.DataFrame,
        positions: dict,
        account,
    ) -> dict[str, float]:
        """返回指定调仓日的目标权重字典，输入含行情长表 ``bars``、当前持仓与账户视图。"""
        ...

    @property
    def universe(self) -> list[str]:
        """可交易标的池，默认空列表，由子类重写。"""
        return []

    @property
    def rebalance_freq(self) -> str:
        """调仓频率（``"daily"`` | ``"weekly"`` | ``"monthly"``），默认 ``"daily"``。"""
        return "daily"


class CrossSectionalBacktest:
    """截面回测引擎，串联 ``on_rebalance -> generate_orders -> broker.submit_orders`` 主链。"""

    def __init__(self, broker):
        self._broker = broker
        self.nav_series: pd.Series = pd.Series(dtype="float64")

    def _adjust_pending_orders_for_corporate_actions(
        self,
        pending_orders: list[dict],
        actions: list,
        *,
        day: date,
    ) -> list[dict]:
        """Synchronize target-weight pending orders for pre-open ex-date CAs."""
        from execution.ledger import resolve_effective_corporate_actions

        effective = resolve_effective_corporate_actions(actions)
        ex_actions = [ca for ca in effective if getattr(ca, "ex_date", None) == day]
        if not ex_actions:
            return pending_orders
        adjusted: list[dict] = []
        for order in pending_orders:
            item = dict(order)
            if item.get("order_basis", "target_weight") != "fixed_shares":
                for ca in ex_actions:
                    if ca.ticker != item.get("ticker"):
                        continue
                    split_ratio = float(getattr(ca, "split_ratio", 1.0))
                    cash_div = float(getattr(ca, "cash_dividend_per_share", 0.0))
                    if split_ratio != 1.0 and item.get("shares") is not None:
                        item["shares"] = int(round(int(item["shares"]) * split_ratio))
                    if item.get("limit_price") is not None:
                        item["limit_price"] = max(
                            0.01,
                            (float(item["limit_price"]) - cash_div) / split_ratio,
                        )
            adjusted.append(item)
        return adjusted

    def _submit_deferred(
        self,
        day: date,
        pending_decision_day: date | None,
        pending_weights: dict[str, float],
        pending_orders: list[dict],
    ) -> dict:
        if hasattr(self._broker, "fill_date"):
            self._broker.fill_date = day
        if hasattr(self._broker, "decision_date") and pending_decision_day is not None:
            self._broker.decision_date = pending_decision_day
        fills = self._broker.submit_orders(pending_orders)
        return {
            "date": pending_decision_day,
            "fill_date": day,
            "weights": pending_weights,
            "orders": pending_orders,
            "fills": fills,
        }

    def _execute_with_recheck_cash(
        self,
        day: date,
        pending_decision_day: date | None,
        pending_weights: dict[str, float],
        orders: list[dict],
        bars: pd.DataFrame,
        *,
        fee_model=None,
    ) -> dict:
        """Two-stage constrained execution: recheck/execute sells, read settled cash, recheck/execute buys."""
        from execution.order_generation import round_to_lots_and_recheck_cash

        if hasattr(self._broker, "fill_date"):
            self._broker.fill_date = day
        if hasattr(self._broker, "decision_date") and pending_decision_day is not None:
            self._broker.decision_date = pending_decision_day

        eff_fee_model = fee_model or getattr(self._broker, "_fee_model", None)
        sells = [o for o in orders if o.get("side") == "SELL"]
        buys = [o for o in orders if o.get("side") == "BUY"]

        acct_before = _BrokerAccount(self._broker)
        checked_sells = (
            round_to_lots_and_recheck_cash(
                sells,
                acct_before,
                acct_before.nav,
                bars,
                day,
                fee_model=eff_fee_model,
                confirmed_cash_only=True,
            )
            if sells
            else []
        )
        sell_fills = self._broker.submit_orders(checked_sells) if checked_sells else []

        # Re-read actual settled cash/holdings/nav after sell settlement before approving any buy.
        # Attach execution-stage fill price (preserving original limit_price for traceability).
        buys_exec: list[dict] = []
        lookup_fn = getattr(self._broker, "_lookup_fill_price", None)
        for o in buys:
            item = dict(o)
            exec_px = (
                lookup_fn(item)
                if callable(lookup_fn)
                else get_latest_price(bars, str(item["ticker"]), day, field="open")
            )
            if exec_px is None:
                continue
            item["execution_price"] = float(exec_px)
            buys_exec.append(item)

        acct_after = _BrokerAccount(self._broker)
        checked_buys = (
            round_to_lots_and_recheck_cash(
                buys_exec,
                acct_after,
                acct_after.nav,
                bars,
                day,
                fee_model=eff_fee_model,
                confirmed_cash_only=True,
            )
            if buys_exec
            else []
        )
        buy_fills = self._broker.submit_orders(checked_buys) if checked_buys else []
        return {
            "date": pending_decision_day,
            "fill_date": day,
            "weights": pending_weights,
            "orders": checked_sells + checked_buys,
            "fills": list(sell_fills) + list(buy_fills),
        }

    def run(
        self,
        strategy: BaseCrossStrategy,
        bars: pd.DataFrame,
        dates: list[date],
        *,
        corporate_actions: list | None = None,
        defer_fills: bool = False,
        recheck_cash: bool = False,
        fee_model=None,
    ) -> list[dict]:
        """按每个交易日推进估值与公司行动，调仓频率独立于估值频率。"""
        from execution.ledger import resolve_effective_corporate_actions

        freq = strategy.rebalance_freq
        rebalance_set = set(_select_rebalance_dates(dates, freq))
        actions = resolve_effective_corporate_actions(corporate_actions)

        results: list[dict] = []
        nav_by_date: dict[date, float] = {}
        pending_orders: list[dict] = []
        pending_decision_day: date | None = None
        pending_weights: dict[str, float] = {}

        for idx, day in enumerate(dates):
            ledger = getattr(getattr(self._broker, "account", None), "ledger", None)
            if ledger is not None and hasattr(ledger, "begin_trading_day"):
                ledger.begin_trading_day()

            applied_ex_actions: list = []
            if ledger is not None and hasattr(
                ledger, "apply_pre_open_corporate_action"
            ):
                for ca in actions:
                    ledger.apply_pre_open_corporate_action(ca, day=day)
                    if getattr(ca, "ex_date", None) == day:
                        applied_ex_actions.append(ca)
            else:
                applied_ex_actions = [
                    ca for ca in actions if getattr(ca, "ex_date", None) == day
                ]

            if defer_fills and pending_orders:
                synced_orders = self._adjust_pending_orders_for_corporate_actions(
                    pending_orders, applied_ex_actions, day=day
                )
                if recheck_cash:
                    results.append(
                        self._execute_with_recheck_cash(
                            day,
                            pending_decision_day,
                            pending_weights,
                            synced_orders,
                            bars,
                            fee_model=fee_model,
                        )
                    )
                else:
                    results.append(
                        self._submit_deferred(
                            day, pending_decision_day, pending_weights, synced_orders
                        )
                    )
                pending_orders = []
                pending_decision_day = None
                pending_weights = {}

            _mark_to_market(self._broker, bars, day)
            if hasattr(self._broker, "get_nav"):
                nav_by_date[day] = float(self._broker.get_nav())
            if ledger is not None and hasattr(ledger, "assert_asset_identity"):
                ledger.assert_asset_identity()
            if (
                defer_fills
                and ledger is not None
                and hasattr(ledger, "assert_daily_pnl_identity")
            ):
                day_closes: dict[str, float] = {}
                for tk in set(ledger.positions) | set(
                    getattr(ledger, "_day_prev_positions", {})
                ):
                    px = get_latest_price(bars, tk, day, field="close")
                    if px is not None:
                        day_closes[tk] = float(px)
                ledger.assert_daily_pnl_identity(day_closes)

            if ledger is not None and hasattr(ledger, "apply_close_corporate_action"):
                for ca in actions:
                    ledger.apply_close_corporate_action(ca, day=day)

            if day in rebalance_set:
                if defer_fills:
                    if idx + 1 < len(dates):
                        account = _BrokerAccount(self._broker)
                        positions = _extract_positions(self._broker)
                        weights = strategy.on_rebalance(day, bars, positions, account)
                        target_df = _weights_frame(weights)
                        orders = generate_orders(
                            target_df, account, account.nav, bars, day
                        )
                        pending_orders = orders
                        pending_decision_day = day
                        pending_weights = weights
                else:
                    account = _BrokerAccount(self._broker)
                    positions = _extract_positions(self._broker)
                    weights = strategy.on_rebalance(day, bars, positions, account)
                    target_df = _weights_frame(weights)
                    orders = generate_orders(target_df, account, account.nav, bars, day)
                    _advance_fill_clock(self._broker, day, dates)
                    if recheck_cash:
                        results.append(
                            self._execute_with_recheck_cash(
                                day, day, weights, orders, bars, fee_model=fee_model
                            )
                        )
                    else:
                        fills = self._broker.submit_orders(orders)
                        results.append(
                            {
                                "date": day,
                                "weights": weights,
                                "orders": orders,
                                "fills": fills,
                            }
                        )

        self.nav_series = pd.Series(nav_by_date, dtype="float64")
        return results


# ---------------------------------------------------------------------------
# 内部辅助组件
# ---------------------------------------------------------------------------


class _BrokerAccount:
    """Broker 的鸭子类型账户适配器，提供 ``cash``、``holdings``、``nav`` 只读属性。"""

    def __init__(self, broker):
        self._broker = broker

    @property
    def cash(self) -> float:
        return self._broker.get_cash()

    @property
    def holdings(self) -> dict[str, int]:
        return self._broker.get_holdings()

    @property
    def nav(self) -> float:
        return self._broker.get_nav()


def _extract_positions(broker) -> dict[str, int]:
    """通过 ``broker.get_holdings()`` 提取当前持仓，保持实盘与回测视图一致。"""
    return broker.get_holdings()


def _advance_fill_clock(broker, day: date, dates: list[date]) -> None:
    """将 broker 的 ``decision_date`` 设为 *day*、``fill_date`` 推进至 *dates* 中下一交易日（末日回退 +1 天）。"""
    fill_date: date = day + timedelta(days=1)
    candidates = [d for d in dates if d > day]
    if candidates:
        fill_date = min(candidates)
    if hasattr(broker, "fill_date"):
        broker.fill_date = fill_date
    if hasattr(broker, "decision_date"):
        broker.decision_date = day


def _mark_to_market(broker, bars: pd.DataFrame, day: date) -> None:
    """按当日收盘价更新账本持仓市值；无对应行情或无账本的 broker 跳过。"""
    account = getattr(broker, "account", None)
    if account is None:
        return
    ledger = getattr(account, "ledger", None)
    if ledger is None:
        return
    for ticker, pos in list(ledger.positions.items()):
        price = get_latest_price(bars, ticker, day, field="close")
        if price is None:
            continue
        new_mv = price * pos.quantity
        if abs(new_mv - pos.market_value) > 1e-9:
            ledger.update_position(ticker, pos.quantity, pos.avg_cost, new_mv)


def _weights_frame(weights: dict[str, float]) -> pd.DataFrame:
    """将目标权重字典转为 ``[ticker, weight]`` DataFrame。"""
    if not weights:
        return pd.DataFrame(columns=["ticker", "weight"])
    return pd.DataFrame(
        [{"ticker": t, "weight": w} for t, w in weights.items()],
        columns=["ticker", "weight"],
    )


def _select_rebalance_dates(dates: list[date], freq: str) -> list[date]:
    """按频率从 *dates* 中筛选调仓日（``weekly`` 取每周首日，``monthly`` 取每月首日）。"""
    if freq not in REBALANCE_FREQS:
        raise ValueError(
            f"rebalance_freq must be one of {REBALANCE_FREQS}, got {freq!r}"
        )
    if freq == "daily":
        return list(dates)
    seen: set = set()
    out: list[date] = []
    for d in dates:
        key = d.isocalendar()[:2] if freq == "weekly" else (d.year, d.month)
        if key not in seen:
            seen.add(key)
            out.append(d)
    return out
