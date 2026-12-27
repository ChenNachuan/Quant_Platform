"""CSI 500 / 宽基指增凸优化组合构建器（基于 HiGHS 稀疏 LP + 分段二次跟踪误差逼近）。"""

from __future__ import annotations

from dataclasses import dataclass
import logging

import numpy as np
from scipy import sparse
from scipy.optimize import linprog

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class IndexEnhancementConfig:
    """指数增强组合约束参数。"""

    max_weight: float = 0.01
    max_active_weight: float = 0.008
    max_industry_dev: float | None = 0.01
    max_mcap_dev: float | None = 0.05
    max_turnover: float = 0.08
    turnover_penalty: float = 0.0015
    active_threshold: float = 0.002
    active_penalty_low: float = 0.0005
    active_penalty_high: float = 0.004
    target_total_weight: float = 1.0
    allow_relaxation: bool = False


def _solve_lp(
    alpha: np.ndarray,
    w_bench: np.ndarray,
    w_prev: np.ndarray,
    industries: np.ndarray | None,
    z_mcap: np.ndarray | None,
    lb: np.ndarray,
    ub: np.ndarray,
    *,
    max_industry_dev: float | None,
    max_mcap_dev: float | None,
    max_turnover: float | None,
    turnover_penalty: float,
    active_threshold: float,
    active_penalty_low: float,
    active_penalty_high: float,
    target_total_weight: float,
) -> tuple[np.ndarray, bool]:
    n = len(alpha)
    eye_n = sparse.eye(n, format="csr")
    zero_n = sparse.csr_matrix((n, n))

    # 变量布局 (5n): [w (n), d_plus (n), d_minus (n), a_low (n), a_high (n)]
    # 其中 |w - w_bench| <= a_low + a_high, 0 <= a_low <= active_threshold, a_high >= 0
    c = np.concatenate(
        [
            -alpha,
            np.full(n, turnover_penalty, dtype=np.float64),
            np.full(n, turnover_penalty, dtype=np.float64),
            np.full(n, active_penalty_low, dtype=np.float64),
            np.full(n, active_penalty_high, dtype=np.float64),
        ]
    )

    # 等式约束:
    # 1) sum(w) = target_total_weight
    # 2) w - d_plus + d_minus = w_prev
    ones_row = sparse.csr_matrix(np.ones((1, n), dtype=np.float64))
    zero_row = sparse.csr_matrix((1, n), dtype=np.float64)
    eq_top = sparse.hstack(
        [ones_row, zero_row, zero_row, zero_row, zero_row], format="csr"
    )
    eq_bot = sparse.hstack([eye_n, -eye_n, eye_n, zero_n, zero_n], format="csr")
    A_eq = sparse.vstack([eq_top, eq_bot], format="csr")
    b_eq = np.concatenate([[target_total_weight], w_prev])

    # 不等式约束:
    # 1) w - a_low - a_high <= w_bench  以及  -w - a_low - a_high <= -w_bench
    ub_rows: list[sparse.csr_matrix] = [
        sparse.hstack([eye_n, zero_n, zero_n, -eye_n, -eye_n], format="csr"),
        sparse.hstack([-eye_n, zero_n, zero_n, -eye_n, -eye_n], format="csr"),
    ]
    ub_rhs: list[np.ndarray | float] = [w_bench, -w_bench]

    if max_turnover is not None:
        t_row = sparse.hstack(
            [zero_row, ones_row, ones_row, zero_row, zero_row], format="csr"
        )
        ub_rows.append(t_row)
        ub_rhs.append(np.array([float(max_turnover)], dtype=np.float64))

    if industries is not None and max_industry_dev is not None:
        uniq_ind = np.unique(industries[industries >= 0])
        if len(uniq_ind) > 0:
            rows_idx: list[int] = []
            cols_idx: list[int] = []
            vals: list[float] = []
            ind_rhs: list[float] = []
            for r_i, ind_val in enumerate(uniq_ind):
                members = np.flatnonzero(industries == ind_val)
                b_sum = float(np.sum(w_bench[members]))
                rows_idx.extend([2 * r_i] * len(members))
                cols_idx.extend(members.tolist())
                vals.extend([1.0] * len(members))
                ind_rhs.append(b_sum + max_industry_dev)

                rows_idx.extend([2 * r_i + 1] * len(members))
                cols_idx.extend(members.tolist())
                vals.extend([-1.0] * len(members))
                ind_rhs.append(-b_sum + max_industry_dev)

            ind_mat = sparse.csr_matrix(
                (vals, (rows_idx, cols_idx)), shape=(2 * len(uniq_ind), n)
            )
            ind_zeros = sparse.csr_matrix((2 * len(uniq_ind), 4 * n))
            ub_rows.append(sparse.hstack([ind_mat, ind_zeros], format="csr"))
            ub_rhs.append(np.asarray(ind_rhs, dtype=np.float64))

    if z_mcap is not None and max_mcap_dev is not None:
        b_mcap = float(np.dot(w_bench, z_mcap))
        z_row = sparse.csr_matrix(z_mcap.reshape(1, n))
        ub_rows.append(
            sparse.hstack([z_row, zero_row, zero_row, zero_row, zero_row], format="csr")
        )
        ub_rhs.append(np.array([b_mcap + max_mcap_dev], dtype=np.float64))
        ub_rows.append(
            sparse.hstack(
                [-z_row, zero_row, zero_row, zero_row, zero_row], format="csr"
            )
        )
        ub_rhs.append(np.array([-b_mcap + max_mcap_dev], dtype=np.float64))

    A_ub = sparse.vstack(ub_rows, format="csr")
    b_ub = np.concatenate([np.atleast_1d(x) for x in ub_rhs])

    bounds = [(float(l_i), float(u_i)) for l_i, u_i in zip(lb, ub)]
    bounds.extend([(0.0, None)] * (2 * n))
    bounds.extend([(0.0, float(active_threshold))] * n)
    bounds.extend([(0.0, None)] * n)

    res = linprog(
        c,
        A_ub=A_ub,
        b_ub=b_ub,
        A_eq=A_eq,
        b_eq=b_eq,
        bounds=bounds,
        method="highs",
    )
    if not res.success or res.x is None:
        return w_prev.copy(), False
    w_opt = np.clip(res.x[:n], lb, ub)
    return w_opt, True


def optimize_index_enhancement_weights(
    alpha: np.ndarray,
    w_bench: np.ndarray,
    w_prev: np.ndarray | None = None,
    *,
    industries: np.ndarray | None = None,
    z_mcap: np.ndarray | None = None,
    suspended: np.ndarray | None = None,
    limit_up: np.ndarray | None = None,
    limit_down: np.ndarray | None = None,
    config: IndexEnhancementConfig | None = None,
) -> tuple[np.ndarray, str]:
    """求解带行业中性、市值暴露、个股偏离上限、分段跟踪误差惩罚、换手上限与停牌/涨跌停掩码的指增权重。"""
    cfg = config or IndexEnhancementConfig()
    n = len(alpha)
    if n == 0:
        return np.empty(0, dtype=np.float64), "optimal"

    alpha_f = np.nan_to_num(np.asarray(alpha, dtype=np.float64), nan=0.0)
    wb = np.asarray(w_bench, dtype=np.float64)
    wp = (
        np.zeros(n, dtype=np.float64)
        if w_prev is None
        else np.asarray(w_prev, dtype=np.float64)
    )

    lb = np.maximum(0.0, wb - cfg.max_active_weight)
    ub = np.minimum(cfg.max_weight, wb + cfg.max_active_weight)
    if suspended is not None:
        susp = np.asarray(suspended, dtype=bool)
        lb = np.where(susp, wp, lb)
        ub = np.where(susp, wp, ub)
    if limit_up is not None:
        lup = np.asarray(limit_up, dtype=bool)
        ub = np.where(lup, np.minimum(ub, wp), ub)
    if limit_down is not None:
        ldn = np.asarray(limit_down, dtype=bool)
        lb = np.where(ldn, np.maximum(lb, wp), lb)
    ub = np.maximum(ub, lb)

    eff_turnover: float | None = cfg.max_turnover if np.sum(wp) > 1e-6 else None

    attempts = [
        ("optimal", cfg.max_industry_dev, cfg.max_mcap_dev, eff_turnover),
    ]
    if cfg.allow_relaxation:
        attempts.extend(
            [
                ("relaxed_turnover", cfg.max_industry_dev, cfg.max_mcap_dev, None),
                ("relaxed_constraints", None, None, None),
            ]
        )
    for status, ind_dev, mcap_dev, turn_cap in attempts:
        w_opt, ok = _solve_lp(
            alpha_f,
            wb,
            wp,
            industries,
            z_mcap,
            lb,
            ub,
            max_industry_dev=ind_dev,
            max_mcap_dev=mcap_dev,
            max_turnover=turn_cap,
            turnover_penalty=cfg.turnover_penalty,
            active_threshold=cfg.active_threshold,
            active_penalty_low=cfg.active_penalty_low,
            active_penalty_high=cfg.active_penalty_high,
            target_total_weight=cfg.target_total_weight,
        )
        if ok:
            return w_opt, status

    logger.warning(
        "Index enhancement optimization infeasible (allow_relaxation=%s); retaining previous positions.",
        cfg.allow_relaxation,
    )
    return wp.copy(), "infeasible_retained_prev"
