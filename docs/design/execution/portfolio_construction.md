# portfolio_construction

> 域：execution · 对应代码 [execution/portfolio_construction.py](../../../execution/portfolio_construction.py)

## 职责与边界

Signal → Portfolio 的**约束满足层**：接受策略产出的连续目标权重，做约束裁剪 + 手数取整，产出整数手数的 `TargetPortfolio`。

**权重分配（等权 / score 加权 / 风险平价 / 均值-方差四法）发生在策略内部**（scores → weights），本模块**不求最优、只做约束满足**。信号链三层拆分：

![信号 → 目标组合 → 交易订单三层换算流](../.diagrams/11-portfolio-order-dataflow.png)

> [打开 Archify 交互图](../.diagrams/11-portfolio-order-dataflow.html)

时序策略无此层：`SignalData` 直接转 Order（逐票决策，无组合级约束）。CTA 组合约束（如总保证金上限）将来再做简化版。

## 接口签名

```python
@dataclass
class PortfolioConstraints:          # 可变配置对象
    max_weight: float = 0.10         # 单票权重上限
    min_weight: float = 0.0
    max_turnover: float | None = None    # 换手率上限, turnover = sum(|Δw|)/2
    max_industry_weight: float | None = None
    max_total_weight: float = 0.95   # 留 5% 现金缓冲
    min_cash: float = 0.0
    lot_size: int = 100              # 手数硬约束（优化后执行）
    min_trade_value: float = 5000.0

@dataclass(frozen=True)
class TargetPosition:
    ticker: str
    target_weight: float        # 主单位（优化空间）
    target_quantity: int        # 执行单位（整数手）
    target_notional: float      # 风控/报告用
    ref_price: float            # T 日收盘价，仅用于权重↔股数换算
    side: str                   # "LONG" / "FLAT"

@dataclass(frozen=True)
class TargetPortfolio:
    strategy_id: str
    trade_date: date            # 信号日 T
    exec_date: date             # 执行日 T+1
    create_time: datetime
    positions: dict[str, TargetPosition]
    total_weight: float; num_holdings: int
    cash_weight: float; estimated_turnover: float
    solver_status: str          # "optimal" / "suboptimal" / "infeasible"
    constraints_applied: list[str]
    pre_opt_weights: dict[str, float] | None   # 取整前权重（调试/偏离分析）

class PortfolioOptimizer:
    def solve(self, raw_weights: dict[str, float],
              current_positions: dict[str, Position], account: Account,
              constraints: PortfolioConstraints, prices: dict[str, float],
              industry_map: dict[str, str] | None = None) -> TargetPortfolio: ...
```

换算链：`raw_quantity = w × total_asset / ref_price` → `target_quantity = floor_to_lot(raw_quantity, 100)` → 反算 `actual_weight`。`TargetPortfolio` 存取整后量，`pre_opt_weights` 存取整前。

## 关键决策

| 决策 | 否决项 | 一句话理由 |
|---|---|---|
| 纯 numpy 裁剪两步走 | cvxpy / scipy.optimize | 策略已给目标权重，约束全是 box+线性，不需要二次规划 |
| 约束权威 = `PortfolioConstraints`（solve 入参） | `CrossSignal.max_weight`/`turnover_limit` 字段 | 信号不携带约束——两字段废弃 |
| 手数取整放本模块 | 留在 `cs_portfolio_sim.rebalance()` | rebalance 只做差额→逐笔 |
| 取整做法 1+3（floor 取整+现金缓冲+门槛过滤） | 做法 2 整数规划 ILP | 小组合收益有限，与「不用 cvxpy」一致 |
| 权重为主单位，股数为执行单位 | 只存一种单位 | 优化在权重空间，执行要整数手，三单位共存于 TargetPosition |
| T 日收盘产出 / T+1 执行 | T 日收盘价直接执行 | 防前视 |

## 实现要点

详见 [execution/portfolio_construction.py](../../../execution/portfolio_construction.py)

核心约定:
- solve()两步:约束裁剪(clip weight→clip industry→归一 →  clip turnover) → 手数取整(floor_to_lot + min_trade_value过滤)
- pre_opt_weights记录取整前的连续权重,用于偏离分析
- TargetPortfolio存取整后量,三单位(weight/quantity/notional)共存于TargetPosition
- 时序策略(CTA)无此层,Signal直接转Order

## P09 约束无解保护、取整复核与归因对账（`execution/index_enhancement.py` & `execution/order_generation.py` & `ops/reporting.py`）

- **约束无解不静默放宽**：`IndexEnhancementConfig.allow_relaxation` 默认 `False`；当行业、市值或换手约束联合无解时记录告警并保留前值 `infeasible_retained_prev`，停牌仓位锁定，涨停禁买可卖、跌停禁卖可买严格分离。
- **手数取整与可交易性复核**：`generate_orders(..., recheck_cash=True)` 默认以 `confirmed_cash_only=True` 接入 `round_to_lots_and_recheck_cash`（默认保持 `recheck_cash=False` 以兼容 `SimBroker` 内部资金拒单测试与 ETF 黄金样本），实际读取 `bars / asof` 核验停牌、`volume <= 0`、涨停禁买、跌停禁卖、T+1 锁仓与订单状态；校验卖单 `filled_shares` 与 `cumulative_filled_shares` 不超过提交委托数量与可卖持仓（预算计算前先按唯一成交标识——`fill_id/exec_id` 与无冲突累计里程碑 `("cum", oid, cum_val)` 双向并行解析，桥接回报同时命中两条已有互补记录时合并并重定向等价类索引——对同一成交所有事实字段 `ticker/order_id/fill_id/exec_id/shares/limit_price/filled_shares/fill_price/cumulative_filled_shares/sellable_at_submit/fee/commission` 执行对称缺失值补齐与冲突拒绝，统一规范化 `fee`/`commission` 别名且真实费用优先，结算状态 `already_settled` 单调取或、已结算优先且顺序无关；随后分三阶段独立执行——先按 `order_id` 分组规范化增量与仅累计（`cumulative_filled_shares`）回报：仅累计里程碑按升序可靠还原增量并扣减**仅待结算**持仓占用，且不伪造 `filled_shares` 以保留 Y02 资金确认保护；混用仅增量与仅累计回报、重复/回退累计值、非有限/负值或非单调结算状态均直接抛 `ValueError` 拒绝；订单级 `sellable_at_submit` 仅校验所属订单自身成交（同订单出现冲突快照时抛 `ValueError`，不同订单独立快照绝不互相累加比较），批次共享 `submission_sellable` 仅对未携带订单级快照的历史成交执行跨订单汇总校验，且两者均绝不提高新增卖单可卖额度；所有待结算成交始终按标的汇总校验 `unsettled <= sellable_now` 并扣减当前可卖额度；再严格按剩余当前可卖额度审批新增卖单，最后核算现金预算），超限时直接抛出 `ValueError` 拒绝使用该回报资金，绝不静默改写成交事实；持仓占用与资金核算共享规范化后的成交增量（`confirmed_cash_only=False` 下严禁回退至原始委托 `shares`；`confirmed_cash_only=True` 仍保留 Y02 对缺失明确 `filled_shares`/`fill_price` 的资金保护）；缺失提交快照的混合结算场景仅将未结算增量与当前 `sellable_now` 校验，累计历史总量按 `submitted_shares` 与 `sellable_now + order_settled_filled` 校验；部分成交卖出严格按 `filled_shares × fill_price - real_fee` 计算回笼，已结算（`already_settled=True`）卖单不重复计入现金。`CrossSectionalBacktest.run(..., recheck_cash=True)` 提供两阶段约束组合执行入口：`计划订单 → 可卖复核 → 卖出执行 → 读取实际已结算现金 → 按执行阶段实际撮合价（`execution_price`，保留原始 `limit_price` 可追溯性；显式 `strict_limit=True` 时遵守限价可成交性）与 Broker 生效 `FeeModel` 重新复核买单 → 提交买入 → 账户结算`。
- **归因与 P05 对账**：正式报告入口 `write_attribution_report` 在传入 `nav / benchmark_nav` 时通过 `build_daily_attribution_records` 从真实持仓、成交、费用、收盘价与 P05 `CorporateAction`（直接支持对象或其规范化字典，经 `resolve_effective_corporate_actions` 按 `action_id` 幂等去重，无需额外 `kind` 字段）独立构造每日损益记录（严禁用 NAV 差额反推）：拆股持仓收益严格按 `Q_preopen * close_t - Q_prev * close_{t-1}` 计算，现金分红按登记日（`record_date`）收盘持仓在除息日（`ex_date`）一次性确认权益且派息日（`payout_date`）不重复计入；并默认以 `raise_on_mismatch=True` 接入 `reconcile_attribution_with_nav`，后者在 `dropna` 前严格拒绝原始 `nav / benchmark_nav` 的缺失、`NaN / Inf` 与重复日期，逐账户交易日核对独立 `daily_records`（拒绝重复日期、缺失记录与非有限值）或 `gross_pnl - total_fees`。
