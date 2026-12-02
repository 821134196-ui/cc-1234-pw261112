# cpu_coord — Pod CPU 保底协调器

一个 Pod 内多个容器**共用 CPU 上限、各自保留保底（guaranteed floor）**的协调器原型：
按任务阶段（短突发 / 长稳态）调整线程池，实现「短任务借用空闲额度、借用额度绑定
线程生命周期、配额调小时区分立即压缩与排空等待、输出生效配额与机器可读阻塞原因」，
并在同一条确定性 trace 上量化对比 **缩线程** 与 **拒绝新任务** 两种反应对两类流量的
影响。

- 纯 Python 3.11 标准库，无第三方依赖（测试用 `unittest`）。
- 全部 CPU 额度以**整数毫核（mCPU，1000m = 1 核）**记账。
- 结论与数据见 [`REPORT.md`](REPORT.md)（由 `python3 run_demo.py` 重新生成）。

## 快速运行

```bash
python3 run_tests.py     # 26 个单元/集成测试（约 0.2s）
python3 run_demo.py      # 两个精确数字走查 + 三策略对比 + 生成 REPORT.md / output/
```

`run_demo.py` 会生成：

- `REPORT.md` — 中文对比报告（需求映射、不变量、阻塞码目录、指标表、分析与建议）；
- `output/results.json` — 完整结构化结果（配置、trace 统计、走查、三策略 summary、
  快照、调额决策、阻塞计数）；
- `output/series_<policy>.csv` — 逐 tick 记账/并发序列；
- `output/tasks_<policy>.csv` — 逐任务生命周期记录。

## 核心不变量

```
committed   = Σ 容器保底 + Σ 活跃贷款
ledger_free = cap - floor_total - loan_total
overcommit  = max(0, committed - cap)      # 允许为正：排空窗口的诚实状态
```

1. **贷款绑定线程，不绑定任务**。每个借额 worker 线程创建时按全局唯一 `thread_id`
   开立一笔 `Loan`（金额 = `share_mcpu`）；只有线程退出钩子
   （模拟 worker 的 `_kill` → `on_worker_exit`，或真实线程 `finally` 中的
   `notify_thread_exited(ident)`）才释放。短任务跑完而线程仍 IDLE 存活时，额度继续
   被占用。
2. **线程未退出，借额不得算作他人保底**。`ledger.try_increase_floor` 两阶段判定：
   - 新保底总额即使不含贷款也超 cap → `FLOOR_HEADROOM_INSUFFICIENT`；
   - 否则若与在途贷款相加超 cap → `LOAN_ENCUMBERED`，
     `details.encumbering_loans` 给出所有占额存活线程 id。
3. **调额收缩分级**：`SimPool.resize_to(target)` 先退役非标记的空闲超额 worker
   （借额优先），再把忙超额 worker 标记 `retire_after_task`，在其当前任务完成时才
   退出；动作带 `immediate_retired / deferred / immediate_floor / deferred_floor`
   与 `SHRINK_IMMEDIATE` / `SHRINK_DRAIN_PENDING`（含 `eta_ticks`）。
4. **保底线程保护**：移除顺序永远借额优先；`floor_removal_budget =
   max(0, floor_alive - min_workers)` 兜底，规划目标钳制 `≥ min_workers`。测试逐
   tick 校验「每个活跃贷款都有一个存活 loan worker 对应，且每个池保底线程数 ≥
   min_workers」。
5. **同一 trace、同一调额点**：三策略使用同一份种子 trace 与同一个协调器拓扑，
   策略只在 `cut_at` 之后分叉，因此差异只来自反应方式。

## 两种反应策略

| 策略 | 调额后行为 | 新任务 | 贷款/线程 | 收敛 |
| --- | --- | --- | --- | --- |
| `SHRINK_THREADS` | 规划目标并 `resize_to`：空闲立即退、忙的标记排空 | 有 worker 就跑，否则入队（有界队列） | 随线程退出逐笔释放 | 记账在排空完成后收敛 |
| `REJECT_NEW` | 不碰线程，按新配额设每池并发预算 `budgets` | 预算闸门先于取线程：`running >= budget` → `QUOTA_BUDGET_EXHAUSTED`；预算有余但无空闲保留线程 → `ADMISSION_REJECTED` | 线程永不退出，贷款长期挂账 | 不收敛，持续 `cap_transient_overcommit` |
| `NONE` | 只改 cap/计划，不反应（基线） | 照常准入/排队/弹性回收 | 沿用调额前行为 | — |

## API 速览

```python
from cpu_coord import (
    PodCoordinator, ReactionPolicy, TaskRecord, TaskSpec,
    generate_trace, SimConfig, compare_policies,
)

# 1) 拓扑：Pod 8000m（8 核），api/batch 各 1500m 保底
coord = PodCoordinator(cap_mcpu=8000, policy=ReactionPolicy.SHRINK_THREADS)
coord.register_container("api", floor_mcpu=1500)
coord.register_container("batch", floor_mcpu=1500)
coord.register_pool("api", "api.short", "short_burst", "elastic_immediate",
                    min_workers=3, max_workers=14, share_mcpu=500, idle_timeout=6)
coord.register_pool("batch", "batch.long", "long_steady", "drain_only",
                    min_workers=3, max_workers=8, share_mcpu=500, idle_timeout=None)

# 2) 准入（返回 AdmissionResult；status 为 running/queued/rejected）
rec = TaskRecord(TaskSpec("S00001", "short", arrival=0, duration=3),
                 "api", "api.short")
result = coord.admit(rec, now=1)

# 3) 调额 8000 -> 5000：得到 QuotaDecision（targets/actions/blocks）
decision = coord.apply_quota_change(5000, now=200)
print(decision.targets)                 # {'api.short': 5, 'batch.long': 5}
for action in decision.actions:
    print(action.pool_id, action.immediate_retired, action.deferred,
          [b.code.value for b in action.blocks])

# 4) 生效配额与阻塞原因（可 JSON 序列化）
snap = coord.snapshot(now=212)
for c in snap.containers:
    print(c.container, c.floor_effective_mcpu, c.loan_held_mcpu,
          c.effective_quota_mcpu)      # 生效配额 = 有效保底 + 线程绑定贷款
print([b.code.value for b in snap.active_blocks])

# 5) 贷款生命周期闸门：存活借额线程会挡住他人保底增配
outcome = coord.request_floor_increase("batch", 3000, now=201)
# outcome.ok is False; outcome.block.code == BlockCode.LOAN_ENCUMBERED

# 6) 确定性三策略对比（默认规范场景）
report = compare_policies()             # 内部生成默认 SimConfig 的种子 trace
summary = report["shrink"].to_summary()
```

真实线程适配器（把同一契约接到 `threading.Thread`）：

```python
import threading
from cpu_coord import PodCoordinator, ReactionPolicy
from cpu_coord.real_pool import BorrowedThread

coord = PodCoordinator(cap_mcpu=8000, policy=ReactionPolicy.SHRINK_THREADS)
coord.register_container("web", floor_mcpu=2000)
coord.register_container("etl", floor_mcpu=2000)

release = threading.Event()
bt = BorrowedThread(coord, "web", "web.short", amount_mcpu=3000,
                    target=lambda: release.wait(timeout=10))
bt.start()
bt.started.wait()            # 贷款已按线程 ident 入账
# 此时 request_floor_increase("etl", 3000) -> LOAN_ENCUMBERED
release.set(); bt.join()     # 线程 finally 调用 notify_thread_exited -> 贷款释放
```

完整可运行示例见 `run_demo.py` 与 `cpu_coord/scenarios.py` 的两个走查。

## 实验结论（默认种子场景，摘要）

Trace：1367 个任务（短 1266 / 长 101，seed `20261202`），t=200 调额
8000→5000 mCPU，保底各 1500m，每 worker 500m；调额目标两池均为 5。

| 策略 | 短流（完成/拒绝，延迟均值/P95，等待均值） | 长流（完成/拒绝，延迟均值/P95，等待均值） | 记账收敛 | 期末贷款 |
| --- | --- | --- | --- | --- |
| 基线（cap 不变） | 1266/0，2.68/4，0.12 | 101/0，41.71/60，2.33 | t=200 | 2500 |
| 缩线程 | 1266/0，9.21/37.75，6.65（285 个等待>10） | 101/0，94.75/179，55.37（62 个>10） | t=212 | 2000 |
| 拒新 | 1045/221（17.46%），2.65/4，0.05 | 73/28（27.72%），39.23/57.8，0.48 | 永不收敛 | 5000 |

解读与混合策略建议见 [`REPORT.md`](REPORT.md) 第 6–7 节。一句话：**缩线程把拥塞
变成可观测、可排空的排队并让配额快速回归；拒新保住接纳任务的延迟，却把压力变成
拒绝、且因线程不退出使贷款长期挂账、生效配额失真**。生产中建议以缩线程为默认，
长任务池给排空宽限 + 有界队列，入口拒新/降级仅作最后防线并配套重试与额度预告。

## 代码结构

```
cpu_coord/
  model.py        # 枚举与数据类：Block/BlockCode、Loan、Worker、TaskRecord、
                  #   ResizeAction、QuotaDecision、PoolView、ContainerView、PodSnapshot
  ledger.py       # QuotaLedger：整数 mCPU 恒等式、保底注册/降级、线程绑定贷款、
                  #   保底增配两阶段闸门
  pools.py        # SimPool：worker 状态机、准入/队列/派发、tick 推进、
                  #   funding-aware resize（立即/排空）、空闲超时回收、视图
  coordinator.py  # PodCoordinator：容器/池注册、公平规划、调额反应、准入策略、
                  #   线程退出钩子、快照
  trace.py        # SimConfig 与固定种子两类流量 trace
  simulate.py     # 虚拟时钟回放（观察期 + drain 期）、百分位统计、三策略对比
  real_pool.py    # BorrowedThread：真实 threading.Thread 的贷款生命周期适配器
  scenarios.py    # 两个精确数字规范走查（可直接运行）
  report.py       # results.json / CSV / REPORT.md 生成
tests/            # test_ledger / test_shrink / test_coordinator /
                  # test_simulation / test_real_thread / test_scenarios（26 例）
run_tests.py      # 测试入口（unittest discover）
run_demo.py       # 演示 + 报告产物入口
```

## 设计边界（与生产落地的映射）

- 模拟用虚拟 tick 保证可复现；`SimPool` 的状态机与真实 `ThreadPoolExecutor` +
  工作线程一一对应，`real_pool.BorrowedThread` 已演示同一账本契约接到真实
  `threading.Thread`（生产中可把 `notify_thread_exited` 挂到 worker 的
  `finally` / 线程池关闭钩子）。
- mCPU 份额对应 cgroup `cpu.cfs_quota_us / cpu.cfs_period_us` 或 Kubernetes
  `resources.limits.cpu`；保底对应 `requests` 与 Pod 内容器配额分配。
- 调度粒度目前是「每 worker 一份 `share_mcpu`」的整数槽位；更细的连续配额可在
  `QuotaLedger` 之上扩展，生命周期与阻塞语义不变。
- 报告数字依赖固定种子与默认 `SimConfig`；修改参数后重新运行 `python3 run_demo.py`
  即可得到同结构的新报告与 JSON。
