# Pod CPU 保底协调器：阶段化线程池伸缩与「缩线程 vs 拒新」对比报告

> 全部数字由 `python3 run_demo.py` 基于固定种子 trace 重新计算生成；单位：CPU 为整数毫核（mCPU，1000m = 1 核），时间为虚拟 tick。代码仅使用 Python 3.11 标准库。

## 0. 结论摘要

- **核心不变量已实现并被测试锁定**：借额线程的贷款按 **OS/模拟线程 id 绑定到线程生命周期**——短任务结束、线程仍空闲存活时贷款不释放，该份额不会被记作另一容器的保底；只有线程退出钩子才释放（见场景 R 与 `tests/test_real_thread.py` 真实线程测试）。
- **配额下调的两类池被显式区分**：短任务弹性池的空闲借额线程**当场退出**（`shrink_immediate`，贷款同步释放）；长任务排空池的忙线程被标记 `retire_after_task`，任务结束后才退出（`shrink_drain_pending`，携带 ETA），排空窗口内账本如实呈现 `cap_transient_overcommit`。
- **两种反应的代价落点不同**（同一 trace、同一调额点 t=200，上限 8000→5000 mCPU）：
  - **缩线程**：两类任务 **0 拒绝、全部完成**；代价是排队——短任务平均延迟 9.21 tick（基线 2.68），长任务平均等待 55.37 tick、62 个长任务等待 >10 tick；账本在 t=212 收敛到新上限，期末贷款 2000 mCPU。
  - **拒新**：已接纳任务保持低延迟（短任务均值 2.65 tick、长任务均值 39.23 tick），但短流拒绝 221 个（17.46%）、长流拒绝 28 个（27.72%，相对比例更高）；所有保留线程不退出，期末贷款仍有 5000 mCPU，账本**始终未收敛**，持续报 `cap_transient_overcommit`（421 个时点，最大超承诺 3000 mCPU）。

**建议**：以缩线程为默认反应（保住准入任务、配额快速收敛、阻塞可观测），对长任务池保留排空宽限并配合有界队列与背压；在入口叠加「拒新/降级」作为最后防线，但拒新必须带容量预告与重试/降级路径，且应在线程真正退出后再释放额度——单纯拒新而不缩线程，会让借额长期挂账，使生效配额与阻塞原因长期失真。详见第 6 节分析。

## 1. 需求 → 实现 → 验证 映射

| 需求（原题） | 实现位置 | 验证 |
| --- | --- | --- |
| 一个 Pod 下多容器共用 CPU 上限，各自留足保底；整数毫核记账 | `cpu_coord/ledger.py` `QuotaLedger`；`model.py` 整数 mCPU | `tests/test_ledger.py`（恒等式/降级/超承诺） |
| 协调器按任务阶段调整线程池（短突发 / 长稳态两类） | `coordinator.py` `PodCoordinator.plan_targets/apply_quota_change`；`pools.py` `SimPool`；`trace.py` 两类 trace | `tests/test_coordinator.py`、`tests/test_simulation.py` |
| 短任务可借空闲额度；借额绑定线程退出前不得算作他人保底 | 贷款以 `thread_id` 为键，仅 `release_thread`/线程退出钩子释放；`real_pool.BorrowedThread` 接真实线程 | `scenarios.rule_two_loan_pinning`、`tests/test_real_thread.py`、`tests/test_ledger.py::test_floor_increase_blocked...` |
| 配额调小时区分能立即压缩与只能等任务结束的池 | `SimPool.resize_to` 空闲立即退役 / 忙线程标记排空；`PoolView.compressibility` + ETA | `tests/test_shrink.py`（立即/排空/混合/幂等/保底保护）、`scenarios.cut_classification` |
| 提供生效配额与阻塞原因 | `PodSnapshot`（容器 `effective_quota_mcpu`=有效保底+在途贷款、池视图、去重 `Block`）；`BlockCode` 稳定码表 | `test_snapshot_is_json_serializable`；`output/results.json` |
| 比较缩线程与拒绝新任务对两类流量的影响 | `simulate.compare_policies` 同一 trace 三策略回放；`report.py` 指标与本报告 | `tests/test_simulation.py::test_policy_contrast_direction`；`python3 run_demo.py` |

## 2. 记账模型与关键不变量

账本以整数 mCPU 维护（`QuotaLedger`）：

```
committed   = Σ 容器保底 floor_total + Σ 活跃贷款 loan_total
ledger_free = cap_mcpu - floor_total - loan_total
overcommit  = max(0, committed - cap_mcpu)   # 允许为正：排空窗口的诚实状态
```

贷款（`Loan`）在**借额 worker 线程创建时**按全局唯一 `thread_id` 开立，金额等于该线程的 `share_mcpu`；释放路径只有两条：

1. 模拟 worker 死亡：`SimPool._kill` → 协调器 `_on_worker_exit` → `ledger.release_thread(thread_id)`（空闲立即退役或忙线程任务完成后退出，都走同一钩子）；
2. 真实线程：`BorrowedThread._run` 的 `finally` 调用 `coord.notify_thread_exited(ident)`。

因此「短任务执行完毕」只把 worker 从 RUNNING 切回 IDLE，**不触碰贷款**。保底增配 `try_increase_floor` 分两阶段判定：新保底总额即使不含贷款也超过 cap → `FLOOR_HEADROOM_INSUFFICIENT`；否则若与在途贷款相加超 cap → `LOAN_ENCUMBERED`，`details.encumbering_loans` 列出所有占额存活线程 id——这正是题目第二条的机器可执行表达。

调额到低于保底之和时，保底按最大余数法比例降级并报 `FLOOR_OVERSUBSCRIBED`；规划目标始终 `≥ min_workers`，缩线程的移除顺序为「借额线程优先于保底线程」，并有 `floor_removal_budget = max(0, floor_alive - min_workers)` 兜底，所以正常调额下保底线程数不会低于 `min_workers`（测试逐 tick 校验）。

## 3. 协调器：规划、分级收缩与两种反应

**规划（`plan_targets`）**：容器保底按池的 `floor_weight`（实验中两池等权）分配，保底 worker 数 = `floor_budget // share_mcpu`；剩余额度按各池**声明权重公平分配**为借额槽位（不按瞬时需求，避免调额瞬间空闲的池被饿死），目标钳制在 `[min_workers, max_workers]`。

**配额变更（`apply_quota_change`）**在调额 tick 先于任务推进执行，保证三种策略看到完全相同的调额前状态：

- `SHRINK_THREADS`：把目标设为每池存活上限 `ceilings`，对每个池调用 `resize_to`。超额部分先处理**非标记空闲 worker**（借额优先、空闲最久优先），当场 `_kill` 并同步释放贷款；仍不足的超额再从**忙 worker** 中选择（借额优先、剩余任务最短优先以最小化排空 ETA），置 `retire_after_task`，任务完成的 `advance` 中才退出。重复调用幂等。
- `REJECT_NEW`：不触碰线程集合，把目标设为每池 `budgets`（并发 running 上限）。准入时**预算闸门先于**取用空闲线程：`running >= budget` 即 `QUOTA_BUDGET_EXHAUSTED`；预算有余但无空闲保留线程则 `ADMISSION_REJECTED`；该策略绝不增长池。调额前已入队的任务仍由 `dispatch_queued` 正常排空（它们在调额前已被接纳）。
- `NONE`：只更新 cap 与计划，不设闸门、不收缩，作为同 trace 基线。

**观测**：`snapshot()` 给出 Pod 级 cap/保底合计/贷款合计/committed/ledger_free/overcommit/converged，每个容器的 `effective_quota_mcpu = floor_effective + 本容器活跃贷款`，每个池的 alive/idle/running/queued/pending_exit/target/loan_mcpu/drain_eta 与压缩性 `immediate|drain|mixed|stable`，以及去重后的活跃 `Block` 列表和累计 `block_counts`；整个快照可直接 `json.dumps`。

## 4. 机器可读阻塞原因码目录

| code | 层 | 含义 |
| --- | --- | --- |
| `queued` | 准入 | 任务已进入池队列，等待空闲 worker |
| `queue_full` | 准入 | 池队列达到 queue_max，任务被拒绝 |
| `no_free_quota` | 记账 | 账本无足够空闲额度开设新的线程贷款 |
| `quota_budget_exhausted` | 拒绝策略 | REJECT_NEW 下池内 running 数已达新配额预算，新任务被拒绝 |
| `admission_rejected` | 拒绝策略 | 预算尚有余额但没有空闲保留线程，且该策略不增长池 |
| `reject_policy_armed` | 配额变更 | 配额下调后 REJECT_NEW 已按目标 worker 数武装每池预算（决策通告） |
| `floor_headroom_insufficient` | 保底 | 即使不考虑在途贷款，新保底总额也超过 Pod 上限 |
| `loan_encumbered` | 保底 | 保底增配被存活借额线程的贷款占用阻塞，明细列出线程 id |
| `floor_oversubscribed` | 保底 | 配置保底之和超过新上限，按最大余数法比例降级 |
| `shrink_immediate` | 缩线程 | 空闲（优先借额）线程已当场退出，贷款同步释放 |
| `shrink_drain_pending` | 缩线程 | 忙线程被标记 retire_after_task，需等当前任务结束后退出，附 ETA |
| `cap_transient_overcommit` | 全局 | 已承诺额度（保底+在途贷款）瞬时超过新上限，处于排空窗口 |
| `invalid_quota` | 配置 | 非法配额（如负数/非正额度） |
| `unknown_container` | 配置 | 引用了未注册的容器 |
| `unknown_pool` | 配置 | 任务引用了未注册的线程池 |

## 5. 确定性实验与规范场景

### 5.1 实验配置（默认 `SimConfig`）

| 参数 | 取值 | 说明 |
| --- | --- | --- |
| 随机种子 | 20261202 | trace 与策略运行均确定性 |
| 观测区间 horizon | 0..620 tick | 之后进入 drain 阶段直到全部终态 |
| 调额点 cut_at | 200 | cap 8000 → 5000 mCPU |
| Pod 上限 | 8000 → 5000 mCPU | 8 核 → 5 核 |
| 容器保底 | api=1500m, batch=1500m | 合计 3000m |
| 线程份额 share | short=500m, long=500m | 每 worker 0.5 核 |
| worker 上下限 | api.short [3,14]；batch.long [3,8] | 下限恰由保底/份额 seed |
| 短任务到达 | Poisson λ=2.0/tick | 时长 1..4 tick；空闲 6 tick 回收借额线程 |
| 长任务到达 | Poisson λ=0.16/tick | 时长 20..60 tick；空闲线程不超时回收 |
| 队列上限 | 200000 | 虚拟队列（实验中未触顶） |

### 5.2 Trace 统计（三策略共用同一条）

| 流量 | 任务数 | 到达区间 | 时长范围(tick) | 平均时长 |
| --- | --- | --- | --- | --- |
| 短任务 short | 1266 | 0..619 | 1..4 | 2.56 |
| 长任务 long | 101 | 3..601 | 20..60 | 39.39 |
| 合计 | 1367 | 0..619 | — | — |

**确定性校验**：shrink 从头重放两次，逐 tick 序列 MD5 均为 `2059938665973bfbb361ad7a96f2c31f`（两次一致 = **True**，序列长度 815 / 815）。完整序列见 `output/series_shrink.csv`。

### 5.3 规范场景走查（精确数字级不变量）

#### 规则二：借用额度绑定线程生命周期，线程退出前不得算作他人保底

| 检查项 | 结果 | 关键证据（完整明细见 output/results.json） |
| --- | --- | --- |
| 任务结束但贷款未释放（线程仍存活） | ✅ 通过 | loan_total=3000 mCPU |
| 保底增配被 LOAN_ENCUMBERED 拒绝 | ✅ 通过 | cannot count 3000 mCPU as the floor of container 'etl' yet: 3000 mCPU is still pinned by live borrowing threads; it is releasable only when those threads exit |
| 阻塞原因明细携带持有额度的存活线程 | ✅ 通过 | {'container': 'etl', 'delta_mcpu': 3000, 'headroom_after_loans_mcpu': 1000, 'loan_total_mcpu': 3000, 'encumbering_loans': [{'loan_id': 'loan-00001', 'container': 'web', 'pool_id': 'web.short', 'thread_id': 3, 'amount_mc… |
| 立即压缩退出的全部是借额线程，保底线程未受影响 | ✅ 通过 | action={'pool_id': 'web.short', 'requested_target': 2, 'before_alive': 5, 'immediate_retired': 3, 'deferred': 0, 'deferred_worker_ids': [], 'immediate_worker_ids': [3, 4, 5], 'immediate_floor': 0, 'deferred_floor': 0, '… |
| 线程退出后保底增配成功且不超过 Pod 上限 | ✅ 通过 | floors={'web': 2000, 'etl': 5000} |

#### 规则三：配额调小——立即压缩的短任务池 vs 只能排空的长任务池

| 检查项 | 结果 | 关键证据（完整明细见 output/results.json） |
| --- | --- | --- |
| 短任务池被立即压缩：2 个空闲借额线程当场退出 | ✅ 通过 | {'pool_id': 'web.short', 'requested_target': 2, 'before_alive': 4, 'immediate_retired': 2, 'deferred': 0, 'deferred_worker_ids': [], 'immediate_worker_ids': [3, 4], 'immediate_floor': 0, 'deferred_floor': 0, 'blocks': [… |
| 长任务池只能排空：2 个忙借额线程被标记，阻塞原因为 DRAIN_PENDING | ✅ 通过 | {'pool_id': 'etl.long', 'requested_target': 2, 'before_alive': 4, 'immediate_retired': 0, 'deferred': 2, 'deferred_worker_ids': [3, 4], 'immediate_worker_ids': [], 'immediate_floor': 0, 'deferred_floor': 0, 'blocks': [{… |
| 调额后存在瞬时超承诺并给出 CAP_TRANSIENT_OVERCOMMIT 原因 | ✅ 通过 | overcommit=2000, codes=['cap_transient_overcommit', 'shrink_immediate', 'shrink_drain_pending'] |
| 保底线程在两个池中都未被压缩 | ✅ 通过 | pools=[{'pool_id': 'web.short', 'container': 'web', 'phase': 'short_burst', 'kind': 'elastic_immediate', 'min_workers': 2, 'max_workers': 10, 'share_mcpu': 1000, 'alive': 2, 'idle': 2, 'running': 0, 'queued': 0, 'pendin… |
| 排空完成后账本收敛（committed <= cap，无待退出线程） | ✅ 通过 | snapshot={'now': 43, 'cap_mcpu': 4000, 'floor_total_requested_mcpu': 4000, 'floor_total_effective_mcpu': 4000, 'loan_total_mcpu': 0, 'committed_mcpu': 4000, 'ledger_free_mcpu': 0, 'overcommit_mcpu': 0, 'converged': True… |

两个走查共 10 项检查：**全部通过**。

## 6. 缩线程 vs 拒新：两类流量的影响对比

### 6.1 任务级指标（按策略 × 流量类别）

| 策略 | 流量类 | 到达 | 完成 | 拒绝 | 拒绝率 | 延迟均值 | 延迟P95 | 延迟最大 | 等待均值 | 等待P95 | 等待>10tick数 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 基线：配额不变 | 短任务流 api.short | 1266 | 1266 | 0 | 0.00% | 2.68 | 4 | 8 | 0.12 | 1 | 0 |
| 基线：配额不变 | 长任务流 batch.long | 101 | 101 | 0 | 0.00% | 41.71 | 60 | 70 | 2.33 | 13 | 10 |
| 缩线程 SHRINK_THREADS | 短任务流 api.short | 1266 | 1266 | 0 | 0.00% | 9.21 | 37.75 | 47 | 6.65 | 35 | 285 |
| 缩线程 SHRINK_THREADS | 长任务流 batch.long | 101 | 101 | 0 | 0.00% | 94.75 | 179 | 213 | 55.37 | 138 | 62 |
| 拒绝新任务 REJECT_NEW | 短任务流 api.short | 1266 | 1045 | 221 | 17.46% | 2.65 | 4 | 8 | 0.05 | 0 | 0 |
| 拒绝新任务 REJECT_NEW | 长任务流 batch.long | 101 | 73 | 28 | 27.72% | 39.23 | 57.80 | 59 | 0.48 | 1.20 | 2 |

注：延迟 = 完成时刻 − 到达时刻（含排队与服务）；等待 = 启动 − 准入。拒新策略的延迟统计只覆盖**被接纳**的任务，被拒任务不计入延迟分布——这是两种反应最根本的统计口径差异：拒新把拥塞从「排队等待」转成了「直接失败」。

### 6.2 记账收敛与阻塞条件

| 策略 | 需求收敛tick* | 记账收敛tick† | 超承诺时点 | 最大超承诺(m) | 期末贷款(m) | 期末committed(m) | 期末收敛 | 期末活跃阻塞码 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 基线：配额不变 | 200 | 200 | 0 | 0 | 2500 | 5500 | 是 | （无活跃阻塞） |
| 缩线程 SHRINK_THREADS | 210 | 212 | 12 | 1500 | 2000 | 5000 | 是 | （无活跃阻塞） |
| 拒绝新任务 REJECT_NEW | 206 | — | 421 | 3000 | 5000 | 8000 | 否 | cap_transient_overcommit |

*需求收敛：cut 之后首个 `running_demand ≤ 新 cap` 的 tick；†记账收敛：首个 `committed ≤ cap 且 pending_exit=0` 的 tick（贷款全部随线程退出释放）。基线 cap 未下调，其「收敛」无调额含义。

### 6.3 调额动作与分级

| 策略 | 池 | 存活变化/预算 | 立即退役 | 标记排空 | 其中保底线程(立即/排空) | 排空ETA(tick) | 立即退役worker id | 排空标记worker id |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 缩线程 | api.short | 8 → 5 | 0 | 3 | 0/0 | 1 | — | 27,38,39 |
| 缩线程 | batch.long | 8 → 5 | 0 | 3 | 0/0 | 13 | — | 8,7,4 |
| 拒新 | api.short | 保留 8 → 预算 5 | — | — | — | — | — | — | — |
| 拒新 | batch.long | 保留 8 → 预算 5 | — | — | — | — | — | — | — |

### 6.4 累计阻塞码计数（协调器 `block_counts`）

| code | 层 | 含义 | baseline | shrink | reject |
| --- | --- | --- | --- | --- | --- |
| `no_free_quota` | 记账 | 账本无足够空闲额度开设新的线程贷款 | 71 | 23 | 23 |
| `quota_budget_exhausted` | 拒绝策略 | REJECT_NEW 下池内 running 数已达新配额预算，新任务被拒绝 | 0 | 0 | 249 |
| `reject_policy_armed` | 配额变更 | 配额下调后 REJECT_NEW 已按目标 worker 数武装每池预算（决策通告） | 0 | 0 | 2 |

## 7. 数据驱动的影响分析

### 7.1 对短任务流（api.short，突发弹性）

- **缩线程**：短任务本身时长仅 1–4 tick，池在调额时按公平规划收敛到目标 5 worker；调额瞬间若有空闲借额线程会立即退役（见 6.3），忙的少数 worker 等当前 1–4 tick 任务结束后退出。1266 个短任务**无一拒绝**，但调额后的排队使平均延迟从基线的 2.68 升至 9.21 tick、P95 达 37.75 tick，285 个任务等待超过 10 tick——代价是**延迟尾部**，不是失败。
- **拒新**：线程集保持调额前规模（8 个存活、其中 5 个借额线程），被接纳的短任务几乎即时上线程（平均延迟 2.65、等待 P95 0.0），但预算 5 个并发上限在突发期持续触发闸门：221/1266 被拒（17.46%）。短任务量大，**绝对拒绝数最高**，上游若不重试会表现为可见的请求失败/限流。

### 7.2 对长任务流（batch.long，稳态排空）

- **缩线程**：长任务时长 20–60 tick，无法中途杀线程；调额时超额的忙借额 worker 全部进入 drain（6.3 中 `shrink_drain_pending` 与 ETA；本场景被标记 worker 的剩余任务较短，ETA 分别为 api 1 / batch 13 tick），贷款在任务真正结束前一直挂账，这是 shrink 序列出现 12 个超承诺时点（峰值 1500 mCPU）、记账在 t=212（调额后 12 tick）才收敛的原因。但排空期内及调额后新到的长任务要在 5-worker 目标位上排队：平均等待 55.37 tick、P95 138.0，平均延迟 94.75、62 个长任务等待 >10 tick。**长流承担了缩线程的主要排队成本**（队列积压按长任务周期排空），不过 101 个长任务全部完成、无拒绝、无丢失。
- **拒新**：长流到达率低（101 个）但单任务占用久，调额时保留的 8 个线程中大部分仍被长任务占据，预算 5 很快触顶：28/101 个长任务被拒（**27.72%，相对拒绝率高于短流**）。被接纳的长任务因线程保暖、且调额前已入队任务优先排空，平均延迟 39.23 tick，显著优于缩线程的 94.75；但被拒的是需要稳定吞吐的长任务（批处理/推理等），对业务完成率的伤害往往大于等量短请求失败。

### 7.3 记账生命周期：两种反应最本质的差异

缩线程让「额度回收」与「线程退出」对齐：空闲借额线程立即死、忙借额线程在任务结束时死，退出钩子逐笔释放贷款，因此期末贷款仅 2000 mCPU（目标位上的保底+少量借额），快照 `converged=true`，生效配额等于新 cap 下的真实承诺。
拒新只关入口、不回收线程：线程集合与贷款永远停在调额前规模，期末贷款仍有 5000 mCPU、committed 8000 mCPU > 新 cap 5000 mCPU，`accounting_converge_tick=None`、`snapshot_converged=false`，活跃阻塞长期为 `cap_transient_overcommit`。换言之，**拒新保护了已接纳任务的延迟，却使「生效配额」这一观测值长期虚高**——若上层据此把额度改派给其他容器保底，就会违反题目第二条的生命周期约束（贷款绑定线程，线程未退出前不得算作他人保底；本协调器的 `LOAN_ENCUMBERED` 闸门正是阻止这一点）。

### 7.4 权衡总览

| 维度 | 缩线程 SHRINK_THREADS | 拒新 REJECT_NEW |
| --- | --- | --- |
| 任务不丢失 | ✅ 全部完成（短/长均 0 拒绝） | ❌ 短 221、长 28 被拒 |
| 已接纳任务延迟 | 短流尾部升高；长流等待显著 | 低且稳定（线程保暖） |
| 配额收敛速度 | 快：记账在调额后 12 tick 收敛（标记线程随任务结束退出；队列积压另需排空） | 不收敛：线程不退出，贷款持续挂账 |
| 瞬时超承诺 | 12 时点 / 峰值 1500m（排空窗口，有限） | 421 时点 / 峰值 3000m（持续） |
| 对短流量的影响 | 排队、P95 延迟上升，无失败 | 绝对拒绝数大（221），但接纳者快 |
| 对长流量的影响 | 排空等待最长（约一个任务周期），但全部完成 | 相对拒绝率最高（27.7%），伤害批处理完成率 |
| 可观测性 | 立即/排空分类 + ETA + 收敛时点 | 预算闸门原因清晰，但 overcommit 状态长期不消除 |
| 适用场景 | 默认策略：可排队、要求不丢任务、配额需快速回归 | 过载保护/最后防线：上游可重试、愿意以拒绝换延迟 |

## 8. 复现方式与产物

```bash
# 运行全部 26 个 unittest（账本/收缩/协调器/模拟不变量/真实线程/场景）
python3 run_tests.py

# 打印两个规范走查、生成 output/results.json、CSV 与本报告
python3 run_demo.py
```

生成的结构化产物：

- `output/series_baseline.csv`
- `output/tasks_baseline.csv`
- `output/series_shrink.csv`
- `output/tasks_shrink.csv`
- `output/series_reject.csv`
- `output/tasks_reject.csv`
- `output/results.json`（完整 payload：配置、trace 统计、走查、三策略 summary、快照、决策、阻塞码）
- `REPORT.md`（本文件，由 `cpu_coord/report.py` 渲染）

代码结构：

```
cpu_coord/
  model.py        # 枚举/数据类：Block、Loan、Worker、Snapshot、决策
  ledger.py       # 整数 mCPU 账本：保底、线程绑定贷款、保底增配闸门
  pools.py        # 虚拟线程池：状态机、准入/队列、分级 resize、视图
  coordinator.py  # PodCoordinator：注册、规划、调额反应、快照
  trace.py        # 固定种子两类流量 trace 与 SimConfig
  simulate.py     # 虚拟时钟回放、指标、三策略对比
  real_pool.py    # 真实 threading.Thread 适配器（同一贷款生命周期契约）
  scenarios.py     # 两个精确数字规范走查
  report.py       # 产物与本报告生成
tests/            # 26 个 unittest（含逐 tick 记账不变量与真实线程）
run_tests.py      # 测试入口
run_demo.py       # 演示 + 报告生成入口
```
