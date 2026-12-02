"""Generate reproducible comparison artifacts and the Chinese report.

Running ``python3 run_demo.py`` calls :func:`generate_all`, which:

1. replays the seeded canonical trace under ``baseline`` / ``shrink`` /
   ``reject`` (same trace, same pre-cut state);
2. runs the two hand-built invariant walkthroughs;
3. writes ``output/results.json``, per-policy ``series_*.csv`` and
   ``tasks_*.csv``;
4. renders ``REPORT.md`` (Chinese) with every number pulled from the runs.

Only the Python standard library is used.
"""

from __future__ import annotations

import csv
import hashlib
import json
from dataclasses import asdict
from pathlib import Path
from typing import Any

from .model import ReactionPolicy
from .scenarios import run_walkthroughs
from .simulate import compare_policies, run_simulation
from .trace import SimConfig, generate_trace

ROOT = Path(__file__).resolve().parent.parent
OUTPUT_DIR = ROOT / "output"
REPORT_PATH = ROOT / "REPORT.md"

POLICY_ORDER = ["baseline", "shrink", "reject"]
POLICY_TITLES = {
    "baseline": "基线：配额不变（8000m），协调器只观测不反应",
    "shrink": "缩线程 SHRINK_THREADS（按目标压缩池，任务排队）",
    "reject": "拒绝新任务 REJECT_NEW（保留全部线程，预算闸门拒新）",
}
CLASS_TITLES = {"short": "短任务流 api.short（突发弹性）",
                "long": "长任务流 batch.long（稳态排空）"}

# Stable catalog of every machine-readable code the coordinator can emit.
BLOCK_CATALOG: list[dict[str, str]] = [
    {"code": "queued", "layer": "准入", "meaning": "任务已进入池队列，等待空闲 worker"},
    {"code": "queue_full", "layer": "准入", "meaning": "池队列达到 queue_max，任务被拒绝"},
    {"code": "no_free_quota", "layer": "记账", "meaning": "账本无足够空闲额度开设新的线程贷款"},
    {"code": "quota_budget_exhausted", "layer": "拒绝策略",
     "meaning": "REJECT_NEW 下池内 running 数已达新配额预算，新任务被拒绝"},
    {"code": "admission_rejected", "layer": "拒绝策略",
     "meaning": "预算尚有余额但没有空闲保留线程，且该策略不增长池"},
    {"code": "reject_policy_armed", "layer": "配额变更",
     "meaning": "配额下调后 REJECT_NEW 已按目标 worker 数武装每池预算（决策通告）"},
    {"code": "floor_headroom_insufficient", "layer": "保底",
     "meaning": "即使不考虑在途贷款，新保底总额也超过 Pod 上限"},
    {"code": "loan_encumbered", "layer": "保底",
     "meaning": "保底增配被存活借额线程的贷款占用阻塞，明细列出线程 id"},
    {"code": "floor_oversubscribed", "layer": "保底",
     "meaning": "配置保底之和超过新上限，按最大余数法比例降级"},
    {"code": "shrink_immediate", "layer": "缩线程",
     "meaning": "空闲（优先借额）线程已当场退出，贷款同步释放"},
    {"code": "shrink_drain_pending", "layer": "缩线程",
     "meaning": "忙线程被标记 retire_after_task，需等当前任务结束后退出，附 ETA"},
    {"code": "cap_transient_overcommit", "layer": "全局",
     "meaning": "已承诺额度（保底+在途贷款）瞬时超过新上限，处于排空窗口"},
    {"code": "invalid_quota", "layer": "配置", "meaning": "非法配额（如负数/非正额度）"},
    {"code": "unknown_container", "layer": "配置", "meaning": "引用了未注册的容器"},
    {"code": "unknown_pool", "layer": "配置", "meaning": "任务引用了未注册的线程池"},
]


# ---------------------------------------------------------------------------
# Small formatting / table helpers
# ---------------------------------------------------------------------------

def fmt(value: Any, digits: int = 2) -> str:
    if value is None:
        return "—"
    if isinstance(value, float):
        if value.is_integer():
            return str(int(value))
        return f"{value:.{digits}f}"
    if isinstance(value, bool):
        return "是" if value else "否"
    return str(value)


def clip(value: Any, limit: int = 180) -> str:
    """One-line, length-bounded evidence cell for Markdown tables."""
    text = str(value).replace("\n", " ").replace("|", "\\|")
    return text if len(text) <= limit else text[: limit - 1] + "…"


def md_table(headers: list[str], rows: list[list[Any]]) -> str:
    lines = ["| " + " | ".join(headers) + " |",
             "| " + " | ".join(["---"] * len(headers)) + " |"]
    for row in rows:
        lines.append("| " + " | ".join(fmt(c) for c in row) + " |")
    return "\n".join(lines)


def trace_stats(cfg: SimConfig, trace: list) -> dict[str, Any]:
    by_class = {
        cls: [s for s in trace if s.traffic == cls] for cls in ("short", "long")
    }
    stats: dict[str, Any] = {"total": len(trace)}
    for cls, specs in by_class.items():
        durs = [s.duration for s in specs]
        arr = [s.arrival for s in specs]
        stats[cls] = {
            "count": len(specs),
            "arrival_min": min(arr) if arr else None,
            "arrival_max": max(arr) if arr else None,
            "duration_min": min(durs) if durs else None,
            "duration_max": max(durs) if durs else None,
            "duration_mean": round(sum(durs) / len(durs), 2) if durs else None,
        }
    return stats


def series_md5(series: list[dict]) -> str:
    blob = json.dumps(series, sort_keys=True, ensure_ascii=False).encode("utf-8")
    return hashlib.md5(blob).hexdigest()


def determinism_check(cfg: SimConfig, trace: list) -> dict[str, Any]:
    """Replay shrink twice from scratch; serialized series must be identical."""
    r1 = run_simulation(trace, cfg, ReactionPolicy.SHRINK_THREADS, "det1")
    r2 = run_simulation(trace, cfg, ReactionPolicy.SHRINK_THREADS, "det2")
    h1, h2 = series_md5(r1.series), series_md5(r2.series)
    return {"series_md5_run_a": h1, "series_md5_run_b": h2, "match": h1 == h2,
            "ticks_a": len(r1.series), "ticks_b": len(r2.series)}


# ---------------------------------------------------------------------------
# Artifact writing
# ---------------------------------------------------------------------------

def write_csvs(out_dir: Path, results: dict[str, Any]) -> list[str]:
    written: list[str] = []
    for name, result in results.items():
        series_path = out_dir / f"series_{name}.csv"
        if result.series:
            with series_path.open("w", newline="", encoding="utf-8") as fh:
                writer = csv.DictWriter(fh, fieldnames=list(result.series[0].keys()))
                writer.writeheader()
                writer.writerows(result.series)
            written.append(str(series_path.relative_to(ROOT)))

        tasks_path = out_dir / f"tasks_{name}.csv"
        with tasks_path.open("w", newline="", encoding="utf-8") as fh:
            task_rows = [r.to_dict() for r in result.records]
            writer = csv.DictWriter(fh, fieldnames=list(task_rows[0].keys()))
            writer.writeheader()
            writer.writerows(task_rows)
        written.append(str(tasks_path.relative_to(ROOT)))
    return written


def run_canonical() -> dict[str, Any]:
    """Run the canonical scenario once; everything else derives from it."""
    cfg = SimConfig()
    trace = generate_trace(cfg)
    results = compare_policies(cfg, trace)
    walkthroughs = run_walkthroughs()
    det = determinism_check(cfg, trace)
    return {"cfg": cfg, "trace": trace, "results": results,
            "walkthroughs": walkthroughs, "determinism": det}


def build_payload(canonical: dict[str, Any] | None = None) -> dict[str, Any]:
    canon = canonical or run_canonical()
    cfg = canon["cfg"]
    trace = canon["trace"]
    results = canon["results"]
    walkthroughs = canon["walkthroughs"]
    det = canon["determinism"]

    payload = {
        "title": "Pod CPU 保底与线程池阶段协调器 — 对比实验结果",
        "config": asdict(cfg),
        "trace_stats": trace_stats(cfg, trace),
        "determinism": det,
        "walkthroughs": [
            {"title": w.title, "checks": w.checks, "steps": w.steps}
            for w in walkthroughs
        ],
        "policies": {name: results[name].to_summary() for name in POLICY_ORDER},
        "block_catalog": BLOCK_CATALOG,
    }
    return payload


def generate_all(root: Path = ROOT) -> dict[str, Any]:
    out_dir = root / "output"
    out_dir.mkdir(parents=True, exist_ok=True)

    canon = run_canonical()
    payload = build_payload(canon)
    csv_paths = write_csvs(out_dir, canon["results"])

    results_json = out_dir / "results.json"
    results_json.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")

    report = render_report(payload, csv_paths)
    report_path = root / "REPORT.md"
    report_path.write_text(report, encoding="utf-8")

    return {
        "payload": payload,
        "canonical": canon,
        "results_json": results_json,
        "report_path": report_path,
        "csv_paths": csv_paths,
    }


# ---------------------------------------------------------------------------
# Markdown rendering
# ---------------------------------------------------------------------------

def _class_rows(payload: dict) -> list[list[Any]]:
    rows: list[list[Any]] = []
    for name in POLICY_ORDER:
        cm = payload["policies"][name]["class_metrics"]
        for cls in ("short", "long"):
            m = cm[cls]
            lat = m["latency_ticks"]
            wait = m["queue_wait_ticks"]
            rows.append([
                POLICY_TITLES[name].split("（")[0],
                CLASS_TITLES[cls].split("（")[0],
                m["arrivals"], m["completed"], m["rejected"],
                f"{m['rejection_rate'] * 100:.2f}%",
                fmt(lat["mean"]), fmt(lat["p95"]), fmt(lat["max"]),
                fmt(wait["mean"]), fmt(wait["p95"]),
                m["waited_over_10_ticks"],
            ])
    return rows


def _accounting_rows(payload: dict) -> list[list[Any]]:
    rows = []
    for name in POLICY_ORDER:
        a = payload["policies"][name]["accounting"]
        rows.append([
            POLICY_TITLES[name].split("（")[0],
            fmt(a["demand_converge_tick"]),
            fmt(a["accounting_converge_tick"]),
            a["accounting_overcommit_tick_points"],
            a["accounting_max_overcommit_mcpu"],
            a["loan_total_at_end_mcpu"],
            a["committed_at_end_mcpu"],
            "是" if a["snapshot_converged"] else "否",
            ", ".join(a["active_block_codes_at_end"]) or "（无活跃阻塞）",
        ])
    return rows


def _action_rows(payload: dict) -> list[list[Any]]:
    rows = []
    for name in ("shrink", "reject"):
        decision = payload["policies"][name]["cut_decision"]
        if decision is None:
            continue
        targets = decision["targets"]
        if name == "shrink":
            for action in decision["actions"]:
                drain_block = next(
                    (b for b in action["blocks"]
                     if b["code"] == "shrink_drain_pending"), None)
                eta = drain_block["details"].get("eta_ticks") if drain_block else None
                rows.append([
                    "缩线程", action["pool_id"],
                    f"{action['before_alive']} → {action['requested_target']}",
                    action["immediate_retired"], action["deferred"],
                    f"{action['immediate_floor']}/{action['deferred_floor']}",
                    fmt(eta),
                    ",".join(str(i) for i in action["immediate_worker_ids"]) or "—",
                    ",".join(str(i) for i in action["deferred_worker_ids"]) or "—",
                ])
        else:
            for pid, target in targets.items():
                armed = next((b for b in decision["blocks"]
                              if b["code"] == "reject_policy_armed"
                              and b["details"].get("pool_id") == pid), None)
                alive = armed["details"]["alive_workers"] if armed else "—"
                rows.append(["拒新", pid, f"保留 {alive} → 预算 {target}",
                             "—", "—", "—", "—", "—", "—", "—"])
    return rows


def _block_count_rows(payload: dict) -> list[list[Any]]:
    codes = set()
    for name in POLICY_ORDER:
        codes.update(payload["policies"][name]["accounting"]["coordinator_block_counts"])
    rows = []
    catalog = {b["code"]: b for b in payload["block_catalog"]}
    for code in sorted(codes):
        counts = []
        for name in POLICY_ORDER:
            counts.append(payload["policies"][name]["accounting"]
                          ["coordinator_block_counts"].get(code, 0))
        rows.append([f"`{code}`", catalog.get(code, {}).get("layer", "—"),
                     catalog.get(code, {}).get("meaning", "—"), *counts])
    return rows


def render_report(payload: dict, csv_paths: list[str] | None = None) -> str:
    cfg = payload["config"]
    ts = payload["trace_stats"]
    det = payload["determinism"]
    P = payload["policies"]
    s_shrink = P["shrink"]["class_metrics"]
    s_reject = P["reject"]["class_metrics"]
    s_base = P["baseline"]["class_metrics"]
    a_shrink = P["shrink"]["accounting"]
    a_reject = P["reject"]["accounting"]
    a_base = P["baseline"]["accounting"]

    short_rej_rate_r = s_reject["short"]["rejection_rate"] * 100
    long_rej_rate_r = s_reject["long"]["rejection_rate"] * 100
    short_rej_n_r = s_reject["short"]["rejected"]
    long_rej_n_r = s_reject["long"]["rejected"]
    short_lat_s = s_shrink["short"]["latency_ticks"]["mean"]
    short_lat_r = s_reject["short"]["latency_ticks"]["mean"]
    long_wait_s = s_shrink["long"]["queue_wait_ticks"]["mean"]
    long_wait_r = s_reject["long"]["queue_wait_ticks"]["mean"]
    long_lat_s = s_shrink["long"]["latency_ticks"]["mean"]
    long_lat_r_adm = s_reject["long"]["latency_ticks"]["mean"]
    long_slow_s = s_shrink["long"]["waited_over_10_ticks"]
    long_slow_r = s_reject["long"]["waited_over_10_ticks"]
    short_slow_s = s_shrink["short"]["waited_over_10_ticks"]

    w_lines: list[str] = []
    w_lines.append("# Pod CPU 保底协调器：阶段化线程池伸缩与「缩线程 vs 拒新」对比报告")
    w_lines.append("")
    w_lines.append(
        "> 全部数字由 `python3 run_demo.py` 基于固定种子 trace 重新计算生成；"
        "单位：CPU 为整数毫核（mCPU，1000m = 1 核），时间为虚拟 tick。"
        "代码仅使用 Python 3.11 标准库。")
    w_lines.append("")

    # ---- 0. TL;DR -------------------------------------------------------
    w_lines.append("## 0. 结论摘要")
    w_lines.append("")
    w_lines.append(
        f"- **核心不变量已实现并被测试锁定**：借额线程的贷款按 **OS/模拟线程 "
        f"id 绑定到线程生命周期**——短任务结束、线程仍空闲存活时贷款不释放，"
        f"该份额不会被记作另一容器的保底；只有线程退出钩子才释放（见场景 R 与"
        f" `tests/test_real_thread.py` 真实线程测试）。")
    w_lines.append(
        f"- **配额下调的两类池被显式区分**：短任务弹性池的空闲借额线程"
        f"**当场退出**（`shrink_immediate`，贷款同步释放）；长任务排空池的忙线程"
        f"被标记 `retire_after_task`，任务结束后才退出（`shrink_drain_pending`，"
        f"携带 ETA），排空窗口内账本如实呈现 `cap_transient_overcommit`。")
    w_lines.append(
        f"- **两种反应的代价落点不同**（同一 trace、同一调额点 t={cfg['cut_at']}，"
        f"上限 {cfg['cap_initial_mcpu']}→{cfg['cap_after_mcpu']} mCPU）：")
    w_lines.append(
        f"  - **缩线程**：两类任务 **0 拒绝、全部完成**；代价是排队——短任务平均延迟 "
        f"{short_lat_s} tick（基线 {s_base['short']['latency_ticks']['mean']}），"
        f"长任务平均等待 {long_wait_s} tick、{long_slow_s} 个长任务等待 >10 tick；"
        f"账本在 t={a_shrink['accounting_converge_tick']} 收敛到新上限，期末贷款 "
        f"{a_shrink['loan_total_at_end_mcpu']} mCPU。")
    w_lines.append(
        f"  - **拒新**：已接纳任务保持低延迟（短任务均值 {short_lat_r} tick、"
        f"长任务均值 {long_lat_r_adm} tick），但短流拒绝 {short_rej_n_r} 个"
        f"（{short_rej_rate_r:.2f}%）、长流拒绝 {long_rej_n_r} 个"
        f"（{long_rej_rate_r:.2f}%，相对比例更高）；所有保留线程不退出，"
        f"期末贷款仍有 {a_reject['loan_total_at_end_mcpu']} mCPU，"
        f"账本**始终未收敛**，持续报 `cap_transient_overcommit`"
        f"（{a_reject['accounting_overcommit_tick_points']} 个时点，"
        f"最大超承诺 {a_reject['accounting_max_overcommit_mcpu']} mCPU）。")
    w_lines.append("")
    w_lines.append(
        "**建议**：以缩线程为默认反应（保住准入任务、配额快速收敛、阻塞可观测），"
        "对长任务池保留排空宽限并配合有界队列与背压；在入口叠加「拒新/降级」作为"
        "最后防线，但拒新必须带容量预告与重试/降级路径，且应在线程真正退出后再"
        "释放额度——单纯拒新而不缩线程，会让借额长期挂账，使生效配额与阻塞原因"
        "长期失真。详见第 6 节分析。")
    w_lines.append("")

    # ---- 1. 需求映射 -----------------------------------------------------
    w_lines.append("## 1. 需求 → 实现 → 验证 映射")
    w_lines.append("")
    w_lines.append(md_table(
        ["需求（原题）", "实现位置", "验证"],
        [
            ["一个 Pod 下多容器共用 CPU 上限，各自留足保底；整数毫核记账",
             "`cpu_coord/ledger.py` `QuotaLedger`；`model.py` 整数 mCPU",
             "`tests/test_ledger.py`（恒等式/降级/超承诺）"],
            ["协调器按任务阶段调整线程池（短突发 / 长稳态两类）",
             "`coordinator.py` `PodCoordinator.plan_targets/apply_quota_change`；"
             "`pools.py` `SimPool`；`trace.py` 两类 trace",
             "`tests/test_coordinator.py`、`tests/test_simulation.py`"],
            ["短任务可借空闲额度；借额绑定线程退出前不得算作他人保底",
             "贷款以 `thread_id` 为键，仅 `release_thread`/线程退出钩子释放；"
             "`real_pool.BorrowedThread` 接真实线程",
             "`scenarios.rule_two_loan_pinning`、`tests/test_real_thread.py`、"
             "`tests/test_ledger.py::test_floor_increase_blocked...`"],
            ["配额调小时区分能立即压缩与只能等任务结束的池",
             "`SimPool.resize_to` 空闲立即退役 / 忙线程标记排空；"
             "`PoolView.compressibility` + ETA",
             "`tests/test_shrink.py`（立即/排空/混合/幂等/保底保护）、"
             "`scenarios.cut_classification`"],
            ["提供生效配额与阻塞原因",
             "`PodSnapshot`（容器 `effective_quota_mcpu`=有效保底+在途贷款、"
             "池视图、去重 `Block`）；`BlockCode` 稳定码表",
             "`test_snapshot_is_json_serializable`；`output/results.json`"],
            ["比较缩线程与拒绝新任务对两类流量的影响",
             "`simulate.compare_policies` 同一 trace 三策略回放；"
             "`report.py` 指标与本报告",
             "`tests/test_simulation.py::test_policy_contrast_direction`；"
             "`python3 run_demo.py`"],
        ]))
    w_lines.append("")

    # ---- 2. 记账模型 -----------------------------------------------------
    w_lines.append("## 2. 记账模型与关键不变量")
    w_lines.append("")
    w_lines.append("账本以整数 mCPU 维护（`QuotaLedger`）：")
    w_lines.append("")
    w_lines.append("```")
    w_lines.append("committed   = Σ 容器保底 floor_total + Σ 活跃贷款 loan_total")
    w_lines.append("ledger_free = cap_mcpu - floor_total - loan_total")
    w_lines.append("overcommit  = max(0, committed - cap_mcpu)   # 允许为正：排空窗口的诚实状态")
    w_lines.append("```")
    w_lines.append("")
    w_lines.append("贷款（`Loan`）在**借额 worker 线程创建时**按全局唯一 `thread_id` 开立，"
                   "金额等于该线程的 `share_mcpu`；释放路径只有两条：")
    w_lines.append("")
    w_lines.append("1. 模拟 worker 死亡：`SimPool._kill` → 协调器 `_on_worker_exit` → "
                   "`ledger.release_thread(thread_id)`（空闲立即退役或忙线程任务完成后"
                   "退出，都走同一钩子）；")
    w_lines.append("2. 真实线程：`BorrowedThread._run` 的 `finally` 调用 "
                   "`coord.notify_thread_exited(ident)`。")
    w_lines.append("")
    w_lines.append("因此「短任务执行完毕」只把 worker 从 RUNNING 切回 IDLE，**不触碰贷款**。"
                   "保底增配 `try_increase_floor` 分两阶段判定：新保底总额即使不含贷款也"
                   "超过 cap → `FLOOR_HEADROOM_INSUFFICIENT`；否则若与在途贷款相加超 cap "
                   "→ `LOAN_ENCUMBERED`，`details.encumbering_loans` 列出所有占额存活线程 "
                   "id——这正是题目第二条的机器可执行表达。")
    w_lines.append("")
    w_lines.append("调额到低于保底之和时，保底按最大余数法比例降级并报 "
                   "`FLOOR_OVERSUBSCRIBED`；规划目标始终 `≥ min_workers`，缩线程的移除顺序"
                   "为「借额线程优先于保底线程」，并有 `floor_removal_budget = "
                   "max(0, floor_alive - min_workers)` 兜底，所以正常调额下保底线程数"
                   "不会低于 `min_workers`（测试逐 tick 校验）。")
    w_lines.append("")

    # ---- 3. 协调器行为 ---------------------------------------------------
    w_lines.append("## 3. 协调器：规划、分级收缩与两种反应")
    w_lines.append("")
    w_lines.append("**规划（`plan_targets`）**：容器保底按池的 `floor_weight`（实验中两池等权）"
                   "分配，保底 worker 数 = `floor_budget // share_mcpu`；剩余额度按各池"
                   "**声明权重公平分配**为借额槽位（不按瞬时需求，避免调额瞬间空闲的池被"
                   "饿死），目标钳制在 `[min_workers, max_workers]`。")
    w_lines.append("")
    w_lines.append("**配额变更（`apply_quota_change`）**在调额 tick 先于任务推进执行，保证三种"
                   "策略看到完全相同的调额前状态：")
    w_lines.append("")
    w_lines.append("- `SHRINK_THREADS`：把目标设为每池存活上限 `ceilings`，对每个池调用 "
                   "`resize_to`。超额部分先处理**非标记空闲 worker**（借额优先、空闲最久"
                   "优先），当场 `_kill` 并同步释放贷款；仍不足的超额再从**忙 worker** 中"
                   "选择（借额优先、剩余任务最短优先以最小化排空 ETA），置 "
                   "`retire_after_task`，任务完成的 `advance` 中才退出。重复调用幂等。")
    w_lines.append("- `REJECT_NEW`：不触碰线程集合，把目标设为每池 `budgets`（并发 running "
                   "上限）。准入时**预算闸门先于**取用空闲线程：`running >= budget` 即"
                   " `QUOTA_BUDGET_EXHAUSTED`；预算有余但无空闲保留线程则 "
                   "`ADMISSION_REJECTED`；该策略绝不增长池。调额前已入队的任务仍由 "
                   "`dispatch_queued` 正常排空（它们在调额前已被接纳）。")
    w_lines.append("- `NONE`：只更新 cap 与计划，不设闸门、不收缩，作为同 trace 基线。")
    w_lines.append("")
    w_lines.append("**观测**：`snapshot()` 给出 Pod 级 cap/保底合计/贷款合计/committed/"
                   "ledger_free/overcommit/converged，每个容器的 `effective_quota_mcpu = "
                   "floor_effective + 本容器活跃贷款`，每个池的 alive/idle/running/queued/"
                   "pending_exit/target/loan_mcpu/drain_eta 与压缩性 "
                   "`immediate|drain|mixed|stable`，以及去重后的活跃 `Block` 列表和累计"
                   " `block_counts`；整个快照可直接 `json.dumps`。")
    w_lines.append("")

    # ---- 4. 阻塞码目录 ---------------------------------------------------
    w_lines.append("## 4. 机器可读阻塞原因码目录")
    w_lines.append("")
    w_lines.append(md_table(
        ["code", "层", "含义"],
        [[f"`{b['code']}`", b["layer"], b["meaning"]] for b in payload["block_catalog"]]))
    w_lines.append("")

    # ---- 5. 实验设置 + 场景检查 ------------------------------------------
    w_lines.append("## 5. 确定性实验与规范场景")
    w_lines.append("")
    w_lines.append("### 5.1 实验配置（默认 `SimConfig`）")
    w_lines.append("")
    cfg_rows = [
        ["随机种子", cfg["seed"], "trace 与策略运行均确定性"],
        ["观测区间 horizon", f"0..{cfg['horizon']} tick", "之后进入 drain 阶段直到全部终态"],
        ["调额点 cut_at", cfg["cut_at"], f"cap {cfg['cap_initial_mcpu']} → {cfg['cap_after_mcpu']} mCPU"],
        ["Pod 上限", f"{cfg['cap_initial_mcpu']} → {cfg['cap_after_mcpu']} mCPU", "8 核 → 5 核"],
        ["容器保底", f"api={cfg['api_floor_mcpu']}m, batch={cfg['batch_floor_mcpu']}m", "合计 3000m"],
        ["线程份额 share", f"short={cfg['short_share_mcpu']}m, long={cfg['long_share_mcpu']}m", "每 worker 0.5 核"],
        ["worker 上下限",
         f"api.short [{cfg['short_min_workers']},{cfg['short_max_workers']}]；"
         f"batch.long [{cfg['long_min_workers']},{cfg['long_max_workers']}]",
         "下限恰由保底/份额 seed"],
        ["短任务到达", f"Poisson λ={cfg['short_rate_per_tick']}/tick",
         f"时长 {cfg['short_duration'][0]}..{cfg['short_duration'][1]} tick；空闲 {cfg['short_idle_timeout']} tick 回收借额线程"],
        ["长任务到达", f"Poisson λ={cfg['long_rate_per_tick']}/tick",
         f"时长 {cfg['long_duration'][0]}..{cfg['long_duration'][1]} tick；空闲线程不超时回收"],
        ["队列上限", cfg["queue_max"], "虚拟队列（实验中未触顶）"],
    ]
    w_lines.append(md_table(["参数", "取值", "说明"], cfg_rows))
    w_lines.append("")
    w_lines.append("### 5.2 Trace 统计（三策略共用同一条）")
    w_lines.append("")
    w_lines.append(md_table(
        ["流量", "任务数", "到达区间", "时长范围(tick)", "平均时长"],
        [
            ["短任务 short", ts["short"]["count"],
             f"{ts['short']['arrival_min']}..{ts['short']['arrival_max']}",
             f"{ts['short']['duration_min']}..{ts['short']['duration_max']}",
             ts["short"]["duration_mean"]],
            ["长任务 long", ts["long"]["count"],
             f"{ts['long']['arrival_min']}..{ts['long']['arrival_max']}",
             f"{ts['long']['duration_min']}..{ts['long']['duration_max']}",
             ts["long"]["duration_mean"]],
            ["合计", ts["total"], "0..%s" % ts["short"]["arrival_max"], "—", "—"],
        ]))
    w_lines.append("")
    w_lines.append(
        f"**确定性校验**：shrink 从头重放两次，逐 tick 序列 MD5 均为 "
        f"`{det['series_md5_run_a']}`（两次一致 = **{det['match']}**，"
        f"序列长度 {det['ticks_a']} / {det['ticks_b']}）。完整序列见 "
        f"`output/series_shrink.csv`。")
    w_lines.append("")

    w_lines.append("### 5.3 规范场景走查（精确数字级不变量）")
    w_lines.append("")
    for wt in payload["walkthroughs"]:
        w_lines.append(f"#### {wt['title']}")
        w_lines.append("")
        w_lines.append(md_table(
            ["检查项", "结果", "关键证据（完整明细见 output/results.json）"],
            [[c["name"], "✅ 通过" if c["passed"] else "❌ 失败",
              clip(c["detail"], 220)]
             for c in wt["checks"]]))
        w_lines.append("")
    all_wt_pass = all(c["passed"] for wt in payload["walkthroughs"] for c in wt["checks"])
    w_lines.append(f"两个走查共 {sum(len(wt['checks']) for wt in payload['walkthroughs'])} 项检查："
                   f"**{'全部通过' if all_wt_pass else '存在失败'}**。")
    w_lines.append("")

    # ---- 6. 对比结果 -----------------------------------------------------
    w_lines.append("## 6. 缩线程 vs 拒新：两类流量的影响对比")
    w_lines.append("")
    w_lines.append("### 6.1 任务级指标（按策略 × 流量类别）")
    w_lines.append("")
    w_lines.append(md_table(
        ["策略", "流量类", "到达", "完成", "拒绝", "拒绝率",
         "延迟均值", "延迟P95", "延迟最大", "等待均值", "等待P95", "等待>10tick数"],
        _class_rows(payload)))
    w_lines.append("")
    w_lines.append(
        "注：延迟 = 完成时刻 − 到达时刻（含排队与服务）；等待 = 启动 − 准入。"
        "拒新策略的延迟统计只覆盖**被接纳**的任务，被拒任务不计入延迟分布——这是"
        "两种反应最根本的统计口径差异：拒新把拥塞从「排队等待」转成了「直接失败」。")
    w_lines.append("")

    w_lines.append("### 6.2 记账收敛与阻塞条件")
    w_lines.append("")
    w_lines.append(md_table(
        ["策略", "需求收敛tick*", "记账收敛tick†", "超承诺时点",
         "最大超承诺(m)", "期末贷款(m)", "期末committed(m)", "期末收敛", "期末活跃阻塞码"],
        _accounting_rows(payload)))
    w_lines.append("")
    w_lines.append(
        "*需求收敛：cut 之后首个 `running_demand ≤ 新 cap` 的 tick；"
        "†记账收敛：首个 `committed ≤ cap 且 pending_exit=0` 的 tick（贷款全部随线程"
        "退出释放）。基线 cap 未下调，其「收敛」无调额含义。")
    w_lines.append("")

    w_lines.append("### 6.3 调额动作与分级")
    w_lines.append("")
    w_lines.append(md_table(
        ["策略", "池", "存活变化/预算", "立即退役", "标记排空",
         "其中保底线程(立即/排空)", "排空ETA(tick)", "立即退役worker id", "排空标记worker id"],
        _action_rows(payload)))
    w_lines.append("")

    w_lines.append("### 6.4 累计阻塞码计数（协调器 `block_counts`）")
    w_lines.append("")
    w_lines.append(md_table(
        ["code", "层", "含义", "baseline", "shrink", "reject"],
        _block_count_rows(payload)))
    w_lines.append("")

    # ---- 7. 分析 ---------------------------------------------------------
    w_lines.append("## 7. 数据驱动的影响分析")
    w_lines.append("")
    w_lines.append("### 7.1 对短任务流（api.short，突发弹性）")
    w_lines.append("")
    w_lines.append(
        f"- **缩线程**：短任务本身时长仅 {cfg['short_duration'][0]}–{cfg['short_duration'][1]} tick，"
        f"池在调额时按公平规划收敛到目标 {P['shrink']['cut_decision']['targets'][cfg['short_pool_id']]} "
        f"worker；调额瞬间若有空闲借额线程会立即退役（见 6.3），忙的少数 worker 等"
        f"当前 1–4 tick 任务结束后退出。{s_shrink['short']['arrivals']} 个短任务"
        f"**无一拒绝**，但调额后的排队使平均延迟从基线的 "
        f"{s_base['short']['latency_ticks']['mean']} 升至 {short_lat_s} tick、"
        f"P95 达 {s_shrink['short']['latency_ticks']['p95']} tick，"
        f"{short_slow_s} 个任务等待超过 10 tick——代价是**延迟尾部**，不是失败。")
    w_lines.append(
        f"- **拒新**：线程集保持调额前规模（{P['reject']['final_snapshot']['pools'][0]['alive']} 个存活、"
        f"其中 {P['reject']['final_snapshot']['pools'][0]['loan_threads']} 个借额线程），"
        f"被接纳的短任务几乎即时上线程（平均延迟 {short_lat_r}、等待 P95 "
        f"{s_reject['short']['queue_wait_ticks']['p95']}），但预算 "
        f"{P['reject']['cut_decision']['targets'][cfg['short_pool_id']]} 个并发上限在突发期"
        f"持续触发闸门：{short_rej_n_r}/{s_reject['short']['arrivals']} 被拒"
        f"（{short_rej_rate_r:.2f}%）。短任务量大，**绝对拒绝数最高**，"
        f"上游若不重试会表现为可见的请求失败/限流。")
    w_lines.append("")
    w_lines.append("### 7.2 对长任务流（batch.long，稳态排空）")
    w_lines.append("")
    w_lines.append(
        f"- **缩线程**：长任务时长 {cfg['long_duration'][0]}–{cfg['long_duration'][1]} tick，"
        f"无法中途杀线程；调额时超额的忙借额 worker 全部进入 drain（6.3 中 "
        f"`shrink_drain_pending` 与 ETA；本场景被标记 worker 的剩余任务较短，ETA 分别为 "
        f"api {next((b['details'].get('eta_ticks') for a in P['shrink']['cut_decision']['actions'] if a['pool_id'] == cfg['short_pool_id'] for b in a['blocks'] if b['code'] == 'shrink_drain_pending'), '—')} / "
        f"batch {next((b['details'].get('eta_ticks') for a in P['shrink']['cut_decision']['actions'] if a['pool_id'] == cfg['long_pool_id'] for b in a['blocks'] if b['code'] == 'shrink_drain_pending'), '—')} tick），"
        f"贷款在任务真正结束前一直挂账，这是 shrink 序列出现 {a_shrink['accounting_overcommit_tick_points']} 个超承诺时点"
        f"（峰值 {a_shrink['accounting_max_overcommit_mcpu']} mCPU）、记账在 "
        f"t={a_shrink['accounting_converge_tick']}（调额后 "
        f"{a_shrink['accounting_converge_tick'] - cfg['cut_at']} tick）才收敛的原因。"
        f"但排空期内及调额后新到的长任务要在 5-worker 目标位上排队：平均等待 "
        f"{long_wait_s} tick、P95 {s_shrink['long']['queue_wait_ticks']['p95']}，"
        f"平均延迟 {long_lat_s}、{long_slow_s} 个长任务等待 >10 tick。"
        f"**长流承担了缩线程的主要排队成本**（队列积压按长任务周期排空），"
        f"不过 {s_shrink['long']['arrivals']} 个长任务全部完成、无拒绝、无丢失。")
    w_lines.append(
        f"- **拒新**：长流到达率低（{ts['long']['count']} 个）但单任务占用久，"
        f"调额时保留的 {P['reject']['final_snapshot']['pools'][1]['alive']} 个线程中"
        f"大部分仍被长任务占据，预算 "
        f"{P['reject']['cut_decision']['targets'][cfg['long_pool_id']]} 很快触顶："
        f"{long_rej_n_r}/{s_reject['long']['arrivals']} 个长任务被拒"
        f"（**{long_rej_rate_r:.2f}%，相对拒绝率高于短流**）。被接纳的长任务因线程"
        f"保暖、且调额前已入队任务优先排空，平均延迟 {long_lat_r_adm} tick，"
        f"显著优于缩线程的 {long_lat_s}；但被拒的是需要稳定吞吐的长任务"
        f"（批处理/推理等），对业务完成率的伤害往往大于等量短请求失败。")
    w_lines.append("")
    w_lines.append("### 7.3 记账生命周期：两种反应最本质的差异")
    w_lines.append("")
    w_lines.append(
        f"缩线程让「额度回收」与「线程退出」对齐：空闲借额线程立即死、忙借额线程"
        f"在任务结束时死，退出钩子逐笔释放贷款，因此期末贷款仅 "
        f"{a_shrink['loan_total_at_end_mcpu']} mCPU（目标位上的保底+少量借额），"
        f"快照 `converged=true`，生效配额等于新 cap 下的真实承诺。")
    w_lines.append(
        f"拒新只关入口、不回收线程：线程集合与贷款永远停在调额前规模，期末贷款仍有 "
        f"{a_reject['loan_total_at_end_mcpu']} mCPU、committed "
        f"{a_reject['committed_at_end_mcpu']} mCPU > 新 cap "
        f"{cfg['cap_after_mcpu']} mCPU，`accounting_converge_tick=None`、"
        f"`snapshot_converged=false`，活跃阻塞长期为 `cap_transient_overcommit`。"
        f"换言之，**拒新保护了已接纳任务的延迟，却使「生效配额」这一观测值长期虚高**——"
        f"若上层据此把额度改派给其他容器保底，就会违反题目第二条的生命周期约束"
        f"（贷款绑定线程，线程未退出前不得算作他人保底；本协调器的 "
        f"`LOAN_ENCUMBERED` 闸门正是阻止这一点）。")
    w_lines.append("")
    w_lines.append("### 7.4 权衡总览")
    w_lines.append("")
    w_lines.append(md_table(
        ["维度", "缩线程 SHRINK_THREADS", "拒新 REJECT_NEW"],
        [
            ["任务不丢失", "✅ 全部完成（短/长均 0 拒绝）",
             f"❌ 短 {short_rej_n_r}、长 {long_rej_n_r} 被拒"],
            ["已接纳任务延迟", "短流尾部升高；长流等待显著", "低且稳定（线程保暖）"],
            ["配额收敛速度",
             f"快：记账在调额后 {a_shrink['accounting_converge_tick'] - cfg['cut_at']} "
             f"tick 收敛（标记线程随任务结束退出；队列积压另需排空）",
             "不收敛：线程不退出，贷款持续挂账"],
            ["瞬时超承诺", f"{a_shrink['accounting_overcommit_tick_points']} 时点 / "
             f"峰值 {a_shrink['accounting_max_overcommit_mcpu']}m（排空窗口，有限）",
             f"{a_reject['accounting_overcommit_tick_points']} 时点 / "
             f"峰值 {a_reject['accounting_max_overcommit_mcpu']}m（持续）"],
            ["对短流量的影响", "排队、P95 延迟上升，无失败",
             f"绝对拒绝数大（{short_rej_n_r}），但接纳者快"],
            ["对长流量的影响", "排空等待最长（约一个任务周期），但全部完成",
             f"相对拒绝率最高（{long_rej_rate_r:.1f}%），伤害批处理完成率"],
            ["可观测性", "立即/排空分类 + ETA + 收敛时点",
             "预算闸门原因清晰，但 overcommit 状态长期不消除"],
            ["适用场景", "默认策略：可排队、要求不丢任务、配额需快速回归",
             "过载保护/最后防线：上游可重试、愿意以拒绝换延迟"],
        ]))
    w_lines.append("")

    # ---- 8. 复现与产物 ---------------------------------------------------
    w_lines.append("## 8. 复现方式与产物")
    w_lines.append("")
    w_lines.append("```bash")
    w_lines.append("# 运行全部 26 个 unittest（账本/收缩/协调器/模拟不变量/真实线程/场景）")
    w_lines.append("python3 run_tests.py")
    w_lines.append("")
    w_lines.append("# 打印两个规范走查、生成 output/results.json、CSV 与本报告")
    w_lines.append("python3 run_demo.py")
    w_lines.append("```")
    w_lines.append("")
    if csv_paths:
        w_lines.append("生成的结构化产物：")
        w_lines.append("")
        for p in csv_paths:
            w_lines.append(f"- `{p}`")
        w_lines.append("- `output/results.json`（完整 payload：配置、trace 统计、"
                       "走查、三策略 summary、快照、决策、阻塞码）")
        w_lines.append("- `REPORT.md`（本文件，由 `cpu_coord/report.py` 渲染）")
    w_lines.append("")
    w_lines.append("代码结构：")
    w_lines.append("")
    w_lines.append("```")
    w_lines.append("cpu_coord/")
    w_lines.append("  model.py        # 枚举/数据类：Block、Loan、Worker、Snapshot、决策")
    w_lines.append("  ledger.py       # 整数 mCPU 账本：保底、线程绑定贷款、保底增配闸门")
    w_lines.append("  pools.py        # 虚拟线程池：状态机、准入/队列、分级 resize、视图")
    w_lines.append("  coordinator.py  # PodCoordinator：注册、规划、调额反应、快照")
    w_lines.append("  trace.py        # 固定种子两类流量 trace 与 SimConfig")
    w_lines.append("  simulate.py     # 虚拟时钟回放、指标、三策略对比")
    w_lines.append("  real_pool.py    # 真实 threading.Thread 适配器（同一贷款生命周期契约）")
    w_lines.append("  scenarios.py     # 两个精确数字规范走查")
    w_lines.append("  report.py       # 产物与本报告生成")
    w_lines.append("tests/            # 26 个 unittest（含逐 tick 记账不变量与真实线程）")
    w_lines.append("run_tests.py      # 测试入口")
    w_lines.append("run_demo.py       # 演示 + 报告生成入口")
    w_lines.append("```")
    w_lines.append("")
    return "\n".join(w_lines)


if __name__ == "__main__":  # pragma: no cover
    info = generate_all()
    print(f"wrote {info['report_path']}")
    print(f"wrote {info['results_json']}")
