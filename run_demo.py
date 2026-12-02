#!/usr/bin/env python3
"""Interactive demo + artifact generator for the Pod CPU coordinator.

Steps:
  1. Run the two exact-number canonical walkthroughs (loan pinning and
     cut classification) and print every step/check.
  2. Run the seeded three-policy comparison and generate
     ``output/results.json``, CSV series/task files and ``REPORT.md``.
  3. Print a compact comparison table.

Usage:
    python3 run_demo.py
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

ROOT = Path(os.path.dirname(os.path.abspath(__file__)))
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from cpu_coord.report import (  # noqa: E402
    POLICY_ORDER,
    POLICY_TITLES,
    generate_all,
    md_table,
    fmt,
)
from cpu_coord.scenarios import run_walkthroughs  # noqa: E402


def print_walkthroughs() -> bool:
    print("=" * 78)
    print("规范场景走查（精确数字不变量）")
    print("=" * 78)
    all_ok = True
    for wt in run_walkthroughs():
        print(f"\n■ {wt.title}")
        for i, step in enumerate(wt.steps, 1):
            title = step.get("title", "")
            print(f"  步骤{i}: {title}")
        for check in wt.checks:
            mark = "PASS" if check["passed"] else "FAIL"
            print(f"    [{mark}] {check['name']}")
            if not check["passed"]:
                print(f"           细节: {check['detail']}")
                all_ok = False
        print(f"  → {wt.title[:12]}…: "
              f"{sum(c['passed'] for c in wt.checks)}/{len(wt.checks)} 检查通过")
    return all_ok


def print_comparison(info: dict) -> None:
    payload = info["payload"]
    print("\n" + "=" * 78)
    print("三策略对比（同一固定种子 trace；调额 t=%s，cap %s→%s mCPU）"
          % (payload["config"]["cut_at"],
             payload["config"]["cap_initial_mcpu"],
             payload["config"]["cap_after_mcpu"]))
    print("=" * 78)

    rows = []
    for name in POLICY_ORDER:
        cm = payload["policies"][name]["class_metrics"]
        ac = payload["policies"][name]["accounting"]
        for cls in ("short", "long"):
            m = cm[cls]
            rows.append([
                POLICY_TITLES[name].split("（")[0],
                cls,
                f"{m['completed']}/{m['arrivals']}",
                m["rejected"],
                f"{m['rejection_rate'] * 100:.2f}%",
                fmt(m["latency_ticks"]["mean"]),
                fmt(m["latency_ticks"]["p95"]),
                fmt(m["queue_wait_ticks"]["mean"]),
                fmt(ac["accounting_converge_tick"]),
                fmt(ac["loan_total_at_end_mcpu"]),
                "收敛" if ac["snapshot_converged"] else "未收敛",
            ])
    print(md_table(
        ["策略", "流量", "完成/到达", "拒绝", "拒绝率",
         "延迟均值", "延迟P95", "等待均值", "记账收敛t", "期末贷款m", "期末"],
        rows))

    det = payload["determinism"]
    print(f"\n确定性: 两次 shrink 重放序列 MD5 一致 = {det['match']} "
          f"({det['series_md5_run_a'][:16]})")
    print("\n产物:")
    print(f"  报告      : {info['report_path'].relative_to(ROOT)}")
    print(f"  结果 JSON : {info['results_json'].relative_to(ROOT)}")
    for p in info["csv_paths"]:
        print(f"  CSV       : {p}")


def main() -> int:
    walkthroughs_ok = print_walkthroughs()
    print("\n" + "=" * 78)
    print("运行三策略对比并生成报告产物 …")
    print("=" * 78)
    info = generate_all(ROOT)
    print_comparison(info)

    if not walkthroughs_ok:
        print("\n[ERROR] 规范场景存在未通过检查。")
        return 1
    print("\n[OK] 全部走查检查通过，报告与产物已生成。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
