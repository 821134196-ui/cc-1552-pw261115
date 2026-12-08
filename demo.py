#!/usr/bin/env python3
"""端到端演示：热区 + 只读冷区 + 补丁表的两种交接切法与交叠恢复。

运行：``python3 demo.py``（仅依赖标准库）。
所有不变量校验失败时进程以非零码退出。
"""

from __future__ import annotations

import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pointwise_store import (  # noqa: E402
    build_scenario,
    compare_strategies,
    execute_overlap_deterministic,
    execute_overlap_threaded,
    Journal,
    replay_events,
)


def line(char: str = "=", n: int = 78) -> str:
    return char * n


def print_workload(scn) -> None:
    print(line())
    print("剧本：时间分区 P-hour = [0,60) 交接给只读冷区；60 以上为新时间范围")
    print(line("-"))
    print(f"{'write_id':<8}{'key':<9}{'ts':>4} {'op':<8}{'author':<10}{'value':<8}归属阶段")
    phase = {}
    for w in scn.initial:
        phase[w.write_id] = "交接前热区 g1 基础写"
    for w in scn.late:
        phase[w.write_id] = "迟到记录（ts 在 P 内，入库晚）"
    if scn.paused_attempt:
        phase[scn.paused_attempt.write_id] = "停写窗口被拒、恢复后重试（新范围）"
    for w in scn.corrections:
        phase[w.write_id] = f"交接后更正 → 补丁表（target={w.target_id}）"
    for w in scn.post_late:
        phase[w.write_id] = "交接后迟到新行 → 补丁表"
    if scn.restart_new:
        phase[scn.restart_new.write_id] = "原写端重启 + 补丁先提交后的新写（g2）"
    seen = set()
    for w in scn.all_writes():
        if w.write_id in seen:
            continue
        seen.add(w.write_id)
        print(f"{w.write_id:<8}{w.key:<9}{w.ts:>4} {w.op.value:<8}{w.author:<10}"
              f"{str(w.value):<8}{phase.get(w.write_id, '')}")
    print(f"（另：重启端 outbox 会重投 {scn.restart_redeliver.write_id}，同 write_id 幂等去重）")


def print_attribution(outcome, title: str) -> None:
    print()
    print(line())
    print(title)
    print(line("-"))
    rows = outcome.attribution_rows()
    print(f"共重放 {len(rows)} 笔写，逐笔归属（含迁移链解释）：")
    for r in rows:
        print(f"  ● {r.write_id}  {r.key}@t={r.ts}  {r.op} by {r.author} "
              f"value={r.value}")
        print(f"      最终归属: {r.final_owner}")
        print(f"      解释: {r.explanation}")


def print_slice_demo(cmp) -> None:
    print()
    print(line())
    print("时间片读演示（并行切法产物，统一路由 + 更正折叠）")
    print(line("-"))
    read = cmp.parallel.reads["P[0,60)"]
    print(f"读切片 [0,60)：原始写事实 {len(read.raw_writes)} 笔（去重后），"
          f"有效点行 {read.visible_count} 行，异常 {len(read.anomalies)}")
    for r in read.rows:
        amendment = ""
        if r.winning_write_id != r.base_write_id:
            amendment = f"  ← 被 {r.winning_write_id} 更正"
        tomb = " [已删除]" if r.deleted else ""
        print(f"  row {r.key:<9} ts={r.ts:<3} value={r.value!r:<8} "
              f"base={r.base_write_id} 贡献={','.join(r.contributing_write_ids)} "
              f"归属={'|'.join(r.owners)}{amendment}{tomb}")
    tr = cmp.parallel.stale_check
    print()
    print(f"老句柄对照：句柄绑定 {tr['pinned_generation']}（交接后封存）")
    print(f"  受管统一读法 read_slice([0,60))：看到 {tr['tolerant_raw_count']} 笔写 "
          f"（cold + patch + hot 全路由，含补丁 w-08/w-09）")
    print(f"  严格模式 strict=True：StaleHandleError raised = {tr['strict_raised']}")
    print(f"  朴素旧热对象扫描 legacy_hot_scan：仅 {tr['legacy_naive_count']} 笔 "
          f"{tr['legacy_naive_ids']}（跟随冷段指针但看不到补丁 → 必须走统一路由/刷新）")
    for note in tr["routing_notes"]:
        print(f"  routing: {note}")


def print_overlap(det, thr) -> None:
    print()
    print(line())
    print("三件事交叠：冷区确认迟到 × 补丁先提交 × 原写端重启")
    print(line("-"))
    print("[确定性交错脚本] 步骤序（index:actor/phase）：")
    for item in det.trace.interleaved_order():
        print("  " + item)
    spans = det.trace.actor_spans()
    print("actor 步序区间:", {a: f"[{lo},{hi}]" for a, (lo, hi) in spans.items()},
          "→ 三者交叠:", det.overlap)
    print("顺序/幂等校验：")
    for c in det.ordering_checks:
        print(f"  [{'PASS' if c['ok'] else 'FAIL'}] {c['check']}: {c.get('detail', c.get('owner',''))}")
    for name, chk in det.checks.items():
        print(f"  [{'PASS' if chk['ok'] else 'FAIL'}] 切片 {name}: "
              f"expected={chk['expected']} observed={chk['observed']} visible={chk['visible_rows']}")

    print()
    print("[真实线程版] 三线程 + Event 协调：")
    print("  线程墙钟活跃区间(ms，相对追踪起点):",
          {a: (round(lo, 2), round(hi, 2)) for a, (lo, hi) in thr.wall_intervals_ms.items()})
    print("  脚本步序仍交错:", thr.overlap, "；线程错误:", thr.errors or "无")
    for c in thr.ordering_checks:
        if not c["ok"]:
            print(f"  [FAIL] {c['check']}: {c}")
    # 两版最终归属必须一致
    diffs = []
    for wid, own in det.store.ownership.items():
        other = thr.store.ownership.get(wid)
        if other is None or other.owner != own.owner:
            diffs.append((wid, own.owner, other.owner if other else None))
    print(f"  确定性版 vs 线程版最终归属差异: {diffs or '无（完全一致）'}")
    return not thr.errors and not diffs and all(c["ok"] for c in det.ordering_checks) \
        and all(chk["ok"] for chk in det.checks.values()) and thr.overlap and det.overlap


def print_replay_persistence(cmp) -> bool:
    print()
    print(line())
    print("日志落盘 + 全新重放（不依赖在线内存态）")
    print(line("-"))
    tmpdir = tempfile.mkdtemp(prefix="pointwise-demo-")
    path = os.path.join(tmpdir, "journal.jsonl")
    cmp.parallel.store.journal.write_jsonl(path)
    reloaded = Journal(path)
    report = replay_events(reloaded.events)
    problems = report.check_ownership_unique()
    rows = report.attribution_rows()
    print(f"  日志: {path}")
    print(f"  事件数={len(reloaded.events)} 重放出写={len(report.writes)} "
          f"归属行={len(rows)} 归属冲突={problems or '无'}")
    # 用重放投影自身核对切片 id 集合
    expected_p = report.expected_slice_ids(0, 60)
    print(f"  重放投影中切片 [0,60) 的 write_id 集合（{len(expected_p)} 笔）: "
          f"{sorted(expected_p)}")
    ok = not problems and len(rows) == len(cmp.parallel.store.writes)
    print(f"  落盘重放与在线状态笔数一致: {ok}")
    return ok


def main() -> int:
    scn = build_scenario()
    print("pointwise_store 演示：热区 / 只读冷区 / 补丁表的点式交接")
    print_workload(scn)

    cmp = compare_strategies(scn)
    print()
    print("\n".join(cmp.headline()))
    for note in cmp.notes:
        print("  · " + note)

    print_attribution(cmp.parallel, "重放归属表（并行切法全量 11 个 write_id）")
    print_slice_demo(cmp)

    det = execute_overlap_deterministic(scn)
    thr = execute_overlap_threaded(scn)
    overlap_ok = print_overlap(det, thr)
    replay_ok = print_replay_persistence(cmp)

    # 总验收
    all_checks = (
        cmp.invariants_ok
        and all(c["ok"] for c in cmp.pause.checks.values())
        and all(c["ok"] for c in cmp.parallel.checks.values())
        and overlap_ok
        and replay_ok
        and cmp.pause.stale_check.get("strict_raised")
        and cmp.parallel.stale_check.get("strict_raised")
    )
    print()
    print(line("="))
    if all_checks:
        print("ALL CHECKS PASSED ✅  不缺行、不双计、每笔写归属可解释、两种切法等价可比。")
        return 0
    print("SOME CHECKS FAILED ❌")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
