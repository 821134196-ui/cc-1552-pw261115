"""两种可比较的分区交接切法。

A. :func:`execute_pause_cutover` —— 短暂停写：关闸门 → 等在途排空 →
   一次性构建并发布冷段 → 轮换热代际 → 开闸；被拒写由客户端幂等重试。
B. :func:`execute_parallel_cutover` —— 并行建冷区后追平：热区持续可写，
   先取快照基点建段，再把基点后的迟到增量追平、冷区确认，最后原子发布。

两条路径复用同一套 store 原语与同一份 :class:`~pointwise_store.scenario.Scenario`，
最终时间片读等价、每笔写都有归属；差异体现在指标与个别写落在哪个热代际。
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any, Optional

from .errors import StaleHandleError, WritePaused
from .replay import verify_slice
from .scenario import Scenario, build_scenario
from .store import PointwiseStore
from .trace import TraceRecorder


@dataclass
class CutoverMetrics:
    strategy: str
    elapsed_ms: float = 0.0
    gate_paused: bool = False
    pause_span_steps: int = 0
    blocked_attempts: int = 0
    retried_write_ids: list[str] = field(default_factory=list)
    drain_inflight: int = 0
    build_base_seq: int = 0
    build_captured: list[str] = field(default_factory=list)
    catchup_merged: list[str] = field(default_factory=list)
    late_confirmed: list[str] = field(default_factory=list)
    segment_id: str = ""
    old_generation: str = ""
    new_generation: str = ""
    notes: list[str] = field(default_factory=list)


@dataclass
class RunOutcome:
    strategy: str
    scenario: Scenario
    store: PointwiseStore
    trace: TraceRecorder
    metrics: CutoverMetrics
    reads: dict[str, Any]
    checks: dict[str, dict[str, Any]]
    stale_check: dict[str, Any] = field(default_factory=dict)

    def attribution_rows(self):
        return self.store.replay_report().attribution_rows()


def _standard_reads(store: PointwiseStore, scn: Scenario) -> dict[str, Any]:
    return {
        f"P[{scn.lo},{scn.hi})": store.read_slice(scn.lo, scn.hi),
        f"new[{scn.boundary},120)": store.read_slice(scn.boundary, 120),
        "[0,120)": store.read_slice(0, 120),
        f"temp-1@P[{scn.lo},{scn.hi})": store.read_slice(scn.lo, scn.hi, key="temp-1"),
    }


def _standard_checks(store: PointwiseStore, scn: Scenario) -> dict[str, dict[str, Any]]:
    return {
        f"P[{scn.lo},{scn.hi})": verify_slice(store, scn.lo, scn.hi),
        f"new[{scn.boundary},120)": verify_slice(store, scn.boundary, 120),
        "[0,120)": verify_slice(store, 0, 120),
    }


def _stale_probe(h_old, scn: Scenario) -> dict[str, Any]:
    """老句柄在交接后的两种用法：严格模式应报 StaleHandleError，容忍模式仍可读全。"""
    out: dict[str, Any] = {"handle_id": h_old.handle_id,
                           "pinned_generation": h_old.pinned_generation}
    try:
        h_old.read_slice(scn.lo, scn.hi, strict=True)
        out["strict_raised"] = False
    except StaleHandleError as exc:
        out["strict_raised"] = True
        out["strict_detail"] = str(exc)
    tolerant = h_old.read_slice(scn.lo, scn.hi)
    out["tolerant_raw_count"] = len(tolerant.raw_writes)
    out["tolerant_visible"] = tolerant.visible_count
    out["routing_notes"] = tolerant.routing_notes
    # 模拟老客户端直接扫旧热代际对象：能跟随 relocation 指针看到冷段，
    # 但视野不含补丁表 —— 与受管统一读法形成对照。
    legacy = h_old.legacy_hot_scan(scn.lo, scn.hi)
    out["legacy_naive_ids"] = [w.write_id for w in legacy]
    out["legacy_naive_count"] = len(legacy)
    return out


# ================================================================ Strategy A
def execute_pause_cutover(scn: Optional[Scenario] = None, *,
                           store: Optional[PointwiseStore] = None,
                           trace: Optional[TraceRecorder] = None) -> RunOutcome:
    scn = scn or build_scenario()
    store = store or PointwiseStore(name="pause-write-cutover")
    trace = trace or TraceRecorder()
    m = CutoverMetrics(strategy="pause-write")
    t0 = time.perf_counter()

    store.register_partition(scn.pid, scn.lo, scn.hi)
    h_old = store.open_handle("writer-A")
    m.old_generation = h_old.pinned_generation
    trace.record("driver", "open-handle",
                 f"writer-A 持有热区句柄 {h_old.handle_id}，绑定 {h_old.pinned_generation}")

    def deliver(w, via=None, actor="driver", phase="write", note=""):
        r = store.write(w, handle=via)
        tag = "（幂等重投）" if r.dedup else ""
        trace.record(actor, phase,
                     f"提交 {w.write_id} {w.key}@{w.ts} → {r.owner}{tag}{note}",
                     seq=r.write.ingest_seq)
        return r

    # 1) 交接前的基础写与迟到记录都已进入热区 g1
    for w in scn.initial:
        deliver(w, via=h_old)
    for w in scn.late:
        deliver(w, via=h_old, phase="late-arrival-before-pause",
                note="：事件时间属于待交接分区，先于停写到达")

    # 2) 短暂停写
    gate = store.pause_gate("brief-write-pause-for-handover")
    m.gate_paused = True
    pause_step = trace.record("cutover", "pause",
                              f"写闸门 {gate['gate_id']} 关闭：停写窗口开始（新写快速失败可重试）")
    h_c = store.open_handle("writer-C")

    # 3) 停写窗口内的写入被拒绝（计数 + 可重试）
    assert scn.paused_attempt is not None
    try:
        store.write(scn.paused_attempt, handle=h_c)
        raise AssertionError("停写期间写入应当抛 WritePaused")
    except WritePaused as exc:
        m.blocked_attempts += 1
        trace.record("driver", "write-blocked",
                     f"writer-C 的 {scn.paused_attempt.write_id} 在停写窗口被拒：{exc}",
                     detail={"write_id": scn.paused_attempt.write_id, "gate": exc.gate_id})

    # 4) 排空在途（本实现提交为临界区内同步完成，此处 inflight 必为 0）
    drained = store.drain()
    m.drain_inflight = store.inflight
    trace.record("cutover", "drain",
                 f"等待在途写排空：drained={drained}, inflight={store.inflight}")

    # 5) 停写状态下构建冷段（一次捕获全部分区写，含迟到记录）
    seg = store.build_cold_segment(scn.pid)
    m.build_base_seq = seg.built_base_seq
    m.build_captured = list(seg.ids())
    trace.record("cutover", "cold-build",
                 f"构建只读冷段 {seg.segment_id} [{seg.lo},{seg.hi})，"
                 f"一次性合并 {len(seg.ids())} 行（含迟到记录）")

    merged = store.catch_up_segment(seg)
    m.catchup_merged = merged
    confirmed = store.confirm_late(seg, [w.write_id for w in scn.late])
    m.late_confirmed = confirmed
    trace.record("cold", "confirm-late",
                 f"冷区确认迟到记录：{confirmed}")

    # 6) 原子发布 + 切换 + 轮换热代际
    pub = store.publish_segment(seg)
    m.segment_id = pub.segment_id
    m.new_generation = store.hot.active_id or ""
    publish_step = trace.record("cutover", "publish-switch",
                                f"冷段 {pub.segment_id} 发布，分区 {scn.pid} 交接；"
                                f"热代际 {m.old_generation}→{m.new_generation}")

    # 7) 开闸
    store.resume_gate()
    resume_step = trace.record("cutover", "resume", "写闸门重新打开：停写窗口结束")
    m.pause_span_steps = resume_step.index - pause_step.index + 1

    # 8) 被拒写幂等重试成功 → 落到新活跃代际 g2（ts 在新范围）
    r_retry = store.write(scn.paused_attempt, handle=h_c)
    m.retried_write_ids.append(scn.paused_attempt.write_id)
    trace.record("driver", "write-retry",
                 f"{scn.paused_attempt.write_id} 同 write_id 重试成功 → {r_retry.owner}"
                 f"（闸门后新代际）", seq=r_retry.write.ingest_seq)

    # 9) 交接后的更正与迟到新行 → 补丁表
    h_b = store.open_handle("writer-B")
    for w in scn.corrections:
        deliver(w, via=h_b, actor="patch", phase="patch-commit",
                note="：交接后更正，走补丁表")
    for w in scn.post_late:
        deliver(w, via=h_old, actor="patch", phase="patch-commit",
                note="：交接后才到的本分片迟到新行，走补丁表")

    # 10) 原写端重启：outbox 重投命中幂等；老句柄探测；刷新后写新范围
    store.journal.append("writer_restarted", author="writer-A", epoch=2,
                         reason="crash-recovery", outbox=[w.write_id for w in scn.late])
    trace.record("restart", "restart-begin",
                 "原写端 writer-A 重启，重放本地 outbox")
    assert scn.restart_redeliver is not None
    rd = store.write(scn.restart_redeliver, handle=h_old)
    assert rd.dedup, "相同 write_id 重投必须幂等命中"
    trace.record("restart", "outbox-redeliver",
                 f"outbox 重投 {rd.write.write_id} → 幂等命中 {rd.owner}，不双计",
                 seq=rd.write.ingest_seq)

    stale_check = _stale_probe(h_old, scn)
    h_new = h_old.refresh()
    trace.record("restart", "handle-refresh",
                 f"老句柄 {h_old.handle_id}（绑定 {h_old.pinned_generation}）"
                 f"严格模式抛 StaleHandleError={stale_check.get('strict_raised')}；"
                 f"刷新为新句柄 {h_new.handle_id}（绑定 {h_new.pinned_generation}）")
    assert scn.restart_new is not None
    r10 = store.write(scn.restart_new, handle=h_new)
    trace.record("restart", "resume-write",
                 f"重启端经新句柄提交 {r10.write.write_id} → {r10.owner}",
                 seq=r10.write.ingest_seq)

    m.elapsed_ms = (time.perf_counter() - t0) * 1000.0
    reads = _standard_reads(store, scn)
    checks = _standard_checks(store, scn)
    return RunOutcome(strategy=m.strategy, scenario=scn, store=store, trace=trace,
                      metrics=m, reads=reads, checks=checks, stale_check=stale_check)


# ================================================================ Strategy B
def execute_parallel_cutover(scn: Optional[Scenario] = None, *,
                             store: Optional[PointwiseStore] = None,
                             trace: Optional[TraceRecorder] = None) -> RunOutcome:
    scn = scn or build_scenario()
    store = store or PointwiseStore(name="parallel-catchup-cutover")
    trace = trace or TraceRecorder()
    m = CutoverMetrics(strategy="parallel-build-catchup")
    t0 = time.perf_counter()

    store.register_partition(scn.pid, scn.lo, scn.hi)
    h_old = store.open_handle("writer-A")
    m.old_generation = h_old.pinned_generation
    h_c = store.open_handle("writer-C")
    trace.record("driver", "open-handle",
                 f"writer-A 持有热区句柄 {h_old.handle_id}，绑定 {h_old.pinned_generation}；"
                 f"全程不暂停写")

    def deliver(w, via=None, actor="driver", phase="write", note=""):
        r = store.write(w, handle=via)
        tag = "（幂等重投）" if r.dedup else ""
        trace.record(actor, phase,
                     f"提交 {w.write_id} {w.key}@{w.ts} → {r.owner}{tag}{note}",
                     seq=r.write.ingest_seq)
        return r

    # 1) 交接前基础写
    for w in scn.initial:
        deliver(w, via=h_old)

    # 2) 并行建冷区：取快照基点（此时只有 w1..w4 属于 P；w5 在新范围）
    seg = store.build_cold_segment(scn.pid)
    m.build_base_seq = seg.built_base_seq
    m.build_captured = list(seg.ids())
    trace.record("cold", "snapshot-build",
                 f"冷区并行构建开始：快照基点 seq={seg.built_base_seq}，"
                 f"捕获 {seg.ids()}；热区继续接受写入")

    # 3) 建段与写入交叠：迟到记录与新范围写在构建期间进入热区
    trace.record("cold", "build-pass", "冷段快照整理中（构建与写入并行，无停写）")
    for w in scn.late:
        deliver(w, via=h_old, actor="driver", phase="late-during-build",
                note="：构建基点之后到达的迟到记录，先入热区增量")
    assert scn.paused_attempt is not None
    deliver(scn.paused_attempt, via=h_c, phase="write-during-build",
            note="：新范围写，不受分区交接影响")

    # 4) 追平增量 + 冷区确认迟到
    merged = store.catch_up_segment(seg)
    m.catchup_merged = merged
    trace.record("cold", "catchup",
                 f"追平快照后增量并并入冷段：{merged}")
    confirmed = store.confirm_late(seg, [w.write_id for w in scn.late])
    m.late_confirmed = confirmed
    trace.record("cold", "confirm-late", f"冷区对迟到记录逐一确认：{confirmed}")

    # 5) 原子发布切换（发布前闭包扫描兜底）+ 轮换热代际
    pub = store.publish_segment(seg)
    m.segment_id = pub.segment_id
    m.new_generation = store.hot.active_id or ""
    trace.record("cutover", "publish-switch",
                 f"冷段 {pub.segment_id} 原子发布，分区 {scn.pid} 交接；"
                 f"热代际 {m.old_generation}→{m.new_generation}（仅切换瞬间持锁）")

    # 6) 交接后更正 / 迟到 → 补丁表
    h_b = store.open_handle("writer-B")
    for w in scn.corrections:
        deliver(w, via=h_b, actor="patch", phase="patch-commit",
                note="：交接后更正，走补丁表")
    for w in scn.post_late:
        deliver(w, via=h_old, actor="patch", phase="patch-commit",
                note="：交接后迟到新行，走补丁表")

    # 7) 原写端重启：重投幂等、老句柄探测、刷新、新写
    store.journal.append("writer_restarted", author="writer-A", epoch=2,
                         reason="crash-recovery", outbox=[w.write_id for w in scn.late])
    trace.record("restart", "restart-begin", "原写端 writer-A 重启，重放本地 outbox")
    assert scn.restart_redeliver is not None
    rd = store.write(scn.restart_redeliver, handle=h_old)
    assert rd.dedup
    trace.record("restart", "outbox-redeliver",
                 f"outbox 重投 {rd.write.write_id} → 幂等命中 {rd.owner}，不双计",
                 seq=rd.write.ingest_seq)

    stale_check = _stale_probe(h_old, scn)
    h_new = h_old.refresh()
    trace.record("restart", "handle-refresh",
                 f"老句柄 {h_old.handle_id} 绑定 {h_old.pinned_generation} 已封存；"
                 f"严格探测 raised={stale_check.get('strict_raised')}，"
                 f"刷新为 {h_new.handle_id}（绑定 {h_new.pinned_generation}）")
    assert scn.restart_new is not None
    r10 = store.write(scn.restart_new, handle=h_new)
    trace.record("restart", "resume-write",
                 f"重启端经新句柄提交 {r10.write.write_id} → {r10.owner}",
                 seq=r10.write.ingest_seq)

    m.elapsed_ms = (time.perf_counter() - t0) * 1000.0
    reads = _standard_reads(store, scn)
    checks = _standard_checks(store, scn)
    return RunOutcome(strategy=m.strategy, scenario=scn, store=store, trace=trace,
                      metrics=m, reads=reads, checks=checks, stale_check=stale_check)


# ================================================================ comparison
@dataclass
class Comparison:
    pause: RunOutcome
    parallel: RunOutcome
    write_facts_equal: bool
    slice_equivalent: dict[str, bool]
    ownership_diffs: list[dict[str, Any]]
    invariants_ok: bool
    notes: list[str] = field(default_factory=list)

    def headline(self) -> list[str]:
        p, b = self.pause.metrics, self.parallel.metrics
        lines = [
            "=== 两种切法对比（同一剧本） ===",
            f"[停写切法] 停写窗口步数={p.pause_span_steps} 被拒尝试={p.blocked_attempts} "
            f"重试={p.retried_write_ids} 冷段捕获={len(p.build_captured)} "
            f"追平={p.catchup_merged} 确认迟到={p.late_confirmed}",
            f"[并行切法] 停写步数=0 被拒=0 快照捕获={len(b.build_captured)} "
            f"追平={b.catchup_merged} 确认迟到={b.late_confirmed}",
            f"写事实集合一致: {self.write_facts_equal}",
            f"时间片读等价: {self.slice_equivalent}",
            f"全部完整性校验通过: {self.invariants_ok}",
        ]
        for d in self.ownership_diffs:
            lines.append(f"  归属差异 {d['write_id']}: 停写={d['pause_owner']} / "
                         f"并行={d['parallel_owner']} —— {d['explanation']}")
        return lines


def _row_fingerprint(read) -> list[tuple]:
    return [(r.key, r.ts, r.value, r.deleted, r.base_write_id,
             r.winning_write_id, r.contributing_write_ids) for r in read.rows]


def compare_strategies(scn: Optional[Scenario] = None) -> Comparison:
    scn = scn or build_scenario()
    pa = execute_pause_cutover(scn)
    pb = execute_parallel_cutover(scn)

    # 1) 同一 write_id 集合与业务事实一致（提交序号允许因调度不同而不同）
    unique_ids = sorted({w.write_id for w in scn.all_writes()})
    facts_equal = True
    for wid in unique_ids:
        a = pa.store.writes.get(wid)
        b = pb.store.writes.get(wid)
        if a is None or b is None:
            facts_equal = False
            continue
        if (a.key, a.ts, a.value, a.op.value, a.target_id, a.author) != \
           (b.key, b.ts, b.value, b.op.value, b.target_id, b.author):
            facts_equal = False

    # 2) 三个时间片的有效投影逐行一致
    slice_eq: dict[str, bool] = {}
    for label in pa.reads:
        if label not in pb.reads:
            slice_eq[label] = False
            continue
        slice_eq[label] = _row_fingerprint(pa.reads[label]) == _row_fingerprint(pb.reads[label])

    # 3) 逐笔最终归属对比（代际差异要能解释）
    diffs: list[dict[str, Any]] = []
    for wid in unique_ids:
        oa = pa.store.ownership.get(wid)
        ob = pb.store.ownership.get(wid)
        if oa is None or ob is None:
            continue
        if oa.owner != ob.owner:
            if wid == "w-11":
                expl = ("w-11 是新范围(ts=90)写：停写切法中它在闸门关闭时被拒、"
                        "开闸并完成代际轮换后才重试，故落在新代际 g2；"
                        "并行切法中它在建段期间直接提交，发布轮换前留在 g1（封存代际仍可读）。"
                        "两种切法下它都属于热区层，时间片读取均不缺不重。")
            else:
                expl = "调度相位不同导致的容器差异，需检查迁移链。"
            diffs.append({"write_id": wid, "pause_owner": oa.owner,
                          "parallel_owner": ob.owner, "explanation": expl})

    invariants_ok = all(c["ok"] for c in pa.checks.values()) and \
        all(c["ok"] for c in pb.checks.values())
    invariants_ok = invariants_ok and all(slice_eq.values()) and facts_equal

    notes = [
        "两种切法对交接分区 [0,60) 的 6 笔写（w-01..w-04,w-06,w-07）最终归属均为 cold:c-P-hour-1；",
        "交接后 w-08（更正 w-02）与 w-09（迟到新行）在两种切法下均为 patch-1/patch-2；",
        "w-07 的重启重投在两条路径都被 write_id 幂等去重。",
    ]
    return Comparison(pause=pa, parallel=pb, write_facts_equal=facts_equal,
                      slice_equivalent=slice_eq, ownership_diffs=diffs,
                      invariants_ok=invariants_ok, notes=notes)
