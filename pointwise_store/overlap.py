"""交叠恢复编排：冷区确认迟到、补丁先提交、原写端重启三件事同时推进。

提供两种等价执行：

* :func:`execute_overlap_deterministic` —— 协作式步序脚本，三个 actor 的步骤
  在同一条逻辑时间轴上交错，actor 区间两两相交，便于测试与逐行解释；
* :func:`execute_overlap_threaded` —— 三个真实线程 + Event 协调，复现真实
  并发交叠；落库状态与确定性版本完全一致。

关键顺序约束：补丁 w-08 的提交序号严格早于重启端恢复后的新写 w-10
（“补丁先提交，原写端再恢复写”）；重启端对 w-07 的 outbox 重投必须幂等命中。
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Any, Optional

from .errors import StaleHandleError
from .replay import verify_slice
from .scenario import Scenario, build_scenario
from .store import PointwiseStore
from .trace import TraceRecorder


@dataclass
class OverlapOutcome:
    mode: str
    scenario: Scenario
    store: PointwiseStore
    trace: TraceRecorder
    overlap: bool
    ordering_checks: list[dict[str, Any]] = field(default_factory=list)
    checks: dict[str, dict[str, Any]] = field(default_factory=dict)
    errors: list[str] = field(default_factory=list)
    wall_intervals_ms: dict[str, tuple[float, float]] = field(default_factory=dict)

    def attribution_rows(self):
        return self.store.replay_report().attribution_rows()


def _common_checks(store: PointwiseStore, scn: Scenario) -> dict[str, dict[str, Any]]:
    return {
        f"P[{scn.lo},{scn.hi})": verify_slice(store, scn.lo, scn.hi),
        f"new[{scn.boundary},120)": verify_slice(store, scn.boundary, 120),
        "[0,120)": verify_slice(store, 0, 120),
    }


def _ordering_checks(store: PointwiseStore) -> list[dict[str, Any]]:
    seq = {wid: w.ingest_seq for wid, w in store.writes.items()}
    checks: list[dict[str, Any]] = []
    w8 = seq.get("w-08", 0)
    w10 = seq.get("w-10", 0)
    checks.append({
        "check": "patch-w-08-committed-before-restart-w-10",
        "ok": 0 < w8 < w10, "w8_seq": w8, "w10_seq": w10,
        "detail": f"补丁 w-08(seq={w8}) 先于重启端新写 w-10(seq={w10}) 提交",
    })
    w7_owner = store.ownership.get("w-07")
    checks.append({
        "check": "w-07-redelivery-dedup-to-cold",
        "ok": w7_owner is not None and w7_owner.tier.value == "cold"
              and w7_owner.zone_id == "c-P-hour-1",
        "owner": w7_owner.owner if w7_owner else None,
        "detail": "重启 outbox 重投 w-07 被 write_id 幂等去重，最终归属冷段 c-P-hour-1",
    })
    w8_owner = store.ownership.get("w-08")
    checks.append({
        "check": "correction-w-08-in-patch-table",
        "ok": w8_owner is not None and w8_owner.tier.value == "patch",
        "owner": w8_owner.owner if w8_owner else None,
    })
    w9_owner = store.ownership.get("w-09")
    checks.append({
        "check": "late-w-09-in-patch-table",
        "ok": w9_owner is not None and w9_owner.tier.value == "patch",
        "owner": w9_owner.owner if w9_owner else None,
    })
    w10_owner = store.ownership.get("w-10")
    checks.append({
        "check": "restart-w-10-in-new-hot-generation",
        "ok": w10_owner is not None and w10_owner.tier.value == "hot"
              and w10_owner.zone_id == "g2",
        "owner": w10_owner.owner if w10_owner else None,
    })
    return checks


def _wall_intervals(tr: TraceRecorder) -> dict[str, tuple[float, float]]:
    out: dict[str, tuple[float, float]] = {}
    by_actor: dict[str, list[float]] = {}
    for s in tr.steps:
        by_actor.setdefault(s.actor, []).append(s.wall_ms)
    for actor, ts in by_actor.items():
        out[actor] = (min(ts), max(ts))
    return out


# ====================================================== deterministic interleaving
def execute_overlap_deterministic(scn: Optional[Scenario] = None, *,
                                  store: Optional[PointwiseStore] = None,
                                  trace: Optional[TraceRecorder] = None) -> OverlapOutcome:
    scn = scn or build_scenario()
    store = store or PointwiseStore(name="overlap-deterministic")
    tr = trace or TraceRecorder()

    store.register_partition(scn.pid, scn.lo, scn.hi)
    h_old = store.open_handle("writer-A")
    h_b = store.open_handle("writer-B")

    # 预备：交接前基础写 w1..w5 已在 g1
    for w in scn.initial:
        r = store.write(w, handle=h_old)
        tr.record("setup", "initial-writes", f"预载 {w.write_id} → {r.owner}",
                  seq=r.write.ingest_seq)

    def rec(actor, phase, desc, wid=None):
        seqv = store.writes[wid].ingest_seq if wid and wid in store.writes else 0
        return tr.record(actor, phase, desc, seq=seqv)

    # --- 三个 actor 的步骤在同一逻辑轴上交错（区间两两相交） ---
    seg = store.build_cold_segment(scn.pid)
    rec("cold", "build",
        f"冷区开始并行建段 {seg.segment_id}：快照基点 seq={seg.built_base_seq}，"
        f"捕获 {seg.ids()}（构建不阻塞写入）")

    store.journal.append("writer_restarted", author="writer-A", epoch=2,
                         reason="crash-recovery", outbox=["w-06", "w-07"])
    rec("restart", "restart-begin",
        "原写端 writer-A 进程重启，加载本地 outbox（内含迟到记录 w-06/w-07 未确认副本）")

    w6 = scn.late[0]
    w7 = scn.late[1]
    r6 = store.write(w6, handle=h_old)
    rec("restart", "outbox-replay",
        f"重启端重放迟到 w-06 {w6.key}@{w6.ts} → {r6.owner}（基点之后的热区增量）", "w-06")
    r7 = store.write(w7, handle=h_old)
    rec("restart", "outbox-replay",
        f"重启端重放迟到 w-07 {w7.key}@{w7.ts} → {r7.owner}", "w-07")

    merged = store.catch_up_segment(seg)
    tr.record("cold", "catchup", f"冷区追平增量并并入段：{merged}")
    confirmed = store.confirm_late(seg, ["w-06", "w-07"])
    tr.record("cold", "confirm-late",
              f"冷区对迟到记录确认（ack）：{confirmed} —— 迟到归属由此定为 cold:{seg.segment_id}")

    tr.record("patch", "prepare",
              "补丁提交器就位：交接后更正 w-08（w-02 值 101.0→101.5）排队，"
              "等待切换线性化点；承诺补丁先于重启端恢复写提交")

    pub = store.publish_segment(seg)
    tr.record("cold", "publish",
              f"冷段 {pub.segment_id} 发布并切换分区 {scn.pid}；热代际 g1→{store.hot.active_id}")

    r8 = store.write(scn.corrections[0], handle=h_b)
    tr.record("patch", "commit-first",
              f"补丁表先提交 {r8.write.write_id}（更正 w-02）→ {r8.owner}，"
              f"seq={r8.write.ingest_seq}：补丁先提交完成", seq=r8.write.ingest_seq)

    r9 = store.write(scn.post_late[0], handle=h_b)
    tr.record("patch", "commit",
              f"补丁表提交交接后迟到新行 {r9.write.write_id} → {r9.owner}",
              seq=r9.write.ingest_seq)

    rd = store.write(scn.restart_redeliver, handle=h_old)
    tr.record("restart", "redeliver-dedup",
              f"重启端再次重投 outbox 中的 w-07 副本 → 幂等命中 {rd.owner}（dedup={rd.dedup}）",
              seq=rd.write.ingest_seq)

    try:
        h_old.read_slice(scn.lo, scn.hi, strict=True)
        stale_raised = False
    except StaleHandleError as exc:
        stale_raised = True
        tr.record("restart", "stale-handle",
                  f"老句柄 {h_old.handle_id} 严格读发现绑定代际已封存：{exc}")
    tol = h_old.read_slice(scn.lo, scn.hi)
    h_new = h_old.refresh()
    tr.record("restart", "handle-refresh",
              f"容忍模式老句柄仍读全 {len(tol.raw_writes)} 行（strict 抛错={stale_raised}）；"
              f"重新握手得到 {h_new.handle_id} 绑定 {h_new.pinned_generation}")

    r10 = store.write(scn.restart_new, handle=h_new)
    tr.record("restart", "resume-write",
              f"补丁已提交，重启端经新句柄恢复写入 {r10.write.write_id} → {r10.owner}",
              seq=r10.write.ingest_seq)

    overlap = tr.overlaps(("cold", "restart", "patch"))
    outcome = OverlapOutcome(
        mode="deterministic-interleaving", scenario=scn, store=store, trace=tr,
        overlap=overlap, ordering_checks=_ordering_checks(store),
        checks=_common_checks(store, scn), wall_intervals_ms=_wall_intervals(tr))
    return outcome


# ====================================================== real threaded overlap
def execute_overlap_threaded(scn: Optional[Scenario] = None, *,
                              store: Optional[PointwiseStore] = None,
                              trace: Optional[TraceRecorder] = None,
                              timeout: float = 10.0) -> OverlapOutcome:
    scn = scn or build_scenario()
    store = store or PointwiseStore(name="overlap-threaded")
    tr = trace or TraceRecorder()
    errors: list[str] = []

    store.register_partition(scn.pid, scn.lo, scn.hi)
    h_old = store.open_handle("writer-A")
    for w in scn.initial:
        r = store.write(w, handle=h_old)
        tr.record("setup", "initial-writes", f"预载 {w.write_id} → {r.owner}",
                  seq=r.write.ingest_seq)

    build_done = threading.Event()
    late_delivered = threading.Event()
    published = threading.Event()
    patch_first_done = threading.Event()

    seg_holder: dict[str, Any] = {}

    def cold_actor() -> None:
        try:
            tr.record("cold", "build", "冷区线程：并行建段，取快照基点")
            seg = store.build_cold_segment(scn.pid)
            seg_holder["seg"] = seg
            build_done.set()
            if not late_delivered.wait(timeout):
                raise TimeoutError("waiting late_delivered")
            merged = store.catch_up_segment(seg)
            tr.record("cold", "catchup", f"冷区线程追平增量：{merged}")
            confirmed = store.confirm_late(seg, ["w-06", "w-07"])
            tr.record("cold", "confirm-late", f"冷区线程确认迟到：{confirmed}")
            store.publish_segment(seg)
            tr.record("cold", "publish", "冷区线程发布冷段并完成交接切换，g1→g2")
            published.set()
        except Exception as exc:  # noqa: BLE001 - 收集到主线程断言
            errors.append(f"cold actor: {type(exc).__name__}: {exc}")

    def restart_actor() -> None:
        try:
            tr.record("restart", "restart-begin", "写端线程：writer-A 重启，加载 outbox")
            store.journal.append("writer_restarted", author="writer-A", epoch=2,
                                 reason="crash-recovery-threaded",
                                 outbox=["w-06", "w-07"])
            if not build_done.wait(timeout):
                raise TimeoutError("waiting build_done")
            r6 = store.write(scn.late[0], handle=h_old)
            tr.record("restart", "outbox-replay", f"重放 w-06 → {r6.owner}", seq=r6.write.ingest_seq)
            r7 = store.write(scn.late[1], handle=h_old)
            tr.record("restart", "outbox-replay", f"重放 w-07 → {r7.owner}", seq=r7.write.ingest_seq)
            late_delivered.set()
            if not published.wait(timeout):
                raise TimeoutError("waiting published")
            rd = store.write(scn.restart_redeliver, handle=h_old)
            tr.record("restart", "redeliver-dedup",
                      f"重投 w-07 副本 dedup={rd.dedup} → {rd.owner}", seq=rd.write.ingest_seq)
            if not patch_first_done.wait(timeout):
                raise TimeoutError("waiting patch_first_done")
            try:
                h_old.read_slice(scn.lo, scn.hi, strict=True)
            except StaleHandleError as exc:
                tr.record("restart", "stale-handle", f"老句柄严格探测：{exc}")
            h_new = h_old.refresh()
            r10 = store.write(scn.restart_new, handle=h_new)
            tr.record("restart", "resume-write", f"补丁已先提交，恢复写 w-10 → {r10.owner}",
                      seq=r10.write.ingest_seq)
        except Exception as exc:  # noqa: BLE001
            errors.append(f"restart actor: {type(exc).__name__}: {exc}")

    def patch_actor() -> None:
        try:
            if not published.wait(timeout):
                raise TimeoutError("patch waiting published")
            h_b = store.open_handle("writer-B")
            r8 = store.write(scn.corrections[0], handle=h_b)
            tr.record("patch", "commit-first",
                      f"补丁线程先提交 w-08 → {r8.owner}（seq={r8.write.ingest_seq}）",
                      seq=r8.write.ingest_seq)
            patch_first_done.set()
            r9 = store.write(scn.post_late[0], handle=h_b)
            tr.record("patch", "commit", f"补丁线程提交 w-09 → {r9.owner}",
                      seq=r9.write.ingest_seq)
        except Exception as exc:  # noqa: BLE001
            errors.append(f"patch actor: {type(exc).__name__}: {exc}")

    threads = [
        threading.Thread(target=cold_actor, name="cold-confirm", daemon=True),
        threading.Thread(target=restart_actor, name="writer-restart", daemon=True),
        threading.Thread(target=patch_actor, name="patch-committer", daemon=True),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=timeout + 2)
    alive = [t.name for t in threads if t.is_alive()]
    if alive:
        errors.append(f"threads still alive after join: {alive}")

    overlap = tr.overlaps(("cold", "restart", "patch"))
    return OverlapOutcome(
        mode="threaded-overlap", scenario=scn, store=store, trace=tr,
        overlap=overlap, ordering_checks=_ordering_checks(store),
        checks=_common_checks(store, scn), errors=errors,
        wall_intervals_ms=_wall_intervals(tr))
