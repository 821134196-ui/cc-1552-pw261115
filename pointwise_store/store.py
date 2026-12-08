"""核心库：:class:`PointwiseStore` 把日志、三层存储、路由与读投影粘在一起。

线程模型：所有状态变更在 ``self._lock``（RLock）内线性化；写闸门与
in-flight 计数由绑定同一把锁的 Condition 协调。日志追加自带锁，可在锁内调用。
"""

from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Any, Optional

from .errors import (
    CutoverError,
    PartitionNotFound,
    StaleHandleError,
    UnknownTarget,
    WritePaused,
)
from .handles import HotHandle
from .journal import Journal
from .model import (
    EffectiveRow,
    Op,
    Ownership,
    SliceRead,
    Tier,
    Write,
)
from .zones import ColdSegment, ColdZone, HotZone, PatchTable


@dataclass
class PartitionState:
    pid: str
    lo: int
    hi: int
    handed: bool = False
    segment_id: Optional[str] = None
    handover_seq: int = 0
    handed_tick: int = 0


@dataclass
class CommitResult:
    write: Write
    ownership: Ownership
    dedup: bool = False
    route: str = "hot"                 # "hot" | "patch"
    patch_id: Optional[str] = None

    @property
    def owner(self) -> str:
        return self.ownership.owner


class PointwiseStore:
    """热区 + 只读冷区 + 补丁表的小库。"""

    def __init__(self, journal_path: Optional[str] = None, name: str = "store"):
        self.name = name
        self.journal = Journal(journal_path)
        self._lock = threading.RLock()
        self._cond = threading.Condition(self._lock)

        self.seq = 0                    # 已提交写的单调序号
        self._tick = 0                  # 逻辑时钟
        self._handle_counter = 0
        self._segment_counter = 0

        self.writes: dict[str, Write] = {}
        self.ownership: dict[str, Ownership] = {}
        self.handles: dict[str, HotHandle] = {}
        self.handle_events: list[dict[str, Any]] = []

        self.partitions: dict[str, PartitionState] = {}
        self.hot = HotZone()
        self.cold = ColdZone()
        self.patches = PatchTable()

        self.gate_paused = False
        self.gate_id: Optional[str] = None
        self.inflight = 0

        self.journal.append("store_opened", name=name,
                            journal_path=journal_path)

    # ------------------------------------------------------------------ clock
    def _next_tick(self) -> int:
        self._tick += 1
        return self._tick

    # ------------------------------------------------------------- partitions
    def register_partition(self, pid: str, lo: int, hi: int) -> PartitionState:
        with self._lock:
            if pid in self.partitions:
                return self.partitions[pid]
            p = PartitionState(pid=pid, lo=lo, hi=hi)
            self.partitions[pid] = p
            self.journal.append("partition_registered", pid=pid, lo=lo, hi=hi)
            return p

    def partition_for_ts(self, ts: int) -> Optional[PartitionState]:
        for p in self.partitions.values():
            if p.lo <= ts < p.hi:
                return p
        return None

    # ---------------------------------------------------------------- handles
    def open_handle(self, client_id: str, handle_id: Optional[str] = None,
                    strict: bool = False) -> HotHandle:
        with self._lock:
            gen = self.hot.active() if self.hot.active_id else self.hot.new_generation(
                opened_seq=self.seq)
            self._handle_counter += 1
            hid = handle_id or f"h-{self._handle_counter}"
            h = HotHandle(handle_id=hid, client_id=client_id,
                          pinned_generation=gen.generation_id,
                          opened_seq=self.seq, store=self, strict=strict)
            self.handles[hid] = h
            self.handle_events.append({"handle_id": hid, "client_id": client_id,
                                       "generation": gen.generation_id, "action": "opened"})
            self.journal.append("handle_opened", handle_id=hid, client_id=client_id,
                                generation=gen.generation_id, strict=strict)
            return h

    # ------------------------------------------------------------------ gate
    def pause_gate(self, reason: str = "pause-cutover") -> dict[str, Any]:
        """关闭写闸门（短暂停写）。已通过检查的在途提交会被 drain 等完。"""
        with self._lock:
            if self.gate_paused:
                return {"gate_id": self.gate_id, "already_paused": True}
            self.gate_id = f"gate-{self._next_tick()}"
            self.gate_paused = True
            self.journal.append("write_gate_paused", gate_id=self.gate_id, reason=reason)
            return {"gate_id": self.gate_id, "already_paused": False}

    def resume_gate(self) -> dict[str, Any]:
        with self._lock:
            gid = self.gate_id
            self.gate_paused = False
            self.gate_id = None
            self._cond.notify_all()
            self.journal.append("write_gate_resumed", gate_id=gid)
            return {"gate_id": gid}

    def drain(self, timeout: float = 5.0) -> bool:
        """等待所有在途写提交完成。返回是否在超时内排空。"""
        with self._cond:
            ok = self._cond.wait_for(lambda: self.inflight == 0, timeout=timeout)
            self.journal.append("drain_completed", inflight=self.inflight, drained=ok)
            return ok

    # ----------------------------------------------------------------- writes
    def write(self, w: Write, *, handle: Optional[HotHandle] = None) -> CommitResult:
        """提交一笔写。幂等：相同 ``write_id`` 重投返回既有归属，绝不双计。"""
        # 闸门检查 + 在途计数在同一临界区，保证与 pause 线性化。
        with self._cond:
            if self.gate_paused:
                self.journal.append(
                    "write_rejected_paused", write_id=w.write_id, key=w.key, ts=w.ts,
                    author=w.author, gate_id=self.gate_id)
                raise WritePaused(
                    f"write {w.write_id} rejected: gate {self.gate_id} paused",
                    gate_id=self.gate_id)
            self.inflight += 1
        try:
            with self._lock:
                return self._commit_locked(w, handle)
        finally:
            with self._cond:
                self.inflight -= 1
                self._cond.notify_all()

    def _commit_locked(self, w: Write, handle: Optional[HotHandle]) -> CommitResult:
        # 幂等重投（老写端重启后的 outbox 重试 / 客户端超时重发）
        existing = self.writes.get(w.write_id)
        if existing is not None:
            owner = self.ownership[w.write_id]
            self.journal.append("write_redelivered", write_id=w.write_id,
                                existing_owner=owner.to_dict(),
                                author=w.author,
                                via_handle=handle.handle_id if handle else None)
            return CommitResult(write=existing, ownership=owner, dedup=True,
                                route="patch" if owner.tier == Tier.PATCH else "hot",
                                patch_id=(owner.zone_id if owner.tier == Tier.PATCH else None))

        if w.op in (Op.CORRECT, Op.DELETE):
            if not w.target_id or w.target_id not in self.writes:
                raise UnknownTarget(
                    f"{w.op.value} {w.write_id} targets unknown write {w.target_id!r}")

        seq = self.seq + 1
        self.seq = seq
        tick = self._next_tick()
        cw = w.committed(seq, tick)
        self.writes[cw.write_id] = cw

        pstate = self.partition_for_ts(cw.ts)
        if pstate is not None and pstate.handed:
            reason = ("post_handover_correction" if cw.op == Op.CORRECT
                     else "post_handover_delete" if cw.op == Op.DELETE
                     else "post_handover_late")
            patch = self.patches.commit(cw, reason=reason, seq=seq)
            owner = Ownership(
                write_id=cw.write_id, tier=Tier.PATCH,
                owner_id=f"patch:{patch.patch_id}", zone_id=patch.patch_id,
                assigned_seq=seq, reason=reason)
            self.ownership[cw.write_id] = owner
            self.journal.append("write_committed", write=cw.to_dict(),
                                owner=owner.to_dict(), route="patch",
                                patch_id=patch.patch_id,
                                via_handle=handle.handle_id if handle else None)
            self.journal.append("patch_committed", patch_id=patch.patch_id,
                                write_id=cw.write_id, reason=reason, seq=seq,
                                author=cw.author)
            return CommitResult(cw, owner, route="patch", patch_id=patch.patch_id)

        gen = self.hot.active() if self.hot.active_id else self.hot.new_generation(
            opened_seq=seq)
        gen.add(cw.write_id)
        where = (f"partition {pstate.pid} unhanded" if pstate is not None
                 else "no partition covers ts")
        owner = Ownership(
            write_id=cw.write_id, tier=Tier.HOT,
            owner_id=f"hot:{gen.generation_id}", zone_id=gen.generation_id,
            assigned_seq=seq, reason=f"committed to active hot {gen.generation_id} ({where})")
        self.ownership[cw.write_id] = owner
        self.journal.append("write_committed", write=cw.to_dict(),
                            owner=owner.to_dict(), route="hot",
                            generation=gen.generation_id,
                            via_handle=handle.handle_id if handle else None)
        return CommitResult(cw, owner, route="hot")

    # ------------------------------------------------------------- cold build
    def build_cold_segment(self, pid: str, segment_id: Optional[str] = None,
                           *, base_seq: Optional[int] = None) -> ColdSegment:
        """并行建冷区的快照基点：捕获分区内 ``seq <= base_seq`` 的热区写。"""
        with self._lock:
            p = self.partitions.get(pid)
            if p is None:
                raise PartitionNotFound(pid)
            if p.handed:
                raise CutoverError(f"partition {pid} already handed to {p.segment_id}")
            self._segment_counter += 1
            sid = segment_id or f"c-{pid}-{self._segment_counter}"
            base = self.seq if base_seq is None else base_seq
            seg = ColdSegment(segment_id=sid, partition_id=pid, lo=p.lo, hi=p.hi,
                              built_base_seq=base)
            ids = [wid for wid, w in sorted(self.writes.items(),
                                            key=lambda kv: kv[1].ingest_seq)
                   if p.lo <= w.ts < p.hi
                   and self.ownership[wid].tier == Tier.HOT
                   and w.ingest_seq <= base]
            seg.merge(ids)
            self.cold.add(seg)
            self.journal.append("cold_build_started", segment=sid, pid=pid,
                                lo=p.lo, hi=p.hi, base_seq=base,
                                captured=seg.ids())
            return seg

    def catch_up_segment(self, seg: ColdSegment) -> list[str]:
        """把快照基点之后落入热区的本分片写（含迟到记录）追平进段。"""
        with self._lock:
            p = self.partitions[seg.partition_id]
            new_ids = [wid for wid, w in sorted(self.writes.items(),
                                                key=lambda kv: kv[1].ingest_seq)
                       if p.lo <= w.ts < p.hi
                       and self.ownership[wid].tier == Tier.HOT
                       and wid not in seg.records]
            merged = seg.merge(new_ids)
            self.journal.append("cold_catchup_merged", segment=seg.segment_id,
                                base_seq=seg.built_base_seq, merged=merged)
            return merged

    def confirm_late(self, seg: ColdSegment, write_ids: list[str]) -> list[str]:
        """冷区对迟到记录逐一确认（ack）。"""
        with self._lock:
            done = seg.confirm_late(write_ids)
            self.journal.append("cold_late_confirmed", segment=seg.segment_id,
                                write_ids=done)
            return done

    def publish_segment(self, seg: ColdSegment, *, rotate_hot: bool = True) -> ColdSegment:
        """原子发布冷段并完成交接切换（线性化点）。

        发布前最后再扫一次热区，把任何刚提交的本分片写闭合并入段；随后逐笔
        把归属 HOT→COLD 并从热代际索引移除；标记分区已交接；轮换热代际。
        之后到达的本分片写由 :meth:`write` 路由到补丁表。
        """
        with self._lock:
            p = self.partitions.get(seg.partition_id)
            if p is None:
                raise PartitionNotFound(seg.partition_id)
            if p.handed:
                raise CutoverError(f"partition {p.pid} already published")

            # 闭合窗口：发布瞬间仍在热区的本分片写全部并入，杜绝漏并。
            stragglers = [wid for wid, w in sorted(
                self.writes.items(), key=lambda kv: kv[1].ingest_seq)
                if p.lo <= w.ts < p.hi
                and self.ownership[wid].tier == Tier.HOT
                and wid not in seg.records]
            seg.merge(stragglers)

            moved: list[str] = []
            for wid in seg.ids():
                old = self.ownership[wid]
                if old.tier == Tier.HOT:
                    gen = self.hot.get(old.zone_id)
                    if gen is not None:
                        gen.remove(wid)
                new = Ownership(
                    write_id=wid, tier=Tier.COLD, owner_id=f"cold:{seg.segment_id}",
                    zone_id=seg.segment_id, assigned_seq=self.seq,
                    reason=f"merged into read-only cold segment {seg.segment_id} at handover")
                self.ownership[wid] = new
                moved.append(wid)
                self.journal.append("ownership_moved", write_id=wid,
                                    from_owner=old.to_dict(), to_owner=new.to_dict(),
                                    reason="handover-publish")

            seg.published = True
            seg.published_seq = self.seq
            p.handed = True
            p.segment_id = seg.segment_id
            p.handover_seq = self.seq
            p.handed_tick = self._next_tick()

            self.journal.append("cold_published", segment=seg.segment_id, pid=p.pid,
                                lo=p.lo, hi=p.hi, write_ids=seg.ids(), moved=moved,
                                publish_seq=self.seq, late_confirmed=list(seg.late_confirmed))
            self.journal.append("handover_switched", pid=p.pid,
                                segment=seg.segment_id, watermark_seq=self.seq)

            if rotate_hot and self.hot.active_id is not None:
                old_active = self.hot.active()
                new_gen = self.hot.rotate(
                    self.seq, relocate_gid=old_active.generation_id,
                    relocated_segment=seg.segment_id)
                self.journal.append("hot_generation_rotated",
                                    old_generation=old_active.generation_id,
                                    new_generation=new_gen.generation_id,
                                    relocated_segment=seg.segment_id)
            elif rotate_hot:
                # 此前没有任何热代际（分区内无热区写、也未开过句柄）；
                # 后续写入会在提交时懒建活跃代际。
                self.journal.append("hot_rotation_skipped", reason="no-active-generation",
                                    segment=seg.segment_id)
            return seg

    # ------------------------------------------------------------------ reads
    def read_slice(self, start: int, end: int, key: Optional[str] = None,
                   *, via_handle: Optional[HotHandle] = None,
                   apply_corrections: bool = True,
                   strict_handle: bool = False) -> SliceRead:
        """读取时间片 ``[start, end)`` 的统一视图。

        从 cold 段、patch 表、所有 hot 代际收集，按 write_id 去重并与归属
        目录交叉校验；随后按提交顺序折叠更正 / 删除到对应 PUT 行。
        """
        with self._lock:
            notes: list[str] = []
            if via_handle is not None:
                gen = self.hot.get(via_handle.pinned_generation)
                if strict_handle and (gen is None or gen.sealed):
                    raise StaleHandleError(
                        via_handle.handle_id, via_handle.pinned_generation,
                        relocated_to=gen.relocated_to if gen else None,
                        active_generation=self.hot.active_id)
                if gen is None:
                    notes.append(
                        f"handle {via_handle.handle_id} pinned generation "
                        f"{via_handle.pinned_generation} no longer exists; routed via catalog")
                elif gen.sealed:
                    reloc = f"，其分区数据已迁往 cold:{gen.relocated_to}" if gen.relocated_to else ""
                    notes.append(
                        f"handle {via_handle.handle_id} 绑定的 hot:{gen.generation_id} "
                        f"已封存{reloc}；统一路由为 cold+patch+active hot:{self.hot.active_id}")
                else:
                    notes.append(
                        f"handle {via_handle.handle_id} 绑定的 hot:{gen.generation_id} 仍为活跃代际")

            # 1) 从各层容器收集（带每层来源）
            collected: dict[str, Write] = {}
            zone_source: dict[str, str] = {}
            dup: list[str] = []

            def take(w: Write, source: str) -> None:
                if not (start <= w.ts < end):
                    return
                if key is not None and w.key != key:
                    return
                if w.write_id in collected:
                    if collected[w.write_id].to_dict() != w.to_dict():
                        dup.append(w.write_id)  # 同 id 不同内容：日志里不应发生
                    return
                collected[w.write_id] = w
                zone_source[w.write_id] = source

            for seg in self.cold.published_segments():
                for wid in seg.ids():
                    take(self.writes[wid], f"cold:{seg.segment_id}")
            for pid in self.patches.patch_ids():
                patch = self.patches.patches[pid]
                take(self.writes[patch.write_id], f"patch:{pid}")
            for gen in self.hot.all_generations():
                for wid in gen.ids():
                    take(self.writes[wid], f"hot:{gen.generation_id}")

            # 2) 与规范表 / 归属目录交叉校验：缺行补路由，双计检查
            anomalies: list[str] = []
            expected = {wid: w for wid, w in self.writes.items()
                        if start <= w.ts < end and (key is None or w.key == key)}
            for wid in expected:
                owner = self.ownership[wid]
                if wid not in collected:
                    anomalies.append(f"missing-from-zones:{wid}:resolved-via-{owner.owner}")
                    collected[wid] = self.writes[wid]
                    zone_source[wid] = owner.owner
                elif zone_source[wid] != owner.owner:
                    # 容器索引与归属目录不一致时以归属目录为准并记录
                    anomalies.append(
                        f"owner-mismatch:{wid}:zone={zone_source[wid]}:catalog={owner.owner}")
                    zone_source[wid] = owner.owner
            for wid in list(collected):
                if wid not in expected:
                    # 校正写的 ts 可能与目标点对齐；这里只按自身 ts 过滤，不会发生越界
                    anomalies.append(f"unexpected-out-of-slice:{wid}")

            raw = sorted(collected.values(), key=lambda w: (w.ingest_seq, w.write_id))
            sources = {wid: self.ownership[wid].owner for wid in collected}

            # 3) 折叠更正 / 删除到 PUT 基点
            rows: list[EffectiveRow] = []
            if apply_corrections:
                acc: dict[str, dict[str, Any]] = {}
                for w in raw:
                    if w.op == Op.PUT:
                        acc[w.write_id] = {
                            "key": w.key, "ts": w.ts, "value": w.value,
                            "deleted": False, "base": w.write_id, "winning": w.write_id,
                            "contrib": [w.write_id],
                        }
                for w in raw:
                    if w.op in (Op.CORRECT, Op.DELETE):
                        target = self.writes.get(w.target_id or "")
                        if target is None:
                            anomalies.append(f"dangling-correction:{w.write_id}")
                            continue
                        a = acc.get(target.write_id)
                        if a is None:
                            # 目标基点不在本切片（时间不对齐）——记录但不凭空造行
                            notes.append(
                                f"correction {w.write_id} targets {target.write_id} "
                                f"outside slice [{start},{end})")
                            continue
                        if w.op == Op.CORRECT:
                            a["value"] = w.value
                            a["winning"] = w.write_id
                        else:
                            a["deleted"] = True
                            a["winning"] = w.write_id
                        a["contrib"].append(w.write_id)
                for a in sorted(acc.values(), key=lambda x: (x["ts"], x["key"], x["base"])):
                    rows.append(EffectiveRow(
                        key=a["key"], ts=a["ts"], value=a["value"], deleted=a["deleted"],
                        base_write_id=a["base"], winning_write_id=a["winning"],
                        contributing_write_ids=tuple(a["contrib"]),
                        owners=tuple(sources.get(cid, self.ownership[cid].owner)
                                     for cid in a["contrib"])))
            else:
                for w in raw:
                    rows.append(EffectiveRow(
                        key=w.key, ts=w.ts, value=w.value, deleted=w.op == Op.DELETE,
                        base_write_id=w.write_id, winning_write_id=w.write_id,
                        contributing_write_ids=(w.write_id,), owners=(sources[w.write_id],)))

            return SliceRead(start=start, end=end, key=key, rows=rows, raw_writes=raw,
                             sources=sources, duplicates_skipped=dup, anomalies=anomalies,
                             routing_notes=notes)

    def legacy_generation_scan(self, gid: str, start: int, end: int,
                              key: Optional[str] = None) -> list[Write]:
        """老客户端朴素地直接扫旧热代际对象（跟随 relocation 指针，但不看补丁表）。"""
        with self._lock:
            gen = self.hot.get(gid)
            if gen is None:
                return []
            out: list[Write] = []
            ids = list(gen.ids())
            if gen.relocated_to:
                seg = self.cold.get(gen.relocated_to)
                if seg is not None:
                    ids.extend(wid for wid in seg.ids() if wid not in ids)
            for wid in ids:
                w = self.writes.get(wid)
                if w is None:
                    continue
                if start <= w.ts < end and (key is None or w.key == key):
                    out.append(w)
            return sorted(out, key=lambda w: w.ingest_seq)

    # ------------------------------------------------------------- inspection
    def attribution_map(self) -> dict[str, Ownership]:
        return dict(self.ownership)

    def replay_report(self):
        from .replay import replay_events
        return replay_events(self.journal.events)

    def snapshot_counts(self) -> dict[str, int]:
        with self._lock:
            return {
                "writes": len(self.writes),
                "hot_generations": len(self.hot.generations),
                "hot_indexed": sum(len(g.ids()) for g in self.hot.all_generations()),
                "cold_segments": len(self.cold.segments),
                "cold_published": len(self.cold.published_segments()),
                "cold_indexed": sum(len(s.ids()) for s in self.cold.published_segments()),
                "patches": len(self.patches.order),
                "handles": len(self.handles),
                "journal_events": len(self.journal.events),
            }
