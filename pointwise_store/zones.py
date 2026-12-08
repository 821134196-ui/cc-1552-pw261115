"""三个存储层：热区代际、只读冷段、补丁表。

容器只维护 ``write_id`` 的有序索引与元数据；记录本体保存在
:class:`PointwiseStore` 的规范表中，归属以 store 的 ownership 目录为准。
迁移（move）= 改归属 + 改索引，因此同一笔写在任一时刻只存在于一个容器。
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Optional

from .model import Patch, Write


@dataclass
class HotGeneration:
    """热区的一个代际。切换时当前代被封存（sealed）但保留可读索引。"""

    generation_id: str
    opened_seq: int
    records: list[str] = field(default_factory=list)          # write_id 有序
    sealed: bool = False
    sealed_seq: Optional[int] = None
    relocated_to: Optional[str] = None                       # 交接后 P 分区迁往的冷段
    client_id: Optional[str] = None
    _lock: threading.RLock = field(default_factory=threading.RLock, repr=False)

    def add(self, write_id: str) -> None:
        with self._lock:
            if write_id not in self.records:
                self.records.append(write_id)

    def remove(self, write_id: str) -> None:
        with self._lock:
            if write_id in self.records:
                self.records.remove(write_id)

    def ids(self) -> list[str]:
        with self._lock:
            return list(self.records)

    def seal(self, seq: int, relocated_to: Optional[str] = None) -> None:
        with self._lock:
            self.sealed = True
            self.sealed_seq = seq
            if relocated_to is not None:
                self.relocated_to = relocated_to


class HotZone:
    """热区：多个代际，始终有一个 active。"""

    def __init__(self) -> None:
        self.generations: dict[str, HotGeneration] = {}
        self.active_id: Optional[str] = None
        self._lock = threading.RLock()
        self._gen_counter = 0

    def new_generation(self, opened_seq: int, client_id: Optional[str] = None,
                       generation_id: Optional[str] = None) -> HotGeneration:
        with self._lock:
            self._gen_counter += 1
            gid = generation_id or f"g{self._gen_counter}"
            gen = HotGeneration(generation_id=gid, opened_seq=opened_seq,
                                client_id=client_id)
            self.generations[gid] = gen
            self.active_id = gid
            return gen

    def active(self) -> HotGeneration:
        if self.active_id is None:
            raise RuntimeError("hot zone has no active generation")
        return self.generations[self.active_id]

    def get(self, gid: str) -> Optional[HotGeneration]:
        return self.generations.get(gid)

    def rotate(self, seq: int, *, relocate_gid: Optional[str] = None,
               relocated_segment: Optional[str] = None) -> HotGeneration:
        """封存当前代（可记录其迁出冷段）并开新代。"""
        with self._lock:
            old = self.active()
            old.seal(seq, relocated_to=relocated_segment if relocate_gid == old.generation_id
                     else old.relocated_to)
            new = self.new_generation(opened_seq=seq)
            return new

    def all_generations(self) -> list[HotGeneration]:
        return list(self.generations.values())


@dataclass
class ColdSegment:
    """只读冷段：一个时间分区交接后的不可变（发布后）载体。"""

    segment_id: str
    partition_id: str
    lo: int
    hi: int                       # 时间片 [lo, hi)
    records: list[str] = field(default_factory=list)
    published: bool = False
    built_base_seq: int = 0       # 并行建段时的快照基点
    published_seq: int = 0
    late_confirmed: list[str] = field(default_factory=list)
    _lock: threading.RLock = field(default_factory=threading.RLock, repr=False)

    def add(self, write_id: str) -> None:
        with self._lock:
            if write_id not in self.records:
                self.records.append(write_id)

    def merge(self, write_ids: list[str]) -> list[str]:
        added: list[str] = []
        with self._lock:
            for wid in write_ids:
                if wid not in self.records:
                    self.records.append(wid)
                    added.append(wid)
        return added

    def confirm_late(self, write_ids: list[str]) -> list[str]:
        with self._lock:
            done = [w for w in write_ids if w not in self.late_confirmed]
            self.late_confirmed.extend(done)
            return done

    def ids(self) -> list[str]:
        with self._lock:
            return list(self.records)

    def covers(self, ts: int) -> bool:
        return self.lo <= ts < self.hi


class ColdZone:
    """冷区：已发布冷段的目录；发布后只读。"""

    def __init__(self) -> None:
        self.segments: dict[str, ColdSegment] = {}
        self._lock = threading.RLock()

    def add(self, seg: ColdSegment) -> None:
        with self._lock:
            self.segments[seg.segment_id] = seg

    def get(self, sid: str) -> Optional[ColdSegment]:
        return self.segments.get(sid)

    def covering(self, ts: int) -> list[ColdSegment]:
        return [s for s in self.segments.values() if s.published and s.covers(ts)]

    def published_segments(self) -> list[ColdSegment]:
        return [s for s in self.segments.values() if s.published]


class PatchTable:
    """补丁表：交接后更正 / 迟到新行的追加表，先提交先可见。"""

    def __init__(self) -> None:
        self.patches: dict[str, Patch] = {}
        self.order: list[str] = []
        self.write_index: dict[str, str] = {}   # write_id -> patch_id
        self._lock = threading.RLock()
        self._counter = 0

    def commit(self, write: Write, reason: str, seq: int) -> Patch:
        with self._lock:
            if write.write_id in self.write_index:
                pid = self.write_index[write.write_id]
                return self.patches[pid]
            self._counter += 1
            pid = f"patch-{self._counter}"
            patch = Patch(patch_id=pid, write_id=write.write_id, reason=reason,
                          committed_seq=seq)
            self.patches[pid] = patch
            self.order.append(pid)
            self.write_index[write.write_id] = pid
            return patch

    def get_by_write(self, wid: str) -> Optional[Patch]:
        pid = self.write_index.get(wid)
        return self.patches.get(pid) if pid else None

    def patch_ids(self) -> list[str]:
        return list(self.order)
