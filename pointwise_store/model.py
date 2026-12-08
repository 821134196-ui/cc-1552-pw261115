"""领域模型：写记录、归属、读结果与追踪步骤。"""

from __future__ import annotations

import dataclasses
import enum
from typing import Any, Optional


class Op(str, enum.Enum):
    """写操作类型。"""

    PUT = "put"          # 新增一个时间点行（含交接后的迟到新行）
    CORRECT = "correct"  # 更正既有写（值修正），交接后落补丁表
    DELETE = "delete"    # 墓碑删除


class Tier(str, enum.Enum):
    """存储层。每笔写在任一时刻只属于其中一层的一个容器。"""

    HOT = "hot"
    COLD = "cold"
    PATCH = "patch"


@dataclasses.dataclass(frozen=True)
class Write:
    """一笔不可变写事实。

    ``write_id`` 是幂等键（客户端生成或库分配后回传）；``ts`` 是事件时间
    （点在时间轴上的位置，读时间片按它过滤）；``ingest_seq`` 是库内提交
    顺序号，由 :class:`PointwiseStore` 在提交时回填。
    """

    write_id: str
    key: str
    ts: int
    value: Any
    op: Op = Op.PUT
    target_id: Optional[str] = None
    author: str = "writer-1"
    ingest_seq: int = 0
    commit_tick: int = 0
    tags: tuple[str, ...] = dataclasses.field(default_factory=tuple)

    def committed(self, seq: int, tick: int) -> "Write":
        return dataclasses.replace(self, ingest_seq=seq, commit_tick=tick)

    def to_dict(self) -> dict[str, Any]:
        d = dataclasses.asdict(self)
        d["op"] = self.op.value if isinstance(self.op, Op) else str(self.op)
        return d

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "Write":
        d = dict(d)
        op = d.get("op", Op.PUT.value)
        d["op"] = Op(op) if not isinstance(op, Op) else op
        d["tags"] = tuple(d.get("tags", ()))
        return cls(**d)


@dataclasses.dataclass(frozen=True)
class Ownership:
    """一笔写在某一时刻的唯一归属。"""

    write_id: str
    tier: Tier
    owner_id: str        # 如 hot:g1 / cold:c1 / patch:p-12
    zone_id: str         # 代际 id / 冷段 id / 补丁 id
    assigned_seq: int
    reason: str = ""

    @property
    def owner(self) -> str:
        return f"{self.tier.value}:{self.zone_id}"

    def to_dict(self) -> dict[str, Any]:
        return {
            "write_id": self.write_id,
            "tier": self.tier.value,
            "owner_id": self.owner_id,
            "zone_id": self.zone_id,
            "assigned_seq": self.assigned_seq,
            "reason": self.reason,
        }


@dataclasses.dataclass(frozen=True)
class Patch:
    """补丁表中的一行：交接后的更正或迟到落区记录。"""

    patch_id: str
    write_id: str
    reason: str           # post_handover_correction | post_handover_late | ...
    committed_seq: int


@dataclasses.dataclass(frozen=True)
class EffectiveRow:
    """时间片投影后的一个有效点行（逻辑点 ``(key, ts)`` 一行）。"""

    key: str
    ts: int
    value: Any
    deleted: bool
    base_write_id: str
    winning_write_id: str
    contributing_write_ids: tuple[str, ...]
    owners: tuple[str, ...]   # 各贡献写的当前归属，用于解释


@dataclasses.dataclass
class SliceRead:
    """一次时间片读的完整结果，带审计信息。"""

    start: int
    end: int
    key: Optional[str]
    rows: list[EffectiveRow]
    raw_writes: list[Write]
    sources: dict[str, str]          # write_id -> owner 字符串
    duplicates_skipped: list[str]    # 去重掉的重复出现（正常应为空或跨副本重复）
    anomalies: list[str]
    routing_notes: list[str]

    @property
    def visible_count(self) -> int:
        return sum(1 for r in self.rows if not r.deleted)

    def ids(self) -> set[str]:
        return {w.write_id for w in self.raw_writes}


@dataclasses.dataclass(frozen=True)
class TraceStep:
    """编排追踪中的一步（用于展示三件事交叠与顺序约束）。"""

    index: int
    actor: str
    phase: str
    description: str
    seq: int = 0
    tick: int = 0
    wall_ms: float = 0.0
    detail: dict[str, Any] = dataclasses.field(default_factory=dict)
