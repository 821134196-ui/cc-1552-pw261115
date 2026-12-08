""" canonical 演示 / 测试共用的脚本化工作负载。

同一组写事实被两种切法和交叠恢复编排复用，保证“可比较”：
所有运行提交完全相同的 write_id 集合，差异只在调度与指标。
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .model import Op, Write


@dataclass
class Scenario:
    """交接分区 ``[lo, hi)`` 的标准剧本。"""

    pid: str = "P-hour"
    lo: int = 0
    hi: int = 60
    boundary: int = 60

    # 交接前已在热区 g1 的基础写（w1..w5；w5 属于边界之后的新时间范围）
    initial: list[Write] = field(default_factory=list)
    # 迟到记录：事件时间落在交接分区内，但入库晚于分区关闭
    late: list[Write] = field(default_factory=list)
    # 停写窗口内被闸门拒绝、恢复后幂等重试的写（w11，新范围）
    paused_attempt: Write | None = None
    # 交接后的更正（补丁表，w8 更正 w2）
    corrections: list[Write] = field(default_factory=list)
    # 交接后仍迟到的本分片新行（补丁表，w9）
    post_late: list[Write] = field(default_factory=list)
    # 原写端重启后 outbox 重投（与 late 中同一 write_id，验证幂等去重）
    restart_redeliver: Write | None = None
    # 重启 + 补丁先提交之后，原写端在新热代际上的新写（w10）
    restart_new: Write | None = None

    def all_writes(self) -> list[Write]:
        out = list(self.initial)
        out.extend(self.late)
        if self.paused_attempt is not None:
            out.append(self.paused_attempt)
        out.extend(self.corrections)
        out.extend(self.post_late)
        if self.restart_new is not None:
            out.append(self.restart_new)
        # restart_redeliver 与 late 之一同 id，不重复计入集合
        return out

    @property
    def partition_write_ids(self) -> list[str]:
        return [w.write_id for w in self.all_writes() if self.lo <= w.ts < self.hi]

    @property
    def new_range_write_ids(self) -> list[str]:
        return [w.write_id for w in self.all_writes() if w.ts >= self.hi]


def _w(wid: str, key: str, ts: int, value, author: str = "writer-A",
       op: Op = Op.PUT, target_id: str | None = None,
       tags: tuple[str, ...] = ()) -> Write:
    return Write(write_id=wid, key=key, ts=ts, value=value, op=op,
                 target_id=target_id, author=author, tags=tags)


def build_scenario() -> Scenario:
    return Scenario(
        initial=[
            _w("w-01", "temp-1", 10, 100.0),
            _w("w-02", "temp-1", 20, 101.0),
            _w("w-03", "temp-2", 15, 50.0),
            _w("w-04", "temp-2", 45, 51.0),
            _w("w-05", "temp-1", 70, 102.0),
        ],
        late=[
            _w("w-06", "temp-1", 30, 102.6, tags=("late",)),
            _w("w-07", "temp-2", 55, 52.0, tags=("late",)),
        ],
        paused_attempt=_w("w-11", "hum-1", 90, 40.0, author="writer-C"),
        corrections=[
            _w("w-08", "temp-1", 20, 101.5, author="writer-B",
               op=Op.CORRECT, target_id="w-02", tags=("correction",)),
        ],
        post_late=[
            _w("w-09", "temp-3", 5, 9.0, tags=("late", "post-handover")),
        ],
        restart_redeliver=_w("w-07", "temp-2", 55, 52.0, tags=("late",)),
        restart_new=_w("w-10", "temp-1", 80, 103.0),
    )
