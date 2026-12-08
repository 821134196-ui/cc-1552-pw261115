"""pointwise_store —— 带热区 / 只读冷区 / 补丁表的点式分片交接小库。

核心不变量
----------
1. 每笔写有全局唯一 ``write_id`` 与唯一当前归属（hot 代 / cold 段 / patch 行），
   重放日志可以逐笔解释归属及其迁移历史。
2. 读一个时间片 ``[start, end)`` 时，统一路由层从 cold / patch / hot 三层收集，
   按 ``write_id`` 去重：不缺行、不双计。
3. 交接（handover）是线性化点：切换前已提交的分片写在发布时全部并入冷区；
   切换后到达的本分片写（含迟到记录与更正）走补丁表。
4. 老客户端持有的热区句柄在代际封存 / 数据迁往冷区后仍可路由读取，
   也可显式拿到 ``StaleHandleError`` 后重新握手。

两种可比较的切法见 :mod:`pointwise_store.cutover`，
三件事交叠的恢复编排见 :mod:`pointwise_store.overlap`。
"""

from .errors import (
    PointwiseError,
    WritePaused,
    StaleHandleError,
    UnknownTarget,
    PartitionNotFound,
    CutoverError,
    IntegrityViolation,
)
from .model import (
    Op,
    Tier,
    Write,
    Ownership,
    Patch,
    EffectiveRow,
    SliceRead,
    TraceStep,
)
from .journal import Journal
from .zones import HotGeneration, HotZone, ColdSegment, ColdZone, PatchTable
from .store import PointwiseStore, CommitResult
from .handles import HotHandle
from .scenario import Scenario, build_scenario
from .cutover import (
    CutoverMetrics,
    RunOutcome,
    execute_pause_cutover,
    execute_parallel_cutover,
    compare_strategies,
)
from .overlap import execute_overlap_deterministic, execute_overlap_threaded, OverlapOutcome
from .replay import ReplayReport, replay_events, attribution_table, verify_slice

__version__ = "1.0.0"

__all__ = [
    # errors
    "PointwiseError", "WritePaused", "StaleHandleError", "UnknownTarget",
    "PartitionNotFound", "CutoverError", "IntegrityViolation",
    # model
    "Op", "Tier", "Write", "Ownership", "Patch", "EffectiveRow", "SliceRead",
    "TraceStep",
    # infrastructure
    "Journal", "HotGeneration", "HotZone", "ColdSegment", "ColdZone",
    "PatchTable",
    # core
    "PointwiseStore", "CommitResult", "HotHandle",
    # scenario / cutover / overlap / replay
    "Scenario", "build_scenario",
    "CutoverMetrics", "RunOutcome",
    "execute_pause_cutover", "execute_parallel_cutover", "compare_strategies",
    "execute_overlap_deterministic", "execute_overlap_threaded", "OverlapOutcome",
    "ReplayReport", "replay_events", "attribution_table", "verify_slice",
    "__version__",
]
