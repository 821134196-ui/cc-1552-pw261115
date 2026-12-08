"""编排追踪：记录每一步属于哪个 actor / 阶段，用于展示交叠与顺序约束。"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field

from .model import TraceStep


class TraceRecorder:
    """线程安全的步骤记录器；同时记录单调墙钟时间。"""

    def __init__(self) -> None:
        self._steps: list[TraceStep] = []
        self._lock = threading.Lock()
        self._t0 = time.perf_counter()

    def record(self, actor: str, phase: str, description: str, *,
              seq: int = 0, tick: int = 0, detail: dict | None = None) -> TraceStep:
        with self._lock:
            step = TraceStep(
                index=len(self._steps), actor=actor, phase=phase,
                description=description, seq=seq, tick=tick,
                wall_ms=(time.perf_counter() - self._t0) * 1000.0,
                detail=detail or {})
            self._steps.append(step)
            return step

    @property
    def steps(self) -> list[TraceStep]:
        with self._lock:
            return list(self._steps)

    def actor_spans(self) -> dict[str, tuple[int, int]]:
        """每个 actor 在脚本步序上的 [首步, 末步] 区间（逻辑交叠分析）。"""
        first: dict[str, int] = {}
        last: dict[str, int] = {}
        for s in self.steps:
            first.setdefault(s.actor, s.index)
            last[s.actor] = s.index
        return {a: (first[a], last[a]) for a in first}

    def overlaps(self, actors: tuple[str, ...]) -> bool:
        spans = self.actor_spans()
        intervals = [spans[a] for a in actors if a in spans]
        if len(intervals) < 2:
            return False
        # 任意两个区间在步序轴上相交（端点相接也算交叠窗口内）
        for i in range(len(intervals)):
            for j in range(i + 1, len(intervals)):
                a0, a1 = intervals[i]
                b0, b1 = intervals[j]
                if max(a0, b0) <= min(a1, b1):
                    return True
        return False

    def interleaved_order(self) -> list[str]:
        return [f"{s.index:02d}:{s.actor}/{s.phase}" for s in self.steps]
