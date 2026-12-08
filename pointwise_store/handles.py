"""老客户端持有的热区句柄。

句柄是一个可长期持有的路由令牌：它记住打开时绑定的热代际，但所有读写都经过
:class:`PointwiseStore` 的统一路由。代际封存 / 数据迁往冷段后句柄仍然可用
（透明路由模式）；``strict=True`` 的读会在绑定代际已封存时抛
:class:`StaleHandleError`，供老客户端走重新握手流程。
"""

from __future__ import annotations

import dataclasses
from typing import Any, Optional, TYPE_CHECKING

from .errors import StaleHandleError

if TYPE_CHECKING:
    from .store import PointwiseStore
    from .model import SliceRead


@dataclasses.dataclass
class HotHandle:
    handle_id: str
    client_id: str
    pinned_generation: str
    opened_seq: int
    store: "PointwiseStore" = dataclasses.field(repr=False, compare=False)
    strict: bool = False
    use_count: int = 0
    last_note: Optional[str] = None

    # ---- 读 ----------------------------------------------------------------
    def read_slice(self, start: int, end: int, key: Optional[str] = None,
                   apply_corrections: bool = True, strict: Optional[bool] = None) -> "SliceRead":
        self.use_count += 1
        return self.store.read_slice(
            start, end, key=key, via_handle=self,
            apply_corrections=apply_corrections,
            strict_handle=self.strict if strict is None else strict,
        )

    def legacy_hot_scan(self, start: int, end: int, key: Optional[str] = None):
        """模拟老客户端直接扫它认识的旧热代际对象。

        仅返回该代际索引中仍保留的行；已迁往冷段的行通过代际上的
        ``relocated_to`` 指针**跟随**冷段读取（这是句柄存活的关键），
        但补丁表不在旧热对象的视野内——用于演示“朴素旧读法”与统一读法的差别。
        """
        return self.store.legacy_generation_scan(self.pinned_generation, start, end, key)

    # ---- 写 ----------------------------------------------------------------
    def write(self, write_id: str, key: str, ts: int, value: Any, *,
              op: str = "put", target_id: Optional[str] = None,
              author: Optional[str] = None, tags: tuple[str, ...] = ()):
        from .model import Op, Write
        w = Write(
            write_id=write_id, key=key, ts=ts, value=value,
            op=Op(op) if not isinstance(op, Op) else op,
            target_id=target_id, author=author or self.client_id, tags=tuple(tags),
        )
        return self.store.write(w, handle=self)

    def refresh(self) -> "HotHandle":
        """重新握手：拿到绑定当前活跃代际的新句柄。"""
        return self.store.open_handle(self.client_id)

    @property
    def is_stale(self) -> bool:
        gen = self.store.hot.get(self.pinned_generation)
        return gen is None or gen.sealed
