"""异常类型。"""

from __future__ import annotations


class PointwiseError(Exception):
    """本库所有领域异常的基类。"""


class WritePaused(PointwiseError):
    """停写切法中写闸门关闭时，新写入被短暂拒绝。

    调用方应当在 ``retry_after_tick`` 之后（或收到 resume 事件后）幂等重试；
    写入带相同 ``write_id``，重试不会产生重复行。
    """

    def __init__(self, message: str = "write gate is paused", *,
                 gate_id: str | None = None, retry_after_tick: int | None = None):
        super().__init__(message)
        self.gate_id = gate_id
        self.retry_after_tick = retry_after_tick


class StaleHandleError(PointwiseError):
    """老热区句柄绑定的代际已封存并迁出，严格模式下提示客户端重新握手。"""

    def __init__(self, handle_id: str, pinned_generation: str,
                 relocated_to: str | None = None, active_generation: str | None = None):
        self.handle_id = handle_id
        self.pinned_generation = pinned_generation
        self.relocated_to = relocated_to
        self.active_generation = active_generation
        where = f"relocated to cold segment {relocated_to}" if relocated_to else "sealed"
        super().__init__(
            f"hot handle {handle_id} is stale: generation {pinned_generation} "
            f"{where}; refresh to {active_generation or 'active generation'}"
        )


class UnknownTarget(PointwiseError):
    """更正 / 删除指向了不存在的 write_id。"""


class PartitionNotFound(PointwiseError):
    """引用了未注册的时间分区。"""


class CutoverError(PointwiseError):
    """交接协议状态错误（例如对未注册分区发布、重复发布）。"""


class IntegrityViolation(PointwiseError):
    """重放 / 读校验发现缺行、双计或归属冲突。"""
