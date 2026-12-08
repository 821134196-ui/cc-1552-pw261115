"""追加式事件日志（journal）。

日志是重放与归属解释的唯一事实来源：内存中的 hot/cold/patch 都只是它的投影。
可选落盘为 JSONL，便于用全新进程重放验证。
"""

from __future__ import annotations

import json
import os
import threading
from typing import Any, Optional


class Journal:
    """线程安全的追加事件日志。"""

    def __init__(self, path: Optional[str] = None):
        self.path = path
        self.events: list[dict[str, Any]] = []
        self._seq = 0
        self._lock = threading.RLock()
        if path and os.path.exists(path):
            self._load(path)

    def _load(self, path: str) -> None:
        with open(path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                ev = json.loads(line)
                self.events.append(ev)
                self._seq = max(self._seq, int(ev.get("jseq", 0)))

    def append(self, etype: str, **fields: Any) -> dict[str, Any]:
        """追加一个事件，返回完整事件字典。``jseq`` 为日志内单调序号。"""
        with self._lock:
            self._seq += 1
            ev: dict[str, Any] = {"jseq": self._seq, "type": etype}
            ev.update(fields)
            self.events.append(ev)
            if self.path:
                with open(self.path, "a", encoding="utf-8") as fh:
                    fh.write(json.dumps(ev, ensure_ascii=False, sort_keys=True) + "\n")
            return ev

    def __len__(self) -> int:
        return len(self.events)

    def by_type(self, etype: str) -> list[dict[str, Any]]:
        return [e for e in self.events if e["type"] == etype]

    def to_jsonl(self) -> str:
        return "\n".join(json.dumps(e, ensure_ascii=False, sort_keys=True) for e in self.events)

    @classmethod
    def from_jsonl(cls, text: str) -> "Journal":
        j = Journal()
        for line in text.splitlines():
            line = line.strip()
            if not line:
                continue
            ev = json.loads(line)
            j.events.append(ev)
            j._seq = max(j._seq, int(ev.get("jseq", 0)))
        return j

    def write_jsonl(self, path: str) -> None:
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(self.to_jsonl() + "\n")
