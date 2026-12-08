"""日志重放与逐笔归属解释。

:func:`replay_events` 把事件日志折叠成与在线 store 等价的投影；
:class:`ReplayReport` 为每笔写保留完整归属迁移链，并生成可读解释。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional

from .model import Ownership, Tier, Write


@dataclass
class AttributionRow:
    write_id: str
    key: str
    ts: int
    op: str
    author: str
    value: Any
    target_id: Optional[str]
    final_tier: str
    final_owner: str
    final_zone: str
    ingest_seq: int
    history: list[dict[str, Any]] = field(default_factory=list)
    explanation: str = ""


@dataclass
class ReplayReport:
    events: list[dict[str, Any]]
    writes: dict[str, Write] = field(default_factory=dict)
    ownership: dict[str, Ownership] = field(default_factory=dict)
    history: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    partitions: dict[str, dict[str, Any]] = field(default_factory=dict)
    segments: dict[str, dict[str, Any]] = field(default_factory=dict)
    generations: dict[str, dict[str, Any]] = field(default_factory=dict)
    patches: dict[str, dict[str, Any]] = field(default_factory=dict)
    handles: dict[str, dict[str, Any]] = field(default_factory=dict)
    redeliveries: list[dict[str, Any]] = field(default_factory=list)
    restarts: list[dict[str, Any]] = field(default_factory=list)
    gate_events: list[dict[str, Any]] = field(default_factory=list)
    trace_order: list[str] = field(default_factory=list)

    # ------------------------------------------------------------ queries
    def attribution_rows(self) -> list[AttributionRow]:
        rows: list[AttributionRow] = []
        for wid, w in sorted(self.writes.items(), key=lambda kv: kv[1].ingest_seq):
            own = self.ownership[wid]
            hist = self.history.get(wid, [])
            expl = self._explain(w, own, hist)
            rows.append(AttributionRow(
                write_id=wid, key=w.key, ts=w.ts, op=w.op.value, author=w.author,
                value=w.value, target_id=w.target_id, final_tier=own.tier.value,
                final_owner=own.owner, final_zone=own.zone_id,
                ingest_seq=w.ingest_seq, history=hist, explanation=expl))
        return rows

    def _explain(self, w: Write, own: Ownership, hist: list[dict[str, Any]]) -> str:
        chain = " → ".join(h.get("label", h.get("event", "?")) for h in hist)
        tags = ",".join(w.tags) if w.tags else "normal"
        role = "更正" if w.op.value == "correct" else "删除" if w.op.value == "delete" else "新行"
        if own.tier == Tier.COLD:
            return (f"{w.write_id}（{role}，key={w.key}, ts={w.ts}, 作者 {w.author}，"
                    f"标记={tags}）最终归属只读冷段 {own.zone_id}；迁移链：{chain}")
        if own.tier == Tier.PATCH:
            reason = own.reason or "post-handover"
            return (f"{w.write_id}（{role}，key={w.key}, ts={w.ts}, 作者 {w.author}，"
                    f"标记={tags}）交接后进入补丁表 {own.zone_id}（{reason}，先提交先可见）；"
                    f"迁移链：{chain}")
        return (f"{w.write_id}（{role}，key={w.key}, ts={w.ts}, 作者 {w.author}，"
                f"标记={tags}）最终留在热区代际 {own.zone_id}；迁移链：{chain}")

    def expected_slice_ids(self, start: int, end: int, key: Optional[str] = None) -> set[str]:
        return {wid for wid, w in self.writes.items()
                if start <= w.ts < end and (key is None or w.key == key)}

    def check_ownership_unique(self) -> list[str]:
        """每笔写必须有且仅有一个最终归属，且归属容器在日志中存在。"""
        problems: list[str] = []
        for wid, own in self.ownership.items():
            if wid not in self.writes:
                problems.append(f"ownership-without-write:{wid}")
            if own.tier == Tier.COLD and own.zone_id not in self.segments:
                problems.append(f"cold-owner-missing-segment:{wid}:{own.zone_id}")
            if own.tier == Tier.PATCH and own.zone_id not in self.patches:
                problems.append(f"patch-owner-missing:{wid}:{own.zone_id}")
            if own.tier == Tier.HOT and own.zone_id not in self.generations:
                # 首个代际可能只有 write_committed 事件而无 rotate 记录
                if not any(g.get("generation_id") == own.zone_id for g in self.generations.values()):
                    problems.append(f"hot-owner-missing-generation:{wid}:{own.zone_id}")
        if set(self.writes) != set(self.ownership):
            problems.append("write/ownership id set mismatch")
        return problems


def _owner_from_dict(d: dict[str, Any], seq: int, reason: str = "") -> Ownership:
    return Ownership(
        write_id=d["write_id"], tier=Tier(d["tier"]),
        owner_id=d.get("owner_id", f"{d['tier']}:{d['zone_id']}"),
        zone_id=d["zone_id"], assigned_seq=int(d.get("assigned_seq", seq)),
        reason=d.get("reason", reason))


def replay_events(events: list[dict[str, Any]]) -> ReplayReport:
    """从事件列表重建归属投影。"""
    rep = ReplayReport(events=list(events))

    for ev in events:
        et = ev["type"]
        jseq = int(ev.get("jseq", 0))
        rep.trace_order.append(et)

        if et == "partition_registered":
            rep.partitions[ev["pid"]] = {"pid": ev["pid"], "lo": ev["lo"], "hi": ev["hi"],
                                          "handed": False}
        elif et == "handle_opened":
            rep.handles[ev["handle_id"]] = {
                "handle_id": ev["handle_id"], "client_id": ev["client_id"],
                "generation": ev["generation"], "strict": ev.get("strict", False)}
        elif et in ("write_gate_paused", "write_gate_resumed", "write_rejected_paused"):
            rep.gate_events.append(ev)
        elif et == "writer_restarted":
            rep.restarts.append(ev)
        elif et == "write_committed":
            w = Write.from_dict(ev["write"])
            rep.writes[w.write_id] = w
            own = _owner_from_dict(ev["owner"], w.ingest_seq)
            rep.ownership[w.write_id] = own
            rep.history.setdefault(w.write_id, []).append({
                "jseq": jseq, "event": "committed",
                "label": f"提交→{own.owner}", "to": own.owner,
                "reason": own.reason})
        elif et == "write_redelivered":
            rep.redeliveries.append(ev)
            rep.history.setdefault(ev["write_id"], []).append({
                "jseq": jseq, "event": "redelivered",
                "label": f"重投幂等命中→{ev['existing_owner']['owner_id']}",
                "to": ev["existing_owner"].get("owner_id")})
        elif et == "ownership_moved":
            to = _owner_from_dict(ev["to_owner"], jseq)
            rep.ownership[ev["write_id"]] = to
            rep.history.setdefault(ev["write_id"], []).append({
                "jseq": jseq, "event": "moved",
                "label": f"{ev['from_owner']['owner_id']}→{to.owner}",
                "from": ev["from_owner"].get("owner_id"), "to": to.owner,
                "reason": ev.get("reason", "")})
        elif et == "cold_build_started":
            rep.segments[ev["segment"]] = {
                "segment_id": ev["segment"], "pid": ev["pid"], "lo": ev["lo"], "hi": ev["hi"],
                "base_seq": ev["base_seq"], "captured": list(ev.get("captured", [])),
                "published": False, "catchup": [], "late_confirmed": []}
        elif et == "cold_catchup_merged":
            seg = rep.segments.get(ev["segment"])
            if seg is not None:
                seg["catchup"].extend(ev.get("merged", []))
                for wid in ev.get("merged", []):
                    rep.history.setdefault(wid, []).append({
                        "jseq": jseq, "event": "catchup-merged",
                        "label": f"追平并入 {ev['segment']}", "to": f"cold:{ev['segment']}"})
        elif et == "cold_late_confirmed":
            seg = rep.segments.get(ev["segment"])
            if seg is not None:
                seg["late_confirmed"].extend(ev.get("write_ids", []))
            for wid in ev.get("write_ids", []):
                rep.history.setdefault(wid, []).append({
                    "jseq": jseq, "event": "late-confirmed",
                    "label": f"冷区确认迟到 {ev['segment']}", "to": f"cold:{ev['segment']}"})
        elif et == "cold_published":
            seg = rep.segments.setdefault(ev["segment"], {"segment_id": ev["segment"]})
            seg.update({"published": True, "publish_seq": ev.get("publish_seq"),
                        "write_ids": list(ev.get("write_ids", [])),
                        "late_confirmed": list(ev.get("late_confirmed", seg.get("late_confirmed", [])))})
        elif et == "handover_switched":
            p = rep.partitions.get(ev["pid"])
            if p is not None:
                p.update({"handed": True, "segment_id": ev["segment"],
                          "watermark_seq": ev.get("watermark_seq")})
        elif et == "hot_generation_rotated":
            rep.generations[ev["old_generation"]] = {
                "generation_id": ev["old_generation"], "sealed": True,
                "relocated_to": ev.get("relocated_segment")}
            rep.generations[ev["new_generation"]] = {
                "generation_id": ev["new_generation"], "sealed": False, "active": True}
        elif et == "patch_committed":
            rep.patches[ev["patch_id"]] = {
                "patch_id": ev["patch_id"], "write_id": ev["write_id"],
                "reason": ev.get("reason"), "seq": ev.get("seq")}

    # 首个热代际若从未轮换，也补登记，保证归属容器可解释
    for wid, own in rep.ownership.items():
        if own.tier == Tier.HOT and own.zone_id not in rep.generations:
            rep.generations[own.zone_id] = {"generation_id": own.zone_id, "sealed": False,
                                            "active": True, "inferred": True}
    return rep


def attribution_table(report: ReplayReport) -> list[AttributionRow]:
    return report.attribution_rows()


def verify_slice(store: Any, start: int, end: int, key: Optional[str] = None) -> dict[str, Any]:
    """对在线 store 跑一次时间片读并校验不缺行 / 不双计 / 归属一致。

    返回 ``{"ok": bool, "problems": [...], "expected": n, "observed": n, ...}``。
    """
    read = store.read_slice(start, end, key=key)
    expected = {w.write_id for w in store.writes.values()
                if start <= w.ts < end and (key is None or w.key == key)}
    observed = {w.write_id for w in read.raw_writes}
    problems: list[str] = []
    if expected != observed:
        missing = sorted(expected - observed)
        extra = sorted(observed - expected)
        if missing:
            problems.append(f"missing rows: {missing}")
        if extra:
            problems.append(f"unexpected rows: {extra}")
    if len(read.raw_writes) != len(observed):
        problems.append("duplicate write_id in raw read (double count)")
    if read.duplicates_skipped:
        problems.append(f"duplicate occurrences seen: {read.duplicates_skipped}")
    if read.anomalies:
        problems.extend(read.anomalies)
    report = store.replay_report()
    problems.extend(report.check_ownership_unique())
    return {
        "ok": not problems,
        "problems": problems,
        "expected": len(expected),
        "observed": len(observed),
        "visible_rows": read.visible_count,
        "slice": [start, end],
        "key": key,
    }
