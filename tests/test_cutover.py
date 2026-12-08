"""两种切法的行为、指标与可比性测试。"""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pointwise_store import (  # noqa: E402
    build_scenario, execute_pause_cutover, execute_parallel_cutover,
    compare_strategies, Tier,
)


class PauseCutoverTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.scn = build_scenario()
        cls.out = execute_pause_cutover(cls.scn)

    def test_all_slice_checks_pass(self):
        for name, chk in self.out.checks.items():
            self.assertTrue(chk["ok"], f"{name}: {chk['problems']}")

    def test_pause_metrics_blocked_and_retry(self):
        m = self.out.metrics
        self.assertEqual(m.strategy, "pause-write")
        self.assertTrue(m.gate_paused)
        self.assertGreaterEqual(m.pause_span_steps, 5)
        self.assertEqual(m.blocked_attempts, 1)
        self.assertEqual(m.retried_write_ids, ["w-11"])
        self.assertEqual(m.late_confirmed, ["w-06", "w-07"])
        self.assertEqual(m.segment_id, "c-P-hour-1")
        self.assertEqual(m.old_generation, "g1")
        self.assertEqual(m.new_generation, "g2")

    def test_partition_writes_all_in_cold(self):
        st = self.out.store
        for wid in ["w-01", "w-02", "w-03", "w-04", "w-06", "w-07"]:
            own = st.ownership[wid]
            self.assertEqual(own.tier, Tier.COLD, wid)
            self.assertEqual(own.zone_id, "c-P-hour-1", wid)
        # 热代际索引里不再残留已迁走的分区写
        g1 = st.hot.get("g1")
        self.assertFalse({"w-01", "w-02", "w-03", "w-04", "w-06", "w-07"} & set(g1.ids()))
        # 新范围写：w-05 留在封存 g1；w-11 重试后与 w-10 在 g2
        self.assertEqual(st.ownership["w-05"].owner, "hot:g1")
        self.assertEqual(st.ownership["w-11"].owner, "hot:g2")
        self.assertEqual(st.ownership["w-10"].owner, "hot:g2")

    def test_post_handover_writes_in_patch(self):
        st = self.out.store
        self.assertEqual(st.ownership["w-08"].owner, "patch:patch-1")
        self.assertEqual(st.ownership["w-09"].owner, "patch:patch-2")

    def test_redelivery_dedup(self):
        # w-07 的重启重投没有产生第二笔
        self.assertEqual(len(self.out.store.writes), 11)
        read = self.out.reads["P[0,60)"]
        self.assertEqual(len(read.raw_writes), 8)  # 6 冷段写 + w-08 + w-09
        self.assertEqual(read.duplicates_skipped, [])
        self.assertEqual(read.anomalies, [])

    def test_correction_value_visible(self):
        row = next(r for r in self.out.reads["P[0,60)"].rows
                   if r.base_write_id == "w-02")
        self.assertEqual(row.value, 101.5)
        self.assertEqual(row.winning_write_id, "w-08")

    def test_stale_handle_probe(self):
        sc = self.out.stale_check
        self.assertTrue(sc["strict_raised"])
        self.assertEqual(sc["tolerant_raw_count"], 8)
        self.assertEqual(sc["legacy_naive_count"], 6)
        # 朴素旧热对象扫描跟随了冷段指针（6 笔），但视野不含补丁表
        self.assertNotIn("w-08", sc["legacy_naive_ids"])
        self.assertNotIn("w-09", sc["legacy_naive_ids"])
        self.assertIn("w-06", sc["legacy_naive_ids"])


class ParallelCutoverTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.scn = build_scenario()
        cls.out = execute_parallel_cutover(cls.scn)

    def test_all_slice_checks_pass(self):
        for name, chk in self.out.checks.items():
            self.assertTrue(chk["ok"], f"{name}: {chk['problems']}")

    def test_parallel_metrics_snapshot_then_catchup(self):
        m = self.out.metrics
        self.assertEqual(m.strategy, "parallel-build-catchup")
        self.assertEqual(m.blocked_attempts, 0)
        self.assertEqual(m.retried_write_ids, [])
        self.assertEqual(m.build_captured, ["w-01", "w-02", "w-03", "w-04"])
        self.assertEqual(m.catchup_merged, ["w-06", "w-07"])
        self.assertEqual(m.late_confirmed, ["w-06", "w-07"])
        self.assertEqual(m.segment_id, "c-P-hour-1")

    def test_no_write_pause_events(self):
        paused = self.out.store.journal.by_type("write_gate_paused")
        self.assertEqual(paused, [])

    def test_ownership_layout(self):
        st = self.out.store
        for wid in ["w-01", "w-02", "w-03", "w-04", "w-06", "w-07"]:
            self.assertEqual(st.ownership[wid].owner, "cold:c-P-hour-1", wid)
        self.assertEqual(st.ownership["w-08"].owner, "patch:patch-1")
        self.assertEqual(st.ownership["w-09"].owner, "patch:patch-2")
        # 并行路径下 w-11 在发布轮换前提交，留在封存 g1
        self.assertEqual(st.ownership["w-11"].owner, "hot:g1")
        self.assertEqual(st.ownership["w-05"].owner, "hot:g1")
        self.assertEqual(st.ownership["w-10"].owner, "hot:g2")
        g1 = st.hot.get("g1")
        self.assertTrue(g1.sealed)
        self.assertEqual(g1.relocated_to, "c-P-hour-1")

    def test_trace_shows_build_and_writes_interleaved(self):
        phases = [(s.actor, s.phase) for s in self.out.trace.steps]
        self.assertIn(("cold", "snapshot-build"), phases)
        self.assertIn(("driver", "late-during-build"), phases)
        order = [s.index for s in self.out.trace.steps]
        idx_build = next(s.index for s in self.out.trace.steps if s.phase == "snapshot-build")
        idx_late = next(s.index for s in self.out.trace.steps if s.phase == "late-during-build")
        idx_pub = next(s.index for s in self.out.trace.steps if s.phase == "publish-switch")
        self.assertLess(idx_build, idx_late)
        self.assertLess(idx_late, idx_pub)


class ComparisonTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cmp = compare_strategies(build_scenario())

    def test_invariants_and_equivalence(self):
        self.assertTrue(self.cmp.invariants_ok)
        self.assertTrue(self.cmp.write_facts_equal)
        self.assertTrue(all(self.cmp.slice_equivalent.values()),
                        self.cmp.slice_equivalent)
        for out in (self.cmp.pause, self.cmp.parallel):
            for chk in out.checks.values():
                self.assertTrue(chk["ok"], chk["problems"])

    def test_only_expected_generation_difference_is_w11(self):
        diffs = self.cmp.ownership_diffs
        self.assertEqual({d["write_id"] for d in diffs}, {"w-11"})
        d = diffs[0]
        self.assertEqual(d["pause_owner"], "hot:g2")
        self.assertEqual(d["parallel_owner"], "hot:g1")
        self.assertIn("重试", d["explanation"])

    def test_every_write_attributed_in_both_runs(self):
        for out in (self.cmp.pause, self.cmp.parallel):
            rows = out.attribution_rows()
            ids = {r.write_id for r in rows}
            self.assertEqual(ids, {f"w-{i:02d}" for i in range(1, 12)})
            for r in rows:
                self.assertTrue(r.final_owner)
                self.assertIn("→", r.explanation)


if __name__ == "__main__":
    unittest.main(verbosity=2)
