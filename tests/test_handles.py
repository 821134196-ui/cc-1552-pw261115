"""老客户端热区句柄：封存后仍可路由读、严格模式报错、可刷新、朴素旧扫描对照。"""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pointwise_store import (  # noqa: E402
    PointwiseStore, Write, Op, build_scenario, execute_parallel_cutover,
    StaleHandleError,
)


class StaleHandleTest(unittest.TestCase):
    def test_handle_before_cutover_reads_active_hot(self):
        st = PointwiseStore(name="h-before")
        st.register_partition("P", 0, 60)
        h = st.open_handle("writer-A")
        h.write("w1", "k", 10, 1.0)
        self.assertFalse(h.is_stale)
        read = h.read_slice(0, 60)
        self.assertEqual({w.write_id for w in read.raw_writes}, {"w1"})
        self.assertIn("仍为活跃代际", read.routing_notes[0])

    def test_old_handle_survives_seal_and_routes_all_tiers(self):
        out = execute_parallel_cutover(build_scenario())
        st = out.store
        h = next(h for h in st.handles.values() if h.client_id == "writer-A"
                 and h.pinned_generation == "g1")
        self.assertTrue(h.is_stale)

        # 容忍模式：老句柄的受管读拿到完整切片（冷段 + 补丁 + 新热）
        read = h.read_slice(0, 60)
        self.assertEqual(len(read.raw_writes), 8)
        self.assertEqual(read.anomalies, [])
        note = read.routing_notes[0]
        self.assertIn("g1 已封存", note)
        self.assertIn("cold:c-P-hour-1", note)
        self.assertIn("g2", note)

        # 严格模式：明确的陈旧信号 + 重定向信息
        with self.assertRaises(StaleHandleError) as cm:
            h.read_slice(0, 60, strict=True)
        self.assertEqual(cm.exception.pinned_generation, "g1")
        self.assertEqual(cm.exception.relocated_to, "c-P-hour-1")
        self.assertEqual(cm.exception.active_generation, "g2")

        # 刷新后绑定新代际，写入落到 g2
        h2 = h.refresh()
        self.assertEqual(h2.pinned_generation, "g2")
        r = h2.write("w-new-after-refresh", "k", 80, 7.0)
        self.assertEqual(r.owner, "hot:g2")

    def test_old_handle_write_after_handover_routes_by_time(self):
        out = execute_parallel_cutover(build_scenario())
        st = out.store
        h_old = next(h for h in st.handles.values()
                     if h.client_id == "writer-A" and h.pinned_generation == "g1")
        # 老句柄仍可写：ts 在已交接分区 → 补丁；ts 在新范围 → g2
        r_p = h_old.write("w-via-old-p", "k", 33, 1.0)
        self.assertEqual(r_p.route, "patch")
        r_new = h_old.write("w-via-old-new", "k", 99, 2.0)
        self.assertEqual(r_new.owner, "hot:g2")

    def test_legacy_raw_generation_scan_follows_relocation_but_misses_patches(self):
        out = execute_parallel_cutover(build_scenario())
        st = out.store
        legacy = st.legacy_generation_scan("g1", 0, 60)
        ids = {w.write_id for w in legacy}
        # 直接扫旧代际 + 跟随 relocated 冷段指针：6 笔分区写都在
        self.assertEqual(ids, {"w-01", "w-02", "w-03", "w-04", "w-06", "w-07"})
        # 但补丁表不在旧热对象视野
        self.assertNotIn("w-08", ids)
        self.assertNotIn("w-09", ids)

    def test_strict_handle_opened_strict_always_raises_after_rotate(self):
        st = PointwiseStore(name="h-strict")
        st.register_partition("P", 0, 60)
        h = st.open_handle("A", strict=True)
        st.write(Write("w1", "k", 10, 1))
        seg = st.build_cold_segment("P")
        st.publish_segment(seg)
        with self.assertRaises(StaleHandleError):
            h.read_slice(0, 60)


if __name__ == "__main__":
    unittest.main(verbosity=2)
