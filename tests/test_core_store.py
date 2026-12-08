"""核心 store：提交、幂等、路由、时间片投影与闸门。"""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pointwise_store import (  # noqa: E402
    PointwiseStore, Write, Op, Tier, WritePaused, UnknownTarget,
)


def w(wid, key="k", ts=10, value=1, op=Op.PUT, target=None, author="a"):
    return Write(write_id=wid, key=key, ts=ts, value=value, op=op,
                 target_id=target, author=author)


class CoreStoreTest(unittest.TestCase):
    def setUp(self):
        self.store = PointwiseStore(name="ut-core")

    def test_commit_routes_to_active_hot_and_assigns_seq(self):
        r = self.store.write(w("w1"))
        self.assertFalse(r.dedup)
        self.assertEqual(r.route, "hot")
        self.assertEqual(r.owner, "hot:g1")
        self.assertEqual(r.write.ingest_seq, 1)
        self.assertEqual(self.store.ownership["w1"].tier, Tier.HOT)

    def test_idempotent_redelivery_keeps_single_row(self):
        first = self.store.write(w("w1", value=1))
        again = self.store.write(w("w1", value=999))  # 同 id 不同载荷也以首笔为准
        self.assertTrue(again.dedup)
        self.assertEqual(again.owner, first.owner)
        self.assertEqual(self.store.writes["w1"].value, 1)
        read = self.store.read_slice(0, 100)
        self.assertEqual({x.write_id for x in read.raw_writes}, {"w1"})
        self.assertEqual(len(read.raw_writes), 1)
        redel = self.store.journal.by_type("write_redelivered")
        self.assertEqual(len(redel), 1)

    def test_slice_half_open_boundaries_and_key_filter(self):
        self.store.write(w("at0", ts=0))
        self.store.write(w("at50", key="other", ts=50))
        self.store.write(w("at100", ts=100))
        r = self.store.read_slice(0, 100)
        self.assertEqual({x.write_id for x in r.raw_writes}, {"at0", "at50"})
        rk = self.store.read_slice(0, 100, key="other")
        self.assertEqual({x.write_id for x in rk.raw_writes}, {"at50"})

    def test_correction_folds_into_base_row_with_attribution(self):
        self.store.write(w("base", key="t", ts=20, value=100.0))
        self.store.write(w("corr", key="t", ts=20, value=101.5,
                           op=Op.CORRECT, target="base", author="b"))
        read = self.store.read_slice(0, 60)
        self.assertEqual(len(read.raw_writes), 2)  # 事实层两笔
        self.assertEqual(read.visible_count, 1)     # 投影层一个点行
        row = read.rows[0]
        self.assertEqual(row.value, 101.5)
        self.assertEqual(row.winning_write_id, "corr")
        self.assertEqual(row.contributing_write_ids, ("base", "corr"))
        self.assertEqual(row.owners, ("hot:g1", "hot:g1"))
        self.assertEqual(read.anomalies, [])

    def test_delete_marks_tombstone(self):
        self.store.write(w("base", ts=5))
        self.store.write(w("del", ts=5, op=Op.DELETE, target="base"))
        read = self.store.read_slice(0, 10)
        self.assertEqual(read.visible_count, 0)
        self.assertTrue(read.rows[0].deleted)

    def test_correction_unknown_target_raises(self):
        with self.assertRaises(UnknownTarget):
            self.store.write(w("bad-corr", op=Op.CORRECT, target="ghost"))

    def test_pause_gate_rejects_and_resume_allows(self):
        self.store.pause_gate("test")
        with self.assertRaises(WritePaused):
            self.store.write(w("blocked"))
        self.assertNotIn("blocked", self.store.writes)
        self.store.resume_gate()
        r = self.store.write(w("ok"))
        self.assertEqual(r.owner, "hot:g1")

    def test_partitioned_write_after_handover_routes_to_patch(self):
        p = self.store.register_partition("P", 0, 60)
        seg = self.store.build_cold_segment("P")
        self.store.publish_segment(seg)
        self.assertTrue(p.handed)
        r_late = self.store.write(w("late", ts=10, value=7))
        self.assertEqual(r_late.route, "patch")
        self.assertEqual(r_late.owner, "patch:patch-1")

        # 更正一个发布前已进入冷段的目标：更正本身落补丁表并在投影中生效
        s2 = PointwiseStore(name="ut-patch2")
        s2.register_partition("P", 0, 60)
        s2.write(w("old", ts=20, value=1))
        seg2 = s2.build_cold_segment("P")
        s2.publish_segment(seg2)
        cr = s2.write(w("c1", ts=20, value=2, op=Op.CORRECT, target="old", author="B"))
        self.assertEqual(cr.owner, "patch:patch-1")
        read = s2.read_slice(0, 60)
        self.assertEqual(read.rows[0].value, 2)
        self.assertEqual(read.rows[0].owners[0], "cold:c-P-1")
        self.assertEqual(read.rows[0].owners[1], "patch:patch-1")

    def test_publish_twice_rejected(self):
        self.store.register_partition("P", 0, 60)
        seg = self.store.build_cold_segment("P")
        self.store.publish_segment(seg)
        from pointwise_store import CutoverError
        with self.assertRaises(CutoverError):
            self.store.publish_segment(seg)

    def test_verify_slice_reports_ok_on_clean_store(self):
        from pointwise_store import verify_slice
        for i in range(50):
            self.store.write(w(f"w{i}", ts=i % 100))
        report = verify_slice(self.store, 0, 100)
        self.assertTrue(report["ok"], report["problems"])
        self.assertEqual(report["expected"], 50)
        self.assertEqual(report["observed"], 50)


if __name__ == "__main__":
    unittest.main(verbosity=2)
