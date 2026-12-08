"""日志重放、落盘往返与逐笔归属解释。"""

import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pointwise_store import (  # noqa: E402
    build_scenario, execute_parallel_cutover,
    Journal, replay_events, attribution_table, verify_slice,
)


class ReplayTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.out = execute_parallel_cutover(build_scenario())
        cls.report = cls.out.store.replay_report()

    def test_replay_reconstructs_all_writes_and_ownership(self):
        self.assertEqual(len(self.report.writes), 11)
        self.assertEqual(len(self.report.ownership), 11)
        self.assertEqual(self.report.check_ownership_unique(), [])

    def test_attribution_table_covers_every_write_with_chain(self):
        rows = attribution_table(self.report)
        self.assertEqual(len(rows), 11)
        by_id = {r.write_id: r for r in rows}
        self.assertEqual(by_id["w-06"].final_owner, "cold:c-P-hour-1")
        chain = " ".join(h["label"] for h in by_id["w-06"].history)
        self.assertIn("追平并入", chain)
        self.assertIn("冷区确认迟到", chain)
        self.assertIn("→cold:c-P-hour-1", chain)
        self.assertIn("冷段 c-P-hour-1", by_id["w-06"].explanation)
        self.assertEqual(by_id["w-08"].final_owner, "patch:patch-1")
        self.assertIn("补丁表 patch-1", by_id["w-08"].explanation)

    def test_replay_slice_id_sets_match_live_read(self):
        for lo, hi in [(0, 60), (60, 120), (0, 120)]:
            replayed = self.report.expected_slice_ids(lo, hi)
            live = {w.write_id for w in self.out.store.read_slice(lo, hi).raw_writes}
            self.assertEqual(replayed, live, (lo, hi))

    def test_jsonl_roundtrip_in_fresh_journal(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "journal.jsonl")
            self.out.store.journal.write_jsonl(path)
            j2 = Journal(path)  # 构造时自动加载
            self.assertEqual(len(j2.events), len(self.out.store.journal.events))
            rep2 = replay_events(j2.events)
            self.assertEqual(rep2.check_ownership_unique(), [])
            self.assertEqual(set(rep2.writes), set(self.out.store.writes))
            # 关键归属在全新重放后保持
            self.assertEqual(rep2.ownership["w-07"].owner, "cold:c-P-hour-1")
            self.assertEqual(rep2.ownership["w-11"].owner, "hot:g1")
            self.assertEqual(rep2.ownership["w-10"].owner, "hot:g2")

    def test_jsonl_text_roundtrip(self):
        text = self.out.store.journal.to_jsonl()
        j2 = Journal.from_jsonl(text)
        rep = replay_events(j2.events)
        self.assertEqual(len(rep.writes), 11)

    def test_verify_slice_helper_clean(self):
        result = verify_slice(self.out.store, 0, 120)
        self.assertTrue(result["ok"], result["problems"])
        # 剧本共 11 个唯一 write_id（w-01..w-11），事件时间全部落在 [0,120)
        self.assertEqual(result["expected"], 11)
        self.assertEqual(result["observed"], 11)


if __name__ == "__main__":
    unittest.main(verbosity=2)
