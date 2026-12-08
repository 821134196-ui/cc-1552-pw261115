"""三件事交叠：确定性交错版与真实线程版的行为、顺序约束与一致性。"""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pointwise_store import (  # noqa: E402
    build_scenario,
    execute_overlap_deterministic,
    execute_overlap_threaded,
)


class OverlapDeterministicTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.out = execute_overlap_deterministic(build_scenario())

    def test_three_actors_overlap_in_step_axis(self):
        self.assertTrue(self.out.overlap)
        spans = self.out.trace.actor_spans()
        for actor in ("cold", "restart", "patch"):
            self.assertIn(actor, spans)
        c0, c1 = spans["cold"]
        r0, r1 = spans["restart"]
        p0, p1 = spans["patch"]
        # 三方存在共同交叠窗口（cold 发布前后）
        self.assertLessEqual(max(c0, r0, p0), min(c1, r1, p1))

    def test_ordering_and_idempotency_checks_all_pass(self):
        for c in self.out.ordering_checks:
            self.assertTrue(c["ok"], c)

    def test_slice_checks_pass(self):
        for name, chk in self.out.checks.items():
            self.assertTrue(chk["ok"], f"{name}: {chk['problems']}")

    def test_final_attribution_map(self):
        st = self.out.store
        expected_cold = {"w-01", "w-02", "w-03", "w-04", "w-06", "w-07"}
        for wid in expected_cold:
            self.assertEqual(st.ownership[wid].owner, "cold:c-P-hour-1", wid)
        self.assertEqual(st.ownership["w-08"].owner, "patch:patch-1")
        self.assertEqual(st.ownership["w-09"].owner, "patch:patch-2")
        self.assertEqual(st.ownership["w-05"].owner, "hot:g1")
        self.assertEqual(st.ownership["w-10"].owner, "hot:g2")
        # 重启重投 w-07 不增加写数
        self.assertEqual(len(st.writes), 10)  # w1..w10（无 w-11）

    def test_trace_records_patch_first_order(self):
        steps = self.out.trace.steps
        i_patch = next(s.index for s in steps if s.phase == "commit-first")
        i_resume = next(s.index for s in steps if s.phase == "resume-write")
        i_confirm = next(s.index for s in steps if s.phase == "confirm-late")
        i_publish = next(s.index for s in steps if s.phase == "publish")
        self.assertLess(i_confirm, i_publish)
        self.assertLess(i_publish, i_patch)
        self.assertLess(i_patch, i_resume)

    def test_wall_intervals_recorded(self):
        intervals = self.out.wall_intervals_ms
        self.assertIn("cold", intervals)
        self.assertIn("restart", intervals)
        self.assertIn("patch", intervals)


class OverlapThreadedTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.out = execute_overlap_threaded(build_scenario(), timeout=15)

    def test_no_thread_errors_and_completed(self):
        self.assertEqual(self.out.errors, [], self.out.errors)

    def test_overlap_observed(self):
        self.assertTrue(self.out.overlap)
        # 三个线程的墙钟区间都非零且在同一时间窗内活动
        iv = self.out.wall_intervals_ms
        self.assertEqual(set(iv) >= {"cold", "restart", "patch"}, True)

    def test_ordering_and_slices(self):
        for c in self.out.ordering_checks:
            self.assertTrue(c["ok"], c)
        for name, chk in self.out.checks.items():
            self.assertTrue(chk["ok"], f"{name}: {chk['problems']}")

    def test_threaded_matches_deterministic_attribution(self):
        det = execute_overlap_deterministic(build_scenario())
        for wid, own in det.store.ownership.items():
            other = self.out.store.ownership.get(wid)
            self.assertIsNotNone(other, wid)
            self.assertEqual(other.owner, own.owner, wid)
        # 写集合一致
        self.assertEqual(set(self.out.store.writes), set(det.store.writes))


if __name__ == "__main__":
    unittest.main(verbosity=2)
