"""并发压力：多线程写与并行建段/发布交叠时，不丢不重、归属唯一。"""

import os
import sys
import threading
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pointwise_store import PointwiseStore, Write, verify_slice  # noqa: E402


class ConcurrencyStressTest(unittest.TestCase):
    def test_many_writers_overlap_parallel_publish(self):
        st = PointwiseStore(name="stress-parallel")
        st.register_partition("P", 0, 1000)
        st.write(Write("seed", "k", 10, 1))

        n_threads = 8
        per_thread = 200
        errors: list[Exception] = []
        ready = threading.Barrier(n_threads + 1)

        def worker(tid: int) -> None:
            try:
                ready.wait()
                for i in range(per_thread):
                    wid = f"c-{tid}-{i}"
                    ts = (tid * 7 + i) % 1000          # 多数落在 P=[0,1000)
                    st.write(Write(wid, f"key-{tid % 3}", ts, i))
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(t,)) for t in range(n_threads)]
        for t in threads:
            t.start()
        ready.wait()

        # 与写线程并发执行并行切法的建段 / 追平 / 发布
        seg = st.build_cold_segment("P")
        for _ in range(5):
            st.catch_up_segment(seg)
        st.confirm_late(seg, [])
        st.publish_segment(seg)
        for t in threads:
            t.join(timeout=30)

        self.assertEqual(errors, [])
        for t in threads:
            self.assertFalse(t.is_alive())

        total = 1 + n_threads * per_thread
        self.assertEqual(len(st.writes), total)

        # 切片校验：所有 ts∈[0,1000) 的写一笔不少、一笔不重
        report = verify_slice(st, 0, 1000)
        self.assertTrue(report["ok"], report["problems"][:5])
        self.assertEqual(report["expected"], report["observed"])

        # 归属目录与三层索引总量守恒
        replay = st.replay_report()
        self.assertEqual(replay.check_ownership_unique(), [])
        indexed = (sum(len(g.ids()) for g in st.hot.all_generations())
                   + sum(len(s.ids()) for s in st.cold.published_segments())
                   + len(st.patches.order))
        # 每个 write_id 恰好被一个容器索引
        self.assertEqual(indexed, total)

        # 发布后仍有写进入（路由补丁或新代际），系统继续可用
        r = st.write(Write("after-publish-p", "k", 500, 9))
        self.assertIn(r.owner.split(":")[0], {"patch", "hot"})
        r2 = st.write(Write("after-publish-new", "k", 5000, 9))
        self.assertEqual(r2.route, "hot")
        final = verify_slice(st, 0, 1000)
        self.assertTrue(final["ok"], final["problems"][:5])

    def test_same_write_id_concurrent_submits_collapse_to_one(self):
        st = PointwiseStore(name="stress-idem")
        st.register_partition("P", 0, 100)
        results = []
        barrier = threading.Barrier(16)

        def worker():
            barrier.wait()
            results.append(st.write(Write("same-id", "k", 10, 42)))

        threads = [threading.Thread(target=worker) for _ in range(16)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(len(st.writes), 1)
        self.assertEqual(sum(1 for r in results if not r.dedup), 1)
        self.assertEqual(sum(1 for r in results if r.dedup), 15)
        read = st.read_slice(0, 100)
        self.assertEqual(len(read.raw_writes), 1)
        self.assertEqual(read.raw_writes[0].value, 42)

    def test_pause_gate_concurrent_rejections_and_retry(self):
        st = PointwiseStore(name="stress-pause")
        st.register_partition("P", 0, 100)
        st.pause_gate("stress")
        outcomes = {"rejected": 0, "committed": 0}
        lock = threading.Lock()

        def worker(i):
            try:
                st.write(Write(f"p-{i}", "k", i % 100, i))
                with lock:
                    outcomes["committed"] += 1
            except Exception:
                with lock:
                    outcomes["rejected"] += 1

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(32)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(outcomes["rejected"], 32)
        self.assertEqual(outcomes["committed"], 0)
        st.resume_gate()
        # 全部以相同 id 重试成功
        for i in range(32):
            r = st.write(Write(f"p-{i}", "k", i % 100, i))
            self.assertFalse(r.dedup)
        self.assertEqual(len(st.writes), 32)
        self.assertTrue(verify_slice(st, 0, 100)["ok"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
