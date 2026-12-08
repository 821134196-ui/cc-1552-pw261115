"""端到端运行根目录 demo.py，要求退出码 0 且打印总验收成功。"""

import os
import subprocess
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class DemoScriptTest(unittest.TestCase):
    def test_demo_runs_and_passes(self):
        proc = subprocess.run(
            [sys.executable, os.path.join(ROOT, "demo.py")],
            cwd=ROOT, capture_output=True, text=True, timeout=120,
        )
        if proc.returncode != 0:
            self.fail(f"demo.py exited {proc.returncode}\nSTDOUT:\n{proc.stdout}\n"
                      f"STDERR:\n{proc.stderr}")
        self.assertIn("ALL CHECKS PASSED", proc.stdout)
        self.assertIn("两种切法对比", proc.stdout)
        self.assertIn("三者交叠: True", proc.stdout)
        self.assertIn("确定性版 vs 线程版最终归属差异: 无", proc.stdout)


if __name__ == "__main__":
    unittest.main(verbosity=2)
