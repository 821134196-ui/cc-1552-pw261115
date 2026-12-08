#!/usr/bin/env bash
# 一键验收：编译检查 + 全部单元/集成测试 + 端到端演示。
# 仅依赖 Python 3.11+ 标准库。
set -euo pipefail
cd "$(dirname "$0")"

echo "==> 1/3 字节码编译检查"
python3 -m compileall -q pointwise_store demo.py tests

echo "==> 2/3 运行 unittest 套件（50 个用例）"
python3 -m unittest discover -s tests -v

echo "==> 3/3 运行端到端演示"
python3 demo.py

echo
echo "RUN_CHECKS_OK"
