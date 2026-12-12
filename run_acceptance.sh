#!/usr/bin/env bash
# 一键运行三项红线总验收 + 标准单元测试。
# 用法：./run_acceptance.sh
set -euo pipefail

cd "$(dirname "$0")"

echo "################################################################"
echo "# 步骤 1/2：三项独立红线总验收（acceptance.py，44 项断言）"
echo "################################################################"
python3 acceptance.py

echo
echo "################################################################"
echo "# 步骤 2/2：标准库 unittest 套件"
echo "################################################################"
python3 -m unittest discover -s tests -v

echo
echo "全部验收与测试通过。报告：runtime/ACCEPTANCE_REPORT.md"
