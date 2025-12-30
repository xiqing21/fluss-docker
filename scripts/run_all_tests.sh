#!/bin/bash

# 完整测试执行脚本

set -e

echo "======================================"
echo "Flink + Fluss 实时数仓完整测试"
echo "======================================"
echo ""

# 检查服务状态
echo "[1/5] 检查服务状态..."
if ! curl -s http://localhost:8081/overview > /dev/null 2>&1; then
    echo "✗ Flink 未启动,请先运行 ./start-all-services.sh"
    exit 1
fi
if ! curl -s http://localhost:8084/health > /dev/null 2>&1; then
    echo "✗ Fluss 未启动,请先运行 ./start-all-services.sh"
    exit 1
fi
echo "✓ 所有服务运行正常"
echo ""

# 启动数据生成器
echo "[2/5] 启动数据生成器..."
python3 scripts/data_generator.py > logs/data_generator.log 2>&1 &
DATA_GEN_PID=$!
echo "数据生成器 PID: $DATA_GEN_PID"
echo "等待数据生成 (30秒)..."
sleep 30
echo ""

# 运行 Delta Join 性能测试
echo "[3/5] 运行 Delta Join 性能测试..."
python3 scripts/test_delta_join_performance.py | tee logs/delta_join_performance.log
echo ""

# 运行端到端测试
echo "[4/5] 运行端到端测试..."
python3 scripts/test_end_to_end.py | tee logs/e2e_test.log
E2E_TEST_RESULT=${PIPESTATUS[0]}
echo ""

# 停止数据生成器
echo "[5/5] 停止数据生成器..."
kill $DATA_GEN_PID 2>/dev/null || true
echo ""

# 生成测试报告
echo "======================================"
echo "测试总结"
echo "======================================"
echo ""
echo "测试时间: $(date '+%Y-%m-%d %H:%M:%S')"
echo ""

if [ $E2E_TEST_RESULT -eq 0 ]; then
    echo "✓ 端到端测试通过"
else
    echo "✗ 端到端测试失败"
fi

echo ""
echo "详细日志:"
echo "  - 数据生成日志: logs/data_generator.log"
echo "  - Delta Join 性能: logs/delta_join_performance.log"
echo "  - 端到端测试: logs/e2e_test.log"
echo ""

echo "监控面板:"
echo "  - Flink Web UI: http://localhost:8081"
echo "  - Fluss Web UI: http://localhost:8084"
echo "  - Grafana: http://localhost:3000"
echo ""

echo "测试完成!"
