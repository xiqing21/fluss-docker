#!/usr/bin/env python3
"""
Delta Join 性能测试脚本
对比 Delta Join 与传统双流 Join 的性能差异
"""

import requests
import time
import json
from datetime import datetime
import logging

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class DeltaJoinPerformanceTest:
    def __init__(self):
        self.flink_rest_url = "http://localhost:8081"

    def get_job_metrics(self, job_id):
        """获取作业指标"""
        try:
            # 获取作业概览
            response = requests.get(f"{self.flink_rest_url}/jobs/{job_id}/overview", timeout=10)
            if response.status_code == 200:
                job_overview = response.json()

            # 获取作业指标
            response = requests.get(f"{self.flink_rest_url}/jobs/{job_id}/metrics", timeout=10)
            if response.status_code == 200:
                metrics = response.json()
                return job_overview, metrics

            return None, None
        except Exception as e:
            logger.error(f"获取作业指标失败: {e}")
            return None, None

    def extract_metric(self, metrics, metric_name):
        """从指标中提取指定指标的值"""
        for metric in metrics.get('metrics', []):
            if metric.get('id') == metric_name:
                return metric.get('value')
        return None

    def analyze_delta_join_metrics(self):
        """分析 Delta Join 作业指标"""
        logger.info("分析 Delta Join 作业指标...")

        # 获取所有运行中的作业
        response = requests.get(f"{self.flink_rest_url}/jobs", timeout=10)
        if response.status_code != 200:
            logger.error("无法获取作业列表")
            return

        jobs = response.json().get('jobs', [])

        # 查找 Delta Join 相关作业
        delta_join_jobs = [
            job for job in jobs
            if 'delta' in job.get('name', '').lower() and job.get('status') == 'RUNNING'
        ]

        if not delta_join_jobs:
            logger.warning("未找到运行中的 Delta Join 作业")
            return

        logger.info(f"找到 {len(delta_join_jobs)} 个 Delta Join 作业")

        for job in delta_join_jobs:
            job_id = job.get('id')
            job_name = job.get('name')

            logger.info(f"\n分析作业: {job_name} ({job_id})")

            job_overview, metrics = self.get_job_metrics(job_id)
            if not job_overview or not metrics:
                continue

            # 提取关键指标
            num_records_in = self.extract_metric(metrics, 'numRecordsInPerSecond')
            num_records_out = self.extract_metric(metrics, 'numRecordsOutPerSecond')
            latency = self.extract_metric(metrics, 'latency')
            checkpoint_duration = self.extract_metric(metrics, 'checkpointDuration')

            # Delta Join 特定指标
            blocking_size = self.extract_metric(metrics, 'aec_blocking_size')
            inflight_size = self.extract_metric(metrics, 'aec_inflight_size')
            left_cache_hit_rate = self.extract_metric(metrics, 'deltaJoin_leftCache_hitRate')
            right_cache_hit_rate = self.extract_metric(metrics, 'deltaJoin_rightCache_hitRate')

            logger.info("  作业状态:")
            logger.info(f"    - 状态: {job_overview.get('status')}")
            logger.info(f"    - 运行时长: {job_overview.get('duration')} ms")
            logger.info(f"    - 并行度: {job_overview.get('parallelism')}")

            logger.info("  性能指标:")
            logger.info(f"    - 输入速率: {num_records_in} records/s")
            logger.info(f"    - 输出速率: {num_records_out} records/s")
            logger.info(f"    - 延迟: {latency} ms")

            logger.info("  Delta Join 优化指标:")
            logger.info(f"    - BlockingBuffer 大小: {blocking_size}")
            logger.info(f"    - Inflight 请求数: {inflight_size}")
            logger.info(f"    - 左表 Cache 命中率: {left_cache_hit_rate}%")
            logger.info(f"    - 右表 Cache 命中率: {right_cache_hit_rate}%")

            # 分析建议
            logger.info("  优化建议:")
            if blocking_size and int(blocking_size) > 1000:
                logger.warning("    ⚠ BlockingBuffer 较大,可能存在热键问题")
                logger.info("       建议: 增大 table.exec.async-lookup.buffer-capacity")

            if left_cache_hit_rate and float(left_cache_hit_rate) < 50:
                logger.warning("    ⚠ 左表 Cache 命中率较低")
                logger.info("       建议: 增大 table.exec.delta-join.left.cache-size")

            if right_cache_hit_rate and float(right_cache_hit_rate) < 50:
                logger.warning("    ⚠ 右表 Cache 命中率较低")
                logger.info("       建议: 增大 table.exec.delta-join.right.cache-size")

            if inflight_size and int(inflight_size) > 100:
                logger.warning("    ⚠ Inflight 请求数较多,外部存储压力大")
                logger.info("       建议: 优化 Fluss 查询性能")

    def generate_performance_report(self):
        """生成性能报告"""
        logger.info("=" * 60)
        logger.info("Delta Join 性能分析报告")
        logger.info("=" * 60)
        logger.info(f"生成时间: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        logger.info("")

        self.analyze_delta_join_metrics()

        logger.info("")
        logger.info("=" * 60)
        logger.info("性能优化建议:")
        logger.info("=" * 60)
        logger.info("1. Cache 大小调优:")
        logger.info("   - table.exec.delta-join.left.cache-size: 10000")
        logger.info("   - table.exec.delta-join.right.cache-size: 10000")
        logger.info("   - 根据 Cache 命中率动态调整")
        logger.info("")
        logger.info("2. 异步查询缓冲区调优:")
        logger.info("   - table.exec.async-lookup.buffer-capacity: 1000")
        logger.info("   - 监控 aec_blocking_size 指标")
        logger.info("")
        logger.info("3. Fluss 连接器调优:")
        logger.info("   - client.lookup.queue-size: 100")
        logger.info("   - client.lookup.max-batch-size: 10")
        logger.info("   - client.lookup.max-inflight-requests: 50")
        logger.info("   - client.lookup.batch-timeout: 10ms")
        logger.info("")
        logger.info("4. 状态后端调优:")
        logger.info("   - 使用 RocksDB 状态后端")
        logger.info("   - 配置合理的 Checkpoint 间隔")
        logger.info("")

    def run_test(self):
        """运行性能测试"""
        try:
            # 等待作业运行一段时间后采集指标
            logger.info("等待作业稳定运行 (30秒)...")
            time.sleep(30)

            # 生成性能报告
            self.generate_performance_report()

            return True

        except Exception as e:
            logger.error(f"性能测试异常: {e}")
            return False

if __name__ == "__main__":
    tester = DeltaJoinPerformanceTest()

    try:
        success = tester.run_test()
        exit(0 if success else 1)
    except KeyboardInterrupt:
        logger.info("测试被用户中断")
        exit(1)
    except Exception as e:
        logger.error(f"测试执行异常: {e}")
        exit(1)
