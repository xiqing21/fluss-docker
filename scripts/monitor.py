#!/usr/bin/env python3
"""
系统监控脚本 - 监控 Flink、Fluss、Doris 服务状态
"""

import psycopg2
import mysql.connector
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

class SystemMonitor:
    def __init__(self):
        self.check_interval = 30  # 秒

    def check_postgresql(self):
        """检查 PostgreSQL 状态"""
        try:
            conn = psycopg2.connect(
                host="localhost",
                database="power_grid",
                user="postgres",
                password="postgres"
            )
            cursor = conn.cursor()
            cursor.execute("SELECT COUNT(*) FROM device_info")
            device_count = cursor.fetchone()[0]
            cursor.execute("SELECT COUNT(*) FROM meter_reading")
            reading_count = cursor.fetchone()[0]
            cursor.close()
            conn.close()
            return True, f"PostgreSQL 正常 (设备: {device_count}, 读数: {reading_count})"
        except Exception as e:
            return False, f"PostgreSQL 异常: {e}"

    def check_flink(self):
        """检查 Flink 状态"""
        try:
            response = requests.get("http://localhost:8081/overview", timeout=5)
            if response.status_code == 200:
                data = response.json()
                taskmanagers = data.get("taskmanagers", 0)
                jobs_running = len([j for j in data.get("jobs", []) if j.get("status") == "RUNNING"])
                return True, f"Flink 正常 (TaskManagers: {taskmanagers}, 运行作业: {jobs_running})"
            return False, f"Flink 返回状态码: {response.status_code}"
        except Exception as e:
            return False, f"Flink 异常: {e}"

    def check_fluss(self):
        """检查 Fluss 状态"""
        try:
            response = requests.get("http://localhost:8084/health", timeout=5)
            if response.status_code == 200:
                return True, "Fluss 正常"
            return False, f"Fluss 返回状态码: {response.status_code}"
        except Exception as e:
            return False, f"Fluss 异常: {e}"

    def check_doris(self):
        """检查 Doris 状态"""
        try:
            conn = mysql.connector.connect(
                host="127.0.0.1",
                port=9030,
                user="root"
            )
            cursor = conn.cursor()
            cursor.execute("SHOW DATABASES")
            cursor.execute("SELECT COUNT(*) FROM power_grid_doris.device_realtime_monitor")
            count = cursor.fetchone()[0]
            cursor.close()
            conn.close()
            return True, f"Doris 正常 (设备监控记录: {count})"
        except Exception as e:
            return False, f"Doris 异常: {e}"

    def check_grafana(self):
        """检查 Grafana 状态"""
        try:
            response = requests.get("http://localhost:3000/api/health", timeout=5)
            if response.status_code == 200:
                return True, "Grafana 正常"
            return False, f"Grafana 返回状态码: {response.status_code}"
        except Exception as e:
            return False, f"Grafana 异常: {e}"

    def run_checks(self):
        """执行所有检查"""
        checks = [
            ("PostgreSQL", self.check_postgresql),
            ("Flink", self.check_flink),
            ("Fluss", self.check_fluss),
            ("Doris", self.check_doris),
            ("Grafana", self.check_grafana)
        ]

        results = []
        all_ok = True

        for name, check_func in checks:
            try:
                status, message = check_func()
                results.append((name, status, message))
                if not status:
                    all_ok = False
            except Exception as e:
                results.append((name, False, f"检查异常: {e}"))
                all_ok = False

        return all_ok, results

    def generate_report(self, results):
        """生成监控报告"""
        report = f"=== 系统监控报告 - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')} ===\n"
        for name, status, message in results:
            status_icon = "✓" if status else "✗"
            report += f"{status_icon} {name}: {message}\n"
        return report

    def monitor_loop(self):
        """监控循环"""
        logger.info("启动系统监控...")

        while True:
            try:
                all_ok, results = self.run_checks()
                report = self.generate_report(results)

                logger.info("\n" + report)

                if not all_ok:
                    logger.warning("有服务异常!")

                time.sleep(self.check_interval)

            except KeyboardInterrupt:
                logger.info("监控停止")
                break
            except Exception as e:
                logger.error(f"监控异常: {e}")
                time.sleep(self.check_interval)

if __name__ == "__main__":
    monitor = SystemMonitor()
    monitor.monitor_loop()
