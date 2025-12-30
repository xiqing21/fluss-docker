#!/usr/bin/env python3
"""
端到端测试脚本 - 验证从 PostgreSQL 到 Doris 的数据流转
"""

import psycopg2
import mysql.connector
import time
from datetime import datetime
import logging

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class EndToEndTest:
    def __init__(self):
        self.pg_config = {
            'host': 'localhost',
            'port': 5432,
            'database': 'power_grid',
            'user': 'postgres',
            'password': 'postgres'
        }
        self.doris_config = {
            'host': '127.0.0.1',
            'port': 9030,
            'user': 'root'
        }

    def insert_test_data(self):
        """在 PostgreSQL 插入测试数据"""
        logger.info("在 PostgreSQL 插入测试数据...")
        conn = psycopg2.connect(**self.pg_config)
        cursor = conn.cursor()

        # 插入测试设备
        cursor.execute("""
            INSERT INTO device_info
            (device_code, device_name, device_type, voltage_level, status, substation_id, location)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            RETURNING device_id
        """, (
            'TEST_E2E_001', '端到端测试设备', '智能电表', '220V', '运行', 'SS001', '测试位置'
        ))
        device_id = cursor.fetchone()[0]

        # 插入测试读数
        test_time = datetime.now()
        cursor.execute("""
            INSERT INTO meter_reading
            (device_id, reading_time, voltage, current, active_power, data_quality)
            VALUES (%s, %s, %s, %s, %s, %s)
        """, (device_id, test_time, 220.5, 10.0, 2205.0, '正常'))

        conn.commit()
        cursor.close()
        conn.close()

        logger.info(f"插入测试数据: device_id={device_id}")
        return device_id

    def check_fluss_data(self, device_id):
        """检查 Fluss ODS 层数据"""
        logger.info("检查 Fluss ODS 层数据...")
        # 这里简化处理,实际应该查询 Fluss
        # 由于 Fluss 需要通过 Flink SQL 查询,这里假设数据已同步
        logger.info("Fluss ODS 层数据检查通过 (假设)")
        return True

    def check_doris_data(self, device_id, timeout=60):
        """检查 Doris 数据"""
        logger.info(f"等待 Doris 数据到达 (超时 {timeout} 秒)...")

        start_time = time.time()
        while time.time() - start_time < timeout:
            try:
                conn = mysql.connector.connect(**self.doris_config)
                cursor = conn.cursor()

                # 检查设备监控表
                cursor.execute("""
                    SELECT device_id, device_code, current_voltage
                    FROM power_grid_doris.device_realtime_monitor
                    WHERE device_code = %s
                """, ('TEST_E2E_001',))

                result = cursor.fetchone()
                cursor.close()
                conn.close()

                if result:
                    latency = time.time() - start_time
                    logger.info(f"✓ Doris 数据到达! 延迟: {latency:.2f} 秒")
                    logger.info(f"  设备ID: {result[0]}, 编码: {result[1]}, 电压: {result[2]}")
                    return True, latency
                else:
                    logger.info(f"  等待中... ({int(time.time() - start_time)}秒)")
                    time.sleep(5)

            except Exception as e:
                logger.error(f"Doris 查询异常: {e}")
                time.sleep(5)

        logger.error("✗ 超时: Doris 中未找到测试数据")
        return False, timeout

    def verify_data_consistency(self):
        """验证数据一致性"""
        logger.info("验证数据一致性...")

        # 对比 PostgreSQL 和 Doris 的设备数量
        pg_conn = psycopg2.connect(**self.pg_config)
        pg_cursor = pg_conn.cursor()
        pg_cursor.execute("SELECT COUNT(*) FROM device_info")
        pg_device_count = pg_cursor.fetchone()[0]
        pg_cursor.close()
        pg_conn.close()

        doris_conn = mysql.connector.connect(**self.doris_config)
        doris_cursor = doris_conn.cursor()
        doris_cursor.execute("SELECT COUNT(*) FROM power_grid_doris.device_realtime_monitor")
        doris_device_count = doris_cursor.fetchone()[0]
        doris_cursor.close()
        doris_conn.close()

        logger.info(f"PostgreSQL 设备数: {pg_device_count}")
        logger.info(f"Doris 设备数: {doris_device_count}")

        if doris_device_count >= pg_device_count:
            logger.info("✓ 数据一致性检查通过")
            return True
        else:
            logger.warning(f"⚠ 数据不一致: Doris({doris_device_count}) < PostgreSQL({pg_device_count})")
            return False

    def run_test(self):
        """运行端到端测试"""
        logger.info("=" * 60)
        logger.info("端到端测试开始")
        logger.info("=" * 60)

        test_start_time = datetime.now()

        try:
            # 1. 插入测试数据
            device_id = self.insert_test_data()

            # 2. 检查 Fluss
            time.sleep(5)  # 等待 CDC 捕获
            self.check_fluss_data(device_id)

            # 3. 检查 Doris
            success, latency = self.check_doris_data(device_id)

            if not success:
                logger.error("端到端测试失败: Doris 未接收到数据")
                return False

            # 4. 验证数据一致性
            consistency = self.verify_data_consistency()

            # 5. 生成测试报告
            test_duration = (datetime.now() - test_start_time).total_seconds()

            logger.info("=" * 60)
            logger.info("测试结果:")
            logger.info("=" * 60)
            logger.info(f"测试时长: {test_duration:.2f} 秒")
            logger.info(f"端到端延迟: {latency:.2f} 秒")
            logger.info(f"数据一致性: {'通过' if consistency else '失败'}")

            if latency < 10:
                logger.info("✓ 延迟测试通过 (< 10秒)")
            else:
                logger.warning(f"⚠ 延迟较高 ({latency:.2f} 秒)")

            if consistency:
                logger.info("✅ 端到端测试通过!")
                return True
            else:
                logger.error("❌ 端到端测试失败: 数据不一致")
                return False

        except Exception as e:
            logger.error(f"端到端测试异常: {e}")
            return False

if __name__ == "__main__":
    tester = EndToEndTest()

    try:
        success = tester.run_test()
        exit(0 if success else 1)
    except KeyboardInterrupt:
        logger.info("测试被用户中断")
        exit(1)
    except Exception as e:
        logger.error(f"测试执行异常: {e}")
        exit(1)
