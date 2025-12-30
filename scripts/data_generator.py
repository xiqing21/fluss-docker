#!/usr/bin/env python3
"""
国网实时数仓测试数据生成器
用于模拟设备读数、告警等实时数据
"""

import random
import time
from datetime import datetime, timedelta
import psycopg2
from faker import Faker

fake = Faker('zh_CN')

# 数据库连接配置
DB_CONFIG = {
    'host': 'localhost',
    'port': 5432,
    'database': 'power_grid',
    'user': 'postgres',
    'password': 'postgres'
}

# 设备列表
DEVICE_CODES = ['DM001', 'DM002', 'DM003', 'DM004', 'DM005', 'DM006']

# 告警类型
ALARM_TYPES = [
    ('电压异常', '一般', 220, 180, 240),
    ('电流异常', '严重', 15, 0, 30),
    ('功率异常', '一般', 3000, 2000, 4000),
    ('温度过高', '严重', 60, 50, 70),
    ('设备离线', '严重', None, None, None)
]

def get_db_connection():
    """获取数据库连接"""
    return psycopg2.connect(**DB_CONFIG)

def generate_reading():
    """生成电表读数数据"""
    conn = get_db_connection()
    cursor = conn.cursor()

    for device_code in DEVICE_CODES:
        # 获取设备ID
        cursor.execute("SELECT device_id FROM device_info WHERE device_code = %s", (device_code,))
        device_id = cursor.fetchone()
        if not device_id:
            continue
        device_id = device_id[0]

        # 生成随机读数
        reading_time = datetime.now() - timedelta(seconds=random.randint(0, 60))

        # 基础读数
        voltage = random.uniform(215, 225)  # 220V ±5V
        current = random.uniform(8, 15)      # 8-15A
        active_power = voltage * current * 0.98  # P = UIcosφ
        reactive_power = active_power * 0.2
        power_factor = random.uniform(0.95, 0.99)
        total_consumption = random.uniform(1000, 5000)

        # 10%概率生成异常数据
        if random.random() < 0.1:
            data_quality = random.choice(['电压偏低', '电流异常', '功率波动'])
            voltage = random.uniform(180, 200)  # 异常低电压
        else:
            data_quality = '正常'

        # 插入读数
        cursor.execute("""
            INSERT INTO meter_reading
            (device_id, reading_time, voltage, current, active_power,
             reactive_power, power_factor, total_consumption, data_quality)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, (
            device_id, reading_time, voltage, current, active_power,
            reactive_power, power_factor, total_consumption, data_quality
        ))

    conn.commit()
    cursor.close()
    conn.close()

    print(f"[{datetime.now().strftime('%H:%M:%S')}] 生成 {len(DEVICE_CODES)} 条电表读数")

def generate_alarm():
    """生成告警数据"""
    conn = get_db_connection()
    cursor = conn.cursor()

    # 5%概率生成告警
    if random.random() < 0.05:
        device_code = random.choice(DEVICE_CODES)
        alarm_type, alarm_level, normal_value, min_threshold, max_threshold = random.choice(ALARM_TYPES)

        cursor.execute("SELECT device_id, location FROM device_info WHERE device_code = %s", (device_code,))
        device_info = cursor.fetchone()
        if not device_info:
            conn.close()
            return

        device_id, location = device_info

        alarm_time = datetime.now() - timedelta(seconds=random.randint(0, 60))

        # 生成告警值
        if normal_value is not None:
            if random.random() < 0.5:
                alarm_value = normal_value * random.uniform(0.5, 0.8)  # 低于阈值
            else:
                alarm_value = normal_value * random.uniform(1.2, 1.5)  # 高于阈值
        else:
            alarm_value = None

        cursor.execute("""
            INSERT INTO alarm_info
            (device_id, alarm_time, alarm_level, alarm_type, alarm_desc,
             alarm_value, threshold_value, status)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """, (
            device_id, alarm_time, alarm_level, alarm_type,
            f"{location}发生{alarm_type}", alarm_value, min_threshold, '未处理'
        ))

        conn.commit()
        print(f"[{datetime.now().strftime('%H:%M:%S')}] 生成告警: {device_code} - {alarm_type}")

    cursor.close()
    conn.close()

def update_device_status():
    """更新设备状态"""
    conn = get_db_connection()
    cursor = conn.cursor()

    # 随机选择一个设备更新状态
    device_code = random.choice(DEVICE_CODES)
    new_status = random.choice(['运行', '运行', '运行', '检修', '运行'])  # 80%概率运行

    cursor.execute("""
        UPDATE device_info
        SET status = %s, update_time = NOW()
        WHERE device_code = %s
    """, (new_status, device_code))

    conn.commit()
    cursor.close()
    conn.close()

    if new_status == '检修':
        print(f"[{datetime.now().strftime('%H:%M:%S')}] 设备 {device_code} 状态更新为: {new_status}")

def main():
    """主函数"""
    print("=" * 60)
    print("国网实时数仓测试数据生成器启动")
    print("=" * 60)
    print(f"生成间隔: 5秒")
    print(f"设备数量: {len(DEVICE_CODES)}")
    print(f"开始时间: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 60)

    try:
        while True:
            # 生成读数
            generate_reading()

            # 生成告警
            generate_alarm()

            # 偶尔更新设备状态
            if random.random() < 0.2:
                update_device_status()

            # 等待5秒
            time.sleep(5)

    except KeyboardInterrupt:
        print("\n数据生成器停止")
    except Exception as e:
        print(f"错误: {e}")

if __name__ == "__main__":
    main()
