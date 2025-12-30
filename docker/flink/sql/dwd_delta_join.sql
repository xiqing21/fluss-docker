-- DWD 层 Delta Join 逻辑 SQL

USE CATALOG fluss_catalog;
USE power_grid;

-- 配置 Delta Join 参数
SET 'table.exec.delta-join.enabled' = 'true';
SET 'table.exec.delta-join.cache-enabled' = 'true';
SET 'table.exec.delta-join.left.cache-size' = '10000';
SET 'table.exec.delta-join.right.cache-size' = '10000';
SET 'table.exec.async-lookup.buffer-capacity' = '1000';

-- 创建 DWD 表 - 电表读数增强表 (Delta Join 关联设备信息)
CREATE TABLE dwd_meter_reading_enriched (
    reading_id BIGINT,
    device_id INT,
    device_code STRING,
    device_name STRING,
    device_type STRING,
    reading_time TIMESTAMP(3),
    voltage DOUBLE,
    current DOUBLE,
    active_power DOUBLE,
    reactive_power DOUBLE,
    power_factor DOUBLE,
    total_consumption DOUBLE,
    data_quality STRING,
    substation_id STRING,
    location STRING,
    create_time TIMESTAMP(3),
    PRIMARY KEY (reading_id) NOT ENFORCED
) WITH (
    'connector' = 'fluss',
    'topic' = 'dwd_meter_reading_enriched',
    'properties.bootstrap.server' = 'fluss:9123',
    'format' = 'debezium-json',
    'table.delete.behavior' = 'IGNORE',
    'bucket.key' = 'device_id'
);

-- 创建 DWD 表 - 设备实时监控表 (Delta Join 关联变电站信息)
CREATE TABLE dwd_device_monitor (
    device_id INT,
    device_code STRING,
    device_name STRING,
    device_type STRING,
    status STRING,
    substation_id STRING,
    substation_name STRING,
    substation_location STRING,
    voltage_level STRING,
    location STRING,
    last_maintenance_time TIMESTAMP(3),
    update_time TIMESTAMP(3),
    PRIMARY KEY (device_id) NOT ENFORCED
) WITH (
    'connector' = 'fluss',
    'topic' = 'dwd_device_monitor',
    'properties.bootstrap.server' = 'fluss:9123',
    'format' = 'debezium-json',
    'table.delete.behavior' = 'IGNORE',
    'bucket.key' = 'device_id'
);

-- 创建 DWD 表 - 告警增强表 (Delta Join 关联设备信息)
CREATE TABLE dwd_alarm_enriched (
    alarm_id BIGINT,
    device_id INT,
    device_code STRING,
    device_name STRING,
    device_type STRING,
    alarm_time TIMESTAMP(3),
    alarm_level STRING,
    alarm_type STRING,
    alarm_desc STRING,
    alarm_value DOUBLE,
    threshold_value DOUBLE,
    status STRING,
    handle_time TIMESTAMP(3),
    handler STRING,
    create_time TIMESTAMP(3),
    PRIMARY KEY (alarm_id) NOT ENFORCED
) WITH (
    'connector' = 'fluss',
    'topic' = 'dwd_alarm_enriched',
    'properties.bootstrap.server' = 'fluss:9123',
    'format' = 'debezium-json',
    'table.delete.behavior' = 'IGNORE',
    'bucket.key' = 'device_id'
);

-- DWD 层 Delta Join 1: 电表读数关联设备信息
INSERT INTO dwd_meter_reading_enriched
SELECT
    r.reading_id,
    r.device_id,
    d.device_code,
    d.device_name,
    d.device_type,
    r.reading_time,
    r.voltage,
    r.current,
    r.active_power,
    r.reactive_power,
    r.power_factor,
    r.total_consumption,
    r.data_quality,
    d.substation_id,
    d.location,
    r.create_time
FROM ods_meter_reading AS r
INNER JOIN ods_device_info FOR SYSTEM_TIME AS OF r.proc_time AS d
ON r.device_id = d.device_id
WHERE r.voltage > 0;  -- 数据清洗: 过滤无效电压数据

-- DWD 层 Delta Join 2: 设备信息关联变电站信息
INSERT INTO dwd_device_monitor
SELECT
    d.device_id,
    d.device_code,
    d.device_name,
    d.device_type,
    d.status,
    d.substation_id,
    s.substation_name,
    s.location AS substation_location,
    d.voltage_level,
    d.location,
    d.last_maintenance_time,
    d.update_time
FROM ods_device_info AS d
INNER JOIN ods_substation FOR SYSTEM_TIME AS OF d.proc_time AS s
ON d.substation_id = s.substation_id
WHERE d.status IN ('运行', '检修');  -- 数据清洗: 只关注活跃设备

-- DWD 层 Delta Join 3: 告警信息关联设备信息
INSERT INTO dwd_alarm_enriched
SELECT
    a.alarm_id,
    a.device_id,
    d.device_code,
    d.device_name,
    d.device_type,
    a.alarm_time,
    a.alarm_level,
    a.alarm_type,
    a.alarm_desc,
    a.alarm_value,
    a.threshold_value,
    a.status,
    a.handle_time,
    a.handler,
    a.create_time
FROM ods_alarm_info AS a
INNER JOIN ods_device_info FOR SYSTEM_TIME AS OF a.proc_time AS d
ON a.device_id = d.device_id
WHERE a.status = '未处理';  -- 数据清洗: 只关注未处理告警

-- 派生指标计算: 设备健康度评分
CREATE TABLE dwd_device_health_score (
    device_id INT,
    device_code STRING,
    device_name STRING,
    health_score DOUBLE,
    alarm_count BIGINT,
    last_alarm_time TIMESTAMP(3),
    calculate_time TIMESTAMP(3),
    PRIMARY KEY (device_id) NOT ENFORCED
) WITH (
    'connector' = 'fluss',
    'topic' = 'dwd_device_health_score',
    'properties.bootstrap.server' = 'fluss:9123',
    'format' = 'debezium-json',
    'table.delete.behavior' = 'IGNORE',
    'bucket.key' = 'device_id'
);

INSERT INTO dwd_device_health_score
SELECT
    d.device_id,
    d.device_code,
    d.device_name,
    -- 健康度评分计算: 基础分100 - 告警扣分
    100 - COALESCE(a.alarm_penalty, 0) AS health_score,
    COALESCE(a.alarm_count, 0) AS alarm_count,
    a.last_alarm_time,
    CURRENT_TIMESTAMP AS calculate_time
FROM ods_device_info AS d
LEFT JOIN (
    SELECT
        device_id,
        COUNT(*) AS alarm_count,
        MAX(alarm_time) AS last_alarm_time,
        -- 严重告警扣20分,一般告警扣10分
        SUM(CASE WHEN alarm_level = '严重' THEN 20 WHEN alarm_level = '一般' THEN 10 ELSE 5 END) AS alarm_penalty
    FROM ods_alarm_info
    WHERE alarm_time >= CURRENT_TIMESTAMP - INTERVAL '7' DAY
    GROUP BY device_id
) AS a ON d.device_id = a.device_id
WHERE d.status = '运行';

-- 显示 DWD 层表结构
SHOW TABLES;

-- 显示 Delta Join 性能指标
SHOW JOBS;
