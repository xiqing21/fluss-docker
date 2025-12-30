-- DWS 汇总层 SQL

USE CATALOG fluss_catalog;
USE power_grid;

-- 创建 DWS 表 - 按小时统计的用电量汇总
CREATE TABLE dws_hourly_power_summary (
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3),
    substation_id STRING,
    substation_name STRING,
    device_type STRING,
    reading_count BIGINT,
    total_active_power DOUBLE,
    avg_voltage DOUBLE,
    avg_current DOUBLE,
    avg_power_factor DOUBLE,
    max_voltage DOUBLE,
    min_voltage DOUBLE,
    update_time TIMESTAMP(3),
    PRIMARY KEY (window_start, substation_id, device_type) NOT ENFORCED
) WITH (
    'connector' = 'fluss',
    'topic' = 'dws_hourly_power_summary',
    'properties.bootstrap.server' = 'fluss:9123',
    'format' = 'debezium-json',
    'table.delete.behavior' = 'IGNORE'
);

-- 创建 DWS 表 - 按5分钟统计的实时用电量
CREATE TABLE dws_5min_power_summary (
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3),
    substation_id STRING,
    location STRING,
    reading_count BIGINT,
    total_active_power DOUBLE,
    avg_voltage DOUBLE,
    avg_current DOUBLE,
    data_quality_issues BIGINT,
    update_time TIMESTAMP(3),
    PRIMARY KEY (window_start, substation_id) NOT ENFORCED
) WITH (
    'connector' = 'fluss',
    'topic' = 'dws_5min_power_summary',
    'properties.bootstrap.server' = 'fluss:9123',
    'format' = 'debezium-json',
    'table.delete.behavior' = 'IGNORE'
);

-- 创建 DWS 表 - 变电站实时概览
CREATE TABLE dws_substation_overview (
    substation_id STRING,
    substation_name STRING,
    location STRING,
    voltage_level STRING,
    capacity DOUBLE,
    total_devices INT,
    running_devices INT,
    maintenance_devices INT,
    total_active_power DOUBLE,
    avg_voltage DOUBLE,
    alarm_count_24h BIGINT,
    health_score_avg DOUBLE,
    update_time TIMESTAMP(3),
    PRIMARY KEY (substation_id) NOT ENFORCED
) WITH (
    'connector' = 'fluss',
    'topic' = 'dws_substation_overview',
    'properties.bootstrap.server' = 'fluss:9123',
    'format' = 'debezium-json',
    'table.delete.behavior' = 'IGNORE'
);

-- 创建 DWS 表 - 告警统计汇总
CREATE TABLE dws_alarm_statistics (
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3),
    alarm_level STRING,
    alarm_type STRING,
    alarm_count BIGINT,
    handled_count BIGINT,
    unhandled_count BIGINT,
    avg_handle_time_minutes DOUBLE,
    update_time TIMESTAMP(3),
    PRIMARY KEY (window_start, alarm_level, alarm_type) NOT ENFORCED
) WITH (
    'connector' = 'fluss',
    'topic' = 'dws_alarm_statistics',
    'properties.bootstrap.server' = 'fluss:9123',
    'format' = 'debezium-json',
    'table.delete.behavior' = 'IGNORE'
);

-- DWS 层聚合 1: 小时级用电量汇总
INSERT INTO dws_hourly_power_summary
SELECT
    TUMBLE_START(r.reading_time, INTERVAL '1' HOUR) AS window_start,
    TUMBLE_END(r.reading_time, INTERVAL '1' HOUR) AS window_end,
    d.substation_id,
    d.substation_name,
    d.device_type,
    COUNT(*) AS reading_count,
    SUM(r.active_power) AS total_active_power,
    AVG(r.voltage) AS avg_voltage,
    AVG(r.current) AS avg_current,
    AVG(r.power_factor) AS avg_power_factor,
    MAX(r.voltage) AS max_voltage,
    MIN(r.voltage) AS min_voltage,
    CURRENT_TIMESTAMP AS update_time
FROM dwd_meter_reading_enriched AS r
INNER JOIN (
    SELECT
        device_id,
        device_type,
        substation_id,
        location AS substation_name
    FROM dwd_device_monitor
) AS d ON r.device_id = d.device_id
GROUP BY
    TUMBLE(r.reading_time, INTERVAL '1' HOUR),
    d.substation_id,
    d.substation_name,
    d.device_type;

-- DWS 层聚合 2: 5分钟实时用电量
INSERT INTO dws_5min_power_summary
SELECT
    TUMBLE_START(r.reading_time, INTERVAL '5' MINUTE) AS window_start,
    TUMBLE_END(r.reading_time, INTERVAL '5' MINUTE) AS window_end,
    d.substation_id,
    d.substation_name AS location,
    COUNT(*) AS reading_count,
    SUM(r.active_power) AS total_active_power,
    AVG(r.voltage) AS avg_voltage,
    AVG(r.current) AS avg_current,
    SUM(CASE WHEN r.data_quality != '正常' THEN 1 ELSE 0 END) AS data_quality_issues,
    CURRENT_TIMESTAMP AS update_time
FROM dwd_meter_reading_enriched AS r
INNER JOIN (
    SELECT
        device_id,
        substation_id,
        location AS substation_name
    FROM dwd_device_monitor
) AS d ON r.device_id = d.device_id
GROUP BY
    TUMBLE(r.reading_time, INTERVAL '5' MINUTE),
    d.substation_id,
    d.substation_name;

-- DWS 层聚合 3: 变电站实时概览
INSERT INTO dws_substation_overview
SELECT
    s.substation_id,
    s.substation_name,
    s.location,
    s.voltage_level,
    s.capacity,
    COUNT(d.device_id) AS total_devices,
    SUM(CASE WHEN d.status = '运行' THEN 1 ELSE 0 END) AS running_devices,
    SUM(CASE WHEN d.status = '检修' THEN 1 ELSE 0 END) AS maintenance_devices,
    SUM(r.active_power) AS total_active_power,
    AVG(r.voltage) AS avg_voltage,
    COUNT(a.alarm_id) AS alarm_count_24h,
    AVG(h.health_score) AS health_score_avg,
    CURRENT_TIMESTAMP AS update_time
FROM ods_substation AS s
LEFT JOIN ods_device_info AS d ON s.substation_id = d.substation_id
LEFT JOIN dwd_meter_reading_enriched AS r ON d.device_id = r.device_id
    AND r.reading_time >= CURRENT_TIMESTAMP - INTERVAL '1' HOUR
LEFT JOIN ods_alarm_info AS a ON d.device_id = a.device_id
    AND a.alarm_time >= CURRENT_TIMESTAMP - INTERVAL '24' HOUR
LEFT JOIN dwd_device_health_score AS h ON d.device_id = h.device_id
GROUP BY
    s.substation_id,
    s.substation_name,
    s.location,
    s.voltage_level,
    s.capacity;

-- DWS 层聚合 4: 告警统计汇总
INSERT INTO dws_alarm_statistics
SELECT
    TUMBLE_START(a.alarm_time, INTERVAL '1' HOUR) AS window_start,
    TUMBLE_END(a.alarm_time, INTERVAL '1' HOUR) AS window_end,
    a.alarm_level,
    a.alarm_type,
    COUNT(*) AS alarm_count,
    SUM(CASE WHEN a.status = '已处理' THEN 1 ELSE 0 END) AS handled_count,
    SUM(CASE WHEN a.status = '未处理' THEN 1 ELSE 0 END) AS unhandled_count,
    AVG(
        CASE
            WHEN a.handle_time IS NOT NULL AND a.alarm_time IS NOT NULL
            THEN EXTRACT(EPOCH FROM (a.handle_time - a.alarm_time)) / 60
            ELSE NULL
        END
    ) AS avg_handle_time_minutes,
    CURRENT_TIMESTAMP AS update_time
FROM ods_alarm_info AS a
GROUP BY
    TUMBLE(a.alarm_time, INTERVAL '1' HOUR),
    a.alarm_level,
    a.alarm_type;

-- 显示 DWS 层表结构
SHOW TABLES;
