-- ADS 应用层 SQL - 写入 Doris

USE CATALOG fluss_catalog;
USE power_grid;

-- 创建 Doris 结果表 - 设备实时监控
CREATE TABLE ads_device_realtime_monitor (
    device_id INT,
    device_code STRING,
    device_name STRING,
    device_type STRING,
    status STRING,
    substation_id STRING,
    substation_name STRING,
    location STRING,
    current_voltage DOUBLE,
    current_current DOUBLE,
    active_power DOUBLE,
    data_quality STRING,
    health_score DOUBLE,
    alarm_count INT,
    last_update_time TIMESTAMP(3),
    PRIMARY KEY (device_id) NOT ENFORCED
) WITH (
    'connector' = 'doris',
    'fenodes' = 'doris-fe:8030',
    'table.identifier' = 'power_grid_doris.device_realtime_monitor',
    'username' = 'root',
    'password' = '',
    'sink.label-prefix' = 'doris_sink_',
    'sink.enable-2pc' = 'true',
    'sink.buffer-count' = '3',
    'sink.buffer-size' = '5mb'
);

-- 创建 Doris 结果表 - 变电站实时概览
CREATE TABLE ads_substation_realtime_overview (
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
    utilization_rate DOUBLE,
    alarm_count_24h INT,
    health_score_avg DOUBLE,
    last_update_time TIMESTAMP(3),
    PRIMARY KEY (substation_id) NOT ENFORCED
) WITH (
    'connector' = 'doris',
    'fenodes' = 'doris-fe:8030',
    'table.identifier' = 'power_grid_doris.substation_realtime_overview',
    'username' = 'root',
    'password' = '',
    'sink.label-prefix' = 'doris_sink_',
    'sink.enable-2pc' = 'true',
    'sink.buffer-count' = '3',
    'sink.buffer-size' = '5mb'
);

-- 创建 Doris 结果表 - 异常用电检测
CREATE TABLE ads_power_anomaly_detection (
    device_id INT,
    device_code STRING,
    device_name STRING,
    location STRING,
    anomaly_time TIMESTAMP(3),
    current_power DOUBLE,
    expected_power DOUBLE,
    deviation_percent DOUBLE,
    anomaly_type STRING,
    severity STRING,
    alert_sent BOOLEAN,
    PRIMARY KEY (device_id, anomaly_time) NOT ENFORCED
) WITH (
    'connector' = 'doris',
    'fenodes' = 'doris-fe:8030',
    'table.identifier' = 'power_grid_doris.power_anomaly_detection',
    'username' = 'root',
    'password' = '',
    'sink.label-prefix' = 'doris_sink_',
    'sink.enable-2pc' = 'true',
    'sink.buffer-count' = '3',
    'sink.buffer-size' = '5mb'
);

-- 创建 Doris 结果表 - 告警实时列表
CREATE TABLE ads_alarm_realtime_list (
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
    duration_minutes DOUBLE,
    location STRING,
    substation_id STRING,
    PRIMARY KEY (alarm_id) NOT ENFORCED
) WITH (
    'connector' = 'doris',
    'fenodes' = 'doris-fe:8030',
    'table.identifier' = 'power_grid_doris.alarm_realtime_list',
    'username' = 'root',
    'password' = '',
    'sink.label-prefix' = 'doris_sink_',
    'sink.enable-2pc' = 'true',
    'sink.buffer-count' = '3',
    'sink.buffer-size' = '5mb'
);

-- 创建 Doris 结果表 - 业务KPI指标
CREATE TABLE ads_business_kpi (
    kpi_time TIMESTAMP(3),
    total_devices INT,
    total_readings BIGINT,
    total_power_consumption DOUBLE,
    avg_voltage DOUBLE,
    data_quality_rate DOUBLE,
    device_availability_rate DOUBLE,
    total_alarms INT,
    severe_alarms INT,
    avg_handle_time_minutes DOUBLE,
    update_time TIMESTAMP(3),
    PRIMARY KEY (kpi_time) NOT ENFORCED
) WITH (
    'connector' = 'doris',
    'fenodes' = 'doris-fe:8030',
    'table.identifier' = 'power_grid_doris.business_kpi',
    'username' = 'root',
    'password' = '',
    'sink.label-prefix' = 'doris_sink_',
    'sink.enable-2pc' = 'true',
    'sink.buffer-count' = '3',
    'sink.buffer-size' = '5mb'
);

-- ADS 层写入 1: 设备实时监控 (每分钟刷新)
INSERT INTO ads_device_realtime_monitor
SELECT
    d.device_id,
    d.device_code,
    d.device_name,
    d.device_type,
    d.status,
    d.substation_id,
    d.substation_name,
    d.location,
    r.voltage AS current_voltage,
    r.current AS current_current,
    r.active_power,
    r.data_quality,
    h.health_score,
    COALESCE(a.alarm_count, 0) AS alarm_count,
    CURRENT_TIMESTAMP AS last_update_time
FROM dwd_device_monitor AS d
LEFT JOIN (
    SELECT
        device_id,
        voltage,
        current,
        active_power,
        data_quality,
        ROW_NUMBER() OVER (PARTITION BY device_id ORDER BY reading_time DESC) AS rn
    FROM dwd_meter_reading_enriched
    WHERE reading_time >= CURRENT_TIMESTAMP - INTERVAL '10' MINUTE
) AS r ON d.device_id = r.device_id AND r.rn = 1
LEFT JOIN dwd_device_health_score AS h ON d.device_id = h.device_id
LEFT JOIN (
    SELECT device_id, COUNT(*) AS alarm_count
    FROM ods_alarm_info
    WHERE alarm_time >= CURRENT_TIMESTAMP - INTERVAL '24' HOUR
    GROUP BY device_id
) AS a ON d.device_id = a.device_id
WHERE d.status = '运行';

-- ADS 层写入 2: 变电站实时概览 (每5分钟刷新)
INSERT INTO ads_substation_realtime_overview
SELECT
    s.substation_id,
    s.substation_name,
    s.location,
    s.voltage_level,
    s.capacity,
    s.total_devices,
    s.running_devices,
    s.maintenance_devices,
    s.total_active_power,
    s.avg_voltage,
    CASE
        WHEN s.capacity > 0 THEN (s.total_active_power / s.capacity) * 100
        ELSE 0
    END AS utilization_rate,
    s.alarm_count_24h,
    s.health_score_avg,
    CURRENT_TIMESTAMP AS last_update_time
FROM dws_substation_overview AS s;

-- ADS 层写入 3: 异常用电检测 (实时)
INSERT INTO ads_power_anomaly_detection
SELECT
    r.device_id,
    m.device_code,
    m.device_name,
    m.location,
    r.reading_time AS anomaly_time,
    r.active_power AS current_power,
    AVG(r.active_power) OVER (
        PARTITION BY r.device_id
        ORDER BY r.reading_time
        ROWS BETWEEN 10 PRECEDING AND CURRENT ROW
    ) AS expected_power,
    ABS(r.active_power - AVG(r.active_power) OVER (
        PARTITION BY r.device_id
        ORDER BY r.reading_time
        ROWS BETWEEN 10 PRECEDING AND CURRENT ROW
    )) / NULLIF(AVG(r.active_power) OVER (
        PARTITION BY r.device_id
        ORDER BY r.reading_time
        ROWS BETWEEN 10 PRECEDING AND CURRENT ROW
    ), 0) * 100 AS deviation_percent,
    CASE
        WHEN r.active_power > AVG(r.active_power) OVER (
            PARTITION BY r.device_id
            ORDER BY r.reading_time
            ROWS BETWEEN 10 PRECEDING AND CURRENT ROW
        ) * 1.5 THEN '电量突增'
        WHEN r.active_power < AVG(r.active_power) OVER (
            PARTITION BY r.device_id
            ORDER BY r.reading_time
            ROWS BETWEEN 10 PRECEDING AND CURRENT ROW
        ) * 0.5 THEN '电量突降'
        ELSE '正常'
    END AS anomaly_type,
    CASE
        WHEN ABS(r.active_power - AVG(r.active_power) OVER (
            PARTITION BY r.device_id
            ORDER BY r.reading_time
            ROWS BETWEEN 10 PRECEDING AND CURRENT ROW
        )) / NULLIF(AVG(r.active_power) OVER (
            PARTITION BY r.device_id
            ORDER BY r.reading_time
            ROWS BETWEEN 10 PRECEDING AND CURRENT ROW
        ), 0) > 0.5 THEN '严重'
        WHEN ABS(r.active_power - AVG(r.active_power) OVER (
            PARTITION BY r.device_id
            ORDER BY r.reading_time
            ROWS BETWEEN 10 PRECEDING AND CURRENT ROW
        )) / NULLIF(AVG(r.active_power) OVER (
            PARTITION BY r.device_id
            ORDER BY r.reading_time
            ROWS BETWEEN 10 PRECEDING AND CURRENT ROW
        ), 0) > 0.3 THEN '一般'
        ELSE '轻微'
    END AS severity,
    false AS alert_sent
FROM dwd_meter_reading_enriched AS r
INNER JOIN ods_device_info AS m ON r.device_id = m.device_id
WHERE ABS(r.active_power - AVG(r.active_power) OVER (
    PARTITION BY r.device_id
    ORDER BY r.reading_time
    ROWS BETWEEN 10 PRECEDING AND CURRENT ROW
)) / NULLIF(AVG(r.active_power) OVER (
    PARTITION BY r.device_id
    ORDER BY r.reading_time
    ROWS BETWEEN 10 PRECEDING AND CURRENT ROW
), 0) > 0.3;  -- 异常阈值: 偏差超过30%

-- ADS 层写入 4: 告警实时列表
INSERT INTO ads_alarm_realtime_list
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
    CASE
        WHEN a.handle_time IS NOT NULL AND a.alarm_time IS NOT NULL
        THEN EXTRACT(EPOCH FROM (a.handle_time - a.alarm_time)) / 60
        ELSE NULL
    END AS duration_minutes,
    d.location,
    d.substation_id
FROM ods_alarm_info AS a
INNER JOIN ods_device_info AS d ON a.device_id = d.device_id
WHERE a.create_time >= CURRENT_TIMESTAMP - INTERVAL '24' HOUR
ORDER BY a.alarm_time DESC;

-- ADS 层写入 5: 业务KPI指标 (每小时刷新)
INSERT INTO ads_business_kpi
SELECT
    CURRENT_TIMESTAMP AS kpi_time,
    COUNT(DISTINCT d.device_id) AS total_devices,
    COUNT(*) AS total_readings,
    SUM(r.active_power) AS total_power_consumption,
    AVG(r.voltage) AS avg_voltage,
    (SUM(CASE WHEN r.data_quality = '正常' THEN 1 ELSE 0 END) * 100.0 / COUNT(*)) AS data_quality_rate,
    (SUM(CASE WHEN d.status = '运行' THEN 1 ELSE 0 END) * 100.0 / COUNT(*)) AS device_availability_rate,
    COUNT(DISTINCT a.alarm_id) AS total_alarms,
    SUM(CASE WHEN a.alarm_level = '严重' THEN 1 ELSE 0 END) AS severe_alarms,
    AVG(
        CASE
            WHEN a.handle_time IS NOT NULL AND a.alarm_time IS NOT NULL
            THEN EXTRACT(EPOCH FROM (a.handle_time - a.alarm_time)) / 60
            ELSE NULL
        END
    ) AS avg_handle_time_minutes,
    CURRENT_TIMESTAMP AS update_time
FROM dwd_meter_reading_enriched AS r
INNER JOIN ods_device_info AS d ON r.device_id = d.device_id
LEFT JOIN ods_alarm_info AS a ON r.device_id = a.device_id
    AND a.alarm_time >= CURRENT_TIMESTAMP - INTERVAL '1' HOUR
WHERE r.reading_time >= CURRENT_TIMESTAMP - INTERVAL '1' HOUR;

-- 显示 ADS 层表结构
SHOW TABLES;
