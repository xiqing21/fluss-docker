-- Doris 初始化脚本

-- 创建数据库
CREATE DATABASE IF NOT EXISTS power_grid_doris;
USE power_grid_doris;

-- 1. 设备实时监控表
CREATE TABLE IF NOT EXISTS device_realtime_monitor (
    device_id INT COMMENT '设备ID',
    device_code VARCHAR(50) COMMENT '设备编码',
    device_name VARCHAR(100) COMMENT '设备名称',
    device_type VARCHAR(50) COMMENT '设备类型',
    status VARCHAR(20) COMMENT '设备状态',
    substation_id VARCHAR(20) COMMENT '变电站ID',
    substation_name VARCHAR(100) COMMENT '变电站名称',
    location VARCHAR(200) COMMENT '位置',
    current_voltage DOUBLE COMMENT '当前电压',
    current_current DOUBLE COMMENT '当前电流',
    active_power DOUBLE COMMENT '有功功率',
    data_quality VARCHAR(20) COMMENT '数据质量',
    health_score DOUBLE COMMENT '健康度评分',
    alarm_count INT COMMENT '告警数量',
    last_update_time DATETIME COMMENT '最后更新时间'
) ENGINE=OLAP
UNIQUE KEY (device_id)
DISTRIBUTED BY HASH(device_id) BUCKETS 10
PROPERTIES (
    "replication_num" = "1",
    "storage_medium" = "SSD",
    "dynamic_partition.enable" = "false"
);

-- 2. 变电站实时概览表
CREATE TABLE IF NOT EXISTS substation_realtime_overview (
    substation_id VARCHAR(20) COMMENT '变电站ID',
    substation_name VARCHAR(100) COMMENT '变电站名称',
    location VARCHAR(200) COMMENT '位置',
    voltage_level VARCHAR(20) COMMENT '电压等级',
    capacity DOUBLE COMMENT '容量',
    total_devices INT COMMENT '总设备数',
    running_devices INT COMMENT '运行中设备数',
    maintenance_devices INT COMMENT '检修中设备数',
    total_active_power DOUBLE COMMENT '总有功功率',
    avg_voltage DOUBLE COMMENT '平均电压',
    utilization_rate DOUBLE COMMENT '负载率',
    alarm_count_24h INT COMMENT '24小时告警数',
    health_score_avg DOUBLE COMMENT '平均健康度',
    last_update_time DATETIME COMMENT '最后更新时间'
) ENGINE=OLAP
UNIQUE KEY (substation_id)
DISTRIBUTED BY HASH(substation_id) BUCKETS 5
PROPERTIES (
    "replication_num" = "1",
    "storage_medium" = "SSD"
);

-- 3. 异常用电检测表
CREATE TABLE IF NOT EXISTS power_anomaly_detection (
    device_id INT COMMENT '设备ID',
    device_code VARCHAR(50) COMMENT '设备编码',
    device_name VARCHAR(100) COMMENT '设备名称',
    location VARCHAR(200) COMMENT '位置',
    anomaly_time DATETIME COMMENT '异常时间',
    current_power DOUBLE COMMENT '当前功率',
    expected_power DOUBLE COMMENT '预期功率',
    deviation_percent DOUBLE COMMENT '偏差百分比',
    anomaly_type VARCHAR(50) COMMENT '异常类型',
    severity VARCHAR(20) COMMENT '严重程度',
    alert_sent BOOLEAN COMMENT '告警已发送'
) ENGINE=OLAP
UNIQUE KEY (device_id, anomaly_time)
DISTRIBUTED BY HASH(device_id) BUCKETS 10
PROPERTIES (
    "replication_num" = "1",
    "storage_medium" = "SSD"
);

-- 4. 告警实时列表表
CREATE TABLE IF NOT EXISTS alarm_realtime_list (
    alarm_id BIGINT COMMENT '告警ID',
    device_id INT COMMENT '设备ID',
    device_code VARCHAR(50) COMMENT '设备编码',
    device_name VARCHAR(100) COMMENT '设备名称',
    device_type VARCHAR(50) COMMENT '设备类型',
    alarm_time DATETIME COMMENT '告警时间',
    alarm_level VARCHAR(20) COMMENT '告警级别',
    alarm_type VARCHAR(50) COMMENT '告警类型',
    alarm_desc VARCHAR(500) COMMENT '告警描述',
    alarm_value DOUBLE COMMENT '告警值',
    threshold_value DOUBLE COMMENT '阈值',
    status VARCHAR(20) COMMENT '状态',
    handle_time DATETIME COMMENT '处理时间',
    handler VARCHAR(50) COMMENT '处理人',
    duration_minutes DOUBLE COMMENT '持续时长(分钟)',
    location VARCHAR(200) COMMENT '位置',
    substation_id VARCHAR(20) COMMENT '变电站ID'
) ENGINE=OLAP
UNIQUE KEY (alarm_id)
DISTRIBUTED BY HASH(alarm_id) BUCKETS 10
PROPERTIES (
    "replication_num" = "1",
    "storage_medium" = "SSD"
);

-- 5. 业务KPI指标表
CREATE TABLE IF NOT EXISTS business_kpi (
    kpi_time DATETIME COMMENT 'KPI时间',
    total_devices INT COMMENT '总设备数',
    total_readings BIGINT COMMENT '总读数',
    total_power_consumption DOUBLE COMMENT '总用电量',
    avg_voltage DOUBLE COMMENT '平均电压',
    data_quality_rate DOUBLE COMMENT '数据质量率',
    device_availability_rate DOUBLE COMMENT '设备可用率',
    total_alarms INT COMMENT '总告警数',
    severe_alarms INT COMMENT '严重告警数',
    avg_handle_time_minutes DOUBLE COMMENT '平均处理时长(分钟)',
    update_time DATETIME COMMENT '更新时间'
) ENGINE=OLAP
UNIQUE KEY (kpi_time)
DISTRIBUTED BY HASH(kpi_time) BUCKETS 5
PROPERTIES (
    "replication_num" = "1",
    "storage_medium" = "SSD"
);

-- 创建视图用于Grafana展示
CREATE VIEW IF NOT EXISTS v_dashboard_device_monitor AS
SELECT
    device_id,
    device_code,
    device_name,
    device_type,
    status,
    substation_name,
    location,
    current_voltage,
    current_current,
    active_power,
    data_quality,
    health_score,
    alarm_count,
    last_update_time
FROM device_realtime_monitor
ORDER BY last_update_time DESC;

CREATE VIEW IF NOT EXISTS v_dashboard_substation_overview AS
SELECT
    substation_id,
    substation_name,
    location,
    voltage_level,
    capacity,
    total_devices,
    running_devices,
    maintenance_devices,
    total_active_power,
    avg_voltage,
    utilization_rate,
    alarm_count_24h,
    health_score_avg,
    last_update_time
FROM substation_realtime_overview
ORDER BY last_update_time DESC;

CREATE VIEW IF NOT EXISTS v_dashboard_recent_alarms AS
SELECT
    alarm_id,
    device_code,
    device_name,
    device_type,
    alarm_time,
    alarm_level,
    alarm_type,
    alarm_desc,
    alarm_value,
    threshold_value,
    status,
    location,
    substation_id
FROM alarm_realtime_list
ORDER BY alarm_time DESC
LIMIT 100;

CREATE VIEW IF NOT EXISTS v_dashboard_kpi_trend AS
SELECT
    kpi_time,
    total_devices,
    total_readings,
    ROUND(total_power_consumption / 1000, 2) AS total_power_kw,
    avg_voltage,
    ROUND(data_quality_rate, 2) AS data_quality_rate,
    ROUND(device_availability_rate, 2) AS device_availability_rate,
    total_alarms,
    severe_alarms,
    ROUND(avg_handle_time_minutes, 2) AS avg_handle_time_minutes,
    update_time
FROM business_kpi
ORDER BY kpi_time DESC
LIMIT 24;

-- 创建用户
CREATE USER IF NOT EXISTS 'grafana'@'%' IDENTIFIED BY 'grafana';
GRANT SELECT PRIVILEGES ON power_grid_doris.* TO 'grafana'@'%';

-- 显示表结构
SHOW TABLES;
SHOW VIEWS;

SELECT 'Doris 初始化完成!' AS status;
