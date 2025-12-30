-- ODS 层建表与 CDC 数据注入 SQL

-- 创建 Fluss Catalog
CREATE CATALOG fluss_catalog WITH (
  'type' = 'fluss',
  'bootstrap.servers' = 'fluss:9123'
);

USE CATALOG fluss_catalog;
CREATE DATABASE IF NOT EXISTS power_grid;
USE power_grid;

-- 创建 PostgreSQL CDC 源表 - 设备信息表
CREATE TABLE pg_device_info (
    device_id INT,
    device_code STRING,
    device_name STRING,
    device_type STRING,
    voltage_level STRING,
    status STRING,
    substation_id STRING,
    location STRING,
    install_date DATE,
    last_maintenance_time TIMESTAMP(3),
    create_time TIMESTAMP(3),
    update_time TIMESTAMP(3),
    proc_time AS PROCTIME(),
    PRIMARY KEY (device_id) NOT ENFORCED
) WITH (
    'connector' = 'postgres-cdc',
    'hostname' = 'postgres',
    'port' = '5432',
    'username' = 'postgres',
    'password' = 'postgres',
    'database-name' = 'power_grid',
    'schema-name' = 'public',
    'table-name' = 'device_info',
    'slot.name' = 'flink_device_info_slot',
    'decoding.plugin.name' = 'pgoutput'
);

-- 创建 PostgreSQL CDC 源表 - 电表读数表
CREATE TABLE pg_meter_reading (
    reading_id BIGINT,
    device_id INT,
    reading_time TIMESTAMP(3),
    voltage DOUBLE,
    current DOUBLE,
    active_power DOUBLE,
    reactive_power DOUBLE,
    power_factor DOUBLE,
    total_consumption DOUBLE,
    data_quality STRING,
    create_time TIMESTAMP(3),
    proc_time AS PROCTIME(),
    PRIMARY KEY (reading_id) NOT ENFORCED
) WITH (
    'connector' = 'postgres-cdc',
    'hostname' = 'postgres',
    'port' = '5432',
    'username' = 'postgres',
    'password' = 'postgres',
    'database-name' = 'power_grid',
    'schema-name' = 'public',
    'table-name' = 'meter_reading',
    'slot.name' = 'flink_meter_reading_slot',
    'decoding.plugin.name' = 'pgoutput'
);

-- 创建 PostgreSQL CDC 源表 - 变电站信息表
CREATE TABLE pg_substation (
    substation_id STRING,
    substation_name STRING,
    location STRING,
    voltage_level STRING,
    capacity DOUBLE,
    status STRING,
    create_time TIMESTAMP(3),
    proc_time AS PROCTIME(),
    PRIMARY KEY (substation_id) NOT ENFORCED
) WITH (
    'connector' = 'postgres-cdc',
    'hostname' = 'postgres',
    'port' = '5432',
    'username' = 'postgres',
    'password' = 'postgres',
    'database-name' = 'power_grid',
    'schema-name' = 'public',
    'table-name' = 'substation',
    'slot.name' = 'flink_substation_slot',
    'decoding.plugin.name' = 'pgoutput'
);

-- 创建 PostgreSQL CDC 源表 - 客户信息表
CREATE TABLE pg_customer (
    customer_id INT,
    customer_code STRING,
    customer_name STRING,
    address STRING,
    phone STRING,
    customer_type STRING,
    create_time TIMESTAMP(3),
    proc_time AS PROCTIME(),
    PRIMARY KEY (customer_id) NOT ENFORCED
) WITH (
    'connector' = 'postgres-cdc',
    'hostname' = 'postgres',
    'port' = '5432',
    'username' = 'postgres',
    'password' = 'postgres',
    'database-name' = 'power_grid',
    'schema-name' = 'public',
    'table-name' = 'customer',
    'slot.name' = 'flink_customer_slot',
    'decoding.plugin.name' = 'pgoutput'
);

-- 创建 PostgreSQL CDC 源表 - 告警信息表
CREATE TABLE pg_alarm_info (
    alarm_id BIGINT,
    device_id INT,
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
    proc_time AS PROCTIME(),
    PRIMARY KEY (alarm_id) NOT ENFORCED
) WITH (
    'connector' = 'postgres-cdc',
    'hostname' = 'postgres',
    'port' = '5432',
    'username' = 'postgres',
    'password' = 'postgres',
    'database-name' = 'power_grid',
    'schema-name' = 'public',
    'table-name' = 'alarm_info',
    'slot.name' = 'flink_alarm_info_slot',
    'decoding.plugin.name' = 'pgoutput'
);

-- 创建 Fluss ODS 表 - 设备信息
CREATE TABLE ods_device_info (
    device_id INT,
    device_code STRING,
    device_name STRING,
    device_type STRING,
    voltage_level STRING,
    status STRING,
    substation_id STRING,
    location STRING,
    install_date DATE,
    last_maintenance_time TIMESTAMP(3),
    create_time TIMESTAMP(3),
    update_time TIMESTAMP(3),
    PRIMARY KEY (device_id) NOT ENFORCED
) WITH (
    'connector' = 'fluss',
    'topic' = 'ods_device_info',
    'properties.bootstrap.server' = 'fluss:9123',
    'format' = 'debezium-json',
    'table.delete.behavior' = 'IGNORE',
    'bucket.key' = 'device_id'
);

-- 创建 Fluss ODS 表 - 电表读数
CREATE TABLE ods_meter_reading (
    reading_id BIGINT,
    device_id INT,
    reading_time TIMESTAMP(3),
    voltage DOUBLE,
    current DOUBLE,
    active_power DOUBLE,
    reactive_power DOUBLE,
    power_factor DOUBLE,
    total_consumption DOUBLE,
    data_quality STRING,
    create_time TIMESTAMP(3),
    PRIMARY KEY (reading_id) NOT ENFORCED
) WITH (
    'connector' = 'fluss',
    'topic' = 'ods_meter_reading',
    'properties.bootstrap.server' = 'fluss:9123',
    'format' = 'debezium-json',
    'table.delete.behavior' = 'IGNORE',
    'bucket.key' = 'device_id'
);

-- 创建 Fluss ODS 表 - 变电站信息
CREATE TABLE ods_substation (
    substation_id STRING,
    substation_name STRING,
    location STRING,
    voltage_level STRING,
    capacity DOUBLE,
    status STRING,
    create_time TIMESTAMP(3),
    PRIMARY KEY (substation_id) NOT ENFORCED
) WITH (
    'connector' = 'fluss',
    'topic' = 'ods_substation',
    'properties.bootstrap.server' = 'fluss:9123',
    'format' = 'debezium-json',
    'table.delete.behavior' = 'IGNORE'
);

-- 创建 Fluss ODS 表 - 客户信息
CREATE TABLE ods_customer (
    customer_id INT,
    customer_code STRING,
    customer_name STRING,
    address STRING,
    phone STRING,
    customer_type STRING,
    create_time TIMESTAMP(3),
    PRIMARY KEY (customer_id) NOT ENFORCED
) WITH (
    'connector' = 'fluss',
    'topic' = 'ods_customer',
    'properties.bootstrap.server' = 'fluss:9123',
    'format' = 'debezium-json',
    'table.delete.behavior' = 'IGNORE'
);

-- 创建 Fluss ODS 表 - 告警信息
CREATE TABLE ods_alarm_info (
    alarm_id BIGINT,
    device_id INT,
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
    'topic' = 'ods_alarm_info',
    'properties.bootstrap.server' = 'fluss:9123',
    'format' = 'debezium-json',
    'table.delete.behavior' = 'IGNORE',
    'bucket.key' = 'device_id'
);

-- CDC 数据注入到 Fluss ODS 层
INSERT INTO ods_device_info
SELECT * FROM pg_device_info;

INSERT INTO ods_meter_reading
SELECT * FROM pg_meter_reading;

INSERT INTO ods_substation
SELECT * FROM pg_substation;

INSERT INTO ods_customer
SELECT * FROM pg_customer;

INSERT INTO ods_alarm_info
SELECT * FROM pg_alarm_info;

-- 显示 ODS 层表结构
SHOW TABLES;
