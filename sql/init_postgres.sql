-- PostgreSQL 初始化脚本
-- 创建国网业务测试表结构

-- 1. 设备信息表
CREATE TABLE IF NOT EXISTS device_info (
    device_id SERIAL PRIMARY KEY,
    device_code VARCHAR(50) UNIQUE NOT NULL,
    device_name VARCHAR(100) NOT NULL,
    device_type VARCHAR(50) NOT NULL,
    voltage_level VARCHAR(20) NOT NULL,
    status VARCHAR(20) NOT NULL,
    substation_id VARCHAR(20),
    location VARCHAR(200),
    install_date DATE,
    last_maintenance_time TIMESTAMP,
    create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    update_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 2. 电表读数表
CREATE TABLE IF NOT EXISTS meter_reading (
    reading_id BIGSERIAL PRIMARY KEY,
    device_id INTEGER NOT NULL,
    reading_time TIMESTAMP NOT NULL,
    voltage DOUBLE NOT NULL,
    current DOUBLE NOT NULL,
    active_power DOUBLE NOT NULL,
    reactive_power DOUBLE,
    power_factor DOUBLE,
    total_consumption DOUBLE,
    data_quality VARCHAR(20),
    create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (device_id) REFERENCES device_info(device_id)
);

-- 3. 变电站信息表
CREATE TABLE IF NOT EXISTS substation (
    substation_id VARCHAR(20) PRIMARY KEY,
    substation_name VARCHAR(100) NOT NULL,
    location VARCHAR(200),
    voltage_level VARCHAR(20) NOT NULL,
    capacity DOUBLE,
    status VARCHAR(20) NOT NULL,
    create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 4. 用户信息表
CREATE TABLE IF NOT EXISTS customer (
    customer_id SERIAL PRIMARY KEY,
    customer_code VARCHAR(50) UNIQUE NOT NULL,
    customer_name VARCHAR(100) NOT NULL,
    address VARCHAR(200),
    phone VARCHAR(20),
    customer_type VARCHAR(20),
    create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 5. 告警信息表
CREATE TABLE IF NOT EXISTS alarm_info (
    alarm_id BIGSERIAL PRIMARY KEY,
    device_id INTEGER NOT NULL,
    alarm_time TIMESTAMP NOT NULL,
    alarm_level VARCHAR(20) NOT NULL,
    alarm_type VARCHAR(50) NOT NULL,
    alarm_desc VARCHAR(500),
    alarm_value DOUBLE,
    threshold_value DOUBLE,
    status VARCHAR(20) DEFAULT '未处理',
    handle_time TIMESTAMP,
    handler VARCHAR(50),
    create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (device_id) REFERENCES device_info(device_id)
);

-- 6. 客户-设备关系表
CREATE TABLE IF NOT EXISTS customer_device (
    relation_id SERIAL PRIMARY KEY,
    customer_id INTEGER NOT NULL,
    device_id INTEGER NOT NULL,
    start_date DATE NOT NULL,
    end_date DATE,
    create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (customer_id) REFERENCES customer(customer_id),
    FOREIGN KEY (device_id) REFERENCES device_info(device_id)
);

-- 创建索引以优化查询性能
CREATE INDEX idx_meter_reading_device ON meter_reading(device_id);
CREATE INDEX idx_meter_reading_time ON meter_reading(reading_time);
CREATE INDEX idx_device_info_code ON device_info(device_code);
CREATE INDEX idx_device_info_substation ON device_info(substation_id);
CREATE INDEX idx_alarm_info_device ON alarm_info(device_id);
CREATE INDEX idx_alarm_info_time ON alarm_info(alarm_time);
CREATE INDEX idx_customer_device_customer ON customer_device(customer_id);
CREATE INDEX idx_customer_device_device ON customer_device(device_id);

-- 启用 PostgreSQL CDC 需要的配置
-- 需要在 pg_hba.conf 中配置复制权限
-- 需要在 postgresql.conf 中配置 wal_level = logical

-- 插入初始测试数据
INSERT INTO substation (substation_id, substation_name, location, voltage_level, capacity, status) VALUES
('SS001', '城东变电站', '东城区建国路1号', '220kV', 50000, '运行'),
('SS002', '城西变电站', '西城区长安街100号', '110kV', 30000, '运行'),
('SS003', '城南变电站', '南山区科技路88号', '220kV', 45000, '运行'),
('SS004', '城北变电站', '朝阳区团结湖路200号', '35kV', 15000, '运行'),
('SS005', '开发区变电站', '高新区创业路50号', '110kV', 25000, '运行');

-- 插入初始设备数据
INSERT INTO device_info (device_code, device_name, device_type, voltage_level, status, substation_id, location, install_date) VALUES
('DM001', '城东-1#智能电表', '智能电表', '220V', '运行', 'SS001', '东城区建国路1号楼1单元', '2023-01-15'),
('DM002', '城东-2#智能电表', '智能电表', '220V', '运行', 'SS001', '东城区建国路1号楼2单元', '2023-01-16'),
('DM003', '城西-1#智能电表', '智能电表', '220V', '运行', 'SS002', '西城区长安街100号楼A座', '2023-02-01'),
('DM004', '城南-1#智能电表', '智能电表', '220V', '检修', 'SS003', '南山区科技路88号B座', '2023-02-15'),
('DM005', '城北-1#智能电表', '智能电表', '220V', '运行', 'SS004', '朝阳区团结湖路200号', '2023-03-01'),
('DM006', '开发区-1#智能电表', '智能电表', '220V', '运行', 'SS005', '高新区创业路50号1栋', '2023-03-10'),
('DM007', '城东-1#电压互感器', '电压互感器', '110kV', '运行', 'SS001', '东城区建国路1号变电所', '2023-01-10'),
('DM008', '城西-1#电流互感器', '电流互感器', '110kV', '运行', 'SS002', '西城区长安街100号变电所', '2023-02-05'),
('DM009', '城南-1#变压器', '变压器', '220kV', '运行', 'SS003', '南山区科技路88号变电所', '2023-02-20'),
('DM010', '城北-1#断路器', '断路器', '35kV', '运行', 'SS004', '朝阳区团结湖路200号变电所', '2023-03-05');

-- 插入初始客户数据
INSERT INTO customer (customer_code, customer_name, address, phone, customer_type) VALUES
('C001', '张三', '东城区建国路1号楼1单元101', '13800138001', '居民'),
('C002', '李四', '东城区建国路1号楼2单元201', '13800138002', '居民'),
('C003', '王五', '西城区长安街100号楼A座301', '13800138003', '居民'),
('C004', '赵六', '南山区科技路88号B座401', '13800138004', '企业'),
('C005', '钱七', '朝阳区团结湖路200号', '13800138005', '商业'),
('C006', '孙八', '高新区创业路50号1栋', '13800138006', '居民');

-- 插入客户-设备关系
INSERT INTO customer_device (customer_id, device_id, start_date) VALUES
(1, 1, '2023-01-15'),
(2, 2, '2023-01-16'),
(3, 3, '2023-02-01'),
(4, 4, '2023-02-15'),
(5, 5, '2023-03-01'),
(6, 6, '2023-03-10');

-- 插入初始电表读数数据
INSERT INTO meter_reading (device_id, reading_time, voltage, current, active_power, reactive_power, power_factor, total_consumption, data_quality) VALUES
(1, '2025-12-30 10:00:00', 220.5, 10.2, 2249.1, 324.8, 0.989, 1234.5, '正常'),
(2, '2025-12-30 10:00:00', 219.8, 8.5, 1868.3, 268.9, 0.990, 987.6, '正常'),
(3, '2025-12-30 10:00:00', 220.2, 12.1, 2664.4, 384.6, 0.989, 2345.7, '正常'),
(4, '2025-12-30 10:00:00', 220.1, 0.0, 0.0, 0.0, 0.000, 1567.8, '异常'),
(5, '2025-12-30 10:00:00', 220.3, 9.8, 2158.9, 311.2, 0.990, 1876.9, '正常'),
(6, '2025-12-30 10:00:00', 220.0, 11.3, 2486.0, 358.4, 0.989, 2098.0, '正常');

-- 插入初始告警数据
INSERT INTO alarm_info (device_id, alarm_time, alarm_level, alarm_type, alarm_desc, alarm_value, threshold_value, status) VALUES
(4, '2025-12-30 10:05:00', '一般', '电压异常', '电表电压低于正常范围', 0.0, 180.0, '未处理'),
(4, '2025-12-30 10:05:00', '严重', '电流异常', '电表无电流读数', 0.0, 5.0, '未处理');

-- 输出初始化完成信息
SELECT 'PostgreSQL 初始化完成!' AS status,
       COUNT(*) AS device_count FROM device_info;
SELECT '测试数据已准备就绪!' AS status;
