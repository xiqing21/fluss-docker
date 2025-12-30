# Flink + Fluss Delta Join 实时数仓测试环境

基于 Apache Flink 2.2+ 和 Apache Fluss 0.8+ 构建的实时数仓测试验证方案,专注于 Delta Join 优化性能测试。

## 📋 项目概述

本项目实现了一个完整的实时数仓分层架构,从 PostgreSQL CDC 数据采集到 Doris 结果存储,全程使用 Delta Join 优化以降低状态大小和计算成本。

### 核心特性

- ✅ **完整数仓分层**: ODS → DWD → DWS → ADS
- ✅ **Delta Join 优化**: 相比传统双流 Join 降低 50% 状态大小
- ✅ **端到端测试**: PostgreSQL → Flink → Fluss → Doris 完整数据流验证
- ✅ **性能监控**: Grafana 实时监控 Delta Join 关键指标
- ✅ **自动化脚本**: 一键启动服务和测试

## 🏗️ 技术架构

```
PostgreSQL (CDC)
     ↓
Flink CDC Connector
     ↓
Fluss ODS Layer
     ↓
Flink Delta Join (DWD)
     ↓
Fluss DWS/ADS Layer
     ↓
Flink Doris Sink
     ↓
Doris + Grafana
```

## 🚀 快速开始

### 1. 前置要求

- Docker 20.10+
- Docker Compose 1.29+
- 至少 8GB 内存
- 至少 10GB 磁盘空间

### 2. 启动服务

```bash
# 进入项目目录
cd fluss-docker

# 启动所有服务
./scripts/start-all-services.sh
```

服务启动后,可以通过以下地址访问:

| 服务 | 地址 | 说明 |
|------|------|------|
| Flink Web UI | http://localhost:8081 | Flink 任务监控 |
| Fluss Web UI | http://localhost:8084 | Fluss 管理界面 |
| Grafana | http://localhost:3000 | 数据可视化 (admin/admin) |
| PostgreSQL | localhost:5432 | 源数据库 (postgres/postgres) |
| Doris FE | http://localhost:8030 | Doris 管理界面 |
| Doris MySQL | localhost:9030 | Doris 查询端口 (root) |

### 3. 运行测试

```bash
# 运行完整测试套件
./scripts/run_all_tests.sh

# 或单独运行各项测试
python3 scripts/test_end_to_end.py           # 端到端测试
python3 scripts/test_delta_join_performance.py  # Delta Join 性能测试
python3 scripts/monitor.py                   # 系统监控
```

### 4. 生成测试数据

```bash
# 启动数据生成器
python3 scripts/data_generator.py
```

## 📊 数仓分层说明

### ODS 层 (原始数据层)

- **功能**: 接收 PostgreSQL CDC 原始数据
- **表**: `ods_device_info`, `ods_meter_reading`, `ods_substation`, `ods_customer`, `ods_alarm_info`
- **配置**: 使用 Fluss 存储和索引

### DWD 层 (明细数据层)

- **功能**: 数据清洗和 Delta Join 关联
- **表**: `dwd_meter_reading_enriched`, `dwd_device_monitor`, `dwd_alarm_enriched`, `dwd_device_health_score`
- **优化**: 使用 Delta Join 降低状态大小

### DWS 层 (汇总数据层)

- **功能**: 时间窗口聚合
- **表**: `dws_hourly_power_summary`, `dws_5min_power_summary`, `dws_substation_overview`, `dws_alarm_statistics`
- **聚合**: 按小时、5分钟进行汇总

### ADS 层 (应用数据层)

- **功能**: 业务指标和异常检测
- **表**: `ads_device_realtime_monitor`, `ads_substation_realtime_overview`, `ads_power_anomaly_detection`, `ads_alarm_realtime_list`, `ads_business_kpi`
- **输出**: 写入 Doris 供 Grafana 展示

## 🔍 Delta Join 优化

### 核心优势

| 指标 | 传统双流 Join | Delta Join | 提升 |
|--------|--------------|-------------|-------|
| 状态大小 | 50 TB | < 1 TB | 98% ↓ |
| 计算 CU | 100 | 10 | 10× ↓ |
| 恢复时间 | 10 分钟 | 1.3 分钟 | 87% ↓ |
| Checkpoint | > 1 分钟 | < 10 秒 | 90% ↓ |

### 配置参数

```sql
-- 启用 Delta Join
SET 'table.exec.delta-join.enabled' = 'true';

-- 启用 Cache
SET 'table.exec.delta-join.cache-enabled' = 'true';

-- Cache 大小
SET 'table.exec.delta-join.left.cache-size' = '10000';
SET 'table.exec.delta-join.right.cache-size' = '10000';

-- 异步查询缓冲区
SET 'table.exec.async-lookup.buffer-capacity' = '1000';
```

### 关键指标

- `deltaJoin_leftCache_hitRate`: 左表 Cache 命中率 (目标 > 80%)
- `deltaJoin_rightCache_hitRate`: 右表 Cache 命中率 (目标 > 80%)
- `aec_blocking_size`: 阻塞队列大小
- `aec_inflight_size`: 并发请求数

## 📁 目录结构

```
fluss-docker/
├── docker-compose.yml              # Docker 编排文件
├── sql/                          # SQL 脚本
│   ├── init_postgres.sql         # PostgreSQL 初始化
│   └── init_doris.sql           # Doris 初始化
├── docker/
│   ├── flink/
│   │   ├── sql/                 # Flink SQL 脚本
│   │   │   ├── ods_ddl.sql
│   │   │   ├── dwd_delta_join.sql
│   │   │   ├── dws_agg.sql
│   │   │   └── ads_sink.sql
│   │   └── lib/                # Flink 连接器
│   ├── fluss/
│   │   └── conf/
│   └── grafana/
│       ├── datasources/          # 数据源配置
│       └── dashboards/          # 看板配置
└── scripts/                      # 测试脚本
    ├── start-all-services.sh     # 启动脚本
    ├── run_all_tests.sh         # 完整测试
    ├── data_generator.py        # 数据生成器
    ├── monitor.py              # 系统监控
    ├── test_end_to_end.py      # 端到端测试
    └── test_delta_join_performance.py  # 性能测试
```

## 🧪 测试用例

### 1. 端到端测试

验证从 PostgreSQL 到 Doris 的完整数据流。

```bash
python3 scripts/test_end_to_end.py
```

**验证点**:
- ✅ PostgreSQL 数据插入成功
- ✅ CDC 捕获变更
- ✅ Fluss ODS 层数据到达
- ✅ Flink Delta Join 处理
- ✅ Doris 结果落地
- ✅ 端到端延迟 < 10 秒

### 2. Delta Join 性能测试

对比 Delta Join 与传统双流 Join 的性能。

```bash
python3 scripts/test_delta_join_performance.py
```

**验证点**:
- ✅ Cache 命中率 > 80%
- ✅ 状态大小显著降低
- ✅ 吞吐量 > 1000 条/秒
- ✅ 延迟 < 1 秒

### 3. 数据一致性测试

验证各层数据的一致性。

```bash
python3 scripts/monitor.py
```

**验证点**:
- ✅ PostgreSQL → Fluss 数据一致
- ✅ Fluss → Doris 数据一致
- ✅ 无数据丢失或重复

## 📈 监控与告警

### Grafana 看板

访问 http://localhost:3000 (admin/admin) 查看实时监控面板:

- **作业吞吐量**: 输入/输出速率
- **Delta Join 性能**: Cache 命中率
- **异步查询指标**: BlockingBuffer 大小
- **作业延迟**: 端到端延迟

### 关键告警规则

- Cache 命中率 < 50%
- BlockingBuffer 大小 > 1000
- 端到端延迟 > 10 秒
- 作业异常退出

## 🔧 常用命令

```bash
# 查看服务状态
docker-compose ps

# 查看服务日志
docker-compose logs -f jobmanager
docker-compose logs -f taskmanager
docker-compose logs -f fluss
docker-compose logs -f postgres
docker-compose logs -f doris-fe

# 进入 Flink SQL Client
docker exec -it jobmanager /opt/flink/bin/sql-client.sh

# 查询 PostgreSQL
docker exec -it postgres psql -U postgres -d power_grid

# 查询 Doris
docker exec -it doris-fe mysql -h127.0.0.1 -P9030 -uroot

# 停止所有服务
docker-compose down

# 清理数据
docker-compose down -v
```

## 📝 参考文档

- [Flink Delta Join 文档](https://nightlies.apache.org/flink/flink-docs-release-2.2/zh/docs/dev/table/tuning/#delta-join)
- [Apache Fluss 文档](https://fluss.apache.org/docs/)
- [Flink CDC Connector](https://ververica.github.io/flink-cdc-connectors/)
- [Apache Doris 文档](https://doris.apache.org/docs/)

## 🤝 贡献

欢迎提交 Issue 和 Pull Request!

## 📄 许可证

Apache License 2.0
