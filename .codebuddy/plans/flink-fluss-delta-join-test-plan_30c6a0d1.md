---
name: flink-fluss-delta-join-test-plan
overview: 基于 Flink + Fluss Delta Join 的实时数仓测试环境设计与验证方案,包括端到端数据流测试、性能测试、Delta Join 优化验证和监控告警测试。
todos:
  - id: setup-docker-env
    content: 使用 [skill:flink-fluss-delta-join] 搭建包含 Flink、Fluss、PostgreSQL、Doris 的 Docker 测试环境
    status: completed
  - id: init-source-data
    content: 创建 PostgreSQL 测试表并初始化 CDC 同步任务
    status: completed
    dependencies:
      - setup-docker-env
  - id: implement-ods-layer
    content: 开发并部署 ODS 层 CDC 数据接入逻辑至 Fluss
    status: completed
    dependencies:
      - init-source-data
  - id: implement-dwd-join
    content: 实现 DWD 层 Delta Join 逻辑并进行性能基准测试
    status: completed
    dependencies:
      - implement-ods-layer
  - id: implement-dws-ads
    content: 开发 DWS 汇总层与 ADS 应用层计算任务并写入 Doris
    status: completed
    dependencies:
      - implement-dwd-join
  - id: verify-consistency
    content: 执行端到端数据一致性校验脚本并生成报告
    status: completed
    dependencies:
      - implement-dws-ads
  - id: config-monitoring
    content: 配置 Grafana 监控面板与告警规则
    status: completed
    dependencies:
      - setup-docker-env
---

## 产品概述

基于 Flink 2.2+ 和 Fluss 0.8+ 构建的实时数仓测试验证方案，旨在验证 Delta Join 优化在实时数据流处理中的性能表现及数据准确性。系统集成了 PostgreSQL 作为源数据、Doris 作为结果存储、Grafana 作为监控可视化，覆盖从 CDC 数据接入到分层计算的完整链路。

## 核心功能

- **CDC 数据接入测试**：验证 PostgreSQL 到 Fluss 的变更数据捕获与实时同步能力
- **数仓分层计算**：测试 ODS 原始层、DWD 明细层、DWS 汇总层、ADS 应用层的分层计算逻辑
- **Delta Join 优化验证**：对比传统 Join 与 Delta Join 在流处理场景下的性能差异及资源消耗
- **端到端数据流测试**：验证从源数据变更到 Doris 结果落地的全链路数据一致性与时效性
- **监控与告警**：配置 Flink 与 Fluss 的关键指标监控，测试异常情况的告警触发机制

## 技术栈

- **计算引擎**: Apache Flink 2.2+
- **数据存储**: Apache Fluss 0.8+
- **源数据库**: PostgreSQL (包含 CDC 插件)
- **结果存储**: Apache Doris
- **监控可视化**: Prometheus + Grafana
- **容器化**: Docker Compose
- **编程语言**: SQL + Java/Scala (UDF)

## 技术架构

### 系统架构

采用基于事件流的 Lambda 架构模式，通过 Fluss 作为统一流存储层连接 CDC 采集与 Flink 计算层。整体架构分为数据源层、接入层、存储层、计算层和应用层。

```mermaid
graph TD
    subgraph "数据源层"
        PG[PostgreSQL]
    end
    
    subgraph "接入层"
        CDC[CDC Connector]
    end
    
    subgraph "存储层"
        FLUSS[Apache Fluss]
    end
    
    subgraph "计算层"
        ODS[ODS Layer]
        DWD[DWD Layer]
        DWS[DWS Layer]
        ADS[ADS Layer]
    end
    
    subgraph "应用层"
        DORIS[Apache Doris]
        GRAFANA[Grafana]
    end
    
    PG -->|Binlog| CDC
    CDC --> FLUSS
    FLUSS --> ODS
    ODS -->|Delta Join| DWD
    DWD --> DWS
    DWS --> ADS
    ADS --> DORIS
    ODS -.->|Metrics| GRAFANA
    DWD -.->|Metrics| GRAFANA
    DWS -.->|Metrics| GRAFANA
    ADS -.->|Metrics| GRAFANA
```

### 模块划分

- **数据采集模块**
- 职责：从 PostgreSQL 捕获变更数据并写入 Fluss
- 技术栈：Flink CDC Postgres Connector, Fluss Sink
- 依赖：PostgreSQL, Fluss
- 接口：`PostgresSource` -> `FlussSink`

- **分层计算模块 (ODS/DWD/DWS/ADS)**
- 职责：执行数仓分层逻辑与 Delta Join 优化
- 技术栈：Flink SQL, Table API
- 依赖：Fluss (Source & Sink)
- 接口：Flink SQL Jobs

- **数据验证模块**
- 职责：对比源端与 Doris 数据的一致性与延迟
- 技术栈：Java/Scala 脚本
- 依赖：PostgreSQL, Doris
- 接口：验证脚本执行入口

- **监控模块**
- 职责：采集 Flink/Fluss 指标并可视化
- 技术栈：Prometheus Reporter, Grafana
- 依赖：Flink Metrics, Fluss Metrics
- 接口：Prometheus Pushgateway/Pull

### 数据流

1. **正常数据流**：

```mermaid
sequenceDiagram
    participant PG as PostgreSQL
    participant CDC as Flink CDC
    participant FLUSS as Fluss
    participant FLINK as Flink SQL
    participant DORIS as Doris
    
    PG->>CDC: Binlog Event
    CDC->>FLUSS: Write Change Log
    FLUSS->>FLINK: Stream Scan
    FLINK->>FLINK: Delta Join/Agg
    FLINK->>DORIS: Sink Result
```

2. **故障恢复流**：

```mermaid
graph LR
    A[Checkpoint 失败] --> B{Flink Restart}
    B -->|成功| C[从 Checkpoint 恢复状态]
    B -->|重试超限| D[触发告警至 Grafana]
    C --> E[继续消费 Fluss 数据]
```

## 实施细节

### 核心目录结构

```
fluss-docker/
├── docker/
│   ├── docker-compose.yml      # 容器编排定义
│   ├── flink/
│   │   ├── sql/
│   │   │   ├── ods_ddl.sql     # ODS层建表与注入
│   │   │   ├── dwd_delta_join.sql  # Delta Join核心逻辑
│   │   │   ├── dws_agg.sql     # 汇总层逻辑
│   │   │   └── ads_sink.sql    # 结果层逻辑
│   │   └── conf/
│   │       └── flink-conf.yaml # Flink配置(Checkpoint等)
│   ├── fluss/
│   │   └── conf/
│   │       └── server.conf     # Fluss配置
│   └── grafana/
│       └── dashboards/
│           └── fluss_monitoring.json # 监控面板配置
├── data/
│   ├── init.sql                 # PG初始化测试数据
│   └── verify_data.sql         # Doris数据验证脚本
└── scripts/
    ├── performance_test.sh      # 性能压测脚本
    └── consistency_check.sh    # 数据一致性校验脚本
```

### 关键代码结构

**Delta Join SQL 模式**：
利用 Flink 2.2+ 的 `REGULAR JOIN` 结合 Fluss 的状态优化能力。

```sql
-- DWD层：维表 Join 事实表
INSERT INTO dwd_order_detail
SELECT 
    f.order_id,
    f.user_id,
    d.user_name,
    f.amount,
    f.event_time
FROM fluss_ods_orders /*+ OPTIONS('scan.startup.mode'='latest-offset') */ f
LEFT JOIN dim_user FOR SYSTEM_TIME AS OF f.proctime AS d
ON f.user_id = d.user_id;
```

**验证工具接口**：

```java
interface DataVerifier {
    // 校验 PG 和 Doris 的数据行数
    boolean checkCount(String tableName, long expectedCount);
    
    // 校验特定 Key 的数据内容
    boolean checkRecord(String key, Map<String, Object> sourceRecord);
    
    // 计算端到端延迟
    long calculateLatency(long sourceTimestamp);
}
```

### 技术实施计划

1. **环境搭建与配置**

- 问题：构建包含 Flink, Fluss, PG, Doris 的完整容器环境
- 方案：使用 Docker Compose 定义服务依赖，预置配置文件
- 技术：Docker Compose, Flink Docker Image
- 步骤：1. 编写 docker-compose.yml; 2. 配置各服务网络; 3. 预置 SQL 初始化脚本
- 验证：所有服务正常启动且互通

2. **Delta Join 性能对比测试**

- 问题：量化 Delta Join 相对于传统 Join 的优势
- 方案：编写两套相同逻辑的 SQL（一套用 Regular Join，一套利用 Fluss 状态优化），在相同数据量下对比吞吐与延迟
- 技术：Flink SQL, Prometheus Metrics
- 步骤：1. 生成测试数据; 2. 并行运行双任务; 3. 采集 Metrics; 4. Grafana 可视化对比
- 验证：输出性能对比报告

3. **端到端一致性验证**

- 问题：确保数据流转无丢失、无重复
- 方案：在 PG 插入带特殊标记的数据，追踪其在 Doris 的最终形态
- 技术：Java 验证脚本, JDBC
- 步骤：1. 构造测试数据集; 2. 触发全链路流转; 3. 比对 PG 与 Doris 数据; 4. 记录差异
- 验证：一致性报告，差异率为 0

### 集成点

- **Flink <-> Fluss**: 通过内置 Connector 读写，使用 Fluss 作为 Source 和 Sink
- **PostgreSQL <-> Flink CDC**: 基于Debezium解析 Binlog
- **Flink <-> Doris**: 通过 Doris Sink Connector 将结果写入 OLAP 表
- **Prometheus <-> Flink/Fluss**: Flink/Fluss 开启 Prometheus Reporter，推送指标至 Gateway

## 技术考量

### 性能优化

- **Checkpoint 调优**: 增大 Checkpoint 间隔以减少对吞吐的影响，但需平衡故障恢复时长
- **状态后端**: 使用 RocksDB 状态后端管理大状态
- **并行度设置**: 根据 Docker 资源动态调整 Slot 数量，避免资源竞争

### 安全性

- 网络隔离：各服务处于同一 Docker Network 内部，仅 Grafana 端口对外暴露（如有需要）
- 密码管理：使用 Docker Secrets 或环境变量管理数据库密码

### 可扩展性

- 增加计算节点：修改 docker-compose.yml 增加 TaskManager 副本数
- 存储扩容：Fluss 支持动态增加 Topic 分区，Doris 支持动态增加 BE 节点

## Agent Extensions

### Skill

- **flink-fluss-delta-join**
- Purpose: 提供构建基于 Flink 2.2+ 和 Fluss 0.8+ 实时数仓的专业指导，涵盖 Delta Join 优化、Docker 部署配置及数仓分层设计
- Expected outcome: 生成符合最佳实践的 SQL 逻辑、Docker Compose 配置及性能测试方案