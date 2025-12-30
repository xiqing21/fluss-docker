---
name: flink-fluss-delta-join
description: Guide for building real-time data warehouses using Apache Flink 2.2+ and Apache Fluss 0.8+ with Delta Join optimization. This skill should be used when implementing real-time data processing, optimizing stream joins, building data warehouse layers (ODS/DWD/DWS/ADS), or deploying Flink + Fluss in Docker environments.
---

# Flink + Fluss Delta Join for Real-time Data Warehouses

## Purpose

Provide specialized knowledge and workflows for implementing real-time data warehouses using Apache Flink 2.2+ and Apache Fluss 0.8+, with focus on Delta Join optimization to reduce state size and improve performance. Enable efficient construction of layered data warehouse architecture (ODS → DWD → DWS → ADS) for high-throughput, low-latency streaming applications.

## When to Use This Skill

- Implementing real-time data pipelines with CDC (Change Data Capture)
- Optimizing stream joins to reduce state storage and computation costs
- Building layered real-time data warehouse architecture
- Deploying Flink + Fluss in Docker environments
- Configuring Delta Join for dimensional association and enrichment
- Setting up monitoring for real-time data flows

## Core Concepts

### Delta Join Fundamentals

Delta Join is a Flink 2.1+ operator designed to solve the state explosion problem in traditional dual-stream joins. It leverages external storage (Fluss) indexing capabilities to perform bidirectional Lookup Joins, querying source table data directly instead of operator state.

**Key Benefits:**
- Reduces state size by ~50TB in production scenarios
- Lowers computation CU usage by 10x
- Maintains data consistency (strong or eventual, depending on configuration)

**Consistency Comparison:**

| Type               | Latency | State Size | Consistency     |
|--------------------|---------|------------|-----------------|
| Dual-stream Join   | Low     | Large      | Strong          |
| Strong Delta Join  | High    | Small      | Strong          |
| Eventual Delta Join| Low     | Small      | Eventual        |

### Data Warehouse Layers

**ODS Layer (Original Data):**
- Ingest raw data from CDC sources (PostgreSQL, MySQL, etc.)
- Preserve original table structures
- Enforce primary key constraints
- Example tables: `ods_meter_reading`, `ods_device_info`

**DWD Layer (Detail Data):**
- Clean and standardize data
- Perform dimensional degradation using Delta Join
- Calculate derived metrics
- Apply filtering conditions

**DWS Layer (Summary Data):**
- Time window aggregation (1 hour, 5 minutes)
- Business dimension aggregation (substation, device type)
- Pre-compute metrics

**ADS Layer (Application Data):**
- Device health scoring
- Real-time alerting analysis
- Business KPI indicators
- Anomaly detection (rule-based or statistical)

## Workflow

### 1. Environment Setup

Use the provided Docker image with pre-configured components:

```bash
docker run -d \
  -p 2222:22 \
  -p 5432:5432 \
  -p 8081:8081 \
  -p 3000:3000 \
  -p 8030:8030 \
  -p 9030:9030 \
  -e HTTP_PROXY=http://host.docker.internal:7890 \
  xuyangzzz/delta_join_example:1.0
```

The image includes:
- PostgreSQL 13 (source database)
- Apache Doris 1.2.7 (result storage)
- Grafana (visualization)
- Flink 2.2.0
- Fluss 0.8

### 2. Configure Fluss Catalog

```sql
CREATE CATALOG fluss_catalog WITH (
  'type' = 'fluss',
  'bootstrap.servers' = 'localhost:9123'
);
USE CATALOG fluss_catalog;
```

### 3. Create ODS Layer Tables

Define Fluss tables with appropriate bucketing and lookup parameters:

```sql
CREATE TABLE ods_meter_reading (
  meter_id BIGINT,
  reading_time TIMESTAMP(3),
  voltage DOUBLE,
  current DOUBLE,
  power_consumption DOUBLE,
  PRIMARY KEY (meter_id, reading_time) NOT ENFORCED
) WITH (
  'bucket.key' = 'meter_id',
  'table.delete.behavior' = 'IGNORE',
  -- Optimize for lookup performance
  'client.lookup.queue-size' = '100',
  'client.lookup.max-batch-size' = '10',
  'client.lookup.max-inflight-requests' = '50',
  'client.lookup.batch-timeout' = '10ms'
);
```

### 4. Implement Delta Join (DWD Layer)

Use Delta Join for dimensional association:

```sql
-- Enable Delta Join optimization
SET 'table.exec.delta-join.enabled' = 'true';
SET 'table.exec.delta-join.cache-enabled' = 'true';
SET 'table.exec.delta-join.left.cache-size' = '10000';
SET 'table.exec.delta-join.right.cache-size' = '10000';

INSERT INTO dwd_meter_reading_enriched
SELECT
  r.meter_id,
  r.reading_time,
  r.voltage,
  r.current,
  r.power_consumption,
  d.device_type,
  d.location
FROM ods_meter_reading AS r
INNER JOIN ods_device_info AS d
ON r.meter_id = d.device_id
WHERE r.voltage > 0;
```

### 5. Window Aggregation (DWS Layer)

```sql
INSERT INTO dws_hourly_power_summary
SELECT
  TUMBLE_START(reading_time, INTERVAL '1' HOUR) AS window_start,
  TUMBLE_END(reading_time, INTERVAL '1' HOUR) AS window_end,
  location,
  SUM(power_consumption) AS total_power_consumption,
  AVG(voltage) AS avg_voltage
FROM dwd_meter_reading_enriched
GROUP BY TUMBLE(reading_time, INTERVAL '1' HOUR), location;
```

### 6. Monitor and Optimize

**Key Metrics to Monitor:**

- `aec_blocking_size`: Indicates join key distribution (high values suggest hot keys)
- `aec_inflight_size`: External storage pressure
- `deltaJoin_leftCache_hitRate` / `deltaJoin_rightCache_hitRate`: Cache effectiveness
- End-to-end latency: Target < 10 seconds
- Throughput: Target > 1000 records/second

**Performance Tuning:**

1. Adjust cache sizes based on join key distribution
2. Monitor BlockingBuffer capacity and adjust `table.exec.async-lookup.buffer-capacity`
3. Set appropriate time window sizes for aggregations
4. Optimize Fluss `client.lookup.*` parameters based on workload

## Troubleshooting

### Data Not Flowing to Doris

1. Check PostgreSQL CDC is capturing changes
2. Verify Flink job status and logs
3. Confirm Fluss tables have data
4. Check Doris synchronization status
5. Validate Grafana dashboard configuration

### High Latency

1. Verify Delta Join is enabled: `table.exec.delta-join.enabled = 'true'`
2. Check cache hit rates and increase cache sizes if needed
3. Monitor external storage (Fluss) performance
4. Review join key distribution for skew

### State Explosion

1. Ensure Delta Join is properly configured
2. Verify bucket keys are properly set
3. Check for duplicate keys or incorrect join conditions
4. Monitor and adjust `table.exec.async-lookup.buffer-capacity`

## Best Practices

1. **Data Quality:**
   - Preserve raw data integrity in ODS layer
   - Add data cleaning and validation in DWD layer
   - Establish data quality monitoring rules

2. **Performance:**
   - Use appropriate bucket keys for Fluss tables
   - Monitor and tune cache sizes based on workload
   - Set reasonable time window sizes

3. **Operations:**
   - Regularly backup critical configurations and data
   - Set up alert thresholds for key metrics
   - Establish failure recovery procedures
   - Optimize Checkpoint configuration

4. **Scalability:**
   - Support additional data sources (MySQL, Kafka)
   - Support new business scenarios (fault prediction, energy efficiency)
   - Support additional outputs (Elasticsearch, Redis)

## Available Scripts

The skill includes helper scripts for testing and monitoring:

- `monitor.py`: Check service health and data flow
- `test_complete.py`: Comprehensive end-to-end testing
- `healthcheck.sh`: Service health checks for Docker

These scripts can be executed to verify system status and diagnose issues without loading full context.

## Resources

For detailed technical specifications and advanced configuration, refer to the documentation in the `references/` directory.
