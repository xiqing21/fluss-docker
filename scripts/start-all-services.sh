#!/bin/bash

# Flink + Fluss 实时数仓启动脚本

set -e

echo "======================================"
echo "启动 Flink + Fluss 实时数仓测试环境"
echo "======================================"

# 1. 停止并清理旧容器
echo ""
echo "[1/7] 清理旧容器..."
docker-compose down -v

# 2. 创建必要的目录
echo ""
echo "[2/7] 创建数据目录..."
mkdir -p data/postgres
mkdir -p data/fluss
mkdir -p data/doris/fe
mkdir -p data/doris/be
mkdir -p data/grafana
mkdir -p docker/flink/checkpoints
mkdir -p docker/flink/savepoints
mkdir -p docker/flink/lib
mkdir -p logs

# 3. 下载 Flink CDC 连接器
echo ""
echo "[3/7] 下载 Flink CDC 连接器..."
FINK_CDC_VERSION="2.4.0"
DORIS_CONNECTOR_VERSION="1.4.0"

cd docker/flink/lib

if [ ! -f "flink-sql-connector-postgres-cdc-${FINK_CDC_VERSION}.jar" ]; then
    echo "下载 PostgreSQL CDC 连接器..."
    wget -q --timeout=30 --tries=3 \
        https://repo1.maven.org/maven2/com/ververica/flink-sql-connector-postgres-cdc/${FINK_CDC_VERSION}/flink-sql-connector-postgres-cdc-${FINK_CDC_VERSION}.jar \
        || echo "警告: PostgreSQL CDC 连接器下载失败"
fi

if [ ! -f "flink-doris-connector-${DORIS_CONNECTOR_VERSION}.jar" ]; then
    echo "下载 Doris 连接器..."
    wget -q --timeout=30 --tries=3 \
        https://repo1.maven.org/maven2/org/apache/doris/flink-doris-connector/${DORIS_CONNECTOR_VERSION}/flink-doris-connector-${DORIS_CONNECTOR_VERSION}.jar \
        || echo "警告: Doris 连接器下载失败"
fi

if [ ! -f "flink-connector-fluss-1.0.0.jar" ]; then
    echo "下载 Fluss 连接器..."
    wget -q --timeout=30 --tries=3 \
        https://repo1.maven.org/maven2/org/apache/fluss/flink-connector-fluss/1.0.0/flink-connector-fluss-1.0.0.jar \
        || echo "警告: Fluss 连接器下载失败,使用 Docker 镜像中自带的"
fi

cd ../../../

# 4. 启动 Docker 服务
echo ""
echo "[4/7] 启动 Docker 服务..."
docker-compose up -d postgres fluss jobmanager taskmanager

echo "等待服务启动..."
sleep 30

# 5. 启动 Doris
echo ""
echo "[5/7] 启动 Doris..."
docker-compose up -d doris-fe doris-be

echo "等待 Doris 启动..."
sleep 20

# 6. 初始化 Doris 数据库
echo ""
echo "[6/7] 初始化 Doris 数据库..."
docker exec -i doris-fe mysql -h127.0.0.1 -P9030 -uroot < sql/init_doris.sql

# 7. 初始化 Flink SQL 作业
echo ""
echo "[7/7] 初始化 Flink SQL 作业..."
echo "启动 ODS 层 CDC 接入..."
docker exec -i jobmanager /opt/flink/bin/sql-client.sh -f /opt/flink/sql/ods_ddl.sql > logs/ods_init.log 2>&1 &

echo "等待 ODS 层初始化..."
sleep 20

echo "启动 DWD 层 Delta Join..."
docker exec -i jobmanager /opt/flink/bin/sql-client.sh -f /opt/flink/sql/dwd_delta_join.sql > logs/dwd_init.log 2>&1 &

echo "等待 DWD 层初始化..."
sleep 20

echo "启动 DWS 层聚合..."
docker exec -i jobmanager /opt/flink/bin/sql-client.sh -f /opt/flink/sql/dws_agg.sql > logs/dws_init.log 2>&1 &

echo "等待 DWS 层初始化..."
sleep 20

echo "启动 ADS 层输出到 Doris..."
docker exec -i jobmanager /opt/flink/bin/sql-client.sh -f /opt/flink/sql/ads_sink.sql > logs/ads_init.log 2>&1 &

# 8. 启动 Grafana
echo ""
echo "[8/8] 启动 Grafana..."
docker-compose up -d grafana

echo ""
echo "======================================"
echo "所有服务启动完成!"
echo "======================================"
echo ""
echo "服务访问地址:"
echo "1. Flink Web UI:        http://localhost:8081"
echo "2. Flink REST API:       http://localhost:8082"
echo "3. Fluss Web UI:        http://localhost:8084"
echo "4. Grafana:             http://localhost:3000 (admin/admin)"
echo "5. PostgreSQL:           localhost:5432 (postgres/postgres)"
echo "6. Doris FE Web:        http://localhost:8030"
echo "7. Doris MySQL协议:     localhost:9030 (root)"
echo ""
echo "查看日志:"
echo "  ODS 层:  tail -f logs/ods_init.log"
echo "  DWD 层:  tail -f logs/dwd_init.log"
echo "  DWS 层:  tail -f logs/dws_init.log"
echo "  ADS 层:  tail -f logs/ads_init.log"
echo ""
echo "常用命令:"
echo "  查看服务状态:  docker-compose ps"
echo "  查看服务日志:  docker-compose logs -f [service_name]"
echo "  停止所有服务:  docker-compose down"
echo ""
