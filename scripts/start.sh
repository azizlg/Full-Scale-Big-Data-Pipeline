#!/bin/bash

set -e

echo "=================================================="
echo "  IoT Analytics Pipeline - Startup Script"
echo "=================================================="
echo ""

# Colors for output
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo -e "${YELLOW}Step 1: Starting infrastructure services...${NC}"
docker-compose up -d zookeeper kafka influxdb prometheus grafana

echo -e "${YELLOW}Step 2: Waiting for services to be ready...${NC}"
sleep 30

echo -e "${YELLOW}Step 3: Starting Spark cluster...${NC}"
docker-compose up -d spark-master spark-worker

echo -e "${YELLOW}Step 4: Waiting for Spark to be ready...${NC}"
sleep 20

echo -e "${YELLOW}Step 5: Training ML model...${NC}"
docker exec -it spark-master spark-submit \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
    /opt/spark-apps/train_model.py

echo -e "${YELLOW}Step 6: Starting Spark streaming job...${NC}"
docker exec -d spark-master spark-submit \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
    /opt/spark-apps/streaming_job.py

sleep 5

echo -e "${YELLOW}Step 7: Starting data generator...${NC}"
docker-compose up -d data-generator

echo ""
echo -e "${GREEN}=================================================="
echo "  ✓ Pipeline Started Successfully!"
echo "==================================================${NC}"
echo ""
echo "Access URLs:"
echo "  • Grafana:       http://localhost:3000 (admin/admin)"
echo "  • Spark UI:      http://localhost:8080"
echo "  • Prometheus:    http://localhost:9090"
echo "  • InfluxDB:      http://localhost:8086"
echo ""
echo "Monitor logs:"
echo "  docker logs -f data-generator"
echo "  docker logs -f spark-master"
echo ""
