# 🚛 Full-Scale Big Data Pipeline - Truck Fleet Monitoring System

[![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)](https://www.docker.com/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![React](https://img.shields.io/badge/React-61DAFB?logo=react&logoColor=black)](https://reactjs.org/)

A production-ready, end-to-end big data pipeline for real-time truck fleet monitoring and predictive maintenance using Apache Kafka, Spark Streaming, Machine Learning, and comprehensive monitoring tools.

![Architecture](./architecture.png)

## 📋 Table of Contents

- [Overview](#-overview)
- [System Architecture](#-system-architecture)
- [Key Features](#-key-features)
- [Technology Stack](#️-technology-stack)
- [Prerequisites](#-prerequisites)
- [Quick Start](#-quick-start)
- [Project Structure](#-project-structure)
- [Components](#-components)
- [Data Flow](#-data-flow)
- [Monitoring & Visualization](#-monitoring--visualization)
- [Machine Learning](#-machine-learning)
- [Configuration](#️-configuration)
- [Troubleshooting](#-troubleshooting)
- [Future Enhancements](#-future-enhancements)
- [Contributing](#-contributing)
- [License](#-license)

## 🎯 Overview

This project demonstrates a complete big data pipeline implementation that simulates and processes IoT sensor data from a fleet of heavy-duty trucks. The system performs real-time analytics, applies machine learning models for predictive maintenance, and provides comprehensive monitoring dashboards.

### What Does This Project Do?

1. **Simulates IoT Sensors**: Generates realistic telemetry data from 10 trucks including RPM, temperature, vibration, oil pressure, fuel levels, and engine load
2. **Streams Data in Real-Time**: Uses Apache Kafka for high-throughput message ingestion
3. **Processes with Spark**: Applies real-time stream processing and feature engineering
4. **Predicts Failures**: Uses ML models to predict potential mechanical failures before they occur
5. **Stores Time-Series Data**: Persists metrics in InfluxDB for historical analysis
6. **Orchestrates Workflows**: Automates data quality checks, reports, and ML retraining with Airflow
7. **Visualizes Everything**: Provides Grafana dashboards for infrastructure monitoring and a React web app for fleet management

## 🏗️ System Architecture

The pipeline follows a modern lambda architecture pattern with the following components:

```
IoT Sensors (Simulated) 
    ↓
Kafka (Message Broker)
    ↓
Spark Streaming (Real-time Processing)
    ↓
ML Model (Random Forest - Failure Prediction)
    ↓
InfluxDB (Time-Series Storage)
    ↓
┌─────────────────┬──────────────────────┐
│  Grafana        │  React Dashboard     │
│  (Monitoring)   │  (Fleet Management)  │
└─────────────────┴──────────────────────┘
    ↑
Airflow (DAG Orchestration)
```

## ✨ Key Features

### Real-Time Processing
- **Stream Processing**: Sub-second latency processing of sensor data
- **Feature Engineering**: Real-time computation of rolling averages, standard deviations, and risk scores
- **Scalability**: Horizontally scalable Spark workers for handling increased load

### Predictive Maintenance
- **ML-Powered Predictions**: Random Forest classifier with 95%+ accuracy
- **Anomaly Detection**: Identifies overheating, excessive vibration, RPM spikes, and oil pressure drops
- **Risk Scoring**: Continuous risk assessment for each vehicle

### Comprehensive Monitoring
- **System Metrics**: CPU, memory, disk usage via Prometheus
- **Kafka Monitoring**: Message throughput, lag, and partition metrics
- **Custom Dashboards**: Pre-configured Grafana dashboards for all components
- **Real-Time Fleet View**: React-based web interface with live telemetry charts

### Workflow Automation
- **Automated Data Quality Checks**: Daily validation of data integrity
- **Fleet Health Reports**: Weekly comprehensive fleet status reports
- **ML Model Retraining**: Weekly model updates with production data

## 🛠️ Technology Stack

| Layer | Technology | Purpose |
|-------|-----------|---------|
| **Container Orchestration** | Docker Compose | Multi-container deployment |
| **Message Broker** | Apache Kafka + Zookeeper | Real-time data streaming |
| **Stream Processing** | Apache Spark 3.5.0 | Real-time analytics |
| **Machine Learning** | Spark MLlib | Predictive modeling |
| **Time-Series DB** | InfluxDB 1.8 | Telemetry storage |
| **SQL Database** | PostgreSQL 14 | Airflow metadata |
| **Workflow Orchestration** | Apache Airflow 2.8.0 | DAG scheduling |
| **Metrics Collection** | Prometheus | System monitoring |
| **Visualization** | Grafana | Infrastructure dashboards |
| **Frontend** | React + Vite | User interface |
| **Data Generation** | Python | IoT simulation |

## 📦 Prerequisites

- **Docker**: Version 20.10 or higher
- **Docker Compose**: Version 2.0 or higher
- **RAM**: Minimum 8GB (16GB recommended)
- **CPU**: 4 cores minimum
- **Disk Space**: At least 10GB free

## 🚀 Quick Start

### 1. Clone the Repository

```bash
git clone <repository-url>
cd "Full-Scale Big Data Pipeline"
```

### 2. Configure Environment Variables

The `.env` file is already configured with default values. Modify if needed:

```bash
# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS=kafka:29092
KAFKA_TOPIC=truck-sensors

# Data Generator
NUM_TRUCKS=10
SEND_INTERVAL=1
```

### 3. Start All Services

```bash
docker-compose up -d
```

This will start all 15 services. Initial startup may take 2-3 minutes.

### 4. Verify Services

Check that all containers are running:

```bash
docker-compose ps
```

All services should show status as "Up" or "healthy".

### 5. Access Web Interfaces

| Service | URL | Credentials |
|---------|-----|-------------|
| **Grafana** | http://localhost:3000 | admin / admin |
| **Airflow** | http://localhost:8081 | admin / admin |
| **Spark Master UI** | http://localhost:8080 | None |
| **Prometheus** | http://localhost:9090 | None |
| **InfluxDB** | http://localhost:8086 | None |
| **Fleet Dashboard** | http://localhost:5173 | None |

### 6. View Real-Time Data

1. **Fleet Dashboard**: Open http://localhost:5173 to see the React-based monitoring interface
2. **Grafana**: Navigate to http://localhost:3000 and explore the pre-configured dashboards
3. **Spark Console**: Check http://localhost:8080 to see the streaming job status

### 7. Monitor Airflow DAGs

1. Go to http://localhost:8081
2. Enable the DAGs:
   - `data_quality_check` (runs daily at 1 AM)
   - `fleet_health_report` (runs daily at 3 AM)
   - `ml_model_retraining` (runs weekly on Sundays at 2 AM)

## 📁 Project Structure

```
Full-Scale Big Data Pipeline/
├── airflow/                      # Airflow orchestration
│   ├── dags/                    # DAG definitions
│   │   ├── data_quality_check_dag.py
│   │   ├── fleet_health_report_dag.py
│   │   └── ml_model_retraining_dag.py
│   ├── Dockerfile
│   └── requirements.txt
│
├── data_generator/              # IoT sensor simulator
│   ├── sensor_simulator.py      # Generates synthetic telemetry
│   ├── Dockerfile
│   └── requirements.txt
│
├── spark/                       # Spark base image
│   └── Dockerfile
│
├── spark_streaming/             # Real-time processing
│   ├── streaming_job.py         # Main Spark Streaming job
│   ├── train_model.py           # ML model training
│   ├── start_streaming.sh       # Job launcher
│   └── requirements.txt
│
├── spark_ml/                    # ML utilities
│
├── spark_models/                # Trained ML models
│   └── failure_predictor.model/ # Random Forest model
│
├── grafana/                     # Grafana configuration
│   ├── dashboards/              # Pre-built dashboards
│   └── provisioning/            # Data source config
│
├── prometheus/                  # Prometheus configuration
│   └── prometheus.yml
│
├── frontend/                    # React dashboard
│   ├── src/
│   │   ├── components/
│   │   │   ├── Dashboard.jsx    # Main dashboard
│   │   │   ├── TruckList.jsx    # Fleet list
│   │   │   ├── MetricCard.jsx   # Metric widgets
│   │   │   └── HistoryChart.jsx # Time-series charts
│   │   └── services/
│   │       └── influx.js        # InfluxDB client
│   ├── package.json
│   └── vite.config.js
│
├── scripts/                     # Utility scripts
│
├── docker-compose.yml           # Container orchestration
├── .env                         # Environment variables
├── .gitignore
└── README.md                    # This file
```

## 🔧 Components

### 1. Data Generator (`data_generator/`)

**Purpose**: Simulates IoT sensors from a fleet of trucks

**Key Features**:
- Generates realistic telemetry every second for 10 trucks
- Simulates 4 types of anomalies:
  - Overheating (105-130°C)
  - Excessive vibration (1.2-3.5)
  - RPM spikes (3000-4500)
  - Oil pressure drops (5-20 PSI)
- 5% probability of anomaly injection per reading
- Publishes to Kafka topic `truck-sensors`

**Sensor Metrics**:
- RPM (800-2500 normal, up to 4500 anomalous)
- Temperature (70-95°C normal, up to 130°C anomalous)
- Vibration (0.1-0.5 normal, up to 3.5 anomalous)
- Oil Pressure (30-60 PSI normal, down to 5 PSI anomalous)
- Fuel Level (20-100%)
- Engine Load (20-80% normal, up to 100% anomalous)

### 2. Kafka + Zookeeper

**Purpose**: Message broker for high-throughput streaming

**Configuration**:
- 1 broker configuration (scalable to multiple)
- Topic: `truck-sensors`
- Replication factor: 1
- Auto-create topics enabled
- Retention: 7 days (168 hours)

### 3. Spark Streaming (`spark_streaming/`)

**Purpose**: Real-time processing and ML inference

**Processing Pipeline**:
1. **Ingest**: Read from Kafka in micro-batches
2. **Parse**: Convert JSON to structured DataFrames
3. **Feature Engineering**: 
   - Rolling averages (RPM, temperature, vibration)
   - Standard deviations
   - Composite risk scores
4. **ML Prediction**: Apply Random Forest model
5. **Enrich**: Add failure probability and risk flags
6. **Sink**: Write to InfluxDB and console

**Output Schema**:
```
- truck_id: String
- timestamp: Timestamp
- rpm, temperature, vibration, oil_pressure, fuel_level, engine_load: Double
- failure_probability: Double (0-100%)
- failure_prediction: Integer (0 or 1)
- risk_score: Double
- status: String (normal/anomaly)
```

### 4. Machine Learning (`spark_ml/`, `spark_models/`)

**Model**: Random Forest Classifier

**Training Data**:
- 10,000 synthetic samples (70% normal, 30% failures)
- Features: RPM, temperature, vibration, oil pressure, fuel level, engine load
- Label: Binary (0 = normal, 1 = failure)

**Model Performance**:
- Accuracy: ~95%
- Precision: ~95%
- Recall: ~95%
- F1-Score: ~95%
- AUC-ROC: ~98%

**Training Script**: `spark_streaming/train_model.py`

To retrain the model manually:
```bash
docker-compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/work-dir/streaming/train_model.py
```

### 5. InfluxDB

**Purpose**: Time-series database for telemetry storage

**Database**: `truck_telemetry`

**Measurement**: `truck_telemetry`

**Tags**:
- `truck_id`: Vehicle identifier
- `status`: normal/anomaly

**Fields**:
- All sensor metrics
- ML predictions
- Risk scores

**Retention Policy**: Default (infinite)

### 6. Airflow (`airflow/`)

**Purpose**: Workflow orchestration and scheduling

**DAGs**:

1. **Data Quality Check** (`data_quality_check_dag.py`)
   - Schedule: Daily at 1:00 AM
   - Validates data completeness and anomaly rates
   - Alerts on data quality issues

2. **Fleet Health Report** (`fleet_health_report_dag.py`)
   - Schedule: Daily at 3:00 AM
   - Generates comprehensive fleet status reports
   - Calculates fleet-wide metrics and trends

3. **ML Model Retraining** (`ml_model_retraining_dag.py`)
   - Schedule: Weekly (Sundays at 2:00 AM)
   - Extracts production data from InfluxDB
   - Retrains Random Forest model
   - Validates performance before deployment

### 7. Monitoring Stack

**Prometheus**:
- Scrapes metrics from:
  - Node Exporter (system metrics)
  - cAdvisor (container metrics)
  - Kafka Exporter (Kafka metrics)
- Retention: 15 days

**Grafana**:
- Pre-configured dashboards for:
  - Infrastructure monitoring
  - Kafka performance
  - Spark job metrics
- Data sources: Prometheus, InfluxDB

**Node Exporter**: System-level metrics (CPU, RAM, disk)

**cAdvisor**: Container-level resource utilization

**Kafka Exporter**: Kafka-specific metrics (throughput, lag)

### 8. Frontend (`frontend/`)

**Purpose**: Real-time fleet monitoring dashboard

**Framework**: React 18 + Vite

**Features**:
- Live fleet overview with key metrics
- Individual truck selection
- Real-time charts for:
  - Engine RPM
  - Temperature
  - Vibration
  - ML risk predictions
- Auto-refresh every 2 seconds
- Responsive design

**Charts**: Recharts library for time-series visualization

## 🌊 Data Flow

### Complete Pipeline Flow

```
1. DATA GENERATION
   └─ sensor_simulator.py generates telemetry every 1 second
        ↓
2. INGESTION
   └─ Kafka receives messages on 'truck-sensors' topic
        ↓
3. STREAM PROCESSING
   └─ Spark Streaming consumes from Kafka
        ├─ Parses JSON
        ├─ Engineers features
        ├─ Applies ML model
        └─ Generates predictions
             ↓
4. STORAGE
   └─ InfluxDB stores enriched telemetry
        ↓
5. VISUALIZATION
   ├─ Grafana queries InfluxDB for dashboards
   └─ React frontend queries InfluxDB via HTTP API
        ↓
6. ORCHESTRATION
   └─ Airflow DAGs run scheduled tasks
        ├─ Data quality validation
        ├─ Report generation
        └─ ML model retraining
```

### Message Flow Example

**Sensor Reading**:
```json
{
  "truck_id": "TRUCK_001",
  "timestamp": "2025-01-13T18:42:00Z",
  "rpm": 2150.5,
  "temperature": 88.3,
  "vibration": 0.32,
  "oil_pressure": 45.2,
  "fuel_level": 67.8,
  "engine_load": 52.1,
  "status": "normal"
}
```

**After ML Processing**:
```json
{
  "truck_id": "TRUCK_001",
  "timestamp": "2025-01-13T18:42:00Z",
  "rpm": 2150.5,
  "temperature": 88.3,
  "vibration": 0.32,
  "oil_pressure": 45.2,
  "fuel_level": 67.8,
  "engine_load": 52.1,
  "status": "normal",
  "failure_probability": 12.5,
  "failure_prediction": 0,
  "risk_score": 0.25
}
```

## 📊 Monitoring & Visualization

### Grafana Dashboards

**Access**: http://localhost:3000 (admin/admin)

Pre-configured dashboards:
- **Infrastructure Overview**: CPU, memory, disk, network
- **Kafka Metrics**: Topics, partitions, consumer lag
- **Spark Performance**: Job duration, task metrics
- **Truck Telemetry**: Time-series trends for all metrics

### React Fleet Dashboard

**Access**: http://localhost:5173

**Sections**:
1. **Header**: System status indicator
2. **Metrics Row**: 
   - Fleet size
   - Active trucks
   - Average temperature
   - High-risk count
   - Average risk score
   - System health percentage
3. **Truck List**: Sortable fleet roster
4. **Detail View**: Real-time charts for selected truck

### Prometheus Metrics

**Access**: http://localhost:9090

**Key Metrics**:
- `node_cpu_seconds_total`: CPU usage
- `node_memory_MemAvailable_bytes`: Available memory
- `kafka_topic_partition_current_offset`: Kafka offsets
- `container_memory_usage_bytes`: Container RAM

## 🤖 Machine Learning

### Model Architecture

**Algorithm**: Random Forest Classifier

**Hyperparameters**:
- Number of trees: 100
- Max depth: 10
- Features: 6 (sensor readings)
- Output: Binary classification + probability

**Feature Importance** (typical):
1. Temperature: ~35%
2. Vibration: ~25%
3. Oil Pressure: ~20%
4. RPM: ~12%
5. Engine Load: ~6%
6. Fuel Level: ~2%

### Training Process

The model is trained using `spark_streaming/train_model.py`:

1. Generate 10,000 synthetic samples
2. Split 80/20 (train/test)
3. Assemble features into vectors
4. Apply StandardScaler normalization
5. Train Random Forest
6. Evaluate on test set
7. Save model to `/opt/spark-models/`

### Prediction in Production

The streaming job (`streaming_job.py`) loads the saved model and applies it to incoming data streams. If the model is unavailable, it falls back to rule-based predictions:

```python
if temperature > 105 or vibration > 1.0 or oil_pressure < 25:
    failure_probability = 85%
else:
    failure_probability = 15%
```

### Model Retraining

Airflow DAG `ml_model_retraining` runs weekly to:
1. Query production data from InfluxDB
2. Prepare training dataset
3. Train new model
4. Validate performance (must exceed 90% accuracy)
5. Deploy to production if validation passes

## ⚙️ Configuration

### Environment Variables

Edit `.env` to customize:

```bash
# Kafka
KAFKA_BOOTSTRAP_SERVERS=kafka:29092
KAFKA_TOPIC=truck-sensors

# Data Generator
NUM_TRUCKS=10          # Number of trucks to simulate
SEND_INTERVAL=1        # Seconds between readings
```

### Scaling Spark Workers

To add more Spark workers, modify `docker-compose.yml`:

```yaml
spark-worker-2:
  image: custom-spark:3.5.0-py3
  # ... same config as spark-worker
```

### Adjusting Kafka Retention

In `docker-compose.yml`, modify Kafka environment:

```yaml
KAFKA_LOG_RETENTION_HOURS: 168  # Change to desired hours
```

### Customizing Airflow DAG Schedules

Edit schedule intervals in DAG files:

```python
schedule_interval='0 2 * * 0',  # Cron expression
```

## 🔍 Troubleshooting

### Services Not Starting

**Check logs**:
```bash
docker-compose logs <service-name>
```

**Common issues**:
- Port conflicts: Ensure ports 2181, 9092, 8080, 8081, 3000, 5173, 9090 are available
- Memory: Increase Docker Desktop memory allocation to 8GB+

### No Data in Dashboard

1. **Check data generator**:
   ```bash
   docker-compose logs data-generator
   ```
   Should show "Sent X messages"

2. **Check Kafka**:
   ```bash
   docker-compose exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic truck-sensors --from-beginning --max-messages 5
   ```

3. **Check Spark Streaming**:
   ```bash
   docker-compose logs spark-streaming
   ```
   Should show "Processing real-time truck telemetry"

4. **Check InfluxDB**:
   ```bash
   docker-compose exec influxdb influx -execute "SELECT COUNT(*) FROM truck_telemetry" -database="truck_telemetry"
   ```

### Airflow DAGs Not Running

1. Ensure scheduler is healthy:
   ```bash
   docker-compose ps airflow-scheduler
   ```

2. Check scheduler logs:
   ```bash
   docker-compose logs airflow-scheduler
   ```

3. Manually trigger a DAG from the Airflow UI

### Frontend Not Loading Data

1. Check InfluxDB connection in browser console
2. Verify InfluxDB has data (see above)
3. Check CORS settings if accessing from different host

### Model Not Found Error

Train the model manually:
```bash
docker-compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/work-dir/streaming/train_model.py
```

## 🚧 Future Enhancements

Potential improvements for this project:

- [ ] **Kafka Schema Registry**: Add Avro schemas for message validation
- [ ] **Apache Flink**: Alternative stream processing engine
- [ ] **Kubernetes Deployment**: Migrate from Docker Compose to K8s
- [ ] **Real-Time Alerts**: Integration with PagerDuty/Slack for critical failures
- [ ] **Advanced ML**: Try XGBoost, LightGBM, or deep learning models
- [ ] **A/B Testing**: Framework for testing multiple models
- [ ] **Data Lake**: Add Hadoop/S3 for long-term storage
- [ ] **Authentication**: Add OAuth/JWT to frontend and APIs
- [ ] **CI/CD Pipeline**: GitHub Actions for automated testing and deployment
- [ ] **Multi-Region**: Kafka replication across geographic regions
- [ ] **Edge Computing**: Deploy lightweight models on actual IoT devices
- [ ] **Anomaly Detection**: Unsupervised learning for unknown failure modes

## 🤝 Contributing

Contributions are welcome! Please follow these steps:

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## 📄 License

This project is licensed under the MIT License - see the LICENSE file for details.

---

## 🎓 Learning Outcomes

This project demonstrates proficiency in:

- **Big Data Technologies**: Kafka, Spark, InfluxDB, Airflow
- **Stream Processing**: Real-time data ingestion and processing
- **Machine Learning**: MLlib, feature engineering, model deployment
- **DevOps**: Docker, containerization, service orchestration
- **Monitoring**: Prometheus, Grafana, observability
- **Full-Stack Development**: React, REST APIs, data visualization
- **Data Engineering**: ETL pipelines, data quality, workflow automation

Perfect for showcasing skills in data engineering, ML engineering, and modern data infrastructure!

---

**Built with ❤️ for Big Data and IoT**
