# Airflow DAG Results - Quick Reference Guide

## Where to Find DAG Results

### 1️⃣ **Airflow UI (Task Logs)** - Primary Location

**URL**: http://localhost:8081

**Steps to view logs:**
1. Click on DAG name (e.g., `data_quality_check`)
2. Click on a run date/time in the **Grid** view
3. Click on a task box (green = success, red = failure)
4. Click **Log** button

**What you'll see:**
- All print statements and logger outputs
- Task execution details
- Success/failure messages
- Error stack traces (if failed)

---

### 2️⃣ **Output Files by DAG**

#### **Data Quality Check DAG**
- **Output**: Log file with quality check results
- **Location**: `/opt/airflow/logs/quality_reports.log`
- **View**:
  ```powershell
  docker exec airflow-scheduler cat /opt/airflow/logs/quality_reports.log
  ```
- **Copy to local**:
  ```powershell
  docker cp airflow-scheduler:/opt/airflow/logs/quality_reports.log C:\Users\remyy\Downloads\
  ```

#### **Fleet Health Report DAG**
- **Output**: CSV files with daily fleet statistics
- **Location**: `/opt/airflow/logs/reports/fleet_health_YYYYMMDD.csv`
- **View latest**:
  ```powershell
  # List all reports
  docker exec airflow-scheduler ls -lh /opt/airflow/logs/reports/
  
  # View a specific report
  docker exec airflow-scheduler cat /opt/airflow/logs/reports/fleet_health_20251221.csv
  ```
- **Copy to local**:
  ```powershell
  docker cp airflow-scheduler:/opt/airflow/logs/reports/ C:\Users\remyy\Downloads\fleet_reports\
  ```

**CSV Format:**
```csv
Metric,Value
Date,2025-12-21
Avg Temperature (°C),82.5
Avg RPM,1850
Avg Failure Probability (%),12.3
```

#### **ML Model Retraining DAG**
- **Output**: Trained ML model files
- **Location**: `/opt/airflow/models/` (shared with Spark)
- **View**:
  ```powershell
  docker exec airflow-scheduler ls -lh /opt/airflow/models/
  ```

---

### 3️⃣ **Quick Commands Reference**

#### View All Logs Directory
```powershell
docker exec airflow-scheduler ls -lhR /opt/airflow/logs/
```

#### View Quality Check Results (Last 20 lines)
```powershell
docker exec airflow-scheduler tail -20 /opt/airflow/logs/quality_reports.log
```

#### Copy All Output Files to Local
```powershell
# Create local directory
New-Item -ItemType Directory -Path "C:\Users\remyy\Downloads\airflow_outputs" -Force

# Copy reports
docker cp airflow-scheduler:/opt/airflow/logs/reports/ C:\Users\remyy\Downloads\airflow_outputs\

# Copy quality logs
docker cp airflow-scheduler:/opt/airflow/logs/quality_reports.log C:\Users\remyy\Downloads\airflow_outputs\
```

---

## Manually Trigger a DAG (to Generate Results)

### Via Airflow UI:
1. Go to http://localhost:8081
2. Click **Play** button (▶) next to the DAG name
3. Click **Trigger DAG**
4. Wait for tasks to complete (green boxes)
5. Check results using methods above

### Via Command Line:
```powershell
# Trigger data quality check
docker exec airflow-scheduler airflow dags trigger data_quality_check

# Trigger fleet health report
docker exec airflow-scheduler airflow dags trigger fleet_health_report

# Trigger ML model retraining
docker exec airflow-scheduler airflow dags trigger ml_model_retraining
```

---

## Understanding DAG Outputs

### **Data Quality Check** Results
**What it checks:**
- ✅ Kafka message throughput (>5 messages/5sec)
- ✅ InfluxDB data completeness (>100 records/hour)
- ✅ Sensor value validity

**Sample Output:**
```
✅ Kafka health check passed: 10 messages received
✅ InfluxDB health check passed: 3,456 records in last hour
✅ Sensor validation completed
Data quality check completed at Sun Dec 21 18:03:01 UTC 2025
```

### **Fleet Health Report** Results
**What it generates:**
- Average metrics across all trucks (last 24 hours)
- Temperature, RPM, vibration, failure probability
- CSV format for easy import to Excel/BI tools

### **ML Model Retraining** Results
**What it produces:**
- New trained model file
- Model performance metrics (accuracy, AUC-ROC)
- Validation results

---

## DAG Schedule Reference

| DAG Name | Schedule | Last Run | Next Run |
|----------|----------|----------|----------|
| `data_quality_check` | Daily at 1:00 AM | Check UI | Tomorrow 1:00 AM |
| `fleet_health_report` | Daily at 6:00 AM | Check UI | Tomorrow 6:00 AM |
| `ml_model_retraining` | Weekly (Sundays) 2:00 AM | Check UI | Next Sunday |

**Note**: Check "Last Run" and "Next Run" in the Airflow UI for accurate times.

---

## Troubleshooting

### No Output Files?
**Reason**: DAG hasn't been run yet or tasks failed

**Solution**:
1. Check Airflow UI to see if DAG ran successfully (green boxes)
2. Enable DAG by toggling the switch if it's paused
3. Manually trigger the DAG to test
4. Check task logs for errors

### Can't Access Files?
**Reason**: Files are inside Docker container

**Solution**: Use `docker exec` or `docker cp` commands above

### Empty Reports?
**Reason**: Not enough data in InfluxDB

**Solution**:
1. Verify Grafana dashboard shows data
2. Check InfluxDB records:
   ```powershell
   docker exec influxdb influx -execute "SELECT COUNT(*) FROM truck_telemetry WHERE time > now() - 1h" -database truck_telemetry
   ```

---

## Pro Tips

### 1. **Real-time Monitoring**
Watch quality check log in real-time:
```powershell
docker exec airflow-scheduler tail -f /opt/airflow/logs/quality_reports.log
```

### 2. **Automated Exports**
Add to your DAGs to automatically copy results to local directory:
```python
from airflow.operators.bash import BashOperator

export_task = BashOperator(
    task_id='export_to_host',
    bash_command='cp /opt/airflow/logs/reports/*.csv /mnt/host_directory/'
)
```

### 3. **Access via Volume Mount**
For easier access, you can add a volume mount in `docker-compose.yml`:
```yaml
airflow-scheduler:
  volumes:
    - ./airflow/outputs:/opt/airflow/outputs  # New line
```

Then modify DAGs to write to `/opt/airflow/outputs` instead.

---

## Quick Start: View Your First Results

```powershell
# 1. Trigger the data quality check DAG
docker exec airflow-scheduler airflow dags trigger data_quality_check

# 2. Wait 30 seconds for it to complete
Start-Sleep -Seconds 30

# 3. View the results
docker exec airflow-scheduler cat /opt/airflow/logs/quality_reports.log
```

---

**For more details, check the Airflow UI at http://localhost:8081** 🚀
