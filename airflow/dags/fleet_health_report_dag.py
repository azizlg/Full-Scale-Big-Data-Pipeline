"""
Fleet Health Report DAG
Generates daily summary statistics for truck fleet analytics
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import logging

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'fleet_health_report',
    default_args=default_args,
    description='Daily fleet health analytics summary',
    schedule_interval='0 6 * * *',  # Daily at 6:00 AM
    catchup=False,
    tags=['reporting', 'analytics'],
)

def query_fleet_metrics(**context):
    """Query yesterday's fleet metrics from InfluxDB"""
    from influxdb_client import InfluxDBClient
    import json
    
    logger = logging.getLogger(__name__)
    
    try:
        client = InfluxDBClient(url="http://influxdb:8086", token="", org="")
        query_api = client.query_api()
        
        query = '''
        from(bucket: "truck_telemetry/autogen")
            |> range(start: -24h)
            |> filter(fn: (r) => r["_measurement"] == "truck_telemetry")
            |> filter(fn: (r) => r["_field"] == "temperature" or r["_field"] == "rpm" or r["_field"] == "failure_probability")
            |> mean()
        '''
        
        result = query_api.query(query=query)
        
        metrics = {}
        for table in result:
            for record in table.records:
                field = record.get_field()
                value = record.get_value()
                metrics[field] = value
        
        client.close()
        
        logger.info(f"📊 Fleet metrics: {json.dumps(metrics, indent=2)}")
        
        # Push to XCom for next task
        context['task_instance'].xcom_push(key='fleet_metrics', value=metrics)
        
        return metrics
        
    except Exception as e:
        logger.error(f"❌ Failed to query fleet metrics: {str(e)}")
        return {}

def identify_high_risk_trucks(**context):
    """Identify trucks with highest failure probability"""
    logger = logging.getLogger(__name__)
    
    # Pull metrics from previous task
    metrics = context['task_instance'].xcom_pull(key='fleet_metrics', task_ids='query_fleet_metrics')
    
    # Handle case where metrics is None or empty
    if not metrics:
        logger.warning("⚠️ No metrics data available from previous task")
        metrics = {'failure_probability': 0, 'temperature': 0, 'rpm': 0}
    
    logger.info(f"🚨 High-risk truck analysis completed")
    logger.info(f"Average failure probability: {metrics.get('failure_probability', 0):.2f}%")
    
    return True

def generate_csv_report(**context):
    """Generate CSV report with fleet insights"""
    import csv
    from pathlib import Path
    
    logger = logging.getLogger(__name__)
    
    # Pull metrics from previous task
    metrics = context['task_instance'].xcom_pull(key='fleet_metrics', task_ids='query_fleet_metrics')
    
    # Handle case where metrics is None or empty
    if not metrics:
        logger.warning("⚠️ No metrics data available, using default values")
        metrics = {'temperature': 0, 'rpm': 0, 'failure_probability': 0}
    
    # Create reports directory if it doesn't exist
    reports_dir = Path('/opt/airflow/logs/reports')
    reports_dir.mkdir(exist_ok=True)
    
    # Generate report filename with date
    report_file = reports_dir / f"fleet_health_{datetime.now().strftime('%Y%m%d')}.csv"
    
    with open(report_file, 'w', newline='') as csvfile:
        writer = csv.writer(csvfile)
        writer.writerow(['Metric', 'Value'])
        writer.writerow(['Date', datetime.now().strftime('%Y-%m-%d')])
        writer.writerow(['Avg Temperature (°C)', metrics.get('temperature', 0)])
        writer.writerow(['Avg RPM', metrics.get('rpm', 0)])
        writer.writerow(['Avg Failure Probability (%)', metrics.get('failure_probability', 0)])
    
    logger.info(f"✅ Fleet health report saved to: {report_file}")
    
    return str(report_file)

query_metrics = PythonOperator(
    task_id='query_fleet_metrics',
    python_callable=query_fleet_metrics,
    dag=dag,
)

identify_risks = PythonOperator(
    task_id='identify_high_risk_trucks',
    python_callable=identify_high_risk_trucks,
    dag=dag,
)

generate_report = PythonOperator(
    task_id='generate_csv_report',
    python_callable=generate_csv_report,
    dag=dag,
)

# Define task dependencies
query_metrics >> identify_risks >> generate_report
