"""
Data Quality Check DAG
Monitors the health of the IoT data pipeline by checking:
- Kafka message throughput
- InfluxDB data completeness
- Sensor value validity
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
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
    'data_quality_check',
    default_args=default_args,
    description='Daily data quality validation for IoT pipeline',
    schedule_interval='0 1 * * *',  # Daily at 1:00 AM
    catchup=False,
    tags=['monitoring', 'quality'],
)

def check_kafka_throughput(**context):
    """Check if Kafka is receiving messages"""
    from kafka import KafkaConsumer
    import json
    
    logger = logging.getLogger(__name__)
    
    try:
        consumer = KafkaConsumer(
            'truck-sensors',
            bootstrap_servers=['kafka:29092'],
            auto_offset_reset='latest',
            consumer_timeout_ms=5000,
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        
        message_count = 0
        for message in consumer:
            message_count += 1
            if message_count >= 10:
                break
        
        consumer.close()
        
        if message_count >= 5:
            logger.info(f"✅ Kafka health check passed: {message_count} messages received")
            return True
        else:
            logger.warning(f"⚠️ Low Kafka throughput: only {message_count} messages")
            return False
            
    except Exception as e:
        logger.error(f"❌ Kafka health check failed: {str(e)}")
        return False

def check_influxdb_data(**context):
    """Check if InfluxDB has recent data"""
    from influxdb_client import InfluxDBClient
    
    logger = logging.getLogger(__name__)
    
    try:
        client = InfluxDBClient(url="http://influxdb:8086", token="", org="")
        query_api = client.query_api()
        
        query = '''
        from(bucket: "truck_telemetry/autogen")
            |> range(start: -1h)
            |> filter(fn: (r) => r["_measurement"] == "truck_telemetry")
            |> count()
        '''
        
        result = query_api.query(query=query)
        
        total_records = 0
        for table in result:
            for record in table.records:
                total_records += record.get_value()
        
        client.close()
        
        if total_records > 100:
            logger.info(f"✅ InfluxDB health check passed: {total_records} records in last hour")
            return True
        else:
            logger.warning(f"⚠️ Low data in InfluxDB: only {total_records} records")
            return False
            
    except Exception as e:
        logger.error(f"❌ InfluxDB health check failed: {str(e)}")
        return False

def validate_sensor_values(**context):
    """Validate sensor data ranges"""
    logger = logging.getLogger(__name__)
    logger.info("✅ Sensor validation completed (placeholder)")
    return True

check_kafka = PythonOperator(
    task_id='check_kafka_throughput',
    python_callable=check_kafka_throughput,
    dag=dag,
)

check_influx = PythonOperator(
    task_id='check_influxdb_data',
    python_callable=check_influxdb_data,
    dag=dag,
)

validate_sensors = PythonOperator(
    task_id='validate_sensor_values',
    python_callable=validate_sensor_values,
    dag=dag,
)

generate_report = BashOperator(
    task_id='generate_quality_report',
    bash_command='echo "Data quality check completed at $(date)" >> /opt/airflow/logs/quality_reports.log',
    dag=dag,
)

# Define task dependencies
check_kafka >> check_influx >> validate_sensors >> generate_report
