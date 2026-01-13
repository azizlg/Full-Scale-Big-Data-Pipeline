from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.ml import PipelineModel
from influxdb import InfluxDBClient
import logging
import os

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Schema for incoming sensor data
sensor_schema = StructType([
    StructField("truck_id", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("rpm", DoubleType(), True),
    StructField("temperature", DoubleType(), True),
    StructField("vibration", DoubleType(), True),
    StructField("oil_pressure", DoubleType(), True),
    StructField("fuel_level", DoubleType(), True),
    StructField("engine_load", DoubleType(), True),
    StructField("status", StringType(), True),
    StructField("anomaly_type", StringType(), True)
])


class InfluxDBWriter:
    """Custom writer for InfluxDB"""
    
    def __init__(self, host='influxdb', port=8086, database='truck_telemetry'):
        self.host = host
        self.port = port
        self.database = database
        self.client = None
        self._connect()
    
    def _connect(self):
        """Connect to InfluxDB"""
        try:
            self.client = InfluxDBClient(
                host=self.host,
                port=self.port,
                database=self.database
            )
            # Create database if it doesn't exist
            self.client.create_database(self.database)
            logger.info(f"✓ Connected to InfluxDB at {self.host}:{self.port}")
        except Exception as e:
            logger.error(f"Failed to connect to InfluxDB: {e}")
            raise
    
    def write_batch(self, batch_df, batch_id):
        """Write a batch of data to InfluxDB"""
        try:
            rows = batch_df.collect()
            points = []
            
            for row in rows:
                point = {
                    "measurement": "truck_telemetry",
                    "tags": {
                        "truck_id": row.truck_id,
                        "status": row.status if hasattr(row, 'status') else 'normal'
                    },
                    "time": row.timestamp,
                    "fields": {
                        "rpm": float(row.rpm),
                        "temperature": float(row.temperature),
                        "vibration": float(row.vibration),
                        "oil_pressure": float(row.oil_pressure),
                        "fuel_level": float(row.fuel_level),
                        "engine_load": float(row.engine_load)
                    }
                }
                
                # Add prediction fields if available
                if hasattr(row, 'failure_probability'):
                    point["fields"]["failure_probability"] = float(row.failure_probability)
                    point["fields"]["failure_prediction"] = int(row.failure_prediction)
                
                points.append(point)
            
            if points:
                self.client.write_points(points)
                logger.info(f"✓ Wrote batch {batch_id} with {len(points)} points to InfluxDB")
        
        except Exception as e:
            logger.error(f"Error writing batch {batch_id} to InfluxDB: {e}")


def create_features(df):
    """Engineer features for ML model - simplified for streaming"""
    # For streaming, we use simple features without row-based windows
    # Add placeholder columns for compatibility with the ML model
    df = df.withColumn("rpm_avg", col("rpm")) \
           .withColumn("temp_avg", col("temperature")) \
           .withColumn("vib_avg", col("vibration")) \
           .withColumn("rpm_std", lit(0.0)) \
           .withColumn("temp_std", lit(0.0)) \
           .withColumn("vib_std", lit(0.0))
    
    # Create combined risk score
    df = df.withColumn(
        "risk_score",
        (col("temperature") - 70) / 60 + 
        (col("vibration") - 0.1) / 3.4 + 
        (col("rpm") - 800) / 3700
    )
    
    return df


def predict_failure(df, model_path):
    """Apply ML model for failure prediction"""
    try:
        # Load the model
        model = PipelineModel.load(model_path)
        
        # Make predictions
        predictions = model.transform(df)
        
        # Define UDF to extract probability from vector (handles both dense and sparse)
        from pyspark.sql.types import DoubleType
        from pyspark.sql.functions import udf
        from pyspark.ml.linalg import DenseVector, SparseVector
        
        def get_probability(prob_vector):
            """Extract probability of class 1 from prediction vector"""
            if prob_vector is None:
                return 0.0
            # Handle both DenseVector and SparseVector
            if isinstance(prob_vector, (DenseVector, SparseVector)):
                # Convert to dense array and get second element (probability of failure)
                return float(prob_vector.toArray()[1])
            return 0.0
        
        get_prob_udf = udf(get_probability, DoubleType())
        
        # Extract probability and prediction
        predictions = predictions.withColumn(
            "failure_probability",
            get_prob_udf(col("probability")) * 100  # Convert to percentage
        ).withColumn(
            "failure_prediction",
            col("prediction").cast("integer")
        )
        
        return predictions
    
    except Exception as e:
        logger.warning(f"Model prediction failed: {e}. Using rule-based fallback.")
        # Fallback to rule-based prediction
        return df.withColumn(
            "failure_probability",
            when(
                (col("temperature") > 105) | 
                (col("vibration") > 1.0) | 
                (col("oil_pressure") < 25),
                lit(85.0)
            ).otherwise(lit(15.0))
        ).withColumn(
            "failure_prediction",
            when(col("failure_probability") > 70, lit(1)).otherwise(lit(0))
        )


def main():
    # Configuration
    kafka_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    kafka_topic = os.getenv("KAFKA_TOPIC", "truck-sensors")
    model_path = "/opt/spark/work-dir/models/failure_predictor.model"
    
    # Create Spark session
    spark = SparkSession.builder \
        .appName("TruckFailurePrediction") \
        .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoint") \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    logger.info("✓ Spark session created")
    
    # Read from Kafka
    logger.info(f"📡 Connecting to Kafka topic '{kafka_topic}' at {kafka_servers}")
    
    kafka_stream = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_servers) \
        .option("subscribe", kafka_topic) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()
    
    # Parse JSON data
    sensor_data = kafka_stream.select(
        from_json(col("value").cast("string"), sensor_schema).alias("data")
    ).select("data.*")
    
    # Add processing timestamp
    sensor_data = sensor_data.withColumn("processing_time", current_timestamp())
    
    # Feature engineering
    logger.info("🔧 Applying feature engineering")
    enriched_data = create_features(sensor_data)
    
    # ML prediction
    logger.info("🤖 Loading ML model for predictions")
    predictions = predict_failure(enriched_data, model_path)
    
    # Select final columns
    final_output = predictions.select(
        "truck_id",
        "timestamp",
        "processing_time",
        "rpm",
        "temperature",
        "vibration",
        "oil_pressure",
        "fuel_level",
        "engine_load",
        "status",
        "failure_probability",
        "failure_prediction",
        "risk_score"
    )
    
    # Initialize InfluxDB writer
    influx_writer = InfluxDBWriter()
    
    # Console output for debugging
    console_query = final_output \
        .writeStream \
        .outputMode("append") \
        .format("console") \
        .option("truncate", "false") \
        .option("numRows", 5) \
        .start()
    
    # InfluxDB output
    influx_query = final_output \
        .writeStream \
        .outputMode("append") \
        .foreachBatch(influx_writer.write_batch) \
        .start()
    
    logger.info("🚀 Streaming queries started")
    logger.info("📊 Processing real-time truck telemetry with ML predictions")
    
    # Wait for termination
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
