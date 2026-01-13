#!/usr/bin/env python3
"""
Spark ML Model Training for Truck Failure Prediction
Trains a RandomForest classifier on truck telemetry data
"""
from pyspark.sql import SparkSession
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml import Pipeline
from pyspark.sql.types import StructType, StructField, DoubleType, IntegerType
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def create_training_data(spark):
    """Create synthetic training data for the failure prediction model"""
    
    # Define schema
    schema = StructType([
        StructField("rpm", DoubleType(), True),
        StructField("temperature", DoubleType(), True),
        StructField("vibration", DoubleType(), True),
        StructField("oil_pressure", DoubleType(), True),
        StructField("engine_load", DoubleType(), True),
        StructField("label", IntegerType(), True)  # 0=normal, 1=failure risk
    ])
    
    # Training data: tuples of (rpm, temp, vibration, oil_pressure, engine_load, label)
    training_data = [
        # Normal operation examples (label = 0)
        (1500.0, 75.0, 0.3, 45.0, 65.0, 0),
        (1800.0, 80.0, 0.4, 50.0, 70.0, 0),
        (2000.0, 85.0, 0.35, 48.0, 72.0, 0),
        (1600.0, 78.0, 0.28, 52.0, 68.0, 0),
        (1700.0, 82.0, 0.32, 47.0, 69.0, 0),
        (1900.0, 84.0, 0.38, 49.0, 71.0, 0),
        (2100.0, 88.0, 0.42, 46.0, 73.0, 0),
        (1550.0, 76.0, 0.31, 51.0, 66.0, 0),
        (1650.0, 79.0, 0.33, 48.5, 67.0, 0),
        (2050.0, 86.0, 0.39, 47.5, 72.5, 0),
        
        # High temperature failures (label = 1)
        (3500.0, 110.0, 1.5, 20.0, 90.0, 1),
        (3200.0, 115.0, 0.8, 25.0, 88.0, 1),
        (2800.0, 108.0, 0.6, 22.0, 85.0, 1),
        (3100.0, 112.0, 0.9, 18.0, 87.0, 1),
        (3400.0, 117.0, 1.2, 19.0, 91.0, 1),
        
        # High vibration failures (label = 1)
        (2200.0, 92.0, 1.8, 35.0, 78.0, 1),
        (2500.0, 89.0, 2.1, 38.0, 76.0, 1),
        (2300.0, 91.0, 1.9, 36.0, 77.0, 1),
        (2400.0, 90.0, 2.0, 37.0, 79.0, 1),
        
        # Low oil pressure failures (label = 1)
        (2600.0, 95.0, 0.7, 15.0, 80.0, 1),
        (2700.0, 97.0, 0.65, 12.0, 82.0, 1),
        (2550.0, 94.0, 0.68, 14.0, 81.0, 1),
        (2650.0, 96.0, 0.72, 13.0, 83.0, 1),
        
        # Combined risk factors (label = 1)
        (3300.0, 114.0, 1.4, 21.0, 89.0, 1),
        (3000.0, 109.0, 1.6, 23.0, 86.0, 1),
        (2900.0, 111.0, 1.3, 24.0, 84.0, 1),
        
        # More normal examples for balance
        (1750.0, 81.0, 0.36, 49.5, 70.5, 0),
        (1850.0, 83.0, 0.37, 48.8, 71.2, 0),
        (1950.0, 87.0, 0.41, 46.5, 73.5, 0),
        (2150.0, 89.0, 0.43, 45.5, 74.0, 0),
    ]
    
    df = spark.createDataFrame(training_data, schema)
    
    logger.info(f"Created training dataset with {df.count()} examples")
    df.groupBy("label").count().show()
    
    return df

def train_model(spark):
    """Train the RandomForest classification model"""
    
    logger.info("🚀 Starting Spark ML model training...")
    
    # Create training data
    training_df = create_training_data(spark)
    
    # Feature engineering: combine features into vector
    assembler = VectorAssembler(
        inputCols=["rpm", "temperature", "vibration", "oil_pressure", "engine_load"],
        outputCol="raw_features"
    )
    
    # Scale features for better model performance
    scaler = StandardScaler(
        inputCol="raw_features",
        outputCol="features",
        withStd=True,
        withMean=True
    )
    
    # RandomForest classifier
    rf = RandomForestClassifier(
        featuresCol="features",
        labelCol="label",
        predictionCol="prediction",
        probabilityCol="probability",
        numTrees=100,
        maxDepth=5,
        seed=42
    )
    
    # Create ML pipeline
    pipeline = Pipeline(stages=[assembler, scaler, rf])
    
    # Train the model
    logger.info("Training RandomForest model with 100 trees...")
    model = pipeline.fit(training_df)
    
    # Evaluate on training data (in production, use test set)
    predictions = model.transform(training_df)
    
    logger.info("Model training completed!")
    logger.info("Sample predictions:")
    predictions.select("rpm", "temperature", "vibration", "label", "prediction", "probability").show(10, truncate=False)
    
    # Save the trained model
    model_path = "/opt/spark/work-dir/models/failure_predictor.model"
    logger.info(f"Saving model to {model_path}...")
    model.write().overwrite().save(model_path)
    
    logger.info("✅ Model training and saving completed successfully!")
    
    return model

if __name__ == "__main__":
    # Create Spark session
    spark = SparkSession.builder \
        .appName("TruckFailureModelTraining") \
        .master("local[*]") \
        .config("spark.driver.memory", "2g") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    try:
        # Train and save model
        model = train_model(spark)
        logger.info("Training job completed successfully!")
    except Exception as e:
        logger.error(f"Training failed: {e}")
        raise
    finally:
        spark.stop()
