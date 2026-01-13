from pyspark.sql import SparkSession
from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
import numpy as np
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def generate_training_data(spark, num_samples=10000):
    """
    Generate synthetic training data for failure prediction
    """
    logger.info(f"Generating {num_samples} training samples...")
    
    # Generate normal operation data (70%)
    normal_samples = int(num_samples * 0.7)
    normal_data = []
    
    for _ in range(normal_samples):
        normal_data.append((
            float(np.random.uniform(800, 2500)),      # rpm
            float(np.random.uniform(70, 95)),         # temperature
            float(np.random.uniform(0.1, 0.5)),       # vibration
            float(np.random.uniform(30, 60)),         # oil_pressure
            float(np.random.uniform(20, 100)),        # fuel_level
            float(np.random.uniform(20, 80)),         # engine_load
            0                                          # label: no failure
        ))
    
    # Generate failure data (30%)
    failure_samples = num_samples - normal_samples
    failure_data = []
    
    for _ in range(failure_samples):
        failure_type = np.random.choice([
            "overheating", 
            "excessive_vibration", 
            "rpm_spike", 
            "oil_pressure_drop"
        ])
        
        if failure_type == "overheating":
            rpm = float(np.random.uniform(800, 2500))
            temp = float(np.random.uniform(105, 130))
            vib = float(np.random.uniform(0.3, 1.2))
            oil = float(np.random.uniform(20, 50))
            fuel = float(np.random.uniform(20, 100))
            load = float(np.random.uniform(85, 100))
            
        elif failure_type == "excessive_vibration":
            rpm = float(np.random.uniform(2500, 3500))
            temp = float(np.random.uniform(85, 110))
            vib = float(np.random.uniform(1.2, 3.5))
            oil = float(np.random.uniform(25, 55))
            fuel = float(np.random.uniform(20, 100))
            load = float(np.random.uniform(70, 95))
            
        elif failure_type == "rpm_spike":
            rpm = float(np.random.uniform(3000, 4500))
            temp = float(np.random.uniform(90, 115))
            vib = float(np.random.uniform(0.8, 2.0))
            oil = float(np.random.uniform(20, 45))
            fuel = float(np.random.uniform(20, 100))
            load = float(np.random.uniform(75, 100))
            
        else:  # oil_pressure_drop
            rpm = float(np.random.uniform(1500, 3000))
            temp = float(np.random.uniform(100, 125))
            vib = float(np.random.uniform(0.5, 1.5))
            oil = float(np.random.uniform(5, 20))
            fuel = float(np.random.uniform(20, 100))
            load = float(np.random.uniform(60, 90))
        
        failure_data.append((rpm, temp, vib, oil, fuel, load, 1))  # label: failure
    
    # Combine and create DataFrame
    all_data = normal_data + failure_data
    np.random.shuffle(all_data)
    
    df = spark.createDataFrame(
        all_data,
        ["rpm", "temperature", "vibration", "oil_pressure", "fuel_level", "engine_load", "label"]
    )
    
    logger.info(f"✓ Generated {len(normal_data)} normal and {len(failure_data)} failure samples")
    return df


def train_model(spark):
    """
    Train Random Forest failure prediction model
    """
    logger.info("🤖 Starting ML model training...")
    
    # Generate training data
    df = generate_training_data(spark, num_samples=10000)
    
    # Split data
    train_df, test_df = df.randomSplit([0.8, 0.2], seed=42)
    logger.info(f"Training samples: {train_df.count()}, Test samples: {test_df.count()}")
    
    # Define feature columns
    feature_columns = [
        "rpm", 
        "temperature", 
        "vibration", 
        "oil_pressure", 
        "fuel_level", 
        "engine_load"
    ]
    
    # Create ML Pipeline
    assembler = VectorAssembler(
        inputCols=feature_columns,
        outputCol="raw_features"
    )
    
    scaler = StandardScaler(
        inputCol="raw_features",
        outputCol="features",
        withStd=True,
        withMean=True
    )
    
    rf = RandomForestClassifier(
        labelCol="label",
        featuresCol="features",
        numTrees=100,
        maxDepth=10,
        seed=42,
        probabilityCol="probability",
        predictionCol="prediction"
    )
    
    pipeline = Pipeline(stages=[assembler, scaler, rf])
    
    # Train model
    logger.info("⚙️ Training Random Forest model...")
    model = pipeline.fit(train_df)
    
    # Evaluate model
    logger.info("📊 Evaluating model performance...")
    predictions = model.transform(test_df)
    
    # Binary classification metrics
    binary_evaluator = BinaryClassificationEvaluator(labelCol="label")
    auc = binary_evaluator.evaluate(predictions, {binary_evaluator.metricName: "areaUnderROC"})
    
    # Multiclass metrics
    multi_evaluator = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction")
    accuracy = multi_evaluator.evaluate(predictions, {multi_evaluator.metricName: "accuracy"})
    precision = multi_evaluator.evaluate(predictions, {multi_evaluator.metricName: "weightedPrecision"})
    recall = multi_evaluator.evaluate(predictions, {multi_evaluator.metricName: "weightedRecall"})
    f1 = multi_evaluator.evaluate(predictions, {multi_evaluator.metricName: "f1"})
    
    logger.info("=" * 60)
    logger.info("MODEL PERFORMANCE METRICS")
    logger.info("=" * 60)
    logger.info(f"Accuracy:  {accuracy:.4f}")
    logger.info(f"Precision: {precision:.4f}")
    logger.info(f"Recall:    {recall:.4f}")
    logger.info(f"F1-Score:  {f1:.4f}")
    logger.info(f"AUC-ROC:   {auc:.4f}")
    logger.info("=" * 60)
    
    # Save model
    model_path = "/opt/spark-models/failure_predictor.model"
    model.write().overwrite().save(model_path)
    logger.info(f"✓ Model saved to {model_path}")
    
    # Show sample predictions
    logger.info("\n📋 Sample predictions:")
    predictions.select(
        "rpm", "temperature", "vibration", "oil_pressure", 
        "label", "prediction", "probability"
    ).show(10, truncate=False)
    
    return model


def main():
    # Create Spark session
    spark = SparkSession.builder \
        .appName("TruckFailureModelTraining") \
        .config("spark.driver.memory", "2g") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    # Train model
    model = train_model(spark)
    
    logger.info("✅ Model training completed successfully!")
    
    spark.stop()


if __name__ == "__main__":
    main()
