#!/bin/bash

echo "🔧 Training Spark ML model..."
python3 /opt/spark/work-dir/ml/train_model.py

echo "✅ Model training complete!"
echo "🚀 Starting Spark Streaming job..."

/opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  --conf spark.executor.memory=1g \
  --conf spark.driver.memory=1g \
  --conf spark.sql.streaming.checkpointLocation=/tmp/checkpoint \
  /opt/spark/work-dir/streaming/streaming_job.py
