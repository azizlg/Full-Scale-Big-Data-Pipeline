import json
import time
import random
import numpy as np
from datetime import datetime
from kafka import KafkaProducer
import os
import logging

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class TruckSensorSimulator:
    """
    Simulates IoT sensor data for a fleet of heavy-duty trucks.
    Generates realistic telemetry with synthetic anomaly injection.
    """
    
    def __init__(self, kafka_servers, topic, num_trucks=10):
        self.kafka_servers = kafka_servers
        self.topic = topic
        self.num_trucks = num_trucks
        self.producer = None
        self.truck_states = {}
        
        # Initialize truck states
        for truck_id in range(1, num_trucks + 1):
            self.truck_states[f"TRUCK_{truck_id:03d}"] = {
                "anomaly_active": False,
                "anomaly_type": None,
                "anomaly_duration": 0
            }
        
        self._connect_kafka()
    
    def _connect_kafka(self):
        """Connect to Kafka broker with retry logic"""
        max_retries = 10
        retry_delay = 5
        
        for attempt in range(max_retries):
            try:
                self.producer = KafkaProducer(
                    bootstrap_servers=self.kafka_servers,
                    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                    acks='all',
                    retries=3
                )
                logger.info(f"✓ Connected to Kafka at {self.kafka_servers}")
                return
            except Exception as e:
                logger.warning(f"Kafka connection attempt {attempt + 1}/{max_retries} failed: {e}")
                if attempt < max_retries - 1:
                    time.sleep(retry_delay)
                else:
                    raise
    
    def generate_normal_data(self, truck_id):
        """Generate normal operating sensor readings"""
        return {
            "truck_id": truck_id,
            "timestamp": datetime.utcnow().isoformat(),
            "rpm": round(random.uniform(800, 2500), 2),
            "temperature": round(random.uniform(70, 95), 2),
            "vibration": round(random.uniform(0.1, 0.5), 3),
            "oil_pressure": round(random.uniform(30, 60), 2),
            "fuel_level": round(random.uniform(20, 100), 2),
            "engine_load": round(random.uniform(20, 80), 2),
            "status": "normal"
        }
    
    def inject_anomaly(self, truck_id, data):
        """Inject synthetic anomalies to simulate mechanical stress"""
        state = self.truck_states[truck_id]
        
        # Start new anomaly (5% chance per reading)
        if not state["anomaly_active"] and random.random() < 0.05:
            state["anomaly_active"] = True
            state["anomaly_type"] = random.choice([
                "overheating",
                "excessive_vibration",
                "rpm_spike",
                "oil_pressure_drop"
            ])
            state["anomaly_duration"] = random.randint(5, 20)  # 5-20 seconds
            logger.warning(f"🚨 Injecting {state['anomaly_type']} anomaly for {truck_id}")
        
        # Apply anomaly effects
        if state["anomaly_active"]:
            anomaly_type = state["anomaly_type"]
            
            if anomaly_type == "overheating":
                data["temperature"] = round(random.uniform(105, 130), 2)
                data["engine_load"] = round(random.uniform(85, 100), 2)
                
            elif anomaly_type == "excessive_vibration":
                data["vibration"] = round(random.uniform(1.2, 3.5), 3)
                data["rpm"] = round(random.uniform(2500, 3200), 2)
                
            elif anomaly_type == "rpm_spike":
                data["rpm"] = round(random.uniform(3000, 4500), 2)
                data["vibration"] = round(random.uniform(0.8, 1.5), 3)
                
            elif anomaly_type == "oil_pressure_drop":
                data["oil_pressure"] = round(random.uniform(5, 20), 2)
                data["temperature"] = round(random.uniform(100, 120), 2)
            
            data["status"] = "anomaly"
            data["anomaly_type"] = anomaly_type
            
            # Decrease anomaly duration
            state["anomaly_duration"] -= 1
            if state["anomaly_duration"] <= 0:
                state["anomaly_active"] = False
                state["anomaly_type"] = None
                logger.info(f"✓ Anomaly resolved for {truck_id}")
        
        return data
    
    def generate_reading(self, truck_id):
        """Generate a single sensor reading for a truck"""
        data = self.generate_normal_data(truck_id)
        data = self.inject_anomaly(truck_id, data)
        return data
    
    def send_to_kafka(self, data):
        """Send sensor data to Kafka topic"""
        try:
            future = self.producer.send(self.topic, value=data)
            future.get(timeout=10)
        except Exception as e:
            logger.error(f"Failed to send message to Kafka: {e}")
    
    def run(self, interval=1):
        """
        Main simulation loop
        Args:
            interval: Time in seconds between readings
        """
        logger.info(f"🚛 Starting simulation for {self.num_trucks} trucks")
        logger.info(f"📡 Publishing to topic '{self.topic}' every {interval}s")
        
        message_count = 0
        
        try:
            while True:
                for truck_id in self.truck_states.keys():
                    reading = self.generate_reading(truck_id)
                    self.send_to_kafka(reading)
                    message_count += 1
                    
                    if message_count % 100 == 0:
                        logger.info(f"📊 Sent {message_count} messages")
                
                time.sleep(interval)
                
        except KeyboardInterrupt:
            logger.info("🛑 Simulation stopped by user")
        except Exception as e:
            logger.error(f"❌ Simulation error: {e}")
        finally:
            if self.producer:
                self.producer.close()
                logger.info("✓ Kafka producer closed")


if __name__ == "__main__":
    # Configuration from environment variables
    kafka_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = os.getenv("KAFKA_TOPIC", "truck-sensors")
    num_trucks = int(os.getenv("NUM_TRUCKS", "10"))
    interval = int(os.getenv("SEND_INTERVAL", "1"))
    
    # Create and run simulator
    simulator = TruckSensorSimulator(
        kafka_servers=kafka_servers,
        topic=topic,
        num_trucks=num_trucks
    )
    
    simulator.run(interval=interval)
