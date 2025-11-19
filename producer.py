import time
import json
import random
import numpy as np
from datetime import datetime
from kafka import KafkaProducer

# 传感器配置
SENSOR_IDS = ["Machine_A", "Machine_B", "Machine_C"]

def generate_sensor_reading(step):
    """
    Generate synthetic data with physical properties.
    Use sine waves to simulate daily temperature cycles, plus random noise.
    """
    sensor_id = random.choice(SENSOR_IDS)
    
    # simulate temperature as a sine wave plus noise
    base_temp = 60 + 20 * np.sin(step / 10.0) 
    noise = random.uniform(-2, 2)
    
    # simulate anomaly injection (10% chance of overheating or severe vibration)
    is_anomaly_event = random.random() < 0.10
    if is_anomaly_event:
        spike = random.uniform(20, 50) # sudden temperature spike
        temperature = base_temp + noise + spike
        status = "CRITICAL"
    else:
        temperature = base_temp + noise
        status = "NORMAL"

    return {
        "sensor_id": sensor_id,
        "temperature": round(temperature, 2),
        "vibration": round(random.uniform(0.1, 5.0) + (10 if is_anomaly_event else 0), 2),
        "status": status,
        "timestamp": datetime.now().isoformat()
    }

def run_producer():
    print(" [Producer] Connecting to Kafka...")
    producer = KafkaProducer(
        bootstrap_servers="localhost:9092",
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )
    print(" [Producer] Connected!")

    step = 0
    try:
        while True:
            data = generate_sensor_reading(step)
            producer.send("sensor_readings", value=data)
            print(f" [Producer] Sent: {data['sensor_id']} | Temp: {data['temperature']} | Status: {data['status']}")
            
            step += 1
            time.sleep(1) # simulate real-time data every second
    except KeyboardInterrupt:
        producer.close()

if __name__ == "__main__":
    run_producer()