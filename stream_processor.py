import json
import psycopg2
import numpy as np
from collections import deque
from kafka import KafkaConsumer

# === BONUS: Advanced Sequential Modeling Logic ===
WINDOW_SIZE = 20
history_buffer = {
    "Machine_A": deque(maxlen=WINDOW_SIZE),
    "Machine_B": deque(maxlen=WINDOW_SIZE),
    "Machine_C": deque(maxlen=WINDOW_SIZE)
}

def detect_anomaly_z_score(sensor_id, current_value):
    """
    calculate z-score based anomaly detection.
    """
    buffer = history_buffer.get(sensor_id)
    if len(buffer) < 5: 
        buffer.append(current_value)
        return False, 0.0

    mean = float(np.mean(buffer))
    std_dev = float(np.std(buffer))
    
    if std_dev == 0: 
        z_score = 0 
    else:
        z_score = (current_value - mean) / std_dev
    
    buffer.append(current_value)

    is_anomaly = bool(abs(z_score) > 3)
    
    return is_anomaly, round(mean, 2)


def run_processor():
    print(" [Processor] Connecting to Kafka & Postgres...")
    
    # Kafka Consumer
    consumer = KafkaConsumer(
        "sensor_readings",
        bootstrap_servers="localhost:9092",
        auto_offset_reset="latest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8"))
    )

    # Postgres Connection
    conn = psycopg2.connect(
        dbname="iot_db", user="kafka_user", password="kafka_password",
        host="localhost", port="5432"
    )
    conn.autocommit = True
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS sensor_data (
            id SERIAL PRIMARY KEY,
            sensor_id VARCHAR(50),
            temperature FLOAT,
            vibration FLOAT,
            original_status VARCHAR(20),
            timestamp TIMESTAMP,
            rolling_avg_temp FLOAT,
            is_anomaly BOOLEAN
        );
    """)
    print(" [Processor] DB Ready. Processing Stream...")

    for message in consumer:
        data = message.value
        sensor_id = data["sensor_id"]
        temp = data["temperature"]

        is_anomaly, rolling_avg = detect_anomaly_z_score(sensor_id, temp)
        
        if is_anomaly:
            print(f" >>> ANOMALY DETECTED on {sensor_id}: Temp {temp} (Avg {rolling_avg})")

        cur.execute("""
            INSERT INTO sensor_data 
            (sensor_id, temperature, vibration, original_status, timestamp, rolling_avg_temp, is_anomaly)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
        """, (
            sensor_id, temp, data["vibration"], data["status"], 
            data["timestamp"], rolling_avg, is_anomaly
        ))

if __name__ == "__main__":
    run_processor()