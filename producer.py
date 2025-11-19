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
    生成带有物理特性的合成数据。
    使用正弦波模拟每日温度循环，加上随机噪声。
    """
    sensor_id = random.choice(SENSOR_IDS)
    
    # 基础波形 (模拟正常运行波动)
    base_temp = 60 + 20 * np.sin(step / 10.0) 
    noise = random.uniform(-2, 2)
    
    # 模拟异常注入 (10% 的概率发生过热或剧烈震动)
    is_anomaly_event = random.random() < 0.10
    if is_anomaly_event:
        spike = random.uniform(20, 50) # 突然的温度飙升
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
            time.sleep(1) # 每秒产生一条数据
    except KeyboardInterrupt:
        producer.close()

if __name__ == "__main__":
    run_producer()