# iot_streaming_pipeline
**A Real-Time Data Engineering Pipeline for Anomaly Detection**

This project implements a complete end-to-end data streaming pipeline. It simulates an Industrial IoT environment where machine sensors generate continuous data streams. The system ingests this data via **Apache Kafka**, performs **real-time sequential modeling** to detect anomalies (e.g., overheating, pressure spikes), stores the results in **PostgreSQL**, and visualizes live metrics on a **Streamlit** dashboard.


## Project Structure

```text
├── docker-compose.yml     # Service orchestration (Kafka, Zookeeper, Postgres)
├── requirements.txt       # Python dependencies
├── producer.py            # Simulates IoT sensor data generation
├── stream_processor.py    # Consumes stream, applies Z-Score logic, writes to DB
├── dashboard.py           # Real-time visualization
└── README.md              # Project documentation
```
-----

## Key Features & Bonus Implementations

This project goes beyond basic data ingestion by implementing **Advanced Stream Processing**:

  * **Real-Time Streaming:** Utilizes Apache Kafka for high-throughput message passing between sensors and the processing unit.
  * **Sequential Modeling (Bonus):** Implements a **Sliding Window Algorithm** to analyze data sequences. It does not merely check thresholds but calculates statistical deviations based on historical context.
  * **Anomaly Detection (Bonus):** Uses **Z-Score analysis** to identify outliers. If a sensor reading deviates by more than 3 standard deviations ($\sigma$) from the moving average, it is flagged as a `CRITICAL` anomaly in real-time.
  * **Live Dashboard:** Auto-refreshing Streamlit interface to visualize raw data vs. rolling averages and alert operators of detected anomalies.

-----

## Setup & Installation

### Prerequisites

  * Docker & Docker Compose
  * Python 3.8+
  * PostgreSQL Client (optional, for debugging)

### Step 1: Start Infrastructure

Clone repository.
```bash
git clone https://github.com/im-Tree/iot_streaming_pipeline.git
cd iot_streaming_pipeline
``` 
  
Start the Kafka and PostgreSQL containers using Docker Compose.

```bash
docker-compose up -d
```
*Wait approx. 30 seconds for the services to initialize.*

### Step 2: Create Kafka Topic

Initialize the topic for sensor readings.

```bash
docker exec -it kafka kafka-topics --create --topic sensor_readings --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

### Step 3: Install Python Dependencies

Create a virtual environment (recommended) and install required libraries.

```bash
pip install -r requirements.txt
```

-----

## How to Run

Open **3 separate terminal windows** to simulate the distributed system components.

**Terminal 1: The Stream Processor (Analytics Engine)**
This script connects to Kafka and DB, waiting for data to process.

```bash
python stream_processor.py
```

**Terminal 2: The Producer (Sensor Simulation)**
This script starts generating data and sending it to Kafka.

```bash
python producer.py
```

**Terminal 3: The Dashboard**
This launches the web interface.

```bash
streamlit run dashboard.py
```

*Access the dashboard at: `http://localhost:8501`*

-----