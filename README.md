# Real-Time Weather Data Processing & Alert System

A distributed, real-time data pipeline that fetches global weather information, processes it in real-time to detect anomalous weather patterns (extreme heat, storm, or heavy rain), and streams both the raw data and generated alerts to a web-based dashboard using Server-Sent Events (SSE).

---

## 🏗️ System Architecture

The pipeline consists of three main components: a data producer, a stream processing engine, and a web dashboard. These components communicate asynchronously through Apache Kafka topics.

```mermaid
graph TD
    A[OpenWeatherMap API] -->|HTTP GET / 10s| B(producer.py)
    B -->|Publish JSON| C[Kafka Topic: weather_data]
    C -->|Consume Stream| D(flink_processor.py)
    D -->|Process & Analyze| D
    D -->|Publish Alerts| E[Kafka Topic: weather_alerts]
    
    C -->|Read SSE Stream| F(app.py - Flask Dashboard)
    E -->|Read SSE Stream| F
    F -->|Serve UI & SSE| G[Web Browser Client]
```

### Component Details
1. **Weather Data Producer (`producer.py`)**
   - Polls the OpenWeatherMap API every 10 seconds for 20 major global cities.
   - Formats the response into a structured weather record (temperature, humidity, wind speed, conditions, timestamp).
   - Publishes the JSON-serialized payload to the Kafka topic: `weather_data`.

2. **Flink Stream Processor (`flink_processor.py`)**
   - Implements an Apache Flink stream processing job using the PyFlink API.
   - Consumes the real-time stream from the `weather_data` topic.
   - Evaluates records against predefined alert criteria:
     - **Heat Alert**: Triggered if the temperature exceeds `40°C`.
     - **Rain/Storm Alert**: Triggered if the condition description contains `rain` or `storm`.
   - Publishes detected alerts to the Kafka topic: `weather_alerts`.

3. **Web Dashboard Server (`app.py`)**
   - A Flask backend hosting REST endpoints and streaming services.
   - Subscribes to the `weather_data` and `weather_alerts` Kafka topics.
   - Exposes SSE (Server-Sent Events) streams at `/stream/weather` and `/stream/alerts`, allowing frontend clients to receive real-time updates without polling.

---

## 🛠️ Tech Stack & Dependencies

- **Data Streaming Broker**: Apache Kafka
- **Stream Processing Framework**: Apache Flink (PyFlink 1.17.2)
- **Backend Web Server**: Flask (Python)
- **Data Ingestion Source**: OpenWeatherMap API
- **Kafka Python Clients**: `confluent-kafka`

---

## 🚀 Setup & Installation

Follow these steps to set up and run the pipeline locally.

### 1. Prerequisites
- **Python**: Version 3.8 - 3.10 (Note: PyFlink has strict Python version requirements; version 3.8 or 3.9 is recommended).
- **Java**: JDK 11 (required for running Flink and Kafka).
- **Kafka Connector JAR**: The Flink job requires the Kafka SQL connector. Download [flink-sql-connector-kafka-1.17.2.jar](https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/1.17.2/flink-sql-connector-kafka-1.17.2.jar) and place it on your machine. Update the path on line 11 of `flink_processor.py` if necessary:
  ```python
  env.add_jars("file:///path/to/your/flink-sql-connector-kafka-1.17.2.jar")
  ```

### 2. Environment Setup
Clone the repository and install the required Python dependencies:
```bash
pip install flask confluent-kafka requests apache-flink==1.17.2
```

### 3. Start Apache Kafka
Ensure Apache Zookeeper and Kafka broker are running locally on port `9092`.

**Start Zookeeper:**
```bash
zookeeper-server-start.sh config/zookeeper.properties
```

**Start Kafka Broker:**
```bash
kafka-server-start.sh config/server.properties
```

### 4. Create Kafka Topics
Create the necessary topics for the pipeline:
```bash
# Create topic for raw weather data
kafka-topics.sh --create --topic weather_data --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

# Create topic for processed weather alerts
kafka-topics.sh --create --topic weather_alerts --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

---

## 🏃 Running the Application

For a fully functioning pipeline, start the components in the following order:

### Step 1: Start the Producer
The producer requires an OpenWeatherMap API Key. A default key is provided in `producer.py`, but it is highly recommended to replace it with your own key:
```bash
python producer.py
```

### Step 2: Start the Flink Processor
Launch the PyFlink stream processing job to monitor and process weather metrics:
```bash
python flink_processor.py
```

### Step 3: Run the Flask Web Dashboard
Run the Flask server to stream the live weather metrics and alert logs:
```bash
python app.py
```
Open your browser and navigate to `http://localhost:5000` to view the application dashboard (note: requires `templates/index.html` to be present).

---

## 📊 Data Payload Schemas

### Raw Weather Data (`weather_data` topic)
```json
{
  "city": "Mumbai",
  "temperature": 32.5,
  "humidity": 78,
  "wind_speed": 4.1,
  "condition": "scattered clouds",
  "timestamp": 1716942000.0
}
```

### Weather Alert Data (`weather_alerts` topic)
```json
{
  "city": "Dubai",
  "alerts": [
    "HEAT ALERT: Dubai temperature is 42.1°C!"
  ]
}
```
