import json
from pyflink.common import SimpleStringSchema, Types
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer, FlinkKafkaProducer

def process_weather_data():
    # 1. Initialize Stream Execution Environment
    env = StreamExecutionEnvironment.get_execution_environment()
    # Add Kafka connector dependency. This is required for PyFlink to talk to Kafka.
    # Note: Make sure the Flink version matches your installed pyflink version (1.17.2)
    env.add_jars("file:///home/sarikella_madhu/204/flink-sql-connector-kafka-1.17.2.jar")

    # 2. Define Kafka Consumer (Source)
    kafka_props = {'bootstrap.servers': 'localhost:9092', 'group.id': 'weather_group'}
    consumer = FlinkKafkaConsumer(
        topics='weather_data',
        deserialization_schema=SimpleStringSchema(),
        properties=kafka_props
    )
    
    # 3. Read stream from Kafka
    stream = env.add_source(consumer)

    # 4. Processing Logic
    def analyze_weather(data_str):
        try:
            data = json.loads(data_str)
            temp = data.get('temperature', 0)
            condition = data.get('condition', '').lower()
            city = data.get('city', 'Unknown')
            
            alerts = []
            
            # Rule 1: Heat Alert
            if temp > 40:
                alerts.append(f"HEAT ALERT: {city} temperature is {temp}°C!")
                
            # Rule 2: Rain Alert
            if 'rain' in condition or 'storm' in condition:
                alerts.append(f"RAIN ALERT: Heavy rain/storm expected in {city}!")
                
            if alerts:
                # Return JSON string of alerts
                return json.dumps({"city": city, "alerts": alerts})
            return None
        except Exception as e:
            return None

    # Filter out None values and map to alerts
    alert_stream = stream.map(analyze_weather, output_type=Types.STRING()) \
                         .filter(lambda x: x is not None)

    # 5. Define Kafka Producer (Sink) for Alerts
    producer = FlinkKafkaProducer(
        topic='weather_alerts',
        serialization_schema=SimpleStringSchema(),
        producer_config={'bootstrap.servers': 'localhost:9092'}
    )
    
    # Write alerts back to Kafka
    alert_stream.add_sink(producer)

    # 6. Execute the Flink Job
    print("Starting Flink Weather Processor...")
    env.execute("Weather Data Processor")

if __name__ == '__main__':
    process_weather_data()
