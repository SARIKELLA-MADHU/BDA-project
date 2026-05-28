import json
from flask import Flask, render_template, Response
from confluent_kafka import Consumer, KafkaError

app = Flask(__name__)

KAFKA_BROKER = 'localhost:9092'

def get_kafka_messages(topic):
    """Generator function to stream Kafka messages using Server-Sent Events (SSE)"""
    try:
        conf = {
            'bootstrap.servers': KAFKA_BROKER,
            'group.id': f'flask_group_{topic}',
            'auto.offset.reset': 'latest'
        }
        consumer = Consumer(conf)
        consumer.subscribe([topic])
        
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() in [KafkaError._PARTITION_EOF, KafkaError.UNKNOWN_TOPIC_OR_PART]:
                    continue
                else:
                    print(msg.error())
                    break
            
            # Yield data in SSE format
            yield f"data: {msg.value().decode('utf-8')}\n\n"
    except Exception as e:
        print(f"Kafka connection error for topic {topic}: {e}")
    finally:
        if 'consumer' in locals():
            consumer.close()

@app.route('/')
def index():
    return render_template('index.html')

@app.route('/stream/weather')
def stream_weather():
    return Response(get_kafka_messages('weather_data'), mimetype='text/event-stream')

@app.route('/stream/alerts')
def stream_alerts():
    return Response(get_kafka_messages('weather_alerts'), mimetype='text/event-stream')

if __name__ == '__main__':
    # Run the Flask app on port 5000
    print("Starting Web Dashboard...")
    app.run(host='0.0.0.0', port=5000, debug=True, threaded=True)
