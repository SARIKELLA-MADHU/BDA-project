import time
import json
import requests
from confluent_kafka import Producer

# ==========================================
# CONFIGURATION
# ==========================================
# Replace this with your actual OpenWeatherMap API Key
API_KEY = "7cf2c738750c9c908e2a889356fd64da"

# List of cities to monitor
CITIES = [
    "London", "New York", "Tokyo", "Delhi", "Sydney",
    "Paris", "Berlin", "Dubai", "Singapore", "Mumbai",
    "Los Angeles", "Toronto", "São Paulo", "Cairo", "Moscow",
    "Beijing", "Seoul", "Istanbul", "Mexico City", "Jakarta"
]

# Kafka configuration
KAFKA_BROKER = 'localhost:9092'
TOPIC_NAME = 'weather_data'

# Initialize Kafka Producer
try:
    producer = Producer({
        'bootstrap.servers': KAFKA_BROKER
    })
    print("Successfully connected to Kafka!")
except Exception as e:
    print(f"Error connecting to Kafka: {e}")
    exit(1)

def fetch_weather(city):
    """Fetches weather data for a given city using OpenWeatherMap API."""
    url = f"http://api.openweathermap.org/data/2.5/weather?q={city}&appid={API_KEY}&units=metric"
    try:
        response = requests.get(url)
        if response.status_code == 200:
            data = response.json()
            # Extract relevant fields
            weather_record = {
                "city": city,
                "temperature": data['main']['temp'],
                "humidity": data['main']['humidity'],
                "wind_speed": data['wind']['speed'],
                "condition": data['weather'][0]['description'],
                "timestamp": time.time()
            }
            return weather_record
        else:
            print(f"Failed to fetch data for {city}: {response.text}")
            return None
    except Exception as e:
        print(f"Exception fetching weather for {city}: {e}")
        return None

if __name__ == "__main__":
    if API_KEY == "YOUR_API_KEY_HERE":
        print("WARNING: You are using the default API key placeholder.")
        print("Please replace 'YOUR_API_KEY_HERE' in producer.py with your actual OpenWeatherMap API key.")
        print("You can get one for free at: https://home.openweathermap.org/users/sign_up")
        print("Waiting 5 seconds before attempting to continue (which will likely fail if the key is invalid)...")
        time.sleep(5)
        
    print("Starting weather data producer...")
    try:
        while True:
            for city in CITIES:
                weather_data = fetch_weather(city)
                if weather_data:
                    # Send data to Kafka topic
                    producer.produce(TOPIC_NAME, json.dumps(weather_data).encode('utf-8'))
                    producer.poll(0)
                    print(f"Sent: {weather_data}")
            
            # Wait for 10 seconds before fetching again
            time.sleep(10)
    except KeyboardInterrupt:
        print("\nStopping producer...")
    finally:
        producer.flush()
