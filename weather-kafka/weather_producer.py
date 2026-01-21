import json
import time
import requests
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

API_KEY = "8da4c5eccb35410291544819262101"
CITY = "Chennai"

while True:
    try:
        producer = KafkaProducer(
            bootstrap_servers=['kafka:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        print("✅ Connected to Kafka (Producer)")
        break
    except NoBrokersAvailable:
        print("⏳ Kafka not ready, retrying...")
        time.sleep(5)

while True:
    try:
        url = f"http://api.weatherapi.com/v1/current.json?key={API_KEY}&q={CITY}"
        data = requests.get(url).json()
        producer.send("weather", value=data)
        print("📤 Sent weather data")
        time.sleep(10)
    except Exception as e:
        print("Producer error:", e)
        time.sleep(5)
