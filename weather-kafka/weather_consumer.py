import json
import time
from kafka import KafkaConsumer
import psycopg2
from kafka.errors import NoBrokersAvailable

# ---- KAFKA ----
while True:
    try:
        consumer = KafkaConsumer(
            "weather",
            bootstrap_servers="kafka:9092",
            auto_offset_reset="earliest",
            enable_auto_commit=True,
            group_id="weather-group",
            value_deserializer=lambda x: json.loads(x.decode("utf-8"))
        )
        print("✅ Connected to Kafka (Consumer)")
        break
    except NoBrokersAvailable:
        print("⏳ Kafka not ready, retrying...")
        time.sleep(5)

# ---- POSTGRES ----
while True:
    try:
        con = psycopg2.connect(
            host="postgres",
            database="weather",
            user="weatherapi",
            password="weatherapi",
            port="5432"
        )
        con.autocommit = True
        cur = con.cursor()
        print("✅ Connected to Postgres")
        break
    except Exception as e:
        print("⏳ Postgres not ready, retrying...", e)
        time.sleep(5)

# ---- TABLE ----
cur.execute("""
CREATE TABLE IF NOT EXISTS weather (
    id SERIAL PRIMARY KEY,
    city TEXT,
    temperature FLOAT,
    condition TEXT,
    recorded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
)
""")

# ---- STREAM ----
for message in consumer:
    try:
        data = message.value
        city = data["location"]["name"]
        temp = data["current"]["temp_c"]
        condition = data["current"]["condition"]["text"]

        cur.execute(
            "INSERT INTO weather (city, temperature, condition) VALUES (%s, %s, %s)",
            (city, temp, condition)
        )

        print(f"📥 Inserted: {city}, {temp}, {condition}")

    except Exception as e:
        print("Consumer error:", e)
