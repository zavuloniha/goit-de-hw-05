import json
from kafka import KafkaConsumer, KafkaProducer

# Назви топіків
SENSORS_TOPIC = "mohylna_building_sensors"
TEMPERATURE_TOPIC = "mohylna_temperature_alerts"
HUMIDITY_TOPIC = "mohylna_humidity_alerts"

# Отримання даних з Kafka
consumer = KafkaConsumer(
    SENSORS_TOPIC,
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    group_id="mohylna_processor",
    value_deserializer=lambda data: json.loads(
        data.decode("utf-8")
    )
)

# Відправка сповіщень у Kafka
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda data: json.dumps(
        data
    ).encode("utf-8")
)

print("Sensor data processor started", flush=True)

try:
    for message in consumer:
        data = message.value

        print(f"\nReceived: {data}", flush=True)

        temperature = data["temperature"]
        humidity = data["humidity"]

        # Перевірка температури
        if temperature > 40:
            alert = {
                **data,
                "alert_type": "temperature",
                "message": "Temperature exceeds 40°C"
            }

            print(f"Filtered temperature: {alert}", flush=True)

            producer.send(
                TEMPERATURE_TOPIC, value=alert
            ).get(timeout=10)

            print(f"Alert sent to {TEMPERATURE_TOPIC}", flush=True)

        # Перевірка вологості
        if humidity > 80 or humidity < 20:
            alert = {
                **data,
                "alert_type": "humidity",
                "message": "Humidity is outside 20-80%"
            }

            print(f"Filtered humidity: {alert}", flush=True)

            producer.send(
                HUMIDITY_TOPIC, value=alert
            ).get(timeout=10)

            print(f"Alert sent to {HUMIDITY_TOPIC}", flush=True)

except KeyboardInterrupt:
    print("\nProcessor stopped")

finally:
    consumer.close()
    producer.close()