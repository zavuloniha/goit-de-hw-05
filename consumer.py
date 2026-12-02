import json
from kafka import KafkaConsumer

# Підписка на два топіки зі сповіщеннями
consumer = KafkaConsumer(
    "mohylna_temperature_alerts",
    "mohylna_humidity_alerts",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    group_id="mohylna_alerts_consumer",
    value_deserializer=lambda data: json.loads(
        data.decode("utf-8")
    )
)

print("Alerts consumer started", flush=True)

try:
    for message in consumer:
        alert = message.value

        print("\n" + "=" * 50)
        print(f"Topic: {message.topic}")
        print(f"Sensor ID: {alert['sensor_id']}")
        print(f"Timestamp: {alert['timestamp']}")
        print(f"Temperature: {alert['temperature']} °C")
        print(f"Humidity: {alert['humidity']} %")
        print(f"Alert: {alert['message']}")
        print("=" * 50, flush=True)

except KeyboardInterrupt:
    print("\nConsumer stopped")

finally:
    consumer.close()