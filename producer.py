import json
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer

# Підключення до Kafka
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda data: json.dumps(data).encode("utf-8")
)

TOPIC = "mohylna_building_sensors"

# Унікальний ID датчика для одного запуску
sensor_id = random.randint(1000, 9999)

print(f"Sensor {sensor_id} started")

try:
    while True:
        # Генерація даних датчика
        data = {
            "sensor_id": sensor_id,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "temperature": round(random.uniform(25, 45), 2),
            "humidity": round(random.uniform(15, 85), 2)
        }

        # Відправка даних у Kafka
        producer.send(TOPIC, value=data).get(timeout=10)

        print(f"Sent to {TOPIC}: {data}", flush=True)

        # Інтервал між повідомленнями
        time.sleep(2)

except KeyboardInterrupt:
    print(f"\nSensor {sensor_id} stopped")

finally:
    producer.close()