from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

# Підключення до Kafka
admin_client = KafkaAdminClient(
    bootstrap_servers="localhost:9092",
    client_id="mohylna_admin"
)

# Назви топіків
topic_names = [
    "mohylna_building_sensors",
    "mohylna_temperature_alerts",
    "mohylna_humidity_alerts"
]

# Створення топіків
for topic_name in topic_names:
    topic = NewTopic(
        name=topic_name,
        num_partitions=1,
        replication_factor=1
    )

    try:
        admin_client.create_topics(new_topics=[topic])
        print(f"Topic created: {topic_name}")
    except TopicAlreadyExistsError:
        print(f"Topic already exists: {topic_name}")

# Виведення списку створених топіків
print("\nMy Kafka topics:")

[print(topic) for topic in admin_client.list_topics()
 if "mohylna" in topic]

# Закриття підключення
admin_client.close()