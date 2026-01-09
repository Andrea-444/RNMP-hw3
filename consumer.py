from kafka import KafkaConsumer
import json

bootstrap_servers = 'localhost:9092'
topic = 'health_data_predicted'

consumer = KafkaConsumer(
    topic,
    bootstrap_servers=bootstrap_servers,
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

try:
    for message in consumer:
        print("Enriched record:")
        print(message.value)
        print("-" * 40)
except KeyboardInterrupt:
    print("Stopping consumer...")
finally:
    consumer.close()