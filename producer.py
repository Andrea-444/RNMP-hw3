import json
import time
import pandas as pd
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    security_protocol="PLAINTEXT"
)

df = pd.read_csv("offline.csv")
df = df.drop(columns=["Diabetes_binary"])
topic = "health_data"
print(f"Sending health data to Kafka topic: {topic}")

for _, row in df.iterrows():
    record = row.to_dict()
    kafka_value = json.dumps(record)
    print(kafka_value)
    producer.send(
        topic=topic,
        value=kafka_value.encode("utf-8")
    )
    time.sleep(0.5)

producer.flush()
producer.close()
print("Done.")