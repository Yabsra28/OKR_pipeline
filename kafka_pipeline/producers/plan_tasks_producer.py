from kafka import KafkaProducer
import json
import pandas as pd

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

df = pd.read_csv("data/processed/flattened_plan_tasks.csv")

for record in df.to_dict(orient="records"):
    producer.send("plan_tasks_topic", record)

producer.flush()
print("✅ Sent all plan tasks to Kafka topic")
