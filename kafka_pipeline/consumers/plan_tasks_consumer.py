from kafka import KafkaConsumer
import json
import pandas as pd

consumer = KafkaConsumer(
    'plan_tasks_topic',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='plan_tasks_group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

rows = []
for message in consumer:
    rows.append(message.value)

df = pd.DataFrame(rows)
df.to_csv("data/processed/consumed_plan_tasks.csv", index=False)
print("✅ Kafka consumer saved consumed tasks to CSV")
