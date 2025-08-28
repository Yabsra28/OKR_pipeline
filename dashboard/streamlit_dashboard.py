import streamlit as st
import pandas as pd
import os
import json
from confluent_kafka import Consumer
from dotenv import load_dotenv

# --- Load environment variables ---
load_dotenv()
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC")

# --- Airflow CSV folder ---
CSV_DIR = "/opt/airflow/data/output"
FLATTENED_CSV = os.path.join(CSV_DIR, "flattened_tasks.csv")

st.title("Plan Tasks Dashboard")
st.write("View DAG output (flattened CSV) or Kafka live messages.")

# --- Tabs ---
tab_csv, tab_kafka = st.tabs(["Flattened CSV", "Kafka Live"])

# ----------------------------
# TAB 1: Flattened CSV
# ----------------------------
with tab_csv:
    st.subheader("Flattened Plan Tasks CSV")

    if st.button("Refresh CSV"):
        st.experimental_rerun()

    if os.path.exists(FLATTENED_CSV):
        try:
            df = pd.read_csv(FLATTENED_CSV)
            st.dataframe(df)
        except Exception as e:
            st.error(f"Failed to load CSV: {e}")
    else:
        st.warning("⚠️ Flattened CSV not found. Run the DAG first.")

# ----------------------------
# TAB 2: Kafka Live Messages
# ----------------------------
with tab_kafka:
    st.subheader("Live Kafka Messages")

    try:
        consumer = Consumer({
            'bootstrap.servers': KAFKA_BOOTSTRAP,
            'group.id': 'streamlit_consumer',
            'auto.offset.reset': 'latest'
        })
        consumer.subscribe([KAFKA_TOPIC])

        messages = []
        for _ in range(20):  # read last 20 messages
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                st.warning(f"Kafka message error: {msg.error()}")
                continue
            try:
                messages.append(json.loads(msg.value().decode("utf-8")))
            except Exception as e:
                st.warning(f"Failed to decode Kafka message: {e}")

        consumer.close()

        if messages:
            df_kafka = pd.DataFrame(messages)
            st.dataframe(df_kafka)
        else:
            st.info("No new messages in Kafka yet.")

    except Exception as e:
        st.error(f"❌ Kafka error: {e}")
