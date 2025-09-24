import time
import json
import pandas as pd
from kafka import KafkaProducer

# Caminho para o CSV (ajuste se necessário)
CSV_PATH = "titanic.csv"

# Kafka broker
KAFKA_SERVER = "localhost:9092"
TOPIC = "events"

def run_producer():
    # Inicializa o producer
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_SERVER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )

    # Lê o Titanic.csv
    df = pd.read_csv(CSV_PATH)

    # Escolhe apenas colunas relevantes (ajuste conforme schema do Spark)
    if {"Sex", "Age", "Survived"}.issubset(df.columns):
        df = df[["Sex", "Age", "Survived"]]
    else:
        raise ValueError("O CSV deve conter as colunas 'Sex', 'Age' e 'Survived'.")

    # Envia linha por linha como JSON
    for _, row in df.iterrows():
        msg = {
            "Sex": str(row["Sex"]),
            "Age": float(row["Age"]) if not pd.isna(row["Age"]) else None,
            "Survived": int(row["Survived"])
        }
        producer.send(TOPIC, msg)
        print(f"Sent: {msg}")
        time.sleep(0.5)  # atraso entre mensagens para simular streaming

    producer.flush()
    producer.close()
    print("✅ Todos os dados do Titanic foram enviados para o Kafka!")

if __name__ == "__main__":
    run_producer()