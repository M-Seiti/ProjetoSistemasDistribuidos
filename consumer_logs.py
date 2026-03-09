import json
from kafka import KafkaConsumer

BOOTSTRAP = "127.0.0.1:9092"

TOPICOS = [
    "marketplace.comandos",
    "marketplace.eventos",
    "marketplace.coordenacao",
]

consumer = KafkaConsumer(
    *TOPICOS,
    bootstrap_servers=BOOTSTRAP,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id="marketplace-log-consumer",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

print("Consumindo tópicos Kafka...")

for msg in consumer:
    print(f"[{msg.topic}] {msg.value}")