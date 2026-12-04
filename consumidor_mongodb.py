# Actividad 2 - consumidor_mongodb.py
# Lee EXCLUSIVAMENTE del topic "alertas-criticas" e inserta cada mensaje
# en MongoDB, colección "alertas_temperatura".
import os
import json
from kafka import KafkaConsumer
from pymongo import MongoClient

KAFKA_SERVER = os.getenv("KAFKA_SERVER", "kafka-broker-1:29092")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017/")
TOPIC = "alertas-criticas"

cliente = MongoClient(MONGO_URI)
coleccion = cliente["kafka_practica"]["alertas_temperatura"]

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=[KAFKA_SERVER],
    group_id="grupo-mongodb",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

print(f"💾 Consumidor MongoDB iniciado <- topic '{TOPIC}' -> colección 'alertas_temperatura'")

try:
    for mensaje in consumer:
        documento = dict(mensaje.value)
        coleccion.insert_one(documento)
        documento.pop("_id", None)
        print(f"Insertado: {documento}")
except KeyboardInterrupt:
    print("\nConsumidor detenido.")
finally:
    consumer.close()
    cliente.close()
