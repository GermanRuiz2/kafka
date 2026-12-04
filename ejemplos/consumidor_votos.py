# Práctica guiada (Consumer Groups) - Paso 3: consumidor_votos.py
# CAMBIO: solo la dirección del servidor Kafka (ver README).
import os
from kafka import KafkaConsumer
import json

KAFKA_SERVER = os.getenv("KAFKA_SERVER", "kafka-broker-1:29092")

# Unimos este consumidor al grupo "grupo-escrutinio"
consumer = KafkaConsumer(
    'votos-eurovision',
    bootstrap_servers=[KAFKA_SERVER],
    group_id='grupo-escrutinio',  # IMPORTANTE
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    key_deserializer=lambda k: k.decode('utf-8') if k else None)

print("📊 Centro de Escrutinio iniciado. Esperando votos...")

for mensaje in consumer:
    id_voto = mensaje.value["id_voto"]
    candidato = mensaje.value["candidato"]
    print(f"Recibido Voto #{id_voto} en [Partición {mensaje.partition}] - Key: {mensaje.key} -> {candidato}")
