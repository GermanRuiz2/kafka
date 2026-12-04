# Actividad 2 - filtro_alertas.py
# Es a la vez CONSUMIDOR y PRODUCTOR:
#   - Lee de "telemetria-bruta".
#   - Si temperatura > 30, re-publica el mensaje en "alertas-criticas".
#   - Si no supera el umbral, lo descarta (no se guarda en ningún lado).
import os
import json
from kafka import KafkaConsumer, KafkaProducer

KAFKA_SERVER = os.getenv("KAFKA_SERVER", "kafka-broker-1:29092")
TOPIC_ENTRADA = "telemetria-bruta"
TOPIC_SALIDA = "alertas-criticas"
UMBRAL = 30

consumer = KafkaConsumer(
    TOPIC_ENTRADA,
    bootstrap_servers=[KAFKA_SERVER],
    group_id="grupo-filtro",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_SERVER],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8"),
)

print(f"🚦 Filtro iniciado: '{TOPIC_ENTRADA}' -> (temp > {UMBRAL}) -> '{TOPIC_SALIDA}'")

try:
    for mensaje in consumer:
        dato = mensaje.value
        if dato["temperatura"] > UMBRAL:
            producer.send(TOPIC_SALIDA, key=dato["sensor_id"], value=dato)
            print(f"🔥 ALERTA reenviada: {dato}")
        else:
            print(f"   descartado ({dato['temperatura']} ºC): {dato['sensor_id']}")
except KeyboardInterrupt:
    print("\nFiltro detenido.")
finally:
    producer.flush()
    producer.close()
    consumer.close()
