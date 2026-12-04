# Actividad 2 - productor_sensor.py
# Envía cada segundo al topic "telemetria-bruta" un JSON con
# sensor_id, temperatura (15-38 ºC aleatoria) y timestamp.
import os
import json
import time
import random
from datetime import datetime
from kafka import KafkaProducer

KAFKA_SERVER = os.getenv("KAFKA_SERVER", "kafka-broker-1:29092")
TOPIC = "telemetria-bruta"
SENSORES = ["S-01", "S-02", "S-03", "S-04"]

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_SERVER],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8"),
)

print(f"📡 Productor de sensores iniciado -> topic '{TOPIC}' (Ctrl+C para detener)")

try:
    while True:
        mensaje = {
            "sensor_id": random.choice(SENSORES),
            "temperatura": round(random.uniform(15, 38), 2),
            "timestamp": datetime.now().isoformat(timespec="seconds"),  # tiempo del evento
        }
        producer.send(TOPIC, key=mensaje["sensor_id"], value=mensaje)
        print(f"Enviado: {mensaje}")
        time.sleep(1)
except KeyboardInterrupt:
    print("\nProductor detenido.")
finally:
    producer.flush()
    producer.close()
