# Actividad 1 - productor_iot.py
# Simula 4 sensores IoT. Cada 2 segundos envía al topic "telemetria-iot"
# un JSON mínimo: solo sensor_id y temperatura.
import os
import json
import time
import random
from kafka import KafkaProducer

KAFKA_SERVER = os.getenv("KAFKA_SERVER", "kafka-broker-1:29092")
TOPIC = "telemetria-iot"
SENSORES = ["S-01", "S-02", "S-03", "S-04"]

# value_serializer: convierte el diccionario Python a JSON en bytes
# key_serializer:   convierte la clave (sensor_id) a bytes
producer = KafkaProducer(
    bootstrap_servers=[KAFKA_SERVER],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8"),
)

print(f"🌡️  Productor IoT iniciado -> topic '{TOPIC}' (Ctrl+C para detener)")

try:
    while True:
        mensaje = {
            "sensor_id": random.choice(SENSORES),                # aleatorio S-01..S-04
            "temperatura": round(random.uniform(15, 38), 2),     # float 15-38 ºC
        }
        # Usamos sensor_id como Key: los mensajes de un mismo sensor van a la misma partición
        producer.send(TOPIC, key=mensaje["sensor_id"], value=mensaje)
        print(f"Enviado: {mensaje}")
        time.sleep(2)
except KeyboardInterrupt:
    print("\nProductor detenido.")
finally:
    producer.flush()   # asegura que se envíe lo pendiente
    producer.close()
