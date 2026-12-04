# Actividad 1 - consumidor_iot.py
# Lee del topic "telemetria-iot", enriquece cada mensaje con los metadatos del
# sensor (ubicacion, responsable) y el momento de recepción (timestamp),
# y lo guarda en MongoDB en la colección "telemetria_enriquecida".
import os
import json
from datetime import datetime
from kafka import KafkaConsumer
from pymongo import MongoClient

KAFKA_SERVER = os.getenv("KAFKA_SERVER", "kafka-broker-1:29092")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017/")
TOPIC = "telemetria-iot"

# Tabla de metadatos de los sensores (vive "en otro sistema")
sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte",  "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur",    "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas",   "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}

# Conexión a MongoDB
cliente = MongoClient(MONGO_URI)
coleccion = cliente["kafka_practica"]["telemetria_enriquecida"]

# Consumidor de Kafka
consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=[KAFKA_SERVER],
    group_id="grupo-enriquecimiento",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

print(f"🔧 Consumidor IoT iniciado <- topic '{TOPIC}' -> MongoDB 'telemetria_enriquecida'")

try:
    for mensaje in consumer:
        dato = mensaje.value                                  # {"sensor_id": ..., "temperatura": ...}
        info = sensores_info.get(dato["sensor_id"],
                                 {"ubicacion": "Desconocida", "responsable": "Sin asignar"})

        documento = {
            "sensor_id": dato["sensor_id"],
            "temperatura": dato["temperatura"],
            "ubicacion": info["ubicacion"],
            "responsable": info["responsable"],
            "timestamp": datetime.now().isoformat(timespec="seconds"),
        }

        coleccion.insert_one(documento)
        documento.pop("_id", None)   # insert_one añade _id; lo quitamos solo para imprimir
        print(f"Guardado en MongoDB: {documento}")
except KeyboardInterrupt:
    print("\nConsumidor detenido.")
finally:
    consumer.close()
    cliente.close()
