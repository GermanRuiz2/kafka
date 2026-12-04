'''pip install kafka-python'''
# Ejemplo "Consumer desde python" del Notion.
# CAMBIO 1: la dirección del servidor (igual que en el productor).
# CAMBIO 2: el Notion usa el topic 'mi_tema', pero el productor escribe en 'test1'.
#           Lo dejamos en 'test1' para poder ver los mensajes del productor.
import os
from kafka import KafkaConsumer

# Configuración del servidor Kafka y el tema al que nos conectaremos
bootstrap_servers = [os.getenv("KAFKA_SERVER", "kafka-broker-1:29092")]
topic_name = 'test1'   # original: 'mi_tema'

# Crear un consumidor de Kafka y configurarlo para leer desde el inicio del tema
consumer = KafkaConsumer(topic_name,
                         group_id='grupo1',
                         bootstrap_servers=bootstrap_servers,
                         auto_offset_reset='earliest')

# Leer mensajes del tema desde el inicio
for mensaje in consumer:
    print(f"Mensaje recibido: {mensaje.value.decode('utf-8')}")
