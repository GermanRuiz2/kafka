'''pip install kafka-python'''
# Ejemplo "Producer desde python" del Notion.
# CAMBIO: la dirección del servidor. Desde el contenedor de Jupyter se usa
# kafka-broker-1:29092. Si lo corres desde Windows, usa 127.0.0.1:9092.
import os
from kafka import KafkaProducer
import time

# Configuración del servidor Kafka y el tema al que enviaremos mensajes
bootstrap_servers = [os.getenv("KAFKA_SERVER", "kafka-broker-1:29092")]
topic_name = 'test1'

# Crear un productor de Kafka
producer = KafkaProducer(bootstrap_servers=bootstrap_servers)

# Enviar mensajes al tema
for i in range(1, 6):
    mensaje = f"Mensaje {i}"
    producer.send(topic_name, mensaje.encode('utf-8'))
    print(f"Mensaje enviado: {mensaje}")
    time.sleep(1)  # Esperar 1 segundo entre cada mensaje

producer.close()
