# Práctica Kafka – Manejo Masivo de Datos

Pipeline de datos en tiempo real con **Apache Kafka (modo KRaft)**, **MongoDB** y **Spark Structured Streaming**, levantado con Docker.

## Scripts

### Actividad 1 – Enriquecimiento de datos en vuelo
| Script | Qué hace |
|---|---|
| `productor_iot.py` | Simula 4 sensores (S-01 a S-04). Cada 2 s envía al topic `telemetria-iot` un JSON con solo `sensor_id` y `temperatura` (15–38 ºC). |
| `consumidor_iot.py` | Lee `telemetria-iot`, añade `ubicacion` y `responsable` (tabla de metadatos) y el `timestamp` de recepción, y guarda el documento en MongoDB, colección `telemetria_enriquecida`. |

### Actividad 2 – Pipeline de dos topics
| Script | Qué hace |
|---|---|
| `productor_sensor.py` | Cada segundo envía a `telemetria-bruta` un JSON con `sensor_id`, `temperatura` (15–38 ºC) y `timestamp`. |
| `filtro_alertas.py` | Consumidor y productor a la vez: lee `telemetria-bruta` y reenvía a `alertas-criticas` solo los mensajes con temperatura > 30 ºC; el resto se descarta. |
| `consumidor_mongodb.py` | Lee solo `alertas-criticas` e inserta cada alerta en MongoDB, colección `alertas_temperatura`. |

### Actividad 3 – Spark Structured Streaming
| Script | Qué hace |
|---|---|
| `spark_conteo.py` | Lee `alertas-criticas` y muestra en consola, cada 5 s, cuántas alertas lleva cada sensor (`groupBy("sensor_id").count()`, modo `complete`). |
| `spark_ventana.py` | Lee `alertas-criticas` y calcula la temperatura media por sensor en ventanas deslizantes de 30 s que avanzan cada 10 s, usando el `timestamp` del mensaje (watermark de 30 s, modo `update`). |

## Estructura del repositorio

```
├── README.md
├── requirements.txt       # librerías de Python
├── docker-compose.yml     # Kafka (KRaft) + MongoDB
├── productor_iot.py       # Actividad 1
├── consumidor_iot.py      # Actividad 1
├── productor_sensor.py    # Actividad 2
├── filtro_alertas.py      # Actividad 2
├── consumidor_mongodb.py  # Actividad 2
├── spark_conteo.py        # Actividad 3
└── spark_ventana.py       # Actividad 3
```

## Cómo ejecutarlo

```powershell
# 1. Kafka + MongoDB
docker-compose up -d

# 2. Jupyter/PySpark en la misma red
docker run -it --rm --name jupyter-kafka --network kafka-net -p 8888:8888 -p 4040:4040 -v "${PWD}:/home/jovyan/work/projects/" quay.io/jupyter/pyspark-notebook:latest

# 3. Topics
docker exec -it kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic telemetria-iot
docker exec -it kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic telemetria-bruta
docker exec -it kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic alertas-criticas
```

En una terminal de JupyterLab:

```bash
cd ~/work/projects
pip install -r requirements.txt
```

Luego cada script en su propia terminal, en este orden:

| Actividad | Terminales |
|---|---|
| 1 | `python consumidor_iot.py` · `python productor_iot.py` |
| 2 | `python consumidor_mongodb.py` · `python filtro_alertas.py` · `python productor_sensor.py` |
| 3 | (con la Actividad 2 corriendo) `python spark_conteo.py` · `python spark_ventana.py` |

Para revisar MongoDB desde Windows: `docker exec -it mongodb mongosh kafka_practica`.
