# Actividad 3 - Script B: spark_ventana.py
# Spark Structured Streaming lee "alertas-criticas" y calcula la temperatura
# media por sensor con una ventana deslizante de 30 s que avanza cada 10 s,
# usando el timestamp del mensaje como tiempo del evento.
# Watermark de 30 segundos y outputMode "update".
#
# Ejecutar (terminal de Jupyter):   python spark_ventana.py
import os
import pyspark
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

KAFKA_SERVER = os.getenv("KAFKA_SERVER", "kafka-broker-1:29092")
TOPIC = "alertas-criticas"

version = pyspark.__version__
scala = "2.13" if version.startswith("4") else "2.12"
paquete_kafka = f"org.apache.spark:spark-sql-kafka-0-10_{scala}:{version}"

spark = (SparkSession.builder
         .appName("SparkVentanaTemperatura")
         .config("spark.jars.packages", paquete_kafka)
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")
print(f"Spark {version} | conector: {paquete_kafka}")

esquema = StructType([
    StructField("sensor_id", StringType()),
    StructField("temperatura", DoubleType()),
    StructField("timestamp", StringType()),
])

# 1) Fuente: Kafka (solo mensajes nuevos, para ver las ventanas "en vivo")
df_kafka = (spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_SERVER)
            .option("subscribe", TOPIC)
            .option("startingOffsets", "latest")
            .load())

# 2) Deserializar y convertir el timestamp (texto ISO) a tipo timestamp
alertas = (df_kafka
           .selectExpr("CAST(value AS STRING) AS json")
           .select(F.from_json(F.col("json"), esquema).alias("d"))
           .select("d.*")
           .withColumn("event_time", F.to_timestamp(F.col("timestamp"))))

# 3) Watermark + ventana deslizante (tamaño 30 s, slide 10 s) por sensor
temp_media = (alertas
              .withWatermark("event_time", "30 seconds")
              .groupBy(F.window(F.col("event_time"), "30 seconds", "10 seconds"),
                       F.col("sensor_id"))
              .agg(F.round(F.avg("temperatura"), 2).alias("temp_media")))

# 4) Salida: consola, solo las filas que cambiaron (update)
query = (temp_media.writeStream
         .outputMode("update")
         .format("console")
         .option("truncate", False)
         .trigger(processingTime="10 seconds")
         .start())

query.awaitTermination()
