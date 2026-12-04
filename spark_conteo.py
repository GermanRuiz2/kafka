# Actividad 3 - Script A: spark_conteo.py
# Spark Structured Streaming lee el topic "alertas-criticas" y calcula,
# en tiempo real, cuántas alertas ha generado cada sensor.
# Imprime la tabla en consola cada 5 segundos (outputMode "complete").
#
# Ejecutar (terminal de Jupyter):   python spark_conteo.py
# Equivalente con el conector a mano (ajusta la versión a la de tu Spark):
#   spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:<version_spark> spark_conteo.py
import os
import pyspark
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

KAFKA_SERVER = os.getenv("KAFKA_SERVER", "kafka-broker-1:29092")
TOPIC = "alertas-criticas"

# El conector de Kafka debe coincidir con la versión de Spark de la imagen.
# (El Notion usa spark-sql-kafka-0-10_2.12:3.5.0, que es para Spark 3.5)
version = pyspark.__version__
scala = "2.13" if version.startswith("4") else "2.12"
paquete_kafka = f"org.apache.spark:spark-sql-kafka-0-10_{scala}:{version}"

spark = (SparkSession.builder
         .appName("SparkConteoAlertas")
         .config("spark.jars.packages", paquete_kafka)
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")
print(f"Spark {version} | conector: {paquete_kafka}")

# Esquema del JSON que publica filtro_alertas.py
esquema = StructType([
    StructField("sensor_id", StringType()),
    StructField("temperatura", DoubleType()),
    StructField("timestamp", StringType()),
])

# 1) Fuente: topic de Kafka
df_kafka = (spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_SERVER)
            .option("subscribe", TOPIC)
            .option("startingOffsets", "earliest")   # cuenta también las alertas ya guardadas en el topic
            .load())

# 2) Deserializar: value (bytes) -> texto JSON -> columnas
alertas = (df_kafka
           .selectExpr("CAST(value AS STRING) AS json")
           .select(F.from_json(F.col("json"), esquema).alias("d"))
           .select("d.*"))

# 3) Agregación: número de alertas por sensor
conteo = alertas.groupBy("sensor_id").count().orderBy("sensor_id")

# 4) Salida: consola, tabla completa cada 5 segundos
query = (conteo.writeStream
         .outputMode("complete")
         .format("console")
         .option("truncate", False)
         .trigger(processingTime="5 seconds")
         .start())

query.awaitTermination()
