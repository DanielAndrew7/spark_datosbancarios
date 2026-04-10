from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

# Definir esquema de los datos de Kafka
schema = StructType([
    StructField("id", StringType()),
    StructField("monto", DoubleType()),
    StructField("tipo", StringType())
])

spark = SparkSession.builder.appName("SparkStreamingKafka").getOrCreate()

# 1. Leer de Kafka
df_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "transacciones") \
    .load()

# 2. Procesar datos
transacciones = df_stream.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")).select("data.*")

# 3. Análisis en tiempo real: Contar por tipo y sumar montos
stats = transacciones.groupBy("tipo").agg({"monto": "sum", "id": "count"})

# 4. Mostrar en consola
query = stats.writeStream \
    .outputMode("complete") \
    .format("console") \
    .start()

query.awaitTermination()
