from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("AlertasTermicasCadenaFrio")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# 1. Lectura continua desde el topic de Kafka
df_kafka = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "telemetria-sensores")
    .option("startingOffsets", "latest")
    .load()
)

# 2. Registrar vista temporal y delegar parseo y filtrado a spark.sql()
df_kafka.createOrReplaceTempView("kafka_raw")

alertas_df = spark.sql("""
    SELECT
        datos.id_envio,
        datos.id_ruta,
        datos.temperatura_c,
        datos.marca_tiempo
    FROM (
        SELECT from_json(
            CAST(value AS STRING),
            'id_envio STRING, id_ruta STRING, temperatura_c DOUBLE, marca_tiempo TIMESTAMP'
        ) AS datos
        FROM kafka_raw
    )
    WHERE datos.temperatura_c > 8.0
""")

# 3. Persistencia en HDFS (Parquet) con checkpointing cada 10 segundos
query = (
    alertas_df.writeStream
    .format("parquet")
    .option("path", "hdfs://namenode:9000/datos/alertas_termicas/")
    .option("checkpointLocation", "hdfs://namenode:9000/checkpoints/alertas_termicas/")
    .outputMode("append")
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()
