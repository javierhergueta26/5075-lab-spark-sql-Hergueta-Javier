from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("EnriquecimientoAlertasStreamStatic")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# 1. Cargar tabla estática Parquet y registrarla como vista temporal
df_catalogo = spark.read.parquet("hdfs://namenode:9000/datos/curated/resumen_rutas/")
df_catalogo.createOrReplaceTempView("catalogo_rutas")

# 2. Lectura continua desde el topic de Kafka y vista temporal
df_kafka = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "telemetria-sensores")
    .option("startingOffsets", "latest")
    .load()
)
df_kafka.createOrReplaceTempView("kafka_raw")

# 3. Parseo JSON, filtrado de alertas, LEFT JOIN y métricas calculadas en spark.sql()
alertas_enriquecidas_df = spark.sql("""
    SELECT
        a.id_envio,
        a.id_ruta,
        c.zona,
        a.temperatura_c,
        c.temp_media_c,
        ROUND(a.temperatura_c - c.temp_media_c, 2) AS desviacion_c,
        CASE
            WHEN a.temperatura_c >= 12.0 THEN 'CRITICA'
            ELSE 'ALTA'
        END AS nivel_alerta,
        a.marca_tiempo
    FROM (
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
    ) a
    LEFT JOIN catalogo_rutas c
        ON a.id_ruta = c.id_ruta
""")

# 4. Mostrar plan físico de Catalyst antes de arrancar el stream (Bloque 3)
print("=== PLAN DE EJECUCION CATALYST (EXPLAIN EXTENDED) ===")
alertas_enriquecidas_df.explain(True)

# 5. Persistencia en HDFS (Parquet) con checkpointing cada 10 segundos
query = (
    alertas_enriquecidas_df.writeStream
    .format("parquet")
    .option("path", "hdfs://namenode:9000/datos/alertas_enriquecidas/")
    .option("checkpointLocation", "hdfs://namenode:9000/checkpoints/alertas_enriquecidas/")
    .outputMode("append")
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()