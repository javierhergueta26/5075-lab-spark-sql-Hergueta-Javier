# Pipeline Unificado de Datos con Spark SQL (ETL Batch en HDFS y Alertas en Streaming desde Apache Kafka)

Solución de ingeniería de datos para una operadora logística especializada en distribución farmacéutica a temperatura controlada (cadena de frío). El proyecto implementa un flujo unificado sobre **Apache Spark 3.5.3** que combina procesamiento histórico *batch* en **HDFS** y detección de roturas térmicas en tiempo casi real desde **Apache Kafka**, resolviendo toda la lógica de negocio de forma declarativa mediante **Spark SQL**.

---

## 1. Estructura del Repositorio

```text
5075-lab-spark-sql-Hergueta-Javier/
├── .gitignore                      # Exclusión de archivos temporales, logs y metadatos locales
├── README.md                       # Guía de despliegue, comandos ejecutados y conclusiones
├── sql/
│   └── etl_logistica.sql           # Pipeline Batch 100% Spark SQL (Fase 1)
├── src/
│   └── streaming_alertas_sql.py    # Pipeline Structured Streaming híbrido con spark.sql() (Fase 2)
└── docs/
    └── informe_evidencias.pdf      # Informe técnico con evidencias E1–E5 y análisis de rendimiento
```

---

## 2. Guía de Despliegue y Comandos Ejecutados

### Fase 0: Preparación del entorno e ingesta inicial en HDFS

1. **Levantar el clúster contenedorizado (HDFS, Kafka en modo KRaft y Spark):**
   ```bash
   docker compose up -d
   ```

2. **Crear la arquitectura de directorios en HDFS (capas Bronce, Plata/Oro, Streaming y Checkpoints):**
   ```bash
   docker exec -it namenode hdfs dfs -mkdir -p /datos/raw /datos/curated /datos/alertas_termicas /checkpoints/alertas_termicas
   ```

3. **Subir el dataset histórico de telemetría a la capa Bronce (`/datos/raw/`):**
   ```bash
   docker cp telemetria_envios.csv namenode:/tmp/telemetria_envios.csv
   docker exec -it namenode hdfs dfs -put -f /tmp/telemetria_envios.csv /datos/raw/
   ```

---

### Fase 1: Pipeline Batch 100% Spark SQL

1. **Copiar el script SQL al contenedor `spark-master` y ejecutarlo:**
   ```bash
   docker cp sql/etl_logistica.sql spark-master:/tmp/etl_logistica.sql
   docker exec -it spark-master bash -c "cd /tmp && /opt/spark/bin/spark-sql -f /tmp/etl_logistica.sql"
   ```

2. **Verificar el almacenamiento columnar Parquet y el particionado por `zona` en HDFS:**
   ```bash
   docker exec -it namenode hdfs dfs -ls -R /datos/curated/resumen_rutas/
   ```

---

### Fase 2: Streaming desde Kafka con el patrón híbrido `spark.sql()`

1. **Crear el *topic* `telemetria-sensores` en Apache Kafka:**
   ```bash
   docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --create --topic telemetria-sensores --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
   ```

2. **Copiar y lanzar la aplicación de Structured Streaming con el conector oficial de Kafka:**
   ```bash
   docker cp src/streaming_alertas_sql.py spark-master:/tmp/streaming_alertas_sql.py
   docker exec -it spark-master /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /tmp/streaming_alertas_sql.py
   ```

3. **Emitir eventos JSON de prueba desde el productor de consola (temperaturas normales y alertas > 8,0 °C):**
   ```bash
   docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --topic telemetria-sensores --bootstrap-server localhost:9092
   ```
   Ejemplos de mensajes enviados:
   ```json
   {"id_envio":"ENV-101","id_ruta":"R-NORTE","temperatura_c":4.5,"marca_tiempo":"2026-12-01 18:00:00"}
   {"id_envio":"ENV-102","id_ruta":"R-NORTE","temperatura_c":9.2,"marca_tiempo":"2026-12-01 18:00:05"}
   {"id_envio":"ENV-107","id_ruta":"R-OESTE","temperatura_c":10.5,"marca_tiempo":"2026-12-01 18:02:00"}
   {"id_envio":"ENV-108","id_ruta":"R-NORTE","temperatura_c":12.1,"marca_tiempo":"2026-12-01 18:02:05"}
   ```

4. **Verificar en HDFS las alertas persistidas y la estructura del *checkpoint* tras la prueba de parada y reinicio:**
   ```bash
   docker exec -it namenode hdfs dfs -ls /datos/alertas_termicas/
   docker exec -it namenode hdfs dfs -ls -R /checkpoints/alertas_termicas/
   ```

---

### Fase 3: Auditoría en la Spark Web UI

Para acceder a la interfaz de monitorización activa de la sesión en `http://localhost:4040` desde el navegador del host:

```powershell
$net = (docker inspect spark-master --format '{{range $k,$v := .NetworkSettings.Networks}}{{$k}} {{end}}').Trim().Split(" ")[0]
docker run -d --rm --name spark-ui-bridge --network $net -p 4040:4040 alpine/socat TCP-LISTEN:4040,fork,reuseaddr TCP:spark-master:4040
```

---

## 3. Conclusiones Técnicas

* **Unificación declarativa con Spark SQL:** Utilizar vistas temporales (`CREATE OR REPLACE TEMPORARY VIEW` en batch y `createOrReplaceTempView` en streaming) permite compartir exactamente el mismo dialecto SQL y motor de ejecución (Catalyst) para depurar históricos y filtrar eventos en tiempo real sin duplicar reglas de negocio.
* **Optimización física y almacenamiento columnar:** En la capa *batch*, el optimizador Catalyst aplica poda de columnas (*Column Pruning*, descartando campos innecesarios en `ReadSchema`) y empuje de filtros (*Filter Pushdown*, evaluando `IS NOT NULL` y `retraso_min >= 0` durante el escaneo del CSV). La persistencia final en **Parquet con compresión Snappy** y particionado físico por `zona` reduce drásticamente el volumen de lectura en consultas analíticas posteriores.
* **Tolerancia a fallos mediante *Checkpointing*:** Al configurar `checkpointLocation` en HDFS, Structured Streaming registra de forma atómica los rangos de *offsets* leídos de Kafka (`offsets/`) y su confirmación de escritura (`commits/`). Ante una caída o parada manual del proceso, el reinicio retoma el procesamiento desde el último lote confirmado, garantizando la recuperación de alertas pendientes sin pérdida de datos ni duplicados.
* **Comportamiento del DAG y *Shuffle*:** Mientras que las agregaciones `GROUP BY` del flujo *batch* son transformaciones anchas (*wide*) que disparan un `Exchange` (shuffle entre etapas), el filtrado de alertas críticas (`temperatura_c > 8.0`) en streaming constituye una transformación estrecha (*narrow*) que se resuelve íntegramente en una única etapa (`Stage 0`) con `0 B` de intercambio de red.

---

## 4. Referencias

1. Apache Software Foundation, *Spark SQL, DataFrames and Datasets Guide*, Apache Spark 3.5.3 Documentation. [En línea]. Disponible en: https://spark.apache.org/docs/latest/sql-programming-guide.html
2. Apache Software Foundation, *Structured Streaming Programming Guide*, Apache Spark 3.5.3 Documentation. [En línea]. Disponible en: https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html
3. Apache Software Foundation, *Web UI - Monitoring and Instrumentation*, Apache Spark 3.5.3 Documentation. [En línea]. Disponible en: https://spark.apache.org/docs/latest/web-ui.html
