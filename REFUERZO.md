# Práctica de Refuerzo: Calidad de Datos, Enriquecimiento Stream-Static y Optimización Catalyst en Spark SQL

**Autores :** Javier Hergueta y Zanoni García 
**Rama:** `refuerzo-spark-sql`  
**Entorno:** Apache Spark 3.5.3, Apache Hadoop (HDFS) y Apache Kafka sobre Docker  

---

## Bloque 1: Auditoría de Calidad y Cuarentena (Batch)

Para garantizar la calidad de los datos antes de su explotación analítica, se implementó el script `sql/auditoria_calidad.sql`. Este proceso registra una vista temporal sobre el fichero CSV crudo (`/datos/raw/telemetria_envios.csv`) y aplica reglas de validación mediante expresiones `CASE WHEN` en Spark SQL.

### Reglas de aislamiento y resultados
* **Registros rechazados:** Toda fila con temperatura nula (`temperatura_c IS NULL`) o retraso negativo (`retraso_min < 0`) se etiqueta con su motivo de rechazo (`TEMP_NULA`, `RETRASO_NEGATIVO` o `MULTIPLE`) y se persiste en formato Parquet dentro de la capa de cuarentena (`/datos/cuarentena/batch_rechazados/`).
* **KPI de integridad:** Sobre un total de **500 registros leídos**, **450** cumplieron las reglas de negocio y **50** fueron aislados en cuarentena, obteniendo un **90,00 % de integridad**.

| Métrica de Auditoría | Valor Obtenido |
| :--- | :---: |
| Total de registros leídos (`total_leidos`) | 500 |
| Registros válidos (`registros_validos`) | 450 |
| Registros en cuarentena (`registros_cuarentena`) | 50 |
| **Porcentaje de integridad (`porcentaje_integridad`)** | **90,00 %** |

<img width="922" height="698" alt="evidencia_1 1" src="https://github.com/user-attachments/assets/98a77727-409d-40e4-ae7f-f8017fbd57fb" />


<img width="1210" height="511" alt="evidencia_1 2" src="https://github.com/user-attachments/assets/85607178-60f8-4763-9f19-f083a6561b94" />


---

## Bloque 2: Enriquecimiento en Tiempo Real (Stream-Static Join)

El script `src/streaming_enriquecido_sql.py` amplía el pipeline de Structured Streaming para enriquecer en tiempo real los eventos de telemetría procedentes de Kafka (`telemetria-sensores`) con los metadatos históricos almacenados en la capa *Curated* (`/datos/curated/resumen_rutas/`).

### Lógica implementada en `spark.sql()`
1. **Parseo y filtrado:** Se deserializa el campo `value` de Kafka mediante `from_json` y se filtran únicamente los envíos con `temperatura_c > 8.0`.
2. **Cruce `LEFT JOIN`:** Se cruza el flujo dinámico con la vista estática `catalogo_rutas` por `id_ruta`. Al emplear un `LEFT JOIN`, si llega un evento con una ruta no catalogada (`RUTA_INEXISTENTE`), la alerta no se descarta y conserva los atributos de enriquecimiento a `NULL`.
3. **Métricas y clasificación:** Se calcula la desviación térmica (`ROUND(a.temperatura_c - c.temp_media_c, 2)`) y se clasifica la severidad como `CRITICA` ($\ge 12,0\text{ }^\circ\text{C}$) o `ALTA` ($> 8,0\text{ }^\circ\text{C}$), escribiendo el resultado en `/datos/alertas_enriquecidas/` en modo `append` con *checkpointing*.

### Validación con eventos de prueba
* **Descarte por umbral:** El envío con $5,4\text{ }^\circ\text{C}$ quedó filtrado correctamente.
* **Enriquecimiento válido:** `ENV-202` (`RUTA-S01`, Sur, desviación $+4,98\text{ }^\circ\text{C}$, `ALTA`), `ENV-203` (`RUTA-N01`, Norte, desviación $+8,32\text{ }^\circ\text{C}$, `CRITICA`) y `ENV-204` (`RUTA-C01`, Centro, desviación $+4,79\text{ }^\circ\text{C}$, `ALTA`) incorporaron sus métricas históricas.
* **Integridad ante claves desconocidas:** `ENV-205` (`RUTA_INEXISTENTE`, $11,4\text{ }^\circ\text{C}$, `ALTA`) se persistió con `zona`, `temp_media_c` y `desviacion_c` en `NULL`.

<img width="1184" height="964" alt="evidencia_2 1" src="https://github.com/user-attachments/assets/dfd73e30-0186-40df-a38a-1b7981f9fe73" />


<img width="1450" height="484" alt="evidencia_2 2" src="https://github.com/user-attachments/assets/689ca78d-4ef4-48be-8cd6-7862beeab8eb" />


---

## Bloque 3: Optimización Catalyst y Análisis de Rendimiento

### 1. ¿Por qué Catalyst elige `BroadcastHashJoin` frente a `SortMergeJoin`?
Al inspeccionar el plan físico generado por el optimizador Catalyst [2], se observa que Spark selecciona **`BroadcastHashJoin LeftOuter BuildRight`** acompañado de un operador **`BroadcastExchange`** sobre la tabla estática `resumen_rutas` (13 filas, $\approx 2,0\text{ MiB}$ en memoria):

* **Tamaño por debajo del umbral de broadcast:** La tabla dimensional estática ocupa mucho menos que el límite por defecto de `spark.sql.autoBroadcastJoinThreshold` ($10\text{ MB}$) [3]. Catalyst detecta esta asimetría y serializa la tabla completa en una tabla *hash* (`HashedRelationBroadcastMode`) que difunde directamente a los ejecutores.
* **Eliminación de ordenación y redistribución de red:** Un `SortMergeJoin` habría exigido aplicar un `Exchange` (hash partitioning) y una ordenación (`Sort`) tanto sobre la tabla estática como sobre cada micro-lote de Kafka antes de mezclar ambas ramas. En un entorno de streaming con micro-lotes cada 10 segundos, introducir un *shuffle* y una ordenación por lote penalizaría la latencia de procesamiento [1]. Con `BroadcastHashJoin`, cada partición del stream realiza búsquedas $O(1)$ en memoria local sin mover los eventos de Kafka por la red.

### 2. Extracto del Plan Físico de Catalyst (`== Physical Plan ==`)

```text
== Physical Plan ==
* Project (10)
+- * BroadcastHashJoin LeftOuter BuildRight (9)
   :- * Project (4)
   :  +- Project (3)
   :     +- Filter (2)
   :        +- MicroBatchScan (1)
   +- BroadcastExchange (8)
      +- * Filter (7)
         +- * ColumnarToRow (6)
            +- Scan parquet (5)
```

<img width="803" height="986" alt="evidencia_3 1" src="https://github.com/user-attachments/assets/d4a6068d-7fe3-486c-ba3c-ba5e7aaf67dd" />


<img width="1502" height="970" alt="evidencia_3 2" src="https://github.com/user-attachments/assets/f2fef450-559c-4048-8528-8b4afbaf02dc" />


### 3. Comparativa de *Stages* y *Shuffle* frente a la práctica anterior

| Aspecto Evaluado | Práctica Anterior (`main`: ETL Batch + Streaming Simple) | Práctica de Refuerzo (`refuerzo-spark-sql`: Stream-Static) |
| :--- | :--- | :--- |
| **Operación principal** | Agregación batch `GROUP BY id_ruta, zona` (`etl_logistica.sql`) y filtrado simple `temperatura_c > 8.0` sin cruces en streaming (`AlertasTermicasCadenaFrio`). | Cruce `LEFT JOIN` en tiempo real entre el flujo de Kafka y el catálogo estático Parquet `resumen_rutas` (`EnriquecimientoAlertasStreamStatic`). |
| **Stages ejecutados** | **Batch:** 2 fases de `HashAggregate` separadas por una frontera `Exchange` (200 particiones).<br>**Streaming (E5):** **1 único stage (`Stage 0`)** de `2 s` por micro-lote (`Process local`, GC de `24,0 ms`). | **9 stages completados** en la sesión: 1 stage inicial de lectura Parquet (`0,5 s`) + **2 stages por micro-lote** (5 tareas de lectura/join en `48–52 ms` y 1 tarea de escritura en `0,6–1,0 s`). |
| **Volumen de Shuffle (`Read / Write`)** | **Batch:** Existencia de *Shuffle* (`Exchange hashpartitioning`) para agrupar por clave.<br>**Streaming (E5):** **0 B** al aplicar únicamente transformaciones estrechas (`MicroBatchScan` $\rightarrow$ `Filter` $\rightarrow$ `Project`). | **0 B (vacío)** en `Shuffle Read` y `Shuffle Write` en todos los micro-lotes a pesar de incorporar un `LEFT JOIN`, gracias a `BroadcastExchange` (`2,0 MiB`). |
| **Impacto en latencia** | Sin cruce en tiempo real (requería consultar dos tablas separadas posteriormente); el coste de red recaía en la agregación batch. | Enriquecimiento inmediato en streaming en memoria local ($O(1)$) sin penalización por redistribución de red ni ordenación (`SortMergeJoin`). |

<img width="1919" height="746" alt="evidencia_3 3" src="https://github.com/user-attachments/assets/7352ee86-9f9a-461e-ad93-dd1e9913bb8a" />


---

## Referencias

* **[1]** Apache Software Foundation, "Structured Streaming Programming Guide: Stream-static Joins," *Apache Spark 3.5.3 Documentation*, 2024. [En línea]. Disponible en: https://spark.apache.org/docs/3.5.3/structured-streaming-programming-guide.html#stream-static-joins
* **[2]** M. Armbrust *et al.*, "Spark SQL: Relational Data Processing in Spark," en *Proceedings of the 2015 ACM SIGMOD International Conference on Management of Data*, Melbourne, VIC, Australia, 2015, pp. 1383–1394, doi: 10.1145/2723372.2742797. [En línea]. Disponible en: https://dl.acm.org/doi/10.1145/2723372.2742797
* **[3]** Apache Software Foundation, "Performance Tuning: Broadcast Hint for SQL Queries," *Apache Spark 3.5.3 Documentation*, 2024. [En línea]. Disponible en: https://spark.apache.org/docs/3.5.3/sql-performance-tuning.html
