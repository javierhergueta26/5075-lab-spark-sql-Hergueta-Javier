-- 1. Registrar vista temporal sobre el CSV almacenado en HDFS
CREATE OR REPLACE TEMPORARY VIEW telemetria_raw
USING CSV
OPTIONS (
  path 'hdfs://namenode:9000/datos/raw/telemetria_envios.csv',
  header 'true',
  inferSchema 'true'
);

-- 2. Persistir registros defectuosos en Parquet dentro de la capa de cuarentena
INSERT OVERWRITE DIRECTORY 'hdfs://namenode:9000/datos/cuarentena/batch_rechazados/'
USING parquet
SELECT
  *,
  CASE
    WHEN temperatura_c IS NULL AND retraso_min < 0 THEN 'MULTIPLE'
    WHEN temperatura_c IS NULL THEN 'TEMP_NULA'
    WHEN retraso_min < 0 THEN 'RETRASO_NEGATIVO'
  END AS motivo_rechazo
FROM telemetria_raw
WHERE temperatura_c IS NULL
   OR retraso_min < 0;

-- 3. Consulta resumen de calidad del dato (KPI de integridad)
SELECT
  COUNT(*) AS total_leidos,
  SUM(CASE WHEN temperatura_c IS NOT NULL AND retraso_min >= 0 THEN 1 ELSE 0 END) AS registros_validos,
  SUM(CASE WHEN temperatura_c IS NULL OR retraso_min < 0 THEN 1 ELSE 0 END) AS registros_cuarentena,
  ROUND(
    (SUM(CASE WHEN temperatura_c IS NOT NULL AND retraso_min >= 0 THEN 1 ELSE 0 END) * 100.0) / COUNT(*),
    2
  ) AS porcentaje_integridad
FROM telemetria_raw;