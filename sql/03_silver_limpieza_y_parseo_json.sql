USE WAREHOUSE WH_PRACTICE_ETL;
USE DATABASE DB_RETAIL_PRACTICA;

-- 1. Crear tabla limpia de Ventas en SILVER
CREATE OR REPLACE TABLE SILVER.VENTAS_LIMPIAS AS
SELECT
    orden_id,
    cliente_id,
    TRIM(producto) AS producto,
    TRY_TO_NUMBER(cantidad) AS cantidad,
    -- Si el precio viene nulo o inválido, lo manejamos como 0.00 (o lo filtramos según regla de negocio)
    COALESCE(TRY_TO_DECIMAL(precio_unitario, 10, 2), 0.00) AS precio_unitario,
    (TRY_TO_NUMBER(cantidad) * COALESCE(TRY_TO_DECIMAL(precio_unitario, 10, 2), 0.00)) AS total_venta,
    TRY_TO_DATE(fecha_venta, 'YYYY-MM-DD') AS fecha_venta,
    fecha_carga AS fecha_ingesta_bronze
FROM BRONZE.RAW_VENTAS
-- Eliminamos duplicados quedándonos con una sola fila por orden_id
QUALIFY ROW_NUMBER() OVER (PARTITION BY orden_id ORDER BY fecha_carga DESC) = 1;

-- 2. Crear tabla limpia de Eventos Web parseando el JSON de BRONZE
CREATE OR REPLACE TABLE SILVER.EVENTOS_WEB_LIMPIOS AS
SELECT
    evento_json:event_id::STRING AS event_id,
    evento_json:cliente_id::STRING AS cliente_id,
    evento_json:accion::STRING AS accion,
    evento_json:dispositivo::STRING AS dispositivo,
    TRY_TO_TIMESTAMP_NTZ(evento_json:timestamp::STRING) AS fecha_evento,
    fecha_carga AS fecha_ingesta_bronze
FROM BRONZE.RAW_EVENTOS_WEB
QUALIFY ROW_NUMBER() OVER (PARTITION BY evento_json:event_id::STRING ORDER BY fecha_carga DESC) = 1;

-- 3. Validar resultados limpios
SELECT * FROM SILVER.VENTAS_LIMPIAS ORDER BY orden_id;
SELECT * FROM SILVER.EVENTOS_WEB_LIMPIOS ORDER BY event_id;