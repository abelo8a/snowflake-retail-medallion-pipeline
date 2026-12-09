USE WAREHOUSE WH_PRACTICE_ETL;
USE DATABASE DB_RETAIL_PRACTICA;

-- 1. Crear el Stream sobre la tabla cruda en BRONZE (solo captura inserciones nuevas)
CREATE OR REPLACE STREAM BRONZE.STR_RAW_VENTAS 
ON TABLE BRONZE.RAW_VENTAS 
APPEND_ONLY = TRUE;

-- 2. Crear la Task automatizada que mueve datos de BRONZE -> SILVER
CREATE OR REPLACE TASK SILVER.TSK_PROCESAR_VENTAS_SILVER
  WAREHOUSE = WH_PRACTICE_ETL
  SCHEDULE = '1 MINUTE' -- En producción suele ser cada 5, 15 o 60 min
  WHEN SYSTEM$STREAM_HAS_DATA('BRONZE.STR_RAW_VENTAS') -- ¡Clave para no gastar créditos si no hay datos!
AS
MERGE INTO SILVER.VENTAS_LIMPIAS AS target
USING (
    SELECT
        orden_id,
        cliente_id,
        TRIM(producto) AS producto,
        TRY_TO_NUMBER(cantidad) AS cantidad,
        COALESCE(TRY_TO_DECIMAL(precio_unitario, 10, 2), 0.00) AS precio_unitario,
        (TRY_TO_NUMBER(cantidad) * COALESCE(TRY_TO_DECIMAL(precio_unitario, 10, 2), 0.00)) AS total_venta,
        TRY_TO_DATE(fecha_venta, 'YYYY-MM-DD') AS fecha_venta,
        fecha_carga AS fecha_ingesta_bronze
    FROM BRONZE.STR_RAW_VENTAS
    -- Deduplicamos dentro del mismo lote nuevo antes de hacer MERGE
    QUALIFY ROW_NUMBER() OVER (PARTITION BY orden_id ORDER BY fecha_carga DESC) = 1
) AS source
ON target.orden_id = source.orden_id
WHEN MATCHED THEN
    UPDATE SET
        target.cliente_id = source.cliente_id,
        target.producto = source.producto,
        target.cantidad = source.cantidad,
        target.precio_unitario = source.precio_unitario,
        target.total_venta = source.total_venta,
        target.fecha_venta = source.fecha_venta,
        target.fecha_ingesta_bronze = source.fecha_ingesta_bronze
WHEN NOT MATCHED THEN
    INSERT (orden_id, cliente_id, producto, cantidad, precio_unitario, total_venta, fecha_venta, fecha_ingesta_bronze)
    VALUES (source.orden_id, source.cliente_id, source.producto, source.cantidad, source.precio_unitario, source.total_venta, source.fecha_venta, source.fecha_ingesta_bronze);

-- 3. IMPORTANTE: Por seguridad, Snowflake crea las Tasks en estado SUSPENDED. Hay que encenderla:
ALTER TASK SILVER.TSK_PROCESAR_VENTAS_SILVER RESUME;

-- 4. Crear la capa GOLD (lista para conectar a Power BI / Tableau)
CREATE OR REPLACE VIEW GOLD.VW_RESUMEN_VENTAS_CLIENTE AS
SELECT
    v.cliente_id,
    COUNT(DISTINCT v.orden_id) AS total_ordenes,
    SUM(v.cantidad) AS total_articulos,
    SUM(v.total_venta) AS monto_total_gastado,
    MAX(e.dispositivo) AS ultimo_dispositivo_web
FROM SILVER.VENTAS_LIMPIAS v
LEFT JOIN SILVER.EVENTOS_WEB_LIMPIOS e
    ON v.cliente_id = e.cliente_id
GROUP BY v.cliente_id;


--Verificar la ejecución automática y apagar la Task

-- 1. Ver el historial de ejecución de tu Task
SELECT NAME, STATE, SCHEDULED_TIME, COMPLETED_TIME, ERROR_MESSAGE
FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(TASK_NAME => 'TSK_PROCESAR_VENTAS_SILVER'))
ORDER BY SCHEDULED_TIME DESC;

-- 2. El Stream ahora debe estar vacío (0 filas) porque ya fue procesado
SELECT * FROM BRONZE.STR_RAW_VENTAS;

-- 3. Verifica SILVER (ORD-1003 debe tener 350.00 y debe existir ORD-1005)
SELECT * FROM SILVER.VENTAS_LIMPIAS ORDER BY orden_id;

-- 4. Consulta la vista final de negocio en GOLD
SELECT * FROM GOLD.VW_RESUMEN_VENTAS_CLIENTE ORDER BY monto_total_gastado DESC;

--Buenas prácticas de costos: suspende la Task para que no siga revisando cada minuto

ALTER TASK SILVER.TSK_PROCESAR_VENTAS_SILVER SUSPEND;