USE ROLE ACCOUNTADMIN;
USE WAREHOUSE WH_PRACTICE_ETL;
USE DATABASE DB_RETAIL_PRACTICA;

-- 1. Crear una Dynamic Table en SILVER que reemplaza al Stream + Task + Merge
CREATE OR REPLACE DYNAMIC TABLE SILVER.DT_VENTAS_LIMPIAS
  TARGET_LAG = '1 minute' -- Se actualizará automáticamente cada minuto si hay cambios
  WAREHOUSE = WH_PRACTICE_ETL
AS
SELECT
    orden_id,
    cliente_id,
    TRIM(producto) AS producto,
    TRY_TO_NUMBER(cantidad) AS cantidad,
    COALESCE(TRY_TO_DECIMAL(precio_unitario, 10, 2), 0.00) AS precio_unitario,
    (TRY_TO_NUMBER(cantidad) * COALESCE(TRY_TO_DECIMAL(precio_unitario, 10, 2), 0.00)) AS total_venta,
    TRY_TO_DATE(fecha_venta, 'YYYY-MM-DD') AS fecha_venta,
    fecha_carga AS fecha_ingesta_bronze
FROM BRONZE.RAW_VENTAS
QUALIFY ROW_NUMBER() OVER (PARTITION BY orden_id ORDER BY fecha_carga DESC) = 1;

-- 2. Encadenar una segunda Dynamic Table en GOLD (Downstream: espera a que SILVER se actualice)
CREATE OR REPLACE DYNAMIC TABLE GOLD.DT_VENTAS_POR_PRODUCTO
  TARGET_LAG = DOWNSTREAM
  WAREHOUSE = WH_PRACTICE_ETL
AS
SELECT
    producto,
    COUNT(DISTINCT orden_id) AS total_ordenes,
    SUM(cantidad) AS unidades_vendidas,
    SUM(total_venta) AS ingresos_totales
FROM SILVER.DT_VENTAS_LIMPIAS
GROUP BY producto;

-- 3. Probar la actualización automática insertando una venta nueva en BRONZE
INSERT INTO BRONZE.RAW_VENTAS (orden_id, cliente_id, producto, cantidad, precio_unitario, fecha_venta, archivo_origen)
VALUES ('ORD-1006', 'CLI-05', 'Silla Ergonomica', '1', '450.00', '2026-12-04', 'manual_test');

-- 4. Forzar un refresco manual inmediato (útil en desarrollo para no esperar el minuto)
ALTER DYNAMIC TABLE SILVER.DT_VENTAS_LIMPIAS REFRESH;
ALTER DYNAMIC TABLE GOLD.DT_VENTAS_POR_PRODUCTO REFRESH;

-- 5. Verificar los resultados en ambas capas
SELECT * FROM SILVER.DT_VENTAS_LIMPIAS ORDER BY orden_id;
SELECT * FROM GOLD.DT_VENTAS_POR_PRODUCTO ORDER BY ingresos_totales DESC;

-- 6. IMPORTANTE: Suspender las Dynamic Tables al terminar para no gastar créditos
ALTER DYNAMIC TABLE GOLD.DT_VENTAS_POR_PRODUCTO SUSPEND;
ALTER DYNAMIC TABLE SILVER.DT_VENTAS_LIMPIAS SUSPEND;
