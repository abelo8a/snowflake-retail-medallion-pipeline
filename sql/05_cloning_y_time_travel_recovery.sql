--Simular un entorno de pruebas (QA), provocar un error humano grave y recuperarnos en segundos:

USE WAREHOUSE WH_PRACTICE_ETL;

-- 1. ZERO-COPY CLONING: Crear un ambiente completo de QA clonando Producción en 1 segundo
CREATE OR REPLACE DATABASE DB_RETAIL_QA CLONE DB_RETAIL_PRACTICA;

USE DATABASE DB_RETAIL_QA;
USE SCHEMA SILVER;

-- 2. SIMULAR UN DESASTRE: Un analista actualiza todos los precios a 0 por error (sin WHERE)
UPDATE VENTAS_LIMPIAS SET precio_unitario = 0, total_venta = 0;

-- Comprobar el desastre (todas las ventas en 0)
SELECT orden_id, producto, precio_unitario, total_venta FROM VENTAS_LIMPIAS;

-- 3. INVESTIGAR CON QUERY_HISTORY: Obtener el ID de la consulta destructiva
SELECT QUERY_ID, QUERY_TEXT, START_TIME
FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY())
WHERE QUERY_TEXT ILIKE 'UPDATE VENTAS_LIMPIAS%'
ORDER BY START_TIME DESC
LIMIT 1;

--Query ID
--01c8f1a2-0004-8c3a-0000-0002875a362d

-- 4. TIME TRAVEL: Consultar cómo estaba la tabla justo ANTES de ese Query ID
SELECT orden_id, producto, precio_unitario, total_venta
FROM VENTAS_LIMPIAS BEFORE (STATEMENT => '01c8f1a2-0004-8c3a-0000-0002875a362d');

-- 5. RECUPERACIÓN TOTAL: Reemplazar la tabla dañada con su versión sana del pasado
CREATE OR REPLACE TABLE VENTAS_LIMPIAS AS
SELECT * FROM VENTAS_LIMPIAS BEFORE (STATEMENT => '01c8f1a2-0004-8c3a-0000-0002875a362d');

-- Verificar que los precios originales volvieron
SELECT orden_id, producto, precio_unitario, total_venta FROM VENTAS_LIMPIAS ORDER BY orden_id;

-- 6. EXTRA: Simular un borrado accidental de tabla y revivirla con UNDROP

DROP TABLE VENTAS_LIMPIAS;
UNDROP TABLE VENTAS_LIMPIAS;

-- Limpieza final del entorno QA para mantener ordenada tu cuenta
DROP DATABASE DB_RETAIL_QA;
