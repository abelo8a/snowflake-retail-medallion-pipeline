-- ============================================================================
-- MÓDULO 6: GOBERNANZA RBAC Y ENMASCARAMIENTO DE DATOS (EDICIÓN STANDARD)
-- Objetivo: Implementar el principio de mínimo privilegio mediante roles
-- personalizados y proteger datos sensibles (PII) usando SECURE VIEWS.
-- ============================================================================

USE ROLE ACCOUNTADMIN;
USE WAREHOUSE WH_PRACTICE_ETL;
USE DATABASE DB_RETAIL_PRACTICA;

-- ----------------------------------------------------------------------------
-- 1. CREACIÓN DE ROL Y JERARQUÍA RBAC
-- ----------------------------------------------------------------------------
CREATE OR REPLACE ROLE ROL_ANALISTA_BI;

-- Asignar el rol al usuario actual para realizar pruebas
SET MI_USUARIO = CURRENT_USER();
GRANT ROLE ROL_ANALISTA_BI TO USER IDENTIFIER($MI_USUARIO);

-- Conectar el rol a la jerarquía administrativa (buena práctica en Snowflake)
GRANT ROLE ROL_ANALISTA_BI TO ROLE SYSADMIN;

-- Asegurar que el rol PUBLIC no tenga privilegios heredados sobre la DB
REVOKE ALL PRIVILEGES ON DATABASE DB_RETAIL_PRACTICA FROM ROLE PUBLIC;
REVOKE ALL PRIVILEGES ON ALL SCHEMAS IN DATABASE DB_RETAIL_PRACTICA FROM ROLE PUBLIC;

-- ----------------------------------------------------------------------------
-- 2. ASIGNACIÓN DE PRIVILEGIOS MÍNIMOS (SOLO LECTURA EN GOLD)
-- ----------------------------------------------------------------------------
GRANT USAGE ON WAREHOUSE WH_PRACTICA_ETL TO ROLE ROL_ANALISTA_BI;
GRANT USAGE ON DATABASE DB_RETAIL_PRACTICA TO ROLE ROL_ANALISTA_BI;
GRANT USAGE ON SCHEMA DB_RETAIL_PRACTICA.GOLD TO ROLE ROL_ANALISTA_BI;

-- ----------------------------------------------------------------------------
-- 3. SECURE VIEW CON ENMASCARAMIENTO DINÁMICO POR ROL
-- Nota: En edición Enterprise se usa CREATE MASKING POLICY; en edición
-- Standard se utiliza SECURE VIEW + CURRENT_ROLE() para ocultar la lógica SQL.
-- ----------------------------------------------------------------------------
CREATE OR REPLACE SECURE VIEW GOLD.VW_RESUMEN_VENTAS_CLIENTE AS
SELECT
    CASE
        WHEN CURRENT_ROLE() IN ('ACCOUNTADMIN', 'SYSADMIN') THEN v.cliente_id
        ELSE CONCAT('***-', RIGHT(v.cliente_id, 2))
    END AS cliente_id,
    COUNT(DISTINCT v.orden_id) AS total_ordenes,
    SUM(v.cantidad) AS total_articulos,
    SUM(v.total_venta) AS monto_total_gastado,
    MAX(e.dispositivo) AS ultimo_dispositivo_web
FROM SILVER.VENTAS_LIMPIAS v
LEFT JOIN SILVER.EVENTOS_WEB_LIMPIOS e
    ON v.cliente_id = e.cliente_id
GROUP BY 1;

-- Otorgar permiso de lectura sobre la vista segura al rol de analista
GRANT SELECT ON VIEW GOLD.VW_RESUMEN_VENTAS_CLIENTE TO ROLE ROL_ANALISTA_BI;

-- ----------------------------------------------------------------------------
-- 4. PRUEBAS DE VALIDACIÓN (EJECUTAR SOMBREANDO CADA BLOQUE)
-- ----------------------------------------------------------------------------

-- A) Vista como Administrador (Muestra cliente_id real: CLI-01, CLI-02...)
USE ROLE ACCOUNTADMIN;
SELECT * FROM GOLD.VW_RESUMEN_VENTAS_CLIENTE ORDER BY monto_total_gastado DESC;

-- B) Prueba de bloqueo en capas restringidas (Debe lanzar error de autorización)
USE SECONDARY ROLES NONE;
USE ROLE ROL_ANALISTA_BI;
-- SELECT * FROM BRONZE.RAW_VENTAS; -- Descomentar para probar el bloqueo

-- C) Vista como Analista BI (Muestra cliente_id enmascarado: ***-01, ***-02...)
USE SECONDARY ROLES NONE;
USE ROLE ROL_ANALISTA_BI;
SELECT * FROM GOLD.VW_RESUMEN_VENTAS_CLIENTE ORDER BY monto_total_gastado DESC;

-- ----------------------------------------------------------------------------
-- 5. RESTAURAR SESIÓN ADMINISTRATIVA
-- ----------------------------------------------------------------------------
USE ROLE ACCOUNTADMIN;
USE SECONDARY ROLES ALL;
