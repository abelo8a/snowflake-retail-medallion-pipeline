-- 1. Usar rol administrativo para crear recursos
USE ROLE ACCOUNTADMIN;

-- 2. Crear un Virtual Warehouse económico (X-Small) que se apague al minuto de inactividad
CREATE OR REPLACE WAREHOUSE WH_PRACTICE_ETL
  WAREHOUSE_SIZE = 'XSMALL'
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE;

-- 3. Crear la base de datos del proyecto
CREATE OR REPLACE DATABASE DB_RETAIL_PRACTICA;

-- 4. Crear los esquemas de la arquitectura Medallion
CREATE OR REPLACE SCHEMA DB_RETAIL_PRACTICA.BRONZE; -- Datos crudos
CREATE OR REPLACE SCHEMA DB_RETAIL_PRACTICA.SILVER; -- Datos limpios y modelados
CREATE OR REPLACE SCHEMA DB_RETAIL_PRACTICA.GOLD;   -- Tablas agregadas para negocio

