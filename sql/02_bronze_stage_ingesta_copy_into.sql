USE WAREHOUSE WH_PRACTICE_ETL;
USE DATABASE DB_RETAIL_PRACTICA;
USE SCHEMA BRONZE;

-- 1. Crear el Internal Stage (nuestro "bucket" local dentro de Snowflake)
CREATE OR REPLACE STAGE STG_RAW_FILES;

-- 2. Definir los File Formats (reglas de lectura)
CREATE OR REPLACE FILE FORMAT FF_CSV_VENTAS
  TYPE = 'CSV'
  FIELD_DELIMITER = ','
  SKIP_HEADER = 1
  NULL_IF = ('NULL', 'null', '');

CREATE OR REPLACE FILE FORMAT FF_JSON_EVENTOS
  TYPE = 'JSON'
  STRIP_OUTER_ARRAY = TRUE;

-- 3. Crear tablas destino en BRONZE
CREATE OR REPLACE TABLE RAW_VENTAS (
  orden_id STRING,
  cliente_id STRING,
  producto STRING,
  cantidad STRING,
  precio_unitario STRING,
  fecha_venta STRING,
  archivo_origen STRING, -- Metadato de auditoría
  fecha_carga TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Nota: Para JSON usamos el tipo de dato nativo VARIANT
CREATE OR REPLACE TABLE RAW_EVENTOS_WEB (
  evento_json VARIANT,
  archivo_origen STRING,
  fecha_carga TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);


-- Verificar que los archivos están en el Stage
LIST @STG_RAW_FILES;

-- Cargar el CSV a RAW_VENTAS
COPY INTO RAW_VENTAS (orden_id, cliente_id, producto, cantidad, precio_unitario, fecha_venta, archivo_origen)
FROM (
  SELECT $1, $2, $3, $4, $5, $6, METADATA$FILENAME
  FROM @STG_RAW_FILES/ventas_dia1.csv
)
FILE_FORMAT = (FORMAT_NAME = 'FF_CSV_VENTAS');

-- Cargar el JSON a RAW_EVENTOS_WEB
COPY INTO RAW_EVENTOS_WEB (evento_json, archivo_origen)
FROM (
  SELECT $1, METADATA$FILENAME
  FROM @STG_RAW_FILES/eventos_web.json
)
FILE_FORMAT = (FORMAT_NAME = 'FF_JSON_EVENTOS');

-- Consultar los resultados crudos
/*SELECT * FROM RAW_VENTAS;
SELECT * FROM RAW_EVENTOS_WEB;*/


--Paso 2: Probar el pipeline en tiempo real con un archivo del Día 2

/*COPY INTO BRONZE.RAW_VENTAS (orden_id, cliente_id, producto, cantidad, precio_unitario, fecha_venta, archivo_origen)
FROM (
  SELECT $1, $2, $3, $4, $5, $6, METADATA$FILENAME
  FROM @BRONZE.STG_RAW_FILES/ventas_dia2.csv
)
FILE_FORMAT = (FORMAT_NAME = 'BRONZE.FF_CSV_VENTAS');

-- Comprueba inmediatamente que el Stream detectó las 2 filas nuevas:
SELECT * FROM BRONZE.STR_RAW_VENTAS;*/
