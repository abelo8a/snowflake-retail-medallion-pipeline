# ❄️ Snowflake End-to-End Retail Data Pipeline (Medallion Architecture)

Proyecto práctico de Ingeniería de Datos implementado en **Snowflake** que simula el flujo productivo de una plataforma de Retail / E-commerce: desde la ingesta de archivos crudos estructurados (CSV) y semi-estructurados (JSON), hasta su transformación incremental, gobernanza de seguridad y segmentación analítica mediante **SQL** y **Snowpark (Python)**.

---

## 🏗️ Arquitectura del Proyecto

```mermaid
flowchart LR
    subgraph Fuentes["📂 Archivos Fuente (Stage)"]
        CSV["ventas_dia1/2.csv"]
        JSON["eventos_web.json"]
    end

    subgraph Bronze["🥉 Capa BRONZE (Raw)"]
        RV["RAW_VENTAS"]
        RE["RAW_EVENTOS_WEB (VARIANT)"]
        STR["Stream: STR_RAW_VENTAS (CDC)"]
    end

    subgraph Silver["🥈 Capa SILVER (Clean & Typed)"]
        VL["VENTAS_LIMPIAS"]
        EL["EVENTOS_WEB_LIMPIOS"]
        DT_S["Dynamic Table: DT_VENTAS_LIMPIAS"]
    end

    subgraph Gold["🥇 Capa GOLD (Business & Analytics)"]
        VW["Secure View: VW_RESUMEN_VENTAS_CLIENTE"]
        DT_G["Dynamic Table: DT_VENTAS_POR_PRODUCTO"]
        PY["Snowpark Table: SEGMENTACION_CLIENTES_PY"]
    end

    CSV -->|COPY INTO| RV
    JSON -->|COPY INTO| RE
    RV --> STR
    STR -->|Task + MERGE| VL
    RE -->|Parseo JSON| EL
    RV -.->|Declarativo| DT_S
    VL & EL -->|RBAC + Masking| VW
    DT_S -.->|Downstream| DT_G
    VL -->|Snowpark DataFrame| PY
```

---

## 🛠️ Stack Tecnológico y Características Aplicadas

* **Cloud Data Warehouse:** Snowflake (SQL & Snowpark Python)
* **Arquitectura:** Medallion (`BRONZE`, `SILVER`, `GOLD`)
* **Ingesta de Datos:** Internal Stages, Custom File Formats, `COPY INTO` y metadatos de auditoría (`METADATA$FILENAME`)
* **Procesamiento Semi-estructurado:** Tipo de dato nativo `VARIANT` y parseo directo de JSON
* **Transformación e Incrementalidad (CDC):** `STREAMS`, `MERGE`, `TASKS` condicionales (`SYSTEM$STREAM_HAS_DATA`) y `DYNAMIC TABLES`
* **Resiliencia y DevOps:** `ZERO-COPY CLONING` para ambientes QA y `TIME TRAVEL` (`BEFORE STATEMENT` / `UNDROP`)
* **Gobernanza y Seguridad:** Control de acceso basado en roles (**RBAC**), principio de mínimo privilegio y vistas seguras (`SECURE VIEW`) con enmascaramiento dinámico de datos sensibles (PII)
* **Optimización de Costos (FinOps):** Virtual Warehouses `XSMALL` con `AUTO_SUSPEND = 60` y suspensión preventiva de tareas

---

## 📂 Estructura del Repositorio

```text
snowflake-retail-medallion-pipeline/
├── README.md
├── data/
│   ├── ventas_dia1.csv                          # Lote inicial con duplicados y nulos intencionales
│   ├── ventas_dia2.csv                          # Lote incremental con actualizaciones y nuevos registros
│   └── eventos_web.json                         # Eventos semi-estructurados de navegación web
├── sql/
│   ├── 01_setup_infraestructura_medallion.sql   # Creación de Warehouse FinOps, DB y esquemas Medallion
│   ├── 02_bronze_stage_ingesta_copy_into.sql    # Internal Stage, File Formats y carga inicial (CSV/JSON)
│   ├── 03_silver_limpieza_y_parseo_json.sql     # Deduplicación con QUALIFY ROW_NUMBER() y tipado seguro
│   ├── 04_automatizacion_streams_tasks_gold.sql # Pipeline CDC automatizado con Streams, MERGE y Tasks
│   ├── 05_cloning_y_time_travel_recovery.sql    # Clonación instantánea QA y recuperación ante desastres
│   ├── 06_gobernanza_rbac_y_data_masking.sql    # Roles RBAC y enmascaramiento PII en Secure Views
│   └── 07a_dynamic_tables_pipeline.sql          # Pipeline declarativo con Dynamic Tables (TARGET_LAG)
└── snowpark/
    └── 07b_snowpark_python.py                   # Segmentación de clientes usando DataFrames de Snowpark
```

---

## 💡 Decisiones Técnicas Destacadas

1. **Resiliencia en Capa Bronze:** Todas las columnas del CSV crudo se ingesta inicialmente como `STRING`. Esto evita que el pipeline falle ante cambios inesperados de formato en la fuente; la validación y conversión segura se delega a `SILVER` mediante funciones `TRY_TO_NUMBER`, `TRY_TO_DECIMAL` y `TRY_TO_DATE`.
2. **Deduplicación Eficiente:** Uso de `QUALIFY ROW_NUMBER() OVER (PARTITION BY orden_id ORDER BY fecha_carga DESC) = 1` para filtrar registros duplicados en una sola pasada sin subconsultas innecesarias.
3. **Control de Gasto en Automatización:** Las `TASKS` incorporan la cláusula `WHEN SYSTEM$STREAM_HAS_DATA(...)`, garantizando que el Virtual Warehouse no se encienda ni consuma créditos si no existen registros nuevos por procesar.
4. **Seguridad Compatible con Edición Standard:** Implementación de `SECURE VIEW` combinada con `CURRENT_ROLE()` y aislamiento de roles (`USE SECONDARY ROLES NONE`) para proteger identificadores de clientes (`***-01`) frente a roles analíticos (`ROL_ANALISTA_BI`).
5. **Cómputo Push-Down con Snowpark:** Las reglas de segmentación de clientes (`VIP`, `Frecuente`, `Nuevo`) escritas en Python se traducen y ejecutan directamente dentro del motor distribuido de Snowflake sin extraer datos fuera de la nube.

---

## 🚀 Cómo Reproducir este Proyecto

1. Ejecuta los scripts de la carpeta `sql/` en orden numérico (`01` al `07a`) dentro de un **SQL Worksheet** o **Workspace** en Snowsight.
2. En el paso `02`, sube los archivos de la carpeta `data/` al Internal Stage `DB_RETAIL_PRACTICA.BRONZE.STG_RAW_FILES` desde la interfaz de Snowsight o mediante SnowSQL (`PUT file://...`).
3. Ejecuta el archivo `snowpark/07b_snowpark_python.py` dentro de un entorno Python en Snowflake conectado al warehouse `WH_PRACTICA_ETL`.
4. *(Importante)* Al finalizar las pruebas, ejecuta los comandos `SUSPEND` incluidos al final de los scripts `04` y `07a` para evitar consumo innecesario de créditos.
