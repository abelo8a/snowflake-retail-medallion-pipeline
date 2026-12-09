# ❄️ Snowflake End-to-End Retail Data Pipeline (Medallion Architecture)

🌐 **Language / Idioma:** [English](#-english) | [Español](#-español)

---

## 🇺🇸 English

An end-to-end Data Engineering project implemented in **Snowflake** that simulates a production Retail / E-commerce data platform: from raw structured (CSV) and semi-structured (JSON) file ingestion to incremental CDC transformations, RBAC data governance, and analytical customer segmentation using **SQL** and **Snowpark (Python)**.

### 🏗️ Project Architecture

```mermaid
flowchart LR
    subgraph Sources["📂 Source Files (Stage)"]
        CSV["ventas_dia1/2.csv"]
        JSON["eventos_web.json"]
    end

    subgraph Bronze["🥉 BRONZE Layer (Raw)"]
        RV["RAW_VENTAS"]
        RE["RAW_EVENTOS_WEB (VARIANT)"]
        STR["Stream: STR_RAW_VENTAS (CDC)"]
    end

    subgraph Silver["🥈 SILVER Layer (Clean & Typed)"]
        VL["VENTAS_LIMPIAS"]
        EL["EVENTOS_WEB_LIMPIOS"]
        DT_S["Dynamic Table: DT_VENTAS_LIMPIAS"]
    end

    subgraph Gold["🥇 GOLD Layer (Business & Analytics)"]
        VW["Secure View: VW_RESUMEN_VENTAS_CLIENTE"]
        DT_G["Dynamic Table: DT_VENTAS_POR_PRODUCTO"]
        PY["Snowpark Table: SEGMENTACION_CLIENTES_PY"]
    end

    CSV -->|COPY INTO| RV
    JSON -->|COPY INTO| RE
    RV --> STR
    STR -->|Task + MERGE| VL
    RE -->|JSON Parsing| EL
    RV -.->|Declarative| DT_S
    VL & EL -->|RBAC + Masking| VW
    DT_S -.->|Downstream| DT_G
    VL -->|Snowpark DataFrame| PY
```

### 🛠️ Tech Stack & Key Features

* **Cloud Data Warehouse:** Snowflake (SQL & Snowpark Python)
* **Architecture:** Medallion (`BRONZE`, `SILVER`, `GOLD`)
* **Data Ingestion:** Internal Stages, Custom File Formats, `COPY INTO`, and audit metadata (`METADATA$FILENAME`)
* **Semi-Structured Processing:** Native `VARIANT` data type and direct JSON path parsing
* **Incremental Transformations (CDC):** `STREAMS`, `MERGE`, conditional `TASKS` (`SYSTEM$STREAM_HAS_DATA`), and `DYNAMIC TABLES`
* **Resilience & DevOps:** `ZERO-COPY CLONING` for instant QA environments and `TIME TRAVEL` (`BEFORE STATEMENT` / `UNDROP`)
* **Governance & Security:** Role-Based Access Control (**RBAC**), principle of least privilege, and `SECURE VIEWS` with dynamic PII masking
* **Cost Optimization (FinOps):** `XSMALL` Virtual Warehouses with `AUTO_SUSPEND = 60` and proactive task suspension

### 📂 Repository Structure

```text
snowflake-retail-medallion-pipeline/
├── README.md
├── data/
│   ├── ventas_dia1.csv                          # Initial batch with intentional duplicates & nulls
│   ├── ventas_dia2.csv                          # Incremental batch with updates & new records
│   └── eventos_web.json                         # Semi-structured web clickstream events
├── sql/
│   ├── 01_setup_infraestructura_medallion.sql   # FinOps Warehouse, DB & Medallion schemas setup
│   ├── 02_bronze_stage_ingesta_copy_into.sql    # Internal Stage, File Formats & raw ingestion (CSV/JSON)
│   ├── 03_silver_limpieza_y_parseo_json.sql     # Deduplication via QUALIFY ROW_NUMBER() & safe casting
│   ├── 04_automatizacion_streams_tasks_gold.sql # Automated CDC pipeline with Streams, MERGE & Tasks
│   ├── 05_cloning_y_time_travel_recovery.sql    # Instant QA cloning & disaster recovery via Time Travel
│   ├── 06_gobernanza_rbac_y_data_masking.sql    # RBAC roles & PII data masking via Secure Views
│   └── 07a_dynamic_tables_pipeline.sql          # Declarative pipeline using Dynamic Tables (TARGET_LAG)
└── snowpark/
    └── 07b_snowpark_python.py                   # Customer segmentation using Snowpark DataFrames
```

### 💡 Key Engineering Decisions

1. **Bronze Layer Resilience:** All raw CSV columns are initially ingested as `STRING`. This prevents pipeline failures caused by unexpected upstream schema/type changes; safe validation and type casting are handled in `SILVER` via `TRY_TO_NUMBER`, `TRY_TO_DECIMAL`, and `TRY_TO_DATE`.
2. **Efficient Deduplication:** Leveraged `QUALIFY ROW_NUMBER() OVER (PARTITION BY orden_id ORDER BY fecha_carga DESC) = 1` to filter duplicate records in a single pass without nested subqueries.
3. **FinOps Compute Control:** `TASKS` include the `WHEN SYSTEM$STREAM_HAS_DATA(...)` condition, ensuring the Virtual Warehouse never spins up or consumes credits when no new records are present.
4. **Standard Edition Security:** Implemented `SECURE VIEW` combined with `CURRENT_ROLE()` and strict role isolation (`USE SECONDARY ROLES NONE`) to mask customer identifiers (`***-01`) from analytical roles (`ROL_ANALISTA_BI`).
5. **Push-Down Compute with Snowpark:** Customer segmentation rules (`VIP`, `Frecuente`, `Nuevo`) written in Python execute directly inside Snowflake's distributed engine without moving data outside the cloud.

### 🚀 How to Reproduce

1. Run the SQL scripts inside `sql/` sequentially (`01` through `07a`) in a Snowsight **SQL Worksheet** or **Workspace**.
2. During step `02`, upload the files from `data/` into the Internal Stage `DB_RETAIL_PRACTICA.BRONZE.STG_RAW_FILES` via Snowsight UI or SnowSQL (`PUT file://...`).
3. Run `snowpark/07b_snowpark_python.py` inside a Snowflake Python environment connected to `WH_PRACTICA_ETL`.
4. *(Important)* Once finished, run the `SUSPEND` statements at the end of scripts `04` and `07a` to avoid unnecessary credit consumption.

---

## 🇲🇽 Español

Proyecto práctico de Ingeniería de Datos implementado en **Snowflake** que simula el flujo productivo de una plataforma de Retail / E-commerce: desde la ingesta de archivos crudos estructurados (CSV) y semi-estructurados (JSON), hasta su transformación incremental, gobernanza de seguridad y segmentación analítica mediante **SQL** y **Snowpark (Python)**.

### 🏗️ Arquitectura del Proyecto

*(Ver diagrama interactivo arriba en la sección [Project Architecture](#%EF%B8%8F-project-architecture))*

### 🛠️ Stack Tecnológico y Características Aplicadas

* **Cloud Data Warehouse:** Snowflake (SQL & Snowpark Python)
* **Arquitectura:** Medallion (`BRONZE`, `SILVER`, `GOLD`)
* **Ingesta de Datos:** Internal Stages, Custom File Formats, `COPY INTO` y metadatos de auditoría (`METADATA$FILENAME`)
* **Procesamiento Semi-estructurado:** Tipo de dato nativo `VARIANT` y parseo directo de JSON
* **Transformación e Incrementalidad (CDC):** `STREAMS`, `MERGE`, `TASKS` condicionales (`SYSTEM$STREAM_HAS_DATA`) y `DYNAMIC TABLES`
* **Resiliencia y DevOps:** `ZERO-COPY CLONING` para ambientes QA y `TIME TRAVEL` (`BEFORE STATEMENT` / `UNDROP`)
* **Gobernanza y Seguridad:** Control de acceso basado en roles (**RBAC**), principio de mínimo privilegio y vistas seguras (`SECURE VIEW`) con enmascaramiento dinámico de datos sensibles (PII)
* **Optimización de Costos (FinOps):** Virtual Warehouses `XSMALL` con `AUTO_SUSPEND = 60` y suspensión preventiva de tareas

### 💡 Decisiones Técnicas Destacadas

1. **Resiliencia en Capa Bronze:** Todas las columnas del CSV crudo se ingesta inicialmente como `STRING`. Esto evita que el pipeline falle ante cambios inesperados de formato en la fuente; la validación y conversión segura se delega a `SILVER` mediante funciones `TRY_TO_NUMBER`, `TRY_TO_DECIMAL` y `TRY_TO_DATE`.
2. **Deduplicación Eficiente:** Uso de `QUALIFY ROW_NUMBER() OVER (PARTITION BY orden_id ORDER BY fecha_carga DESC) = 1` para filtrar registros duplicados en una sola pasada sin subconsultas innecesarias.
3. **Control de Gasto en Automatización:** Las `TASKS` incorporan la cláusula `WHEN SYSTEM$STREAM_HAS_DATA(...)`, garantizando que el Virtual Warehouse no se encienda ni consuma créditos si no existen registros nuevos por procesar.
4. **Seguridad Compatible con Edición Standard:** Implementación de `SECURE VIEW` combinada con `CURRENT_ROLE()` y aislamiento de roles (`USE SECONDARY ROLES NONE`) para proteger identificadores de clientes (`***-01`) frente a roles analíticos (`ROL_ANALISTA_BI`).
5. **Cómputo Push-Down con Snowpark:** Las reglas de segmentación de clientes (`VIP`, `Frecuente`, `Nuevo`) escritas en Python se traducen y ejecutan directamente dentro del motor distribuido de Snowflake sin extraer datos fuera de la nube.

### 🚀 Cómo Reproducir este Proyecto

1. Ejecuta los scripts de la carpeta `sql/` en orden numérico (`01` al `07a`) dentro de un **SQL Worksheet** o **Workspace** en Snowsight.
2. En el paso `02`, sube los archivos de la carpeta `data/` al Internal Stage `DB_RETAIL_PRACTICA.BRONZE.STG_RAW_FILES` desde la interfaz de Snowsight o mediante SnowSQL (`PUT file://...`).
3. Ejecuta el archivo `snowpark/07b_snowpark_python.py` dentro de un entorno Python en Snowflake conectado al warehouse `WH_PRACTICA_ETL`.
4. *(Importante)* Al finalizar las pruebas, ejecuta los comandos `SUSPEND` incluidos al final de los scripts `04` y `07a` para evitar consumo innecesario de créditos.
