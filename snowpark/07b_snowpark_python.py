import snowflake.snowpark as snowpark
from snowflake.snowpark.functions import col, sum as sum_, count, when, lit

def main(session: snowpark.Session):
    # 1. Leer la tabla limpia de SILVER como un DataFrame de Snowpark (no descarga datos a tu PC)
    df_ventas = session.table("DB_RETAIL_PRACTICA.SILVER.VENTAS_LIMPIAS")
    
    # 2. Aplicar reglas de negocio y segmentación de clientes en Python
    df_segmentado = (
        df_ventas
        .group_by("CLIENTE_ID")
        .agg(
            count("ORDEN_ID").alias("TOTAL_ORDENES"),
            sum_("TOTAL_VENTA").alias("GASTO_TOTAL")
        )
        .with_column(
            "SEGMENTO_CLIENTE",
            when(col("GASTO_TOTAL") >= 1000, lit("VIP"))
            .when(col("GASTO_TOTAL") >= 200, lit("Frecuente"))
            .otherwise(lit("Nuevo"))
        )
        .sort(col("GASTO_TOTAL").desc())
    )
    
    # 3. Guardar el resultado como una tabla física en la capa GOLD
    df_segmentado.write.mode("overwrite").save_as_table("DB_RETAIL_PRACTICA.GOLD.SEGMENTACION_CLIENTES_PY")
    
    # 4. Retornar el DataFrame para visualizarlo en la consola de Snowsight
    return df_segmentado

# --- Agrega esto al final de tu archivo 07b_snowpark_python.py ---
from snowflake.snowpark.context import get_active_session

session = get_active_session()
resultado = main(session)
resultado.show()
