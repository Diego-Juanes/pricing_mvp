# =============================================================================
# 00_init_bronze_delta.py
# Notebook de inicialización — Bronze Parquet → Delta tables en Fabric Lakehouse
#
# PROPÓSITO:
#   Convierte los archivos Parquet generados localmente (simulate_bronze.py)
#   en tablas Delta registradas en el esquema Bronze del Lakehouse de Fabric.
#   A partir de este punto, las MLV Silver pueden leer desde bronze.*
#
# CUÁNDO EJECUTAR:
#   - Una sola vez al arrancar el proyecto en Fabric (setup inicial)
#   - Cuando se regeneran los datos simulados con un nuevo seed
#   - En producción este notebook NO se usa: Data Factory escribe
#     directamente como Delta. Este notebook es solo para el entorno simulado.
#
# CÓMO EJECUTAR EN FABRIC:
#   1. Subir la carpeta data/bronze/ al Files section del Lakehouse
#   2. Abrir este archivo como Notebook en Fabric (o pegarlo en celdas)
#   3. Adjuntar el Lakehouse pricing_dev al Notebook
#   4. Ejecutar todas las celdas en orden
#
# ESTRUCTURA DEL LAKEHOUSE RESULTANTE:
#   bronze/
#     ├── brz_tiendas              ← tabla de referencia (estática)
#     ├── brz_maestro_productos    ← carga inicial + delta diario
#     ├── brz_ventas               ← append diario (particionado por fecha)
#     ├── brz_stock                ← append diario (particionado por fecha)
#     └── brz_competencia          ← append semanal (particionado por fecha)
#
# AUTOR: ingenieria-datos | pricing-mvp
# =============================================================================

# ── Celda 1: Imports y configuración ─────────────────────────────────────────

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()

# En Fabric el Lakehouse se monta automáticamente en /lakehouse/default/
# Files subidos al Lakehouse aparecen en /lakehouse/default/Files/
LAKEHOUSE_FILES = "/lakehouse/default/Files"
LAKEHOUSE_TABLES = "bronze"  # esquema destino

# Path donde se subieron los Parquet (relativo a Files del Lakehouse)
BRONZE_FILES_PATH = f"{LAKEHOUSE_FILES}/bronze"

print(f"Lakehouse Files  : {LAKEHOUSE_FILES}")
print(f"Bronze files path: {BRONZE_FILES_PATH}")
print(f"Esquema destino  : {LAKEHOUSE_TABLES}")


# ── Celda 2: Función auxiliar de inicialización ───────────────────────────────

def init_delta_table(
    entidad: str,
    partition_col: str = None,
    cdf: bool = True,
    mode: str = "overwrite"
) -> None:
    """
    Lee el Parquet de Bronze y lo registra como tabla Delta en el Lakehouse.

    Args:
        entidad      : nombre de la tabla (ej: "brz_ventas")
        partition_col: columna de partición (None para tablas estáticas)
        cdf          : habilitar Change Data Feed para incremental refresh
        mode         : "overwrite" para init, "append" para cargas posteriores
    """
    parquet_path = f"{BRONZE_FILES_PATH}/{entidad}/{entidad}.parquet"
    table_name   = f"{LAKEHOUSE_TABLES}.{entidad}"

    print(f"\n{'─'*55}")
    print(f"  Inicializando {table_name}")
    print(f"  Fuente : {parquet_path}")
    print(f"  Modo   : {mode} | Partición: {partition_col or 'ninguna'} | CDF: {cdf}")

    # Leer Parquet
    df = spark.read.parquet(parquet_path)
    print(f"  Filas  : {df.count():,} | Columnas: {len(df.columns)}")

    # Escribir como Delta
    writer = df.write.format("delta").mode(mode)

    if partition_col and partition_col in df.columns:
        writer = writer.partitionBy(partition_col)

    writer.saveAsTable(table_name)

    # Habilitar CDF para optimal refresh de las MLV Silver
    if cdf:
        spark.sql(f"""
            ALTER TABLE {table_name}
            SET TBLPROPERTIES (delta.enableChangeDataFeed = true)
        """)

    # Verificación
    count = spark.sql(f"SELECT COUNT(*) as n FROM {table_name}").collect()[0]["n"]
    print(f"  ✓ {table_name} registrada correctamente ({count:,} filas)")


# ── Celda 3: Crear esquema Bronze si no existe ────────────────────────────────

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {LAKEHOUSE_TABLES}")
print(f"Esquema '{LAKEHOUSE_TABLES}' listo.")


# ── Celda 4: brz_tiendas ──────────────────────────────────────────────────────
# Tabla de referencia estática. Sin partición.
# En producción se carga manualmente y se actualiza solo cuando hay nuevas tiendas.
# ON MISMATCH FAIL en la MLV Silver → esta tabla no puede tener errores.

init_delta_table(
    entidad="brz_tiendas",
    partition_col=None,   # estática, no se particiona
    cdf=True,
    mode="overwrite"
)

# Validación crítica: verificar que el mapeo SAP/Oracle es consistente
print("\n  Validación de mapeo SAP ↔ Oracle:")
spark.sql("""
    SELECT id_tienda, id_tienda_sap, id_tienda_oracle, nombre_tienda, region
    FROM bronze.brz_tiendas
    ORDER BY id_tienda
""").show(truncate=False)


# ── Celda 5: brz_maestro_productos ───────────────────────────────────────────
# Carga inicial. En producción llega delta diario desde SAP BW via ODP.
# Sin partición (pocos registros, tabla de dimensión).

init_delta_table(
    entidad="brz_maestro_productos",
    partition_col=None,
    cdf=True,
    mode="overwrite"
)


# ── Celda 6: brz_ventas ───────────────────────────────────────────────────────
# Tabla más grande del proyecto. Particionada por fecha para optimizar
# queries por rango temporal (que es el acceso más común del modelo y Power BI).
#
# NOTA: el campo 'fecha' en Bronze viene como STRING "YYYYMMDD" (formato SAP).
# La partición se hace sobre el campo raw — la conversión a DATE ocurre en Silver.
# Para particionar correctamente, derivamos una columna de partición.

df_ventas = spark.read.parquet(
    f"{BRONZE_FILES_PATH}/brz_ventas/brz_ventas.parquet"
)

# Derivar columna de partición como DATE desde el STRING SAP "YYYYMMDD"
df_ventas = df_ventas.withColumn(
    "_partition_fecha",
    F.to_date(F.col("fecha"), "yyyyMMdd")
)

(
    df_ventas.write
    .format("delta")
    .mode("overwrite")
    .partitionBy("_partition_fecha")
    .saveAsTable("bronze.brz_ventas")
)

spark.sql("""
    ALTER TABLE bronze.brz_ventas
    SET TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")

count = spark.sql("SELECT COUNT(*) as n FROM bronze.brz_ventas").collect()[0]["n"]
print(f"\n  ✓ bronze.brz_ventas registrada ({count:,} filas, particionada por _partition_fecha)")


# ── Celda 7: brz_stock ───────────────────────────────────────────────────────
# Snapshot EOD desde Oracle. Particionado por fecha.
# El campo 'fecha' en Bronze viene como STRING "YYYY-MM-DD" (formato Oracle).

df_stock = spark.read.parquet(
    f"{BRONZE_FILES_PATH}/brz_stock/brz_stock.parquet"
)

df_stock = df_stock.withColumn(
    "_partition_fecha",
    F.to_date(F.col("fecha"), "yyyy-MM-dd")
)

(
    df_stock.write
    .format("delta")
    .mode("overwrite")
    .partitionBy("_partition_fecha")
    .saveAsTable("bronze.brz_stock")
)

spark.sql("""
    ALTER TABLE bronze.brz_stock
    SET TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")

count = spark.sql("SELECT COUNT(*) as n FROM bronze.brz_stock").collect()[0]["n"]
print(f"\n  ✓ bronze.brz_stock registrada ({count:,} filas, particionada por _partition_fecha)")


# ── Celda 8: brz_competencia ─────────────────────────────────────────────────
# Relevamiento semanal desde fuente externa / carga manual.
# Particionado por fecha.

init_delta_table(
    entidad="brz_competencia",
    partition_col="fecha",
    cdf=True,
    mode="overwrite"
)


# ── Celda 9: Verificación final ───────────────────────────────────────────────

print("\n" + "="*55)
print("  VERIFICACIÓN FINAL — Tablas Bronze registradas")
print("="*55)

spark.sql("SHOW TABLES IN bronze").show(truncate=False)

print("\n  Recuentos por tabla:")
tablas = [
    "brz_tiendas",
    "brz_maestro_productos",
    "brz_ventas",
    "brz_stock",
    "brz_competencia"
]

for tabla in tablas:
    count = spark.sql(f"SELECT COUNT(*) as n FROM bronze.{tabla}").collect()[0]["n"]
    print(f"    bronze.{tabla:<30} {count:>8,} filas")

print("\n  CDF habilitado en todas las tablas Bronze.")
print("  Siguiente paso: ejecutar silver/00_deploy_silver.sql")
print("="*55)
