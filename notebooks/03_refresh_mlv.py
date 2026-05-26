# =============================================================================
# 03_refresh_mlv.py
# Refresh de Materialized Lake Views — Silver y Gold
#
# PROPÓSITO:
#   Dispara el refresh de las MLV en orden correcto de dependencias.
#   Se ejecuta después de cada ingesta Bronze exitosa.
#
# PARÁMETROS (recibidos desde el pipeline de Data Factory):
#   capa: "silver" | "gold" | "all"
#
# ORDEN DE REFRESH:
#   Silver:
#     1. slv_maestro_productos  (sin dependencias)
#     2. slv_tiendas            (sin dependencias)
#     3. slv_ventas             (depende de 1 y 2)
#     4. slv_stock              (depende de 1 y 2)
#     5. slv_competencia        (depende de 1)
#   Gold:
#     6. gld_pricing_dataset    (depende de todas las Silver)
#
# AUTOR: ingenieria-datos | pricing-mvp
# =============================================================================

import logging

from pyspark.sql import SparkSession

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("refresh_mlv")

spark = SparkSession.builder.getOrCreate()

# Parámetro recibido desde Data Factory
# En Fabric Notebooks los parámetros del pipeline se pasan como widgets
try:
    capa = dbutils.widgets.get("capa")   # noqa: F821
except Exception:
    capa = "all"   # default cuando se ejecuta manualmente

# ── Definición de MLVs por capa en orden de dependencias ─────────────────────

SILVER_MLVS = [
    ("silver.slv_maestro_productos", "1/5 — sin dependencias"),
    ("silver.slv_tiendas",           "2/5 — sin dependencias"),
    ("silver.slv_ventas",            "3/5 — depende de maestro y tiendas"),
    ("silver.slv_stock",             "4/5 — depende de maestro y tiendas"),
    ("silver.slv_competencia",       "5/5 — depende de maestro"),
]

GOLD_MLVS = [
    ("gold.gld_pricing_dataset", "1/1 — depende de todas las Silver"),
]


def refresh_mlv(mlv_name: str, descripcion: str) -> None:
    """
    Dispara el refresh de una MLV y loggea el resultado.
    Fabric determina automáticamente si usar incremental o full refresh.
    """
    logger.info(f"  Refreshing {mlv_name} ({descripcion})...")
    try:
        spark.sql(f"REFRESH MATERIALIZED LAKE VIEW {mlv_name}")
        # Verificar que tiene datos después del refresh
        count = spark.sql(
            f"SELECT COUNT(*) as n FROM {mlv_name}"
        ).collect()[0]["n"]
        logger.info(f"  ✓ {mlv_name} — {count:,} filas")
    except Exception as e:
        logger.error(f"  ✗ {mlv_name} — ERROR: {e}")
        raise


def refresh_silver() -> None:
    logger.info("\n  Refreshing Silver MLVs...")
    for mlv, desc in SILVER_MLVS:
        refresh_mlv(mlv, desc)


def refresh_gold() -> None:
    logger.info("\n  Refreshing Gold MLVs...")
    for mlv, desc in GOLD_MLVS:
        refresh_mlv(mlv, desc)


# ── Main ──────────────────────────────────────────────────────────────────────

print(f"\n{'='*55}")
print(f"  Refresh MLV — capa: {capa}")
print(f"{'='*55}\n")

if capa in ("silver", "all"):
    refresh_silver()

if capa in ("gold", "all"):
    refresh_gold()

print(f"\n{'='*55}")
print(f"  Refresh completado: {capa}")
print(f"{'='*55}\n")
