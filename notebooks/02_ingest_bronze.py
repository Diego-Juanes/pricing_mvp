# =============================================================================
# 02_ingest_bronze.py
# Pipeline de ingesta incremental al Lakehouse Bronze
#
# PROPÓSITO:
#   Orquesta la ingesta incremental de las 4 entidades desde las fuentes
#   (SAP BW y Oracle) hacia el Lakehouse Bronze.
#
#   Está diseñado para ser agnóstico al conector SAP. La función
#   `extract_from_source()` es el único placeholder que cambia
#   cuando se confirme el conector (SAP BW OpenHub, SAP CDC, SAP Table).
#   Todo lo demás — watermark, escritura Delta, DQ checks, logging — es fijo.
#
# ARQUITECTURA:
#   1. Leer watermark → saber desde qué fecha extraer
#   2. Extraer desde fuente (placeholder → reemplazar con conector real)
#   3. DQ checks básicos antes de escribir
#   4. Append incremental a tabla Delta Bronze
#   5. Actualizar watermark → registrar éxito o fallo
#
# MODO SIMULADO (mientras no hay acceso a SAP/Oracle):
#   Lee desde los Parquet locales generados por generate_bronze.py,
#   filtrados por el rango de fechas del watermark.
#   Para activar modo real: cambiar MODO_SIMULADO = False
#   y completar la función extract_from_source() con el conector elegido.
#
# AUTOR: ingenieria-datos | pricing-mvp
# =============================================================================

import logging
import sys
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# Importar módulos del proyecto
sys.path.insert(0, "/lakehouse/default/Files/src")
from watermark_manager import WatermarkManager  # mismo directorio en Fabric

from config import IDS_PRODUCTO, TIENDAS

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("ingest_bronze")

spark = SparkSession.builder.getOrCreate()

# ── Configuración ─────────────────────────────────────────────────────────────

MODO_SIMULADO    = True   # False cuando haya acceso real a SAP/Oracle
LAKEHOUSE_FILES  = "/lakehouse/default/Files"
BRONZE_SCHEMA    = "bronze"

# IDs de producto y tienda del scope (del config)
SCOPE_PRODUCTOS  = IDS_PRODUCTO
SCOPE_TIENDAS_SAP    = [t["id_sap"]    for t in TIENDAS]
SCOPE_TIENDAS_ORACLE = [t["id_oracle"] for t in TIENDAS]


# ── Funciones de extracción (placeholder para conector real) ──────────────────

def extract_ventas_simulado(desde: date, hasta: date) -> DataFrame:
    """
    MODO SIMULADO: lee ventas desde Parquet local filtrado por rango de fechas.
    Simula exactamente lo que haría el conector SAP BW OpenHub / SAP CDC.
    """
    df = spark.read.parquet(
        f"{LAKEHOUSE_FILES}/bronze/brz_ventas/brz_ventas.parquet"
    )
    return df.filter(
        (F.to_date(F.col("fecha"), "yyyyMMdd") >= desde) &
        (F.to_date(F.col("fecha"), "yyyyMMdd") <= hasta) &
        (F.col("id_producto").isin(SCOPE_PRODUCTOS)) &
        (F.col("id_tienda").isin(SCOPE_TIENDAS_SAP))
    )


def extract_ventas_real(desde: date, hasta: date) -> DataFrame:
    """
    MODO REAL: extracción incremental desde SAP BW.
    ─────────────────────────────────────────────────────────────────────────
    PLACEHOLDER — completar cuando se confirme el conector SAP.

    OPCIÓN A — SAP BW OpenHub (recomendada si hay OpenHub Destinations):
        linked_service = spark.read.format("SapBwOpenHub") \
            .option("connectionString", dbutils.secrets.get("kv-pricing", "sap-bw-conn")) \
            .option("openHubDestination", "ZPRC_VENTAS_OH") \
            .option("excludeLastRequest", "true") \
            .load()

    OPCIÓN B — SAP CDC via ADF (si ODP está habilitado en BW):
        Se configura en el pipeline de ADF y escribe directamente al Lakehouse.
        En ese caso este notebook NO hace la extracción — ADF la maneja.
        Este notebook solo hace el DQ check y el watermark update.

    OPCIÓN C — SAP Table connector (batch, sin incremental nativo):
        df = spark.read.format("SapTable") \
            .option("connectionString", dbutils.secrets.get("kv-pricing", "sap-conn")) \
            .option("tableName", "VBRP") \
            .option("whereClause", f"FKDAT >= '{desde.strftime('%Y%m%d')}'") \
            .load()
    ─────────────────────────────────────────────────────────────────────────
    """
    raise NotImplementedError(
        "Conector SAP BW no configurado. "
        "Confirmar opción (OpenHub / SAP CDC / SAP Table) con IT del cliente. "
        "Ver comentarios en esta función para las tres alternativas."
    )


def extract_stock_simulado(desde: date, hasta: date) -> DataFrame:
    """MODO SIMULADO: lee stock desde Parquet local."""
    df = spark.read.parquet(
        f"{LAKEHOUSE_FILES}/bronze/brz_stock/brz_stock.parquet"
    )
    return df.filter(
        (F.to_date(F.col("fecha"), "yyyy-MM-dd") >= desde) &
        (F.to_date(F.col("fecha"), "yyyy-MM-dd") <= hasta) &
        (F.col("id_producto").isin(SCOPE_PRODUCTOS)) &
        (F.col("id_tienda").isin(SCOPE_TIENDAS_ORACLE))
    )


def extract_stock_real(desde: date, hasta: date) -> DataFrame:
    """
    MODO REAL: extracción incremental desde Oracle.
    ─────────────────────────────────────────────────────────────────────────
    PLACEHOLDER — completar cuando se confirme conectividad con Oracle.

    Oracle via JDBC (On-premises Data Gateway requerido):
        df = spark.read.format("jdbc") \
            .option("url", dbutils.secrets.get("kv-pricing", "oracle-jdbc-url")) \
            .option("dbtable", f"WH.STOCK_EOD") \
            .option("user", dbutils.secrets.get("kv-pricing", "oracle-user")) \
            .option("password", dbutils.secrets.get("kv-pricing", "oracle-pass")) \
            .option("driver", "oracle.jdbc.OracleDriver") \
            .option("pushDownPredicate", "true") \
            .load() \
            .filter(
                (F.col("FECHA") >= desde.strftime("%Y-%m-%d")) &
                (F.col("ID_TIENDA").isin(SCOPE_TIENDAS_ORACLE))
            )
    ─────────────────────────────────────────────────────────────────────────
    """
    raise NotImplementedError(
        "Conector Oracle no configurado. "
        "Confirmar conectividad (JDBC / On-premises Gateway) con IT del cliente."
    )


# ── DQ checks previos a escritura ─────────────────────────────────────────────

def dq_check_ventas(df: DataFrame) -> tuple[DataFrame, int]:
    """
    DQ checks mínimos antes de escribir ventas a Bronze.
    Bronze acepta casi todo — solo rechaza registros completamente inútiles.
    Los checks más estrictos están en las MLV Silver.

    Returns:
        (df_limpio, n_rechazados)
    """
    total = df.count()

    df_ok = df.filter(
        F.col("id_ticket").isNotNull()    &
        (F.trim(F.col("id_ticket")) != "") &
        F.col("id_producto").isNotNull()  &
        F.col("fecha").isNotNull()        &
        (F.trim(F.col("fecha")) != "")
    )

    rechazados = total - df_ok.count()
    if rechazados > 0:
        logger.warning(f"[brz_ventas] DQ: {rechazados:,} registros rechazados (nulos críticos)")

    return df_ok, rechazados


def dq_check_stock(df: DataFrame) -> tuple[DataFrame, int]:
    """DQ checks mínimos para stock."""
    total = df.count()

    df_ok = df.filter(
        F.col("id_tienda").isNotNull()   &
        F.col("id_producto").isNotNull() &
        F.col("fecha").isNotNull()       &
        (F.trim(F.col("fecha")) != "")
    )

    rechazados = total - df_ok.count()
    if rechazados > 0:
        logger.warning(f"[brz_stock] DQ: {rechazados:,} registros rechazados")

    return df_ok, rechazados


# ── Escritura incremental a Bronze ────────────────────────────────────────────

def append_to_bronze(
    df: DataFrame,
    entidad: str,
    partition_col: str = None
) -> int:
    """
    Append incremental a tabla Delta Bronze.
    Siempre append — Bronze nunca sobreescribe registros existentes.

    Args:
        df           : DataFrame a escribir
        entidad      : nombre de la tabla (ej: "brz_ventas")
        partition_col: columna de partición derivada si aplica

    Returns:
        int: cantidad de filas escritas
    """
    filas = df.count()

    if filas == 0:
        logger.info(f"[{entidad}] Sin datos nuevos para este período. Skip.")
        return 0

    table_name = f"{BRONZE_SCHEMA}.{entidad}"
    writer = df.write.format("delta").mode("append")

    if partition_col and partition_col in df.columns:
        writer = writer.partitionBy(partition_col)

    writer.saveAsTable(table_name)
    logger.info(f"[{entidad}] {filas:,} filas escritas → {table_name}")
    return filas


# ── Pipeline por entidad ──────────────────────────────────────────────────────

def run_ventas(wm: WatermarkManager, hasta: date) -> None:
    pipeline_id = "ingest_ventas_sap"
    entidad     = "brz_ventas"

    try:
        desde = wm.get(pipeline_id)
        logger.info(f"[{pipeline_id}] Extrayendo {desde} → {hasta}")
        wm.start(pipeline_id, entidad)

        # Extracción
        if MODO_SIMULADO:
            df_raw = extract_ventas_simulado(desde, hasta)
        else:
            df_raw = extract_ventas_real(desde, hasta)

        # Agregar columna de partición (fecha parseada desde STRING SAP)
        df_raw = df_raw.withColumn(
            "_partition_fecha",
            F.to_date(F.col("fecha"), "yyyyMMdd")
        )

        # DQ
        df_ok, rechazados = dq_check_ventas(df_raw)

        # Escribir
        filas = append_to_bronze(df_ok, entidad, "_partition_fecha")

        # Alertar si DQ rechazó más del 5%
        total = filas + rechazados
        if total > 0 and rechazados / total > 0.05:
            logger.error(
                f"[{pipeline_id}] ALERTA: tasa de rechazo DQ alta: "
                f"{rechazados/total:.1%} ({rechazados:,}/{total:,})"
            )

        wm.set(pipeline_id, entidad, hasta, filas)

    except NotImplementedError as e:
        logger.warning(f"[{pipeline_id}] Modo real no configurado: {e}")
        wm.fail(pipeline_id, entidad, str(e))
        raise
    except Exception as e:
        logger.error(f"[{pipeline_id}] Error: {e}")
        wm.fail(pipeline_id, entidad, str(e))
        raise


def run_stock(wm: WatermarkManager, hasta: date) -> None:
    pipeline_id = "ingest_stock_oracle"
    entidad     = "brz_stock"

    try:
        desde = wm.get(pipeline_id)
        logger.info(f"[{pipeline_id}] Extrayendo {desde} → {hasta}")
        wm.start(pipeline_id, entidad)

        if MODO_SIMULADO:
            df_raw = extract_stock_simulado(desde, hasta)
        else:
            df_raw = extract_stock_real(desde, hasta)

        df_raw = df_raw.withColumn(
            "_partition_fecha",
            F.to_date(F.col("fecha"), "yyyy-MM-dd")
        )

        df_ok, rechazados = dq_check_stock(df_raw)
        filas = append_to_bronze(df_ok, entidad, "_partition_fecha")
        wm.set(pipeline_id, entidad, hasta, filas)

    except NotImplementedError as e:
        logger.warning(f"[{pipeline_id}] Modo real no configurado: {e}")
        wm.fail(pipeline_id, entidad, str(e))
        raise
    except Exception as e:
        logger.error(f"[{pipeline_id}] Error: {e}")
        wm.fail(pipeline_id, entidad, str(e))
        raise


# ── Orquestador principal ─────────────────────────────────────────────────────

def main():
    hasta = date.today() - timedelta(days=1)  # siempre hasta ayer (datos cerrados)
    wm    = WatermarkManager(spark)

    modo_str = "SIMULADO" if MODO_SIMULADO else "REAL"
    print(f"\n{'='*55}")
    print("  Ingesta incremental Bronze — MVP Smart Pricing")
    print(f"  Modo    : {modo_str}")
    print(f"  Hasta   : {hasta}")
    print(f"  Scope   : {len(SCOPE_PRODUCTOS)} productos | {len(TIENDAS)} tiendas")
    print(f"{'='*55}\n")

    # Ventas (SAP BW)
    try:
        run_ventas(wm, hasta)
    except NotImplementedError:
        print("  [ventas] Conector SAP pendiente de configuración.")
    except Exception as e:
        print(f"  [ventas] FALLO: {e}")

    # Stock (Oracle)
    try:
        run_stock(wm, hasta)
    except NotImplementedError:
        print("  [stock] Conector Oracle pendiente de configuración.")
    except Exception as e:
        print(f"  [stock] FALLO: {e}")

    # Estado final del watermark
    print(f"\n{'─'*55}")
    print("  Estado del watermark:")
    wm.status()
    print(f"{'='*55}\n")


if __name__ == "__main__":
    main()
