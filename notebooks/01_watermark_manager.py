# =============================================================================
# 01_watermark_manager.py
# Gestión de watermark para ingesta incremental al Lakehouse Bronze
#
# PROPÓSITO:
#   Mantiene una tabla Delta de control (control._watermark) que registra
#   la última fecha/timestamp procesada por cada pipeline de ingesta.
#   Esto permite que cada pipeline sepa desde dónde tiene que extraer
#   en su próxima ejecución, sin importar el conector SAP que se use.
#
# TABLA control._watermark:
#   pipeline_id     STRING    identificador único del pipeline
#   entidad         STRING    nombre de la tabla destino en Bronze
#   ultimo_proceso  TIMESTAMP última ejecución exitosa
#   ultima_fecha    DATE      última fecha de dato procesado
#   filas_ultima_carga LONG   filas cargadas en la última ejecución
#   estado          STRING    SUCCESS | RUNNING | FAILED
#   detalle         STRING    mensaje de error si estado = FAILED
#
# USO:
#   from watermark_manager import WatermarkManager
#   wm = WatermarkManager(spark)
#   desde = wm.get("ingest_ventas_sap")       # obtener watermark
#   wm.set("ingest_ventas_sap", fecha, filas)  # actualizar tras carga exitosa
#   wm.fail("ingest_ventas_sap", "error msg")  # registrar fallo
#
# AUTOR: ingenieria-datos | pricing-mvp
# =============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField,
    StringType, TimestampType, DateType, LongType
)
from datetime import datetime, date, timezone
import logging

logger = logging.getLogger("watermark_manager")


# ── Schema de la tabla de control ────────────────────────────────────────────

WATERMARK_SCHEMA = StructType([
    StructField("pipeline_id",        StringType(),    False),
    StructField("entidad",            StringType(),    False),
    StructField("ultimo_proceso",     TimestampType(), True),
    StructField("ultima_fecha",       DateType(),      True),
    StructField("filas_ultima_carga", LongType(),      True),
    StructField("estado",             StringType(),    False),
    StructField("detalle",            StringType(),    True),
])

WATERMARK_TABLE  = "control._watermark"
WATERMARK_PATH   = "/lakehouse/default/Tables/bronze/_watermark"

# Fecha desde la que arranca si no hay watermark previo (24 meses atrás)
DEFAULT_START_DATE = date(2023, 1, 1)


class WatermarkManager:
    """
    Gestiona el watermark de ingesta incremental en la tabla control._watermark.
    Todos los pipelines de ingesta usan esta clase para saber desde
    dónde extraer y para registrar el resultado de cada ejecución.
    """

    def __init__(self, spark: SparkSession):
        self.spark = spark
        self._ensure_table()

    def _ensure_table(self) -> None:
        """Crea la tabla de watermark si no existe."""
        self.spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {WATERMARK_TABLE} (
                pipeline_id        STRING    NOT NULL,
                entidad            STRING    NOT NULL,
                ultimo_proceso     TIMESTAMP,
                ultima_fecha       DATE,
                filas_ultima_carga LONG,
                estado             STRING    NOT NULL,
                detalle            STRING
            )
            USING DELTA
            TBLPROPERTIES (
                'delta.enableChangeDataFeed' = 'false',
                'pricing_mvp.descripcion'    = 'Tabla de control de watermark para ingesta incremental'
            )
        """)
        logger.info(f"Tabla de watermark lista: {WATERMARK_TABLE}")

    def get(self, pipeline_id: str) -> date:
        """
        Retorna la última fecha procesada para el pipeline dado.
        Si no hay registro previo, retorna DEFAULT_START_DATE.

        Args:
            pipeline_id: identificador del pipeline (ej: "ingest_ventas_sap")

        Returns:
            date: fecha desde la que debe arrancar la próxima extracción
        """
        rows = self.spark.sql(f"""
            SELECT ultima_fecha
            FROM {WATERMARK_TABLE}
            WHERE pipeline_id = '{pipeline_id}'
              AND estado = 'SUCCESS'
            ORDER BY ultimo_proceso DESC
            LIMIT 1
        """).collect()

        if not rows or rows[0]["ultima_fecha"] is None:
            logger.info(
                f"[{pipeline_id}] Sin watermark previo. "
                f"Arrancando desde {DEFAULT_START_DATE}"
            )
            return DEFAULT_START_DATE

        wm = rows[0]["ultima_fecha"]
        logger.info(f"[{pipeline_id}] Watermark encontrado: {wm}")
        return wm

    def start(self, pipeline_id: str, entidad: str) -> None:
        """
        Registra el inicio de una ejecución del pipeline.
        Permite detectar pipelines colgados si estado queda en RUNNING.

        Args:
            pipeline_id: identificador del pipeline
            entidad    : nombre de la tabla Bronze destino
        """
        now = datetime.now(timezone.utc)

        # Upsert: si ya existe el pipeline_id lo actualiza, si no lo inserta
        self.spark.sql(f"""
            MERGE INTO {WATERMARK_TABLE} AS target
            USING (
                SELECT
                    '{pipeline_id}'  AS pipeline_id,
                    '{entidad}'      AS entidad,
                    TIMESTAMP('{now.strftime("%Y-%m-%d %H:%M:%S")}') AS ultimo_proceso,
                    NULL             AS ultima_fecha,
                    NULL             AS filas_ultima_carga,
                    'RUNNING'        AS estado,
                    NULL             AS detalle
            ) AS source
            ON target.pipeline_id = source.pipeline_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
        logger.info(f"[{pipeline_id}] Estado: RUNNING")

    def set(
        self,
        pipeline_id: str,
        entidad: str,
        ultima_fecha: date,
        filas: int
    ) -> None:
        """
        Registra una ejecución exitosa y actualiza el watermark.

        Args:
            pipeline_id : identificador del pipeline
            entidad     : nombre de la tabla Bronze destino
            ultima_fecha: fecha más reciente procesada en esta ejecución
            filas       : cantidad de filas cargadas
        """
        now = datetime.now(timezone.utc)

        self.spark.sql(f"""
            MERGE INTO {WATERMARK_TABLE} AS target
            USING (
                SELECT
                    '{pipeline_id}'                                        AS pipeline_id,
                    '{entidad}'                                            AS entidad,
                    TIMESTAMP('{now.strftime("%Y-%m-%d %H:%M:%S")}')      AS ultimo_proceso,
                    DATE('{ultima_fecha}')                                 AS ultima_fecha,
                    {filas}L                                               AS filas_ultima_carga,
                    'SUCCESS'                                              AS estado,
                    NULL                                                   AS detalle
            ) AS source
            ON target.pipeline_id = source.pipeline_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
        logger.info(
            f"[{pipeline_id}] Estado: SUCCESS | "
            f"ultima_fecha: {ultima_fecha} | filas: {filas:,}"
        )

    def fail(self, pipeline_id: str, entidad: str, error: str) -> None:
        """
        Registra una ejecución fallida. El watermark NO se actualiza,
        la próxima ejecución reintentará desde el mismo punto.

        Args:
            pipeline_id: identificador del pipeline
            entidad    : nombre de la tabla Bronze destino
            error      : mensaje de error
        """
        now = datetime.now(timezone.utc)

        self.spark.sql(f"""
            MERGE INTO {WATERMARK_TABLE} AS target
            USING (
                SELECT
                    '{pipeline_id}'                                    AS pipeline_id,
                    '{entidad}'                                        AS entidad,
                    TIMESTAMP('{now.strftime("%Y-%m-%d %H:%M:%S")}')  AS ultimo_proceso,
                    NULL                                               AS ultima_fecha,
                    NULL                                               AS filas_ultima_carga,
                    'FAILED'                                           AS estado,
                    '{error[:500]}'                                    AS detalle
            ) AS source
            ON target.pipeline_id = source.pipeline_id
            WHEN MATCHED THEN UPDATE SET
                ultimo_proceso     = source.ultimo_proceso,
                estado             = source.estado,
                detalle            = source.detalle
            WHEN NOT MATCHED THEN INSERT *
        """)
        logger.warning(f"[{pipeline_id}] Estado: FAILED | Error: {error[:200]}")

    def status(self) -> None:
        """Muestra el estado actual de todos los pipelines. Útil para debugging."""
        self.spark.sql(f"""
            SELECT
                pipeline_id,
                entidad,
                ultima_fecha,
                filas_ultima_carga,
                estado,
                ultimo_proceso,
                detalle
            FROM {WATERMARK_TABLE}
            ORDER BY pipeline_id
        """).show(truncate=False)
