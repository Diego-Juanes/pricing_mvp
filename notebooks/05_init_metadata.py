# =============================================================================
# 00_init_metadata.py
# Inicialización del metastore en el Lakehouse
#
# PROPÓSITO:
#   Crea y pobla las tres tablas de metadatos que gobiernan todo el proyecto:
#
#   control._meta_entidades  → una fila por tabla (qué existe, dónde, cómo)
#   control._meta_columnas   → una fila por columna (tipos, mappings, PKs, FKs)
#   control._meta_dq_rules   → una fila por regla DQ (constraints de las MLV)
#
# FILOSOFÍA (basada en "Building Medallion Architectures", Strengholt):
#   En lugar de un notebook por entidad, tenemos UN generador que lee estos
#   metadatos y produce los SQL de las MLV automáticamente.
#   Agregar una entidad = insertar filas en estas tablas + correr el generador.
#   Cambiar una regla DQ = actualizar una fila + correr el generador.
#   Nunca hay que tocar el código del generador.
#
# DIFERENCIA CON EL LIBRO:
#   El libro usa Azure SQL como metastore.
#   Acá usamos el mismo Lakehouse (Delta tables en control._meta_*).
#   Más simple, sin dependencias externas, todo en un solo lugar.
#
# CUÁNDO EJECUTAR:
#   Una sola vez al setup inicial. Para actualizar metadatos,
#   modificar las secciones de datos y re-ejecutar (es idempotente).
#
# AUTOR: ingenieria-datos | pricing-mvp
# =============================================================================

from pyspark.sql import SparkSession
from datetime import datetime, timezone

spark = SparkSession.builder.getOrCreate()
spark.sql("CREATE SCHEMA IF NOT EXISTS control")

NOW = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

print("=" * 60)
print("  Inicializando metastore — MVP Smart Pricing")
print("=" * 60)


# ═══════════════════════════════════════════════════════════════
# TABLA 1: control._meta_entidades
# Una fila por tabla en el proyecto (Bronze + Silver + Gold)
# ═══════════════════════════════════════════════════════════════

entidades = [
    # ── Bronze ───────────────────────────────────────────────────
    {
        "entidad_id":       "brz_tiendas",
        "capa":             "bronze",
        "nombre_tabla":     "brz_tiendas",
        "fuente_tipo":      "referencia_manual",
        "fuente_sistema":   None,
        "fuente_objeto":    None,
        "capa_destino":     "silver",
        "tabla_destino":    "slv_tiendas",
        "partition_col":    None,
        "orden_refresh":    1,
        "refresh_tipo":     "full",
        "cdf_habilitado":   True,
        "activo":           True,
        "descripcion":      "Tabla de referencia de tiendas. Resuelve claves SAP vs Oracle. Base de todas las MLV Silver.",
        "updated_ts":       NOW,
    },
    {
        "entidad_id":       "brz_maestro_productos",
        "capa":             "bronze",
        "nombre_tabla":     "brz_maestro_productos",
        "fuente_tipo":      "sap_bw",
        "fuente_sistema":   "SAP BW",
        "fuente_objeto":    "0MATERIAL_ATTR",
        "capa_destino":     "silver",
        "tabla_destino":    "slv_maestro_productos",
        "partition_col":    None,
        "orden_refresh":    1,
        "refresh_tipo":     "full",
        "cdf_habilitado":   True,
        "activo":           True,
        "descripcion":      "Maestro de productos desde SAP BW. Carga inicial + delta diario.",
        "updated_ts":       NOW,
    },
    {
        "entidad_id":       "brz_ventas",
        "capa":             "bronze",
        "nombre_tabla":     "brz_ventas",
        "fuente_tipo":      "sap_bw",
        "fuente_sistema":   "SAP BW",
        "fuente_objeto":    "0SD_C03",
        "capa_destino":     "silver",
        "tabla_destino":    "slv_ventas",
        "partition_col":    "_partition_fecha",
        "orden_refresh":    3,
        "refresh_tipo":     "incremental",
        "cdf_habilitado":   True,
        "activo":           True,
        "descripcion":      "Ventas transaccionales desde SAP BW. Append diario particionado por fecha.",
        "updated_ts":       NOW,
    },
    {
        "entidad_id":       "brz_stock",
        "capa":             "bronze",
        "nombre_tabla":     "brz_stock",
        "fuente_tipo":      "oracle_jdbc",
        "fuente_sistema":   "Oracle",
        "fuente_objeto":    "WH.STOCK_EOD",
        "capa_destino":     "silver",
        "tabla_destino":    "slv_stock",
        "partition_col":    "_partition_fecha",
        "orden_refresh":    3,
        "refresh_tipo":     "incremental",
        "cdf_habilitado":   True,
        "activo":           True,
        "descripcion":      "Stock EOD desde Oracle. Snapshot diario particionado por fecha.",
        "updated_ts":       NOW,
    },
    {
        "entidad_id":       "brz_competencia",
        "capa":             "bronze",
        "nombre_tabla":     "brz_competencia",
        "fuente_tipo":      "manual_externo",
        "fuente_sistema":   "Externo",
        "fuente_objeto":    None,
        "capa_destino":     "silver",
        "tabla_destino":    "slv_competencia",
        "partition_col":    "fecha",
        "orden_refresh":    3,
        "refresh_tipo":     "incremental",
        "cdf_habilitado":   True,
        "activo":           True,
        "descripcion":      "Precios de competencia. Relevamiento semanal (lunes). 75% cobertura de productos.",
        "updated_ts":       NOW,
    },
    # ── Silver ───────────────────────────────────────────────────
    {
        "entidad_id":       "slv_maestro_productos",
        "capa":             "silver",
        "nombre_tabla":     "slv_maestro_productos",
        "fuente_tipo":      "mlv",
        "fuente_sistema":   None,
        "fuente_objeto":    "bronze.brz_maestro_productos",
        "capa_destino":     "gold",
        "tabla_destino":    "gld_pricing_dataset",
        "partition_col":    "subcategoria",
        "orden_refresh":    1,
        "refresh_tipo":     "incremental",
        "cdf_habilitado":   True,
        "activo":           True,
        "descripcion":      "Maestro de productos tipado y normalizado. Sin dependencias Silver.",
        "updated_ts":       NOW,
    },
    {
        "entidad_id":       "slv_tiendas",
        "capa":             "silver",
        "nombre_tabla":     "slv_tiendas",
        "fuente_tipo":      "mlv",
        "fuente_sistema":   None,
        "fuente_objeto":    "bronze.brz_tiendas",
        "capa_destino":     "gold",
        "tabla_destino":    "gld_pricing_dataset",
        "partition_col":    None,
        "orden_refresh":    1,
        "refresh_tipo":     "full",
        "cdf_habilitado":   True,
        "activo":           True,
        "descripcion":      "Referencia de tiendas. ON MISMATCH FAIL — errores aquí son bloqueantes.",
        "updated_ts":       NOW,
    },
    {
        "entidad_id":       "slv_ventas",
        "capa":             "silver",
        "nombre_tabla":     "slv_ventas",
        "fuente_tipo":      "mlv",
        "fuente_sistema":   None,
        "fuente_objeto":    "bronze.brz_ventas",
        "capa_destino":     "gold",
        "tabla_destino":    "gld_pricing_dataset",
        "partition_col":    "fecha",
        "orden_refresh":    3,
        "refresh_tipo":     "incremental",
        "cdf_habilitado":   True,
        "activo":           True,
        "descripcion":      "Ventas tipadas. FK validadas via INNER JOIN con slv_tiendas y slv_maestro_productos.",
        "updated_ts":       NOW,
    },
    {
        "entidad_id":       "slv_stock",
        "capa":             "silver",
        "nombre_tabla":     "slv_stock",
        "fuente_tipo":      "mlv",
        "fuente_sistema":   None,
        "fuente_objeto":    "bronze.brz_stock",
        "capa_destino":     "gold",
        "tabla_destino":    "gld_pricing_dataset",
        "partition_col":    "fecha",
        "orden_refresh":    3,
        "refresh_tipo":     "incremental",
        "cdf_habilitado":   True,
        "activo":           True,
        "descripcion":      "Stock EOD. Clave Oracle resuelta a clave unificada via slv_tiendas.",
        "updated_ts":       NOW,
    },
    {
        "entidad_id":       "slv_competencia",
        "capa":             "silver",
        "nombre_tabla":     "slv_competencia",
        "fuente_tipo":      "mlv",
        "fuente_sistema":   None,
        "fuente_objeto":    "bronze.brz_competencia",
        "capa_destino":     "gold",
        "tabla_destino":    "gld_pricing_dataset",
        "partition_col":    "fecha",
        "orden_refresh":    3,
        "refresh_tipo":     "incremental",
        "cdf_habilitado":   True,
        "activo":           True,
        "descripcion":      "Precios de competencia. Semanal. LEFT JOIN en Gold (75% cobertura).",
        "updated_ts":       NOW,
    },
    # ── Gold ─────────────────────────────────────────────────────
    {
        "entidad_id":       "gld_pricing_dataset",
        "capa":             "gold",
        "nombre_tabla":     "gld_pricing_dataset",
        "fuente_tipo":      "mlv",
        "fuente_sistema":   None,
        "fuente_objeto":    "silver.*",
        "capa_destino":     None,
        "tabla_destino":    None,
        "partition_col":    "fecha",
        "orden_refresh":    6,
        "refresh_tipo":     "full",
        "cdf_habilitado":   False,
        "activo":           True,
        "descripcion":      "Tabla analítica Gold. Granularidad fecha/tienda/producto. Full refresh diario. Consumida por XGBoost y Power BI.",
        "updated_ts":       NOW,
    },
]


# ═══════════════════════════════════════════════════════════════
# TABLA 2: control._meta_columnas
# Una fila por columna por entidad
# Cubre: nombre origen, nombre destino, tipo, transformación, PK, FK
# ═══════════════════════════════════════════════════════════════

columnas = [
    # ── brz_ventas → slv_ventas ───────────────────────────────────
    {"entidad_id": "slv_ventas", "col_origen": "_ingestion_id",       "col_destino": "_brz_ingestion_id",    "tipo_destino": "STRING",       "transformacion": "PASSTHROUGH",  "es_pk": False, "es_fk": False, "fk_tabla": None,                    "fk_col": None,          "nullable": False, "orden": 1,  "descripcion": "Trazabilidad al registro Bronze"},
    {"entidad_id": "slv_ventas", "col_origen": "_ingestion_ts",       "col_destino": "_brz_ingestion_ts",    "tipo_destino": "TIMESTAMP",    "transformacion": "CAST",         "es_pk": False, "es_fk": False, "fk_tabla": None,                    "fk_col": None,          "nullable": False, "orden": 2,  "descripcion": "Timestamp de ingesta Bronze"},
    {"entidad_id": "slv_ventas", "col_origen": None,                  "col_destino": "venta_id",             "tipo_destino": "STRING",       "transformacion": "MD5_CONCAT",   "es_pk": True,  "es_fk": False, "fk_tabla": None,                    "fk_col": None,          "nullable": False, "orden": 3,  "descripcion": "PK: MD5(id_ticket|id_producto)"},
    {"entidad_id": "slv_ventas", "col_origen": "fecha",               "col_destino": "fecha",                "tipo_destino": "DATE",         "transformacion": "TO_DATE_SAP",  "es_pk": False, "es_fk": False, "fk_tabla": None,                    "fk_col": None,          "nullable": False, "orden": 4,  "descripcion": "Fecha SAP YYYYMMDD → DATE"},
    {"entidad_id": "slv_ventas", "col_origen": "id_tienda",           "col_destino": "id_tienda",            "tipo_destino": "STRING",       "transformacion": "FK_LOOKUP",    "es_pk": False, "es_fk": True,  "fk_tabla": "silver.slv_tiendas",    "fk_col": "id_tienda_sap","nullable": False, "orden": 5,  "descripcion": "Clave SAP → clave unificada via slv_tiendas"},
    {"entidad_id": "slv_ventas", "col_origen": "id_producto",         "col_destino": "id_producto",          "tipo_destino": "STRING",       "transformacion": "TRIM",         "es_pk": False, "es_fk": True,  "fk_tabla": "silver.slv_maestro_productos", "fk_col": "id_producto", "nullable": False, "orden": 6,  "descripcion": "FK validada contra slv_maestro_productos"},
    {"entidad_id": "slv_ventas", "col_origen": "id_ticket",           "col_destino": "id_ticket",            "tipo_destino": "STRING",       "transformacion": "TRIM",         "es_pk": False, "es_fk": False, "fk_tabla": None,                    "fk_col": None,          "nullable": False, "orden": 7,  "descripcion": "ID ticket original SAP"},
    {"entidad_id": "slv_ventas", "col_origen": "cantidad",            "col_destino": "cantidad",             "tipo_destino": "DECIMAL(12,3)","transformacion": "CAST",         "es_pk": False, "es_fk": False, "fk_tabla": None,                    "fk_col": None,          "nullable": False, "orden": 8,  "descripcion": "Cantidad vendida"},
    {"entidad_id": "slv_ventas", "col_origen": "precio_unitario_neto","col_destino": "precio_unitario_neto", "tipo_destino": "DECIMAL(12,2)","transformacion": "CAST",         "es_pk": False, "es_fk": False, "fk_tabla": None,                    "fk_col": None,          "nullable": False, "orden": 9,  "descripcion": "Precio neto unitario"},
    {"entidad_id": "slv_ventas", "col_origen": "monto_descuento",     "col_destino": "monto_descuento",      "tipo_destino": "DECIMAL(12,2)","transformacion": "COALESCE_ZERO","es_pk": False, "es_fk": False, "fk_tabla": None,                    "fk_col": None,          "nullable": False, "orden": 10, "descripcion": "Descuento aplicado. Default 0 si nulo"},
    {"entidad_id": "slv_ventas", "col_origen": "tipo_descuento",      "col_destino": "tipo_descuento",       "tipo_destino": "STRING",       "transformacion": "UPPER_TRIM_NULL","es_pk": False,"es_fk": False, "fk_tabla": None,                    "fk_col": None,          "nullable": True,  "orden": 11, "descripcion": "Tipo de descuento normalizado. NULL si vacío"},
    {"entidad_id": "slv_ventas", "col_origen": "flag_promo",          "col_destino": "flag_promo",           "tipo_destino": "BOOLEAN",      "transformacion": "FLAG_BOOL",    "es_pk": False, "es_fk": False, "fk_tabla": None,                    "fk_col": None,          "nullable": False, "orden": 12, "descripcion": "Promo: 1/S → TRUE"},
    {"entidad_id": "slv_ventas", "col_origen": None,                  "col_destino": "precio_con_descuento", "tipo_destino": "DECIMAL(12,2)","transformacion": "CALCULATED",   "es_pk": False, "es_fk": False, "fk_tabla": None,                    "fk_col": None,          "nullable": False, "orden": 13, "descripcion": "precio_unitario_neto - monto_descuento"},
    {"entidad_id": "slv_ventas", "col_origen": None,                  "col_destino": "_updated_ts",          "tipo_destino": "TIMESTAMP",    "transformacion": "CURRENT_TIMESTAMP","es_pk": False,"es_fk": False,"fk_tabla": None,                   "fk_col": None,          "nullable": False, "orden": 14, "descripcion": "Timestamp de escritura en Silver"},

    # ── brz_stock → slv_stock ─────────────────────────────────────
    {"entidad_id": "slv_stock",  "col_origen": "_ingestion_id",       "col_destino": "_brz_ingestion_id",    "tipo_destino": "STRING",       "transformacion": "PASSTHROUGH",  "es_pk": False, "es_fk": False, "fk_tabla": None,                    "fk_col": None,          "nullable": False, "orden": 1,  "descripcion": "Trazabilidad Bronze"},
    {"entidad_id": "slv_stock",  "col_origen": "_ingestion_ts",       "col_destino": "_brz_ingestion_ts",    "tipo_destino": "TIMESTAMP",    "transformacion": "CAST",         "es_pk": False, "es_fk": False, "fk_tabla": None,                    "fk_col": None,          "nullable": False, "orden": 2,  "descripcion": "Timestamp ingesta Bronze"},
    {"entidad_id": "slv_stock",  "col_origen": None,                  "col_destino": "stock_id",             "tipo_destino": "STRING",       "transformacion": "MD5_CONCAT",   "es_pk": True,  "es_fk": False, "fk_tabla": None,                    "fk_col": None,          "nullable": False, "orden": 3,  "descripcion": "PK: MD5(fecha|id_tienda|id_producto)"},
    {"entidad_id": "slv_stock",  "col_origen": "fecha",               "col_destino": "fecha",                "tipo_destino": "DATE",         "transformacion": "TO_DATE_ORA",  "es_pk": False, "es_fk": False, "fk_tabla": None,                    "fk_col": None,          "nullable": False, "orden": 4,  "descripcion": "Fecha Oracle YYYY-MM-DD → DATE"},
    {"entidad_id": "slv_stock",  "col_origen": "id_tienda",           "col_destino": "id_tienda",            "tipo_destino": "STRING",       "transformacion": "FK_LOOKUP",    "es_pk": False, "es_fk": True,  "fk_tabla": "silver.slv_tiendas",    "fk_col": "id_tienda_oracle","nullable": False,"orden": 5, "descripcion": "Clave Oracle → clave unificada via slv_tiendas"},
    {"entidad_id": "slv_stock",  "col_origen": "id_producto",         "col_destino": "id_producto",          "tipo_destino": "STRING",       "transformacion": "TRIM",         "es_pk": False, "es_fk": True,  "fk_tabla": "silver.slv_maestro_productos","fk_col": "id_producto","nullable": False,"orden": 6, "descripcion": "FK validada contra slv_maestro_productos"},
    {"entidad_id": "slv_stock",  "col_origen": "stock_final_dia",     "col_destino": "stock_final_dia",      "tipo_destino": "DECIMAL(12,3)","transformacion": "CAST",         "es_pk": False, "es_fk": False, "fk_tabla": None,                    "fk_col": None,          "nullable": False, "orden": 7,  "descripcion": "Stock EOD tipado"},
    {"entidad_id": "slv_stock",  "col_origen": None,                  "col_destino": "_updated_ts",          "tipo_destino": "TIMESTAMP",    "transformacion": "CURRENT_TIMESTAMP","es_pk": False,"es_fk": False,"fk_tabla": None,                   "fk_col": None,          "nullable": False, "orden": 8,  "descripcion": "Timestamp escritura Silver"},

    # ── brz_competencia → slv_competencia ────────────────────────
    {"entidad_id": "slv_competencia","col_origen": "_ingestion_id",   "col_destino": "_brz_ingestion_id",    "tipo_destino": "STRING",       "transformacion": "PASSTHROUGH",  "es_pk": False, "es_fk": False, "fk_tabla": None,                    "fk_col": None,          "nullable": False, "orden": 1,  "descripcion": "Trazabilidad Bronze"},
    {"entidad_id": "slv_competencia","col_origen": "_ingestion_ts",   "col_destino": "_brz_ingestion_ts",    "tipo_destino": "TIMESTAMP",    "transformacion": "CAST",         "es_pk": False, "es_fk": False, "fk_tabla": None,                    "fk_col": None,          "nullable": False, "orden": 2,  "descripcion": "Timestamp ingesta Bronze"},
    {"entidad_id": "slv_competencia","col_origen": None,              "col_destino": "competencia_id",       "tipo_destino": "STRING",       "transformacion": "MD5_CONCAT",   "es_pk": True,  "es_fk": False, "fk_tabla": None,                    "fk_col": None,          "nullable": False, "orden": 3,  "descripcion": "PK: MD5(fecha|id_producto|competidor)"},
    {"entidad_id": "slv_competencia","col_origen": "fecha",           "col_destino": "fecha",                "tipo_destino": "DATE",         "transformacion": "TO_DATE_ORA",  "es_pk": False, "es_fk": False, "fk_tabla": None,                    "fk_col": None,          "nullable": False, "orden": 4,  "descripcion": "Fecha relevamiento"},
    {"entidad_id": "slv_competencia","col_origen": "id_producto_vital","col_destino": "id_producto",         "tipo_destino": "STRING",       "transformacion": "TRIM",         "es_pk": False, "es_fk": True,  "fk_tabla": "silver.slv_maestro_productos","fk_col": "id_producto","nullable": False,"orden": 5, "descripcion": "FK validada contra slv_maestro_productos"},
    {"entidad_id": "slv_competencia","col_origen": "competidor",      "col_destino": "competidor",           "tipo_destino": "STRING",       "transformacion": "UPPER_TRIM",   "es_pk": False, "es_fk": False, "fk_tabla": None,                    "fk_col": None,          "nullable": False, "orden": 6,  "descripcion": "Competidor normalizado a UPPER"},
    {"entidad_id": "slv_competencia","col_origen": "precio_competencia","col_destino": "precio_competencia", "tipo_destino": "DECIMAL(12,2)","transformacion": "CAST",         "es_pk": False, "es_fk": False, "fk_tabla": None,                    "fk_col": None,          "nullable": False, "orden": 7,  "descripcion": "Precio tipado"},
    {"entidad_id": "slv_competencia","col_origen": "flag_promo",      "col_destino": "flag_promo",           "tipo_destino": "BOOLEAN",      "transformacion": "FLAG_BOOL",    "es_pk": False, "es_fk": False, "fk_tabla": None,                    "fk_col": None,          "nullable": False, "orden": 8,  "descripcion": "Promo competidor"},
    {"entidad_id": "slv_competencia","col_origen": "_cargado_por",    "col_destino": "_cargado_por",         "tipo_destino": "STRING",       "transformacion": "PASSTHROUGH",  "es_pk": False, "es_fk": False, "fk_tabla": None,                    "fk_col": None,          "nullable": True,  "orden": 9,  "descripcion": "Operador que cargó el dato"},
    {"entidad_id": "slv_competencia","col_origen": None,              "col_destino": "_updated_ts",          "tipo_destino": "TIMESTAMP",    "transformacion": "CURRENT_TIMESTAMP","es_pk": False,"es_fk": False,"fk_tabla": None,                   "fk_col": None,          "nullable": False, "orden": 10, "descripcion": "Timestamp escritura Silver"},

    # ── brz_maestro_productos → slv_maestro_productos ────────────
    {"entidad_id": "slv_maestro_productos","col_origen": "_ingestion_id", "col_destino": "_brz_ingestion_id","tipo_destino": "STRING",      "transformacion": "PASSTHROUGH",  "es_pk": False, "es_fk": False, "fk_tabla": None, "fk_col": None, "nullable": False, "orden": 1,  "descripcion": "Trazabilidad Bronze"},
    {"entidad_id": "slv_maestro_productos","col_origen": "_ingestion_ts", "col_destino": "_brz_ingestion_ts","tipo_destino": "TIMESTAMP",   "transformacion": "CAST",         "es_pk": False, "es_fk": False, "fk_tabla": None, "fk_col": None, "nullable": False, "orden": 2,  "descripcion": "Timestamp ingesta Bronze"},
    {"entidad_id": "slv_maestro_productos","col_origen": "id_producto",   "col_destino": "id_producto",      "tipo_destino": "STRING",       "transformacion": "TRIM",         "es_pk": True,  "es_fk": False, "fk_tabla": None, "fk_col": None, "nullable": False, "orden": 3,  "descripcion": "PK natural — clave SAP"},
    {"entidad_id": "slv_maestro_productos","col_origen": "nombre",        "col_destino": "nombre",           "tipo_destino": "STRING",       "transformacion": "TRIM",         "es_pk": False, "es_fk": False, "fk_tabla": None, "fk_col": None, "nullable": False, "orden": 4,  "descripcion": "Nombre del producto"},
    {"entidad_id": "slv_maestro_productos","col_origen": "marca",         "col_destino": "marca",            "tipo_destino": "STRING",       "transformacion": "TRIM",         "es_pk": False, "es_fk": False, "fk_tabla": None, "fk_col": None, "nullable": True,  "orden": 5,  "descripcion": "Marca comercial"},
    {"entidad_id": "slv_maestro_productos","col_origen": "marca_propia",  "col_destino": "marca_propia",     "tipo_destino": "BOOLEAN",      "transformacion": "FLAG_BOOL_SN", "es_pk": False, "es_fk": False, "fk_tabla": None, "fk_col": None, "nullable": False, "orden": 6,  "descripcion": "S/N → BOOLEAN"},
    {"entidad_id": "slv_maestro_productos","col_origen": "subcategoria",  "col_destino": "subcategoria",     "tipo_destino": "STRING",       "transformacion": "TRIM",         "es_pk": False, "es_fk": False, "fk_tabla": None, "fk_col": None, "nullable": True,  "orden": 7,  "descripcion": "Subcategoría del producto"},
    {"entidad_id": "slv_maestro_productos","col_origen": "unidad_medida", "col_destino": "unidad_medida",    "tipo_destino": "STRING",       "transformacion": "ENUM_UM",      "es_pk": False, "es_fk": False, "fk_tabla": None, "fk_col": None, "nullable": False, "orden": 8,  "descripcion": "LT/KG/UN — normalizado desde aliases SAP"},
    {"entidad_id": "slv_maestro_productos","col_origen": None,            "col_destino": "activo",           "tipo_destino": "BOOLEAN",      "transformacion": "LITERAL_TRUE", "es_pk": False, "es_fk": False, "fk_tabla": None, "fk_col": None, "nullable": False, "orden": 9,  "descripcion": "SAP BW solo exporta activos"},
    {"entidad_id": "slv_maestro_productos","col_origen": None,            "col_destino": "_updated_ts",      "tipo_destino": "TIMESTAMP",    "transformacion": "CURRENT_TIMESTAMP","es_pk": False,"es_fk": False,"fk_tabla": None,"fk_col": None, "nullable": False, "orden": 10, "descripcion": "Timestamp escritura Silver"},

    # ── brz_tiendas → slv_tiendas ────────────────────────────────
    {"entidad_id": "slv_tiendas","col_origen": "id_tienda",            "col_destino": "id_tienda",           "tipo_destino": "STRING",       "transformacion": "PASSTHROUGH",  "es_pk": True,  "es_fk": False, "fk_tabla": None, "fk_col": None, "nullable": False, "orden": 1,  "descripcion": "PK clave unificada"},
    {"entidad_id": "slv_tiendas","col_origen": "id_tienda_sap",        "col_destino": "id_tienda_sap",       "tipo_destino": "STRING",       "transformacion": "PASSTHROUGH",  "es_pk": False, "es_fk": False, "fk_tabla": None, "fk_col": None, "nullable": False, "orden": 2,  "descripcion": "Clave original SAP"},
    {"entidad_id": "slv_tiendas","col_origen": "id_tienda_oracle",     "col_destino": "id_tienda_oracle",    "tipo_destino": "STRING",       "transformacion": "PASSTHROUGH",  "es_pk": False, "es_fk": False, "fk_tabla": None, "fk_col": None, "nullable": False, "orden": 3,  "descripcion": "Clave original Oracle"},
    {"entidad_id": "slv_tiendas","col_origen": "nombre_tienda",        "col_destino": "nombre_tienda",       "tipo_destino": "STRING",       "transformacion": "TRIM",         "es_pk": False, "es_fk": False, "fk_tabla": None, "fk_col": None, "nullable": False, "orden": 4,  "descripcion": "Nombre de la tienda"},
    {"entidad_id": "slv_tiendas","col_origen": "region",               "col_destino": "region",              "tipo_destino": "STRING",       "transformacion": "TRIM",         "es_pk": False, "es_fk": False, "fk_tabla": None, "fk_col": None, "nullable": True,  "orden": 5,  "descripcion": "Región geográfica"},
    {"entidad_id": "slv_tiendas","col_origen": None,                   "col_destino": "_updated_ts",         "tipo_destino": "TIMESTAMP",    "transformacion": "CURRENT_TIMESTAMP","es_pk": False,"es_fk": False,"fk_tabla": None,"fk_col": None, "nullable": False, "orden": 6,  "descripcion": "Timestamp escritura Silver"},
]


# ═══════════════════════════════════════════════════════════════
# TABLA 3: control._meta_dq_rules
# Una fila por regla DQ por entidad
# Define las constraints de las MLV (ON MISMATCH DROP/FAIL)
# ═══════════════════════════════════════════════════════════════

dq_rules = [
    # ── slv_maestro_productos ─────────────────────────────────────
    {"entidad_id": "slv_maestro_productos", "rule_id": "pk_id_producto",    "constraint_name": "pk_id_producto",    "expresion": "id_producto IS NOT NULL",              "on_mismatch": "DROP", "activo": True, "descripcion": "PK no puede ser nula"},
    {"entidad_id": "slv_maestro_productos", "rule_id": "nombre_no_nulo",    "constraint_name": "nombre_no_nulo",    "expresion": "nombre IS NOT NULL",                   "on_mismatch": "DROP", "activo": True, "descripcion": "Nombre requerido"},
    {"entidad_id": "slv_maestro_productos", "rule_id": "unidad_valida",     "constraint_name": "unidad_medida_valid","expresion": "unidad_medida IN ('LT','KG','UN')",   "on_mismatch": "DROP", "activo": True, "descripcion": "Enum controlado de unidades"},

    # ── slv_tiendas (FAIL — cualquier error es bloqueante) ────────
    {"entidad_id": "slv_tiendas",           "rule_id": "pk_id_tienda",      "constraint_name": "pk_id_tienda",      "expresion": "id_tienda IS NOT NULL",                "on_mismatch": "FAIL", "activo": True, "descripcion": "PK no puede ser nula — bloqueante"},
    {"entidad_id": "slv_tiendas",           "rule_id": "sap_no_nulo",       "constraint_name": "sap_no_nulo",       "expresion": "id_tienda_sap IS NOT NULL",             "on_mismatch": "FAIL", "activo": True, "descripcion": "Clave SAP requerida — bloqueante"},
    {"entidad_id": "slv_tiendas",           "rule_id": "oracle_no_nulo",    "constraint_name": "oracle_no_nulo",    "expresion": "id_tienda_oracle IS NOT NULL",          "on_mismatch": "FAIL", "activo": True, "descripcion": "Clave Oracle requerida — bloqueante"},
    {"entidad_id": "slv_tiendas",           "rule_id": "nombre_no_nulo",    "constraint_name": "nombre_no_nulo",    "expresion": "nombre_tienda IS NOT NULL",             "on_mismatch": "FAIL", "activo": True, "descripcion": "Nombre requerido — bloqueante"},

    # ── slv_ventas ────────────────────────────────────────────────
    {"entidad_id": "slv_ventas",            "rule_id": "precio_valido",     "constraint_name": "precio_valido",     "expresion": "precio_unitario_neto > 0",              "on_mismatch": "DROP", "activo": True, "descripcion": "Precio debe ser positivo"},
    {"entidad_id": "slv_ventas",            "rule_id": "cantidad_valida",   "constraint_name": "cantidad_valida",   "expresion": "cantidad >= 0",                         "on_mismatch": "DROP", "activo": True, "descripcion": "Cantidad no puede ser negativa"},
    {"entidad_id": "slv_ventas",            "rule_id": "descuento_valido",  "constraint_name": "descuento_valido",  "expresion": "monto_descuento >= 0",                  "on_mismatch": "DROP", "activo": True, "descripcion": "Descuento no puede ser negativo"},
    {"entidad_id": "slv_ventas",            "rule_id": "fecha_valida",      "constraint_name": "fecha_valida",      "expresion": "fecha IS NOT NULL",                     "on_mismatch": "DROP", "activo": True, "descripcion": "Fecha requerida"},

    # ── slv_stock ─────────────────────────────────────────────────
    {"entidad_id": "slv_stock",             "rule_id": "stock_no_negativo", "constraint_name": "stock_no_negativo", "expresion": "stock_final_dia >= 0",                  "on_mismatch": "DROP", "activo": True, "descripcion": "Stock no puede ser negativo"},
    {"entidad_id": "slv_stock",             "rule_id": "fecha_valida",      "constraint_name": "fecha_valida",      "expresion": "fecha IS NOT NULL",                     "on_mismatch": "DROP", "activo": True, "descripcion": "Fecha requerida"},

    # ── slv_competencia ───────────────────────────────────────────
    {"entidad_id": "slv_competencia",       "rule_id": "precio_valido",     "constraint_name": "precio_valido",     "expresion": "precio_competencia > 0",                "on_mismatch": "DROP", "activo": True, "descripcion": "Precio competencia debe ser positivo"},
    {"entidad_id": "slv_competencia",       "rule_id": "fecha_valida",      "constraint_name": "fecha_valida",      "expresion": "fecha IS NOT NULL",                     "on_mismatch": "DROP", "activo": True, "descripcion": "Fecha requerida"},
    {"entidad_id": "slv_competencia",       "rule_id": "competidor_valido", "constraint_name": "competidor_valido", "expresion": "competidor IS NOT NULL",                "on_mismatch": "DROP", "activo": True, "descripcion": "Competidor requerido"},

    # ── gld_pricing_dataset ───────────────────────────────────────
    {"entidad_id": "gld_pricing_dataset",   "rule_id": "cantidad_valida",   "constraint_name": "cantidad_valida",   "expresion": "cantidad_vendida >= 0",                 "on_mismatch": "DROP", "activo": True, "descripcion": "Cantidad no puede ser negativa"},
    {"entidad_id": "gld_pricing_dataset",   "rule_id": "precio_valido",     "constraint_name": "precio_valido",     "expresion": "precio_promedio_neto > 0",              "on_mismatch": "DROP", "activo": True, "descripcion": "Precio promedio debe ser positivo"},
]


# ═══════════════════════════════════════════════════════════════
# ESCRITURA DE LAS TRES TABLAS DE METADATOS
# ═══════════════════════════════════════════════════════════════

def write_meta_table(data: list, table_name: str) -> None:
    df = spark.createDataFrame(data)
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_name)
    )
    count = spark.sql(f"SELECT COUNT(*) as n FROM {table_name}").collect()[0]["n"]
    print(f"  ✓ {table_name} — {count:,} registros")


print("\n  Escribiendo tablas de metadatos...\n")
write_meta_table(entidades, "control._meta_entidades")
write_meta_table(columnas,  "control._meta_columnas")
write_meta_table(dq_rules,  "control._meta_dq_rules")

print(f"\n{'='*60}")
print("  Metastore inicializado correctamente.")
print("  Siguiente paso: ejecutar notebooks/06_generate_mlv.py")
print("  para regenerar los SQL de las MLV desde estos metadatos.")
print(f"{'='*60}\n")
