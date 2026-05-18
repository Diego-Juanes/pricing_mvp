# =============================================================================
# 06_generate_mlv.py
# Generador metadata-driven de Materialized Lake Views
#
# PROPÓSITO:
#   Lee las tres tablas de metadatos del Lakehouse y genera automáticamente
#   los archivos .sql de las MLV Silver y Gold.
#
#   Cuando cambia una regla DQ, un tipo de columna, o se agrega una entidad:
#     1. Actualizar control._meta_entidades / _meta_columnas / _meta_dq_rules
#     2. Correr este script
#     3. Re-desplegar los SQL generados en Fabric
#   Sin tocar código.
#
# INSPIRADO EN: "Building Medallion Architectures" (Strengholt, O'Reilly)
#   Adaptado a Fabric MLV en lugar de Azure SQL + notebooks genéricos.
#   Metastore en el mismo Lakehouse en lugar de Azure SQL externo.
#
# OUTPUT:
#   silver/generated/  → un .sql por MLV Silver
#   gold/generated/    → un .sql por MLV Gold
#   silver/generated/00_deploy_silver_generated.sql → script maestro
#
# AUTOR: ingenieria-datos | pricing-mvp
# =============================================================================

from pathlib import Path
from datetime import datetime, timezone
from typing import Optional

# ── En Fabric: PySpark. En local: pandas para desarrollo/testing ──────────────
try:
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()
    USE_SPARK = True

    def read_table(table: str) -> list[dict]:
        return [row.asDict() for row in spark.sql(f"SELECT * FROM {table}").collect()]

except ImportError:
    # Modo local: lee desde YAML de config para testing sin Fabric
    USE_SPARK = False

    def read_table(table: str) -> list[dict]:
        raise RuntimeError(
            "Spark no disponible. En local, los metadatos se leen desde "
            "config/proyecto.yml. Ejecutar en Fabric para usar el Lakehouse."
        )

# ── Paths de output ───────────────────────────────────────────────────────────
ROOT = Path(__file__).resolve().parent.parent
SILVER_GEN = ROOT / "silver" / "generated"
GOLD_GEN   = ROOT / "gold"   / "generated"
SILVER_GEN.mkdir(parents=True, exist_ok=True)
GOLD_GEN.mkdir(parents=True, exist_ok=True)

NOW = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


# ═══════════════════════════════════════════════════════════════
# BIBLIOTECA DE TRANSFORMACIONES
# Mapea el campo 'transformacion' de _meta_columnas a SQL real
# Agregar nuevas transformaciones aquí sin tocar el resto
# ═══════════════════════════════════════════════════════════════

def apply_transform(col_origen: Optional[str], col_destino: str, transform: str, tipo: str) -> str:
    """Convierte una transformación de metadatos en SQL concreto."""

    transforms = {
        "PASSTHROUGH":       lambda: f"{col_origen}",
        "TRIM":              lambda: f"TRIM({col_origen})",
        "CAST":              lambda: f"CAST({col_origen} AS {tipo})",
        "UPPER_TRIM":        lambda: f"UPPER(TRIM({col_origen}))",
        "UPPER_TRIM_NULL":   lambda: f"CASE WHEN TRIM({col_origen})='' THEN NULL ELSE UPPER(TRIM({col_origen})) END",
        "TO_DATE_SAP":       lambda: f"TO_DATE({col_origen}, 'yyyyMMdd')",
        "TO_DATE_ORA":       lambda: f"TO_DATE({col_origen}, 'yyyy-MM-dd')",
        "FLAG_BOOL":         lambda: f"CASE TRIM({col_origen}) WHEN '1' THEN TRUE WHEN 'S' THEN TRUE ELSE FALSE END",
        "FLAG_BOOL_SN":      lambda: f"CASE UPPER(TRIM({col_origen})) WHEN 'S' THEN TRUE WHEN '1' THEN TRUE ELSE FALSE END",
        "LITERAL_TRUE":      lambda: "TRUE",
        "CURRENT_TIMESTAMP": lambda: "CURRENT_TIMESTAMP()",
        "COALESCE_ZERO":     lambda: (
            f"COALESCE(NULLIF(CAST("
            f"CASE WHEN TRIM({col_origen})='' THEN '0' ELSE {col_origen} END"
            f" AS {tipo}),0.0),0.0)"
        ),
        "ENUM_UM": lambda: (
            f"CASE UPPER(TRIM({col_origen})) "
            f"WHEN 'LT' THEN 'LT' WHEN 'L' THEN 'LT' "
            f"WHEN 'KG' THEN 'KG' WHEN 'KGS' THEN 'KG' "
            f"WHEN 'UN' THEN 'UN' WHEN 'UND' THEN 'UN' WHEN 'EA' THEN 'UN' "
            f"ELSE UPPER(TRIM({col_origen})) END"
        ),
        # FK_LOOKUP y MD5_CONCAT se manejan a nivel de entidad (ver abajo)
        "FK_LOOKUP":    lambda: f"__FK_LOOKUP__{col_destino}__",
        "MD5_CONCAT":   lambda: f"__MD5_CONCAT__{col_destino}__",
        "CALCULATED":   lambda: f"__CALCULATED__{col_destino}__",
    }

    fn = transforms.get(transform)
    if fn is None:
        raise ValueError(f"Transformación desconocida: '{transform}' para columna '{col_destino}'")

    return fn()


# ═══════════════════════════════════════════════════════════════
# RESOLUCIÓN DE PLACEHOLDERS
# Lógica específica por entidad para FK_LOOKUP, MD5_CONCAT, CALCULATED
# ═══════════════════════════════════════════════════════════════

FK_LOOKUP_SQL = {
    # (entidad_id, col_destino) → expresión SQL completa
    ("slv_ventas",       "id_tienda"):   "t.id_tienda",
    ("slv_ventas",       "id_producto"): "mp.id_producto",
    ("slv_stock",        "id_tienda"):   "t.id_tienda",
    ("slv_stock",        "id_producto"): "mp.id_producto",
    ("slv_competencia",  "id_producto"): "mp.id_producto",
}

MD5_CONCAT_SQL = {
    "slv_ventas":       "MD5(CONCAT(TRIM(v.id_ticket), '|', TRIM(v.id_producto)))",
    "slv_stock":        "MD5(CONCAT(CAST(TO_DATE(s.fecha,'yyyy-MM-dd') AS STRING),'|',t.id_tienda,'|',TRIM(s.id_producto)))",
    "slv_competencia":  "MD5(CONCAT(CAST(TO_DATE(c.fecha,'yyyy-MM-dd') AS STRING),'|',TRIM(c.id_producto_vital),'|',UPPER(TRIM(c.competidor))))",
}

CALCULATED_SQL = {
    ("slv_ventas", "precio_con_descuento"): (
        "CAST(v.precio_unitario_neto AS DECIMAL(12,2)) - "
        "COALESCE(NULLIF(CAST("
        "CASE WHEN TRIM(v.monto_descuento)='' THEN '0' ELSE v.monto_descuento END"
        " AS DECIMAL(12,2)),0.0),0.0)"
    ),
}

# Alias de tabla por entidad (para los JOINs)
TABLE_ALIAS = {
    "slv_ventas":      "v",
    "slv_stock":       "s",
    "slv_competencia": "c",
    "slv_maestro_productos": "src",
    "slv_tiendas":     "src",
}

# JOINs adicionales por entidad
JOINS_SQL = {
    "slv_ventas": """
INNER JOIN silver.slv_tiendas t
    ON TRIM(v.id_tienda) = t.id_tienda_sap
INNER JOIN silver.slv_maestro_productos mp
    ON TRIM(v.id_producto) = mp.id_producto""",

    "slv_stock": """
INNER JOIN silver.slv_tiendas t
    ON TRIM(s.id_tienda) = t.id_tienda_oracle
INNER JOIN silver.slv_maestro_productos mp
    ON TRIM(s.id_producto) = mp.id_producto""",

    "slv_competencia": """
INNER JOIN silver.slv_maestro_productos mp
    ON TRIM(c.id_producto_vital) = mp.id_producto""",
}

# Filtros WHERE adicionales por entidad
WHERE_SQL = {
    "slv_ventas": (
        "WHERE TRIM(v.id_ticket)!='' AND TRIM(v.id_producto)!=''\n"
        "  AND TRIM(v.fecha)!=''\n"
        "  AND CAST(v.precio_unitario_neto AS DECIMAL(12,2)) > 0"
    ),
    "slv_stock": (
        "WHERE TRIM(s.fecha)!='' AND TRIM(s.id_producto)!=''\n"
        "  AND TRIM(s.id_tienda)!=''"
    ),
    "slv_competencia": (
        "WHERE TRIM(c.fecha)!='' AND TRIM(c.id_producto_vital)!=''\n"
        "  AND TRIM(c.competidor)!=''\n"
        "  AND CAST(c.precio_competencia AS DECIMAL(12,2)) > 0"
    ),
    "slv_maestro_productos": (
        "WHERE TRIM(id_producto) IS NOT NULL AND TRIM(id_producto) != ''"
    ),
    "slv_tiendas": "WHERE id_tienda IS NOT NULL",
}


# ═══════════════════════════════════════════════════════════════
# GENERADOR DE MLV SILVER
# ═══════════════════════════════════════════════════════════════

def generate_silver_mlv(entidad: dict, columnas: list[dict], dq_rules: list[dict]) -> str:
    """Genera el SQL completo de una MLV Silver desde los metadatos."""

    eid      = entidad["entidad_id"]
    tabla    = entidad["nombre_tabla"]
    fuente   = entidad["fuente_objeto"]
    part     = entidad["partition_col"]
    desc     = entidad["descripcion"]
    alias    = TABLE_ALIAS.get(eid, "src")

    # Columnas ordenadas
    cols = sorted([c for c in columnas if c["entidad_id"] == eid], key=lambda x: x["orden"])

    # Constraints DQ
    rules = [r for r in dq_rules if r["entidad_id"] == eid and r["activo"]]

    # ── Constraints block ─────────────────────────────────────────
    if rules:
        constraints = ",\n    ".join([
            f"CONSTRAINT {r['constraint_name']} "
            f"CHECK ({r['expresion']}) "
            f"ON MISMATCH {r['on_mismatch']}"
            for r in rules
        ])
        constraints_block = f"(\n    {constraints}\n)"
    else:
        constraints_block = ""

    # ── PARTITIONED BY ────────────────────────────────────────────
    partition_block = f"\nPARTITIONED BY ({part})" if part else ""

    # ── SELECT columns ────────────────────────────────────────────
    select_lines = []
    for col in cols:
        transform = col["transformacion"]
        col_dest  = col["col_destino"]
        col_orig  = col["col_origen"]
        tipo      = col["tipo_destino"]

        sql_expr = apply_transform(col_orig, col_dest, transform, tipo)

        # Resolver placeholders
        if sql_expr.startswith("__FK_LOOKUP__"):
            sql_expr = FK_LOOKUP_SQL.get((eid, col_dest), f"TRIM({alias}.{col_orig})")
        elif sql_expr.startswith("__MD5_CONCAT__"):
            sql_expr = MD5_CONCAT_SQL.get(eid, f"MD5({alias}.{col_orig})")
        elif sql_expr.startswith("__CALCULATED__"):
            sql_expr = CALCULATED_SQL.get((eid, col_dest), f"/* CALCULATED: {col_dest} */")

        # Alias de columna solo si el nombre difiere de la expresión
        line = f"    {sql_expr:<70} AS {col_dest}"
        select_lines.append(line)

    select_block = ",\n".join(select_lines)

    # ── FROM + JOINs ──────────────────────────────────────────────
    from_block = f"FROM {fuente} {alias}"
    joins      = JOINS_SQL.get(eid, "")
    where      = WHERE_SQL.get(eid, "")

    # ── TBLPROPERTIES ─────────────────────────────────────────────
    tblprops = (
        f'    "pricing_mvp.capa"            = "silver",\n'
        f'    "pricing_mvp.entidad"         = "{eid}",\n'
        f'    "pricing_mvp.fuente"          = "{entidad["fuente_tipo"]}",\n'
        f'    "pricing_mvp.orden_refresh"   = "{entidad["orden_refresh"]}",\n'
        f'    "pricing_mvp.refresh_tipo"    = "{entidad["refresh_tipo"]}",\n'
        f'    "pricing_mvp.generated_by"    = "06_generate_mlv.py",\n'
        f'    "pricing_mvp.generated_at"    = "{NOW}"'
    )

    sql = f"""-- =============================================================================
-- {tabla}  [GENERADO AUTOMÁTICAMENTE — no editar manualmente]
-- Generado por: 06_generate_mlv.py desde control._meta_* en el Lakehouse
-- Generado el : {NOW}
-- Para regenerar: actualizar control._meta_* y correr 06_generate_mlv.py
-- =============================================================================
-- {desc}
-- =============================================================================

CREATE OR REPLACE MATERIALIZED LAKE VIEW silver.{tabla}
{constraints_block}{partition_block}
COMMENT "{desc}"
TBLPROPERTIES (
{tblprops}
)
AS
SELECT
{select_block}

{from_block}{joins}
{where}
"""
    return sql.strip() + "\n"


# ═══════════════════════════════════════════════════════════════
# MAIN
# ═══════════════════════════════════════════════════════════════

def main():
    print(f"\n{'='*60}")
    print("  Generador MLV metadata-driven — MVP Smart Pricing")
    print(f"  Timestamp: {NOW}")
    print(f"{'='*60}\n")

    # Leer metadatos
    entidades_all = read_table("control._meta_entidades")
    columnas_all  = read_table("control._meta_columnas")
    dq_rules_all  = read_table("control._meta_dq_rules")

    silver_files = []

    # Generar MLV Silver (excluye Gold — tiene lógica custom con CTEs)
    silver_entidades = [
        e for e in entidades_all
        if e["capa"] == "silver" and e["activo"]
    ]
    silver_entidades.sort(key=lambda x: x["orden_refresh"])

    for entidad in silver_entidades:
        eid = entidad["entidad_id"]
        print(f"  Generando silver.{eid}...")

        sql  = generate_silver_mlv(entidad, columnas_all, dq_rules_all)
        path = SILVER_GEN / f"{entidad['orden_refresh']:02d}_{eid}.sql"
        path.write_text(sql, encoding="utf-8")
        silver_files.append(path)
        print(f"  ✓ {path.relative_to(ROOT)}")

    # Script maestro de despliegue Silver
    deploy_lines = [
        "-- =============================================================================",
        "-- 00_deploy_silver_generated.sql",
        "-- Script maestro GENERADO AUTOMÁTICAMENTE",
        f"-- Generado: {NOW}",
        "-- Para regenerar: actualizar control._meta_* y correr 06_generate_mlv.py",
        "-- =============================================================================",
        "",
        "-- Paso 1: Crear esquema Silver",
        "CREATE SCHEMA IF NOT EXISTS silver;",
        "",
    ]

    for path in silver_files:
        deploy_lines.append(f"-- {'─'*55}")
        deploy_lines.append(f"-- {path.name}")
        deploy_lines.append(f"-- {'─'*55}")
        deploy_lines.append(path.read_text(encoding="utf-8"))
        deploy_lines.append("")

    deploy_lines += [
        "-- Habilitar CDF en todas las tablas Silver",
    ]
    for e in silver_entidades:
        deploy_lines.append(
            f"ALTER TABLE silver.{e['nombre_tabla']} "
            f"SET TBLPROPERTIES (delta.enableChangeDataFeed = true);"
        )

    deploy_lines += [
        "",
        "-- Verificación",
        "SHOW MATERIALIZED LAKE VIEWS IN silver;",
    ]

    deploy_path = SILVER_GEN / "00_deploy_silver_generated.sql"
    deploy_path.write_text("\n".join(deploy_lines), encoding="utf-8")

    print(f"\n  ✓ Script maestro: {deploy_path.relative_to(ROOT)}")
    print(f"\n{'='*60}")
    print(f"  {len(silver_files)} MLV Silver generadas correctamente.")
    print("  Gold (gld_pricing_dataset) no se genera — tiene CTEs custom.")
    print("  Para desplegar: ejecutar silver/generated/00_deploy_silver_generated.sql")
    print(f"{'='*60}\n")


if __name__ == "__main__":
    main()
