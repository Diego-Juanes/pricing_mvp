-- =============================================================================
-- slv_maestro_productos
-- Bronze → Silver: Maestro de productos desde SAP BW
--
-- Transformaciones aplicadas:
--   - Tipado de todos los campos (Bronze llega 100% STRING)
--   - Normalización de marca_propia: SAP envía "S"/"N" → BOOLEAN
--   - Normalización de unidad_medida a enum controlado: LT / KG / UN
--   - Trim de strings
--   - Flag de producto activo (siempre true en carga inicial — SAP filtra inactivos)
--
-- DQ Rules:
--   - id_producto no puede ser nulo
--   - nombre no puede ser nulo
--   - unidad_medida debe ser valor conocido
--
-- Dependencias: bronze.brz_maestro_productos
-- Refresh: diario (delta de cambios desde SAP BW)
-- Autor: ingenieria-datos | pricing-mvp
-- =============================================================================

CREATE OR REPLACE MATERIALIZED LAKE VIEW silver.slv_maestro_productos
(
    CONSTRAINT pk_id_producto      CHECK (id_producto IS NOT NULL)  ON MISMATCH DROP,
    CONSTRAINT nombre_no_nulo      CHECK (nombre IS NOT NULL)       ON MISMATCH DROP,
    CONSTRAINT unidad_medida_valid CHECK (unidad_medida IN ('LT', 'KG', 'UN')) ON MISMATCH DROP
)
PARTITIONED BY (subcategoria)
COMMENT "Maestro de productos SAP BW - capa Silver. Tipado, normalizado y con DQ rules."
TBLPROPERTIES (
    "pricing_mvp.capa"   = "silver",
    "pricing_mvp.fuente" = "sap_bw",
    "pricing_mvp.entidad"= "maestro_productos"
)
AS
SELECT
    -- Clave
    TRIM(id_producto)                                           AS id_producto,

    -- Atributos descriptivos
    TRIM(nombre)                                                AS nombre,
    TRIM(marca)                                                 AS marca,

    -- SAP envía "S" = Sí / "N" = No para marca propia
    CASE UPPER(TRIM(marca_propia))
        WHEN 'S' THEN TRUE
        WHEN '1' THEN TRUE
        ELSE FALSE
    END                                                         AS marca_propia,

    TRIM(subcategoria)                                          AS subcategoria,

    -- Normalización a enum controlado
    CASE UPPER(TRIM(unidad_medida))
        WHEN 'LT'  THEN 'LT'
        WHEN 'L'   THEN 'LT'   -- alias común en SAP
        WHEN 'KG'  THEN 'KG'
        WHEN 'KGS' THEN 'KG'   -- alias común en SAP
        WHEN 'UN'  THEN 'UN'
        WHEN 'UND' THEN 'UN'
        WHEN 'EA'  THEN 'UN'   -- Each — alias SAP internacional
        ELSE UPPER(TRIM(unidad_medida))
    END                                                         AS unidad_medida,

    -- Productos activos: SAP BW solo exporta activos en el DataSource estándar
    TRUE                                                        AS activo,

    -- Trazabilidad
    _ingestion_id                                               AS _brz_ingestion_id,
    CAST(_ingestion_ts AS TIMESTAMP)                            AS _brz_ingestion_ts,
    CURRENT_TIMESTAMP()                                         AS _updated_ts

FROM bronze.brz_maestro_productos
WHERE TRIM(id_producto) IS NOT NULL
  AND TRIM(id_producto) != ''
