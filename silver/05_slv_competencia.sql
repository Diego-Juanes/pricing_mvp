-- =============================================================================
-- slv_competencia
-- Bronze → Silver: Relevamiento de precios de competencia
--
-- Transformaciones aplicadas:
--   - fecha: STRING → DATE
--   - precio_competencia: STRING → DECIMAL
--   - flag_promo: STRING → BOOLEAN
--   - competidor: normalizado a catálogo controlado (UPPER + TRIM)
--   - id_producto: validado via FK contra slv_maestro_productos
--   - PK compuesta: hash(fecha, id_producto, competidor)
--
-- DQ Rules:
--   - precio_competencia > 0 (precio inválido se descarta)
--   - fecha válida
--   - id_producto debe existir en slv_maestro_productos
--   - competidor no puede ser nulo
--
-- Nota sobre granularidad:
--   La competencia llega semanal (relevamiento cada lunes).
--   El 75% de los productos tienen dato de competencia (confirmado por cliente).
--   El 15% de relevamientos semanales tienen ausencias por producto/competidor.
--   Estos gaps son esperados y se manejan en Gold via LEFT JOIN.
--
-- Dependencias:
--   - bronze.brz_competencia
--   - silver.slv_maestro_productos (valida FK de producto)
--
-- Refresh: semanal (o cuando se carga nuevo relevamiento)
-- Autor: ingenieria-datos | pricing-mvp
-- =============================================================================

CREATE OR REPLACE MATERIALIZED LAKE VIEW silver.slv_competencia
(
    CONSTRAINT precio_valido    CHECK (precio_competencia > 0)  ON MISMATCH DROP,
    CONSTRAINT fecha_valida     CHECK (fecha IS NOT NULL)       ON MISMATCH DROP,
    CONSTRAINT competidor_valido CHECK (competidor IS NOT NULL) ON MISMATCH DROP
)
PARTITIONED BY (fecha)
COMMENT "Precios de competencia - capa Silver. Relevamiento semanal, 75% cobertura de productos."
TBLPROPERTIES (
    "pricing_mvp.capa"         = "silver",
    "pricing_mvp.fuente"       = "manual_externo",
    "pricing_mvp.entidad"      = "competencia",
    "pricing_mvp.frecuencia"   = "semanal",
    "pricing_mvp.orden_refresh"= "3"
)
AS
SELECT
    -- PK compuesta
    MD5(CONCAT(
        CAST(TO_DATE(c.fecha, 'yyyy-MM-dd') AS STRING), '|',
        TRIM(c.id_producto_vital), '|',
        UPPER(TRIM(c.competidor))
    ))                                                           AS competencia_id,

    -- Fecha del relevamiento
    TO_DATE(c.fecha, 'yyyy-MM-dd')                               AS fecha,

    -- id_producto validado via FK (INNER JOIN descarta productos desconocidos)
    mp.id_producto                                               AS id_producto,

    -- Competidor: normalizado a UPPER para evitar duplicados por capitalización
    UPPER(TRIM(c.competidor))                                    AS competidor,

    -- Precio tipado
    CAST(c.precio_competencia AS DECIMAL(12,2))                  AS precio_competencia,

    -- Promo del competidor
    CASE TRIM(c.flag_promo)
        WHEN '1' THEN TRUE
        WHEN 'S' THEN TRUE
        ELSE FALSE
    END                                                          AS flag_promo,

    -- Trazabilidad operativa (quién cargó el dato)
    c._cargado_por                                               AS _cargado_por,
    c._ingestion_id                                              AS _brz_ingestion_id,
    CAST(c._ingestion_ts AS TIMESTAMP)                           AS _brz_ingestion_ts,
    CURRENT_TIMESTAMP()                                          AS _updated_ts

FROM bronze.brz_competencia c

-- FK check: solo productos que existen en el maestro
INNER JOIN silver.slv_maestro_productos mp
    ON TRIM(c.id_producto_vital) = mp.id_producto

WHERE TRIM(c.fecha)              IS NOT NULL
  AND TRIM(c.fecha)              != ''
  AND TRIM(c.id_producto_vital)  IS NOT NULL
  AND TRIM(c.competidor)         IS NOT NULL
  AND TRIM(c.competidor)         != ''
  AND TRIM(c.precio_competencia) IS NOT NULL
  AND CAST(c.precio_competencia AS DECIMAL(12,2)) > 0
