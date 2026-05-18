-- =============================================================================
-- slv_stock
-- Bronze → Silver: Stock EOD desde Oracle
--
-- Transformaciones aplicadas:
--   - fecha: STRING "YYYY-MM-DD" (formato Oracle, distinto a SAP) → DATE
--   - stock_final_dia: STRING → DECIMAL
--   - id_tienda: clave Oracle → clave unificada via JOIN con slv_tiendas
--     ESTE ES EL JOIN CRÍTICO: Oracle usa "ORC01", SAP usa "S001"
--   - PK compuesta: hash(fecha, id_tienda, id_producto)
--
-- DQ Rules:
--   - stock_final_dia >= 0 (stock negativo es error de sistema, se descarta)
--   - fecha válida
--   - id_tienda debe existir en slv_tiendas (via id_tienda_oracle)
--   - id_producto debe existir en slv_maestro_productos
--
-- Dependencias:
--   - bronze.brz_stock
--   - silver.slv_tiendas           (resuelve clave Oracle → clave unificada)
--   - silver.slv_maestro_productos (valida FK de producto)
--
-- Refresh: diario (snapshot EOD)
-- Partición: fecha
-- Autor: ingenieria-datos | pricing-mvp
-- =============================================================================

CREATE OR REPLACE MATERIALIZED LAKE VIEW silver.slv_stock
(
    CONSTRAINT stock_no_negativo CHECK (stock_final_dia >= 0) ON MISMATCH DROP,
    CONSTRAINT fecha_valida      CHECK (fecha IS NOT NULL)    ON MISMATCH DROP
)
PARTITIONED BY (fecha)
COMMENT "Stock EOD Oracle - capa Silver. Clave Oracle resuelta a clave unificada via slv_tiendas."
TBLPROPERTIES (
    "pricing_mvp.capa"    = "silver",
    "pricing_mvp.fuente"  = "oracle_jdbc",
    "pricing_mvp.entidad" = "stock",
    "pricing_mvp.orden_refresh" = "3"
)
AS
SELECT
    -- PK compuesta
    MD5(CONCAT(
        CAST(TO_DATE(s.fecha, 'yyyy-MM-dd') AS STRING), '|',
        t.id_tienda, '|',
        TRIM(s.id_producto)
    ))                                                           AS stock_id,

    -- Fecha: Oracle envía "YYYY-MM-DD" (distinto al "YYYYMMDD" de SAP)
    TO_DATE(s.fecha, 'yyyy-MM-dd')                               AS fecha,

    -- id_tienda: resolución Oracle → clave unificada
    -- NOTA: el JOIN es por id_tienda_oracle, no id_tienda_sap
    t.id_tienda                                                  AS id_tienda,

    -- id_producto validado via FK
    mp.id_producto                                               AS id_producto,

    -- Stock tipado
    CAST(s.stock_final_dia AS DECIMAL(12,3))                     AS stock_final_dia,

    -- Trazabilidad
    s._ingestion_id                                              AS _brz_ingestion_id,
    CAST(s._ingestion_ts AS TIMESTAMP)                           AS _brz_ingestion_ts,
    CURRENT_TIMESTAMP()                                          AS _updated_ts

FROM bronze.brz_stock s

-- FK check + resolución: Oracle id_tienda → id_tienda unificado
-- INNER JOIN: registros con tienda desconocida se descartan (DQ implícita)
INNER JOIN silver.slv_tiendas t
    ON TRIM(s.id_tienda) = t.id_tienda_oracle

-- FK check: producto debe existir en el maestro
INNER JOIN silver.slv_maestro_productos mp
    ON TRIM(s.id_producto) = mp.id_producto

WHERE TRIM(s.fecha)       IS NOT NULL
  AND TRIM(s.fecha)       != ''
  AND TRIM(s.id_producto) IS NOT NULL
  AND TRIM(s.id_tienda)   IS NOT NULL
