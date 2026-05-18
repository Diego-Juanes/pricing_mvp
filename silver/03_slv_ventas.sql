-- =============================================================================
-- slv_ventas
-- Bronze → Silver: Ventas transaccionales desde SAP BW
--
-- Transformaciones aplicadas:
--   - fecha: STRING "YYYYMMDD" (formato SAP) → DATE
--   - cantidad, precios, descuentos: STRING → DECIMAL
--   - flag_promo: "0"/"1" STRING → BOOLEAN
--   - id_tienda: clave SAP → clave unificada via JOIN con slv_tiendas
--   - precio_con_descuento: calculado
--   - PK compuesta: hash(id_ticket, id_producto)
--
-- DQ Rules:
--   - precio_unitario_neto > 0 (filas con precio inválido se descartan)
--   - cantidad >= 0
--   - fecha válida (no nula después del parse)
--   - id_tienda debe existir en slv_tiendas (FK check via INNER JOIN)
--   - id_producto debe existir en slv_maestro_productos (FK check via INNER JOIN)
--
-- Dependencias:
--   - bronze.brz_ventas
--   - silver.slv_tiendas          (resuelve clave SAP → clave unificada)
--   - silver.slv_maestro_productos (valida FK de producto)
--
-- Refresh: diario
-- Partición: fecha (DATE) — optimiza queries por rango de fechas
-- Autor: ingenieria-datos | pricing-mvp
-- =============================================================================

CREATE OR REPLACE MATERIALIZED LAKE VIEW silver.slv_ventas
(
    CONSTRAINT precio_valido    CHECK (precio_unitario_neto > 0)  ON MISMATCH DROP,
    CONSTRAINT cantidad_valida  CHECK (cantidad >= 0)             ON MISMATCH DROP,
    CONSTRAINT descuento_valido CHECK (monto_descuento >= 0)      ON MISMATCH DROP,
    CONSTRAINT fecha_valida     CHECK (fecha IS NOT NULL)         ON MISMATCH DROP
)
PARTITIONED BY (fecha)
COMMENT "Ventas transaccionales SAP BW - capa Silver. Tipado, FK validadas, precio_con_descuento calculado."
TBLPROPERTIES (
    "pricing_mvp.capa"    = "silver",
    "pricing_mvp.fuente"  = "sap_bw",
    "pricing_mvp.entidad" = "ventas",
    "pricing_mvp.orden_refresh" = "3"   -- después de slv_tiendas y slv_maestro_productos
)
AS
SELECT
    -- PK compuesta
    MD5(CONCAT(TRIM(v.id_ticket), '|', TRIM(v.id_producto)))    AS venta_id,

    -- Fecha: SAP BW envía "YYYYMMDD" como STRING
    TO_DATE(v.fecha, 'yyyyMMdd')                                 AS fecha,

    -- id_tienda: resolución SAP → clave unificada via slv_tiendas
    -- El INNER JOIN actúa como FK check: ventas sin tienda conocida se descartan
    t.id_tienda                                                  AS id_tienda,

    -- id_producto: validado via INNER JOIN con slv_maestro_productos
    mp.id_producto                                               AS id_producto,

    -- Ticket original para trazabilidad
    TRIM(v.id_ticket)                                            AS id_ticket,

    -- Cantidades y precios tipados
    CAST(v.cantidad AS DECIMAL(12,3))                            AS cantidad,
    CAST(v.precio_unitario_neto AS DECIMAL(12,2))                AS precio_unitario_neto,

    -- Descuento: default 0 si viene vacío o nulo
    COALESCE(
        NULLIF(CAST(
            CASE WHEN TRIM(v.monto_descuento) = '' THEN '0'
                 ELSE v.monto_descuento
            END AS DECIMAL(12,2)), 0.0), 0.0
    )                                                            AS monto_descuento,

    -- Tipo de descuento: normalizado a mayúsculas
    CASE
        WHEN TRIM(v.tipo_descuento) = '' THEN NULL
        ELSE UPPER(TRIM(v.tipo_descuento))
    END                                                          AS tipo_descuento,

    -- Promo: SAP envía "0"/"1" como STRING
    CASE TRIM(v.flag_promo)
        WHEN '1' THEN TRUE
        WHEN 'S' THEN TRUE
        ELSE FALSE
    END                                                          AS flag_promo,

    -- Campo calculado: precio efectivo después de descuento
    CAST(v.precio_unitario_neto AS DECIMAL(12,2)) -
    COALESCE(
        NULLIF(CAST(
            CASE WHEN TRIM(v.monto_descuento) = '' THEN '0'
                 ELSE v.monto_descuento
            END AS DECIMAL(12,2)), 0.0), 0.0
    )                                                            AS precio_con_descuento,

    -- Trazabilidad
    v._ingestion_id                                              AS _brz_ingestion_id,
    CAST(v._ingestion_ts AS TIMESTAMP)                           AS _brz_ingestion_ts,
    CURRENT_TIMESTAMP()                                          AS _updated_ts

FROM bronze.brz_ventas v

-- FK check + resolución de clave: SAP id_tienda → id_tienda unificado
INNER JOIN silver.slv_tiendas t
    ON TRIM(v.id_tienda) = t.id_tienda_sap

-- FK check: producto debe existir en el maestro
INNER JOIN silver.slv_maestro_productos mp
    ON TRIM(v.id_producto) = mp.id_producto

-- Filtro base: registros con datos mínimos usables
WHERE TRIM(v.id_ticket)   IS NOT NULL
  AND TRIM(v.id_ticket)   != ''
  AND TRIM(v.id_producto) IS NOT NULL
  AND TRIM(v.fecha)       IS NOT NULL
  AND TRIM(v.fecha)       != ''
  AND TRIM(v.precio_unitario_neto) IS NOT NULL
  AND CAST(v.precio_unitario_neto AS DECIMAL(12,2)) > 0
