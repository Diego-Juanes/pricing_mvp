-- =============================================================================
-- deploy_gold.sql
-- Script de despliegue Gold — ejecutar después de deploy_silver.sql
--
-- Pasos:
--   1. Habilitar Change Data Feed (CDF) en tablas Silver fuente
--      → necesario para que Fabric pueda aplicar optimal refresh
--      → aunque Gold usa full refresh por sus agregaciones, las MLV Silver
--        intermedias sí se benefician de incremental refresh con CDF activo
--   2. Desplegar gld_pricing_dataset
--   3. Verificación post-despliegue
--
-- Autor: ingenieria-datos | pricing-mvp
-- =============================================================================


-- ── PASO 1: Habilitar CDF en tablas Silver ────────────────────────────────────
-- Requerido para incremental refresh en las MLV Silver.
-- Para Gold (con GROUP BY y window functions) Fabric usará full refresh
-- de todas formas, pero habilitarlo ahora es la práctica correcta.

ALTER TABLE silver.slv_maestro_productos
    SET TBLPROPERTIES (delta.enableChangeDataFeed = true);

ALTER TABLE silver.slv_tiendas
    SET TBLPROPERTIES (delta.enableChangeDataFeed = true);

ALTER TABLE silver.slv_ventas
    SET TBLPROPERTIES (delta.enableChangeDataFeed = true);

ALTER TABLE silver.slv_stock
    SET TBLPROPERTIES (delta.enableChangeDataFeed = true);

ALTER TABLE silver.slv_competencia
    SET TBLPROPERTIES (delta.enableChangeDataFeed = true);


-- ── PASO 2: Desplegar gld_pricing_dataset ────────────────────────────────────
-- Full refresh diario (GROUP BY + window functions + LEFT JOIN).
-- Con 2-3 productos y 2-3 tiendas el refresh es instantáneo.
-- Cuando escale a más productos, evaluar separar agregaciones en Notebook Spark.

CREATE OR REPLACE MATERIALIZED LAKE VIEW gold.gld_pricing_dataset
(
    CONSTRAINT cantidad_valida CHECK (cantidad_vendida >= 0)    ON MISMATCH DROP,
    CONSTRAINT precio_valido   CHECK (precio_promedio_neto > 0) ON MISMATCH DROP
)
PARTITIONED BY (fecha)
COMMENT "Tabla analítica Gold para modelo de pricing dinámico. Granularidad: fecha/tienda/producto. Full refresh diario."
TBLPROPERTIES (
    "pricing_mvp.capa"         = "gold",
    "pricing_mvp.entidad"      = "pricing_dataset",
    "pricing_mvp.refresh"      = "full_diario",
    "pricing_mvp.consumidores" = "modelo_xgboost,power_bi"
)
AS

WITH ventas_dia AS (
    SELECT
        fecha,
        id_tienda,
        id_producto,
        SUM(cantidad)                                           AS cantidad_vendida,
        SUM(precio_unitario_neto * cantidad) / SUM(cantidad)   AS precio_promedio_neto,
        SUM(precio_con_descuento * cantidad) / SUM(cantidad)   AS precio_efectivo_promedio,
        SUM(monto_descuento)                                   AS monto_total_descuento,
        SUM(cantidad * precio_unitario_neto)                   AS monto_total_bruto,
        MAX(CAST(flag_promo AS INT))                           AS flag_promo_dia,
        COUNT(DISTINCT id_ticket)                              AS n_tickets
    FROM silver.slv_ventas
    GROUP BY fecha, id_tienda, id_producto
),

comp_dia AS (
    SELECT
        fecha,
        id_producto,
        MIN(precio_competencia)                                AS precio_comp_min,
        AVG(precio_competencia)                                AS precio_comp_avg,
        MAX(CAST(flag_promo AS INT))                           AS comp_flag_promo,
        COUNT(DISTINCT competidor)                             AS n_competidores
    FROM silver.slv_competencia
    GROUP BY fecha, id_producto
),

stock_con_streak AS (
    SELECT
        fecha,
        id_tienda,
        id_producto,
        stock_final_dia,
        SUM(CASE WHEN stock_final_dia > 0 THEN 1 ELSE 0 END)
            OVER (
                PARTITION BY id_tienda, id_producto
                ORDER BY fecha
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            )                                                  AS _stock_ok_cumsum
    FROM silver.slv_stock
),
stock_streaks AS (
    SELECT
        fecha,
        id_tienda,
        id_producto,
        stock_final_dia,
        CASE
            WHEN stock_final_dia > 0 THEN 0
            ELSE ROW_NUMBER() OVER (
                PARTITION BY id_tienda, id_producto, _stock_ok_cumsum
                ORDER BY fecha
            )
        END                                                    AS dias_sin_stock
    FROM stock_con_streak
)

SELECT
    MD5(CONCAT(
        CAST(v.fecha AS STRING), '|', v.id_tienda, '|', v.id_producto
    ))                                                         AS row_id,
    v.fecha,
    WEEKOFYEAR(v.fecha)                                        AS semana_del_año,
    MONTH(v.fecha)                                             AS mes,
    DAYOFWEEK(v.fecha) - 1                                     AS dia_semana,
    v.id_tienda,
    t.nombre_tienda,
    t.region,
    v.id_producto,
    mp.nombre                                                  AS nombre_producto,
    mp.subcategoria,
    mp.marca,
    mp.marca_propia,
    mp.unidad_medida,
    v.cantidad_vendida,
    v.n_tickets,
    ROUND(v.precio_promedio_neto, 2)                           AS precio_promedio_neto,
    ROUND(v.precio_efectivo_promedio, 2)                       AS precio_efectivo_promedio,
    ROUND(v.monto_total_bruto, 2)                              AS monto_total_bruto,
    ROUND(v.monto_total_descuento, 2)                          AS monto_total_descuento,
    CAST(v.flag_promo_dia AS BOOLEAN)                          AS flag_promo,
    s.stock_final_dia,
    COALESCE(s.dias_sin_stock, 0)                              AS dias_sin_stock,
    ROUND(c.precio_comp_min, 2)                                AS precio_competencia_min,
    ROUND(c.precio_comp_avg, 2)                                AS precio_competencia_avg,
    c.n_competidores,
    CAST(c.comp_flag_promo AS BOOLEAN)                         AS comp_flag_promo,
    CASE
        WHEN c.precio_comp_min IS NOT NULL AND c.precio_comp_min > 0
        THEN ROUND(
            (v.precio_promedio_neto - c.precio_comp_min) / c.precio_comp_min, 4
        )
        ELSE NULL
    END                                                        AS gap_precio_vs_comp,
    CURRENT_TIMESTAMP()                                        AS _updated_ts

FROM ventas_dia v
INNER JOIN silver.slv_tiendas t
    ON v.id_tienda = t.id_tienda
INNER JOIN silver.slv_maestro_productos mp
    ON v.id_producto = mp.id_producto
LEFT JOIN stock_streaks s
    ON  v.fecha       = s.fecha
    AND v.id_tienda   = s.id_tienda
    AND v.id_producto = s.id_producto
LEFT JOIN comp_dia c
    ON  v.fecha       = c.fecha
    AND v.id_producto = c.id_producto;


-- ── PASO 3: Verificación post-despliegue ──────────────────────────────────────
SHOW MATERIALIZED LAKE VIEWS IN gold;

-- Para forzar un refresh manual inicial:
-- REFRESH MATERIALIZED LAKE VIEW gold.gld_pricing_dataset FULL;
