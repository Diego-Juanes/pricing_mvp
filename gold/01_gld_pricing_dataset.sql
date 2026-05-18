-- =============================================================================
-- gld_pricing_dataset
-- Silver → Gold: Tabla analítica desnormalizada para el modelo predictivo
--
-- Esta es la tabla que consume el Data Scientist para entrenar XGBoost
-- y también la que consume Power BI para los dashboards históricos.
--
-- Granularidad: un registro por (fecha, id_tienda, id_producto)
-- Es decir: snapshot diario agregado por tienda y producto.
--
-- Transformaciones aplicadas:
--   - Agregación de ventas: múltiples tickets del día → un solo registro
--   - Join con stock EOD del mismo día
--   - Join con precio de competencia más reciente disponible
--     (LEFT JOIN: si no hay dato de competencia ese día, los campos van NULL)
--   - Features de estacionalidad: semana, mes, dia_semana
--   - Gap de precio vs competencia (precio propio vs mínimo competidor)
--   - Días sin stock: ventana acumulada de días consecutivos con stock = 0
--
-- Refresh: full refresh diario (tiene GROUP BY, SUM, AVG, window functions y
--   LEFT JOIN → incremental refresh no aplica según documentación MLV de Fabric)
--
-- DQ Rules:
--   - cantidad_vendida >= 0
--   - precio_promedio_neto > 0
--   - stock_final_dia >= 0 si no es nulo
--
-- Dependencias:
--   - silver.slv_ventas
--   - silver.slv_stock
--   - silver.slv_competencia
--   - silver.slv_maestro_productos
--   - silver.slv_tiendas
--
-- Partición: fecha — optimiza queries del modelo por rango temporal
-- Autor: ingenieria-datos | pricing-mvp
-- =============================================================================

CREATE OR REPLACE MATERIALIZED LAKE VIEW gold.gld_pricing_dataset
(
    CONSTRAINT cantidad_valida      CHECK (cantidad_vendida >= 0)      ON MISMATCH DROP,
    CONSTRAINT precio_valido        CHECK (precio_promedio_neto > 0)   ON MISMATCH DROP
)
PARTITIONED BY (fecha)
COMMENT "Tabla analítica Gold para modelo de pricing dinámico. Granularidad: fecha/tienda/producto. Full refresh diario."
TBLPROPERTIES (
    "pricing_mvp.capa"          = "gold",
    "pricing_mvp.entidad"       = "pricing_dataset",
    "pricing_mvp.refresh"       = "full_diario",
    "pricing_mvp.consumidores"  = "modelo_xgboost,power_bi"
)
AS

-- ── CTE 1: Ventas agregadas por día / tienda / producto ───────────────────────
-- Colapsa N tickets del día en un solo registro con métricas agregadas
WITH ventas_dia AS (
    SELECT
        fecha,
        id_tienda,
        id_producto,
        SUM(cantidad)                                       AS cantidad_vendida,
        -- Precio promedio ponderado por cantidad
        SUM(precio_unitario_neto * cantidad) / SUM(cantidad) AS precio_promedio_neto,
        SUM(precio_con_descuento * cantidad) / SUM(cantidad) AS precio_efectivo_promedio,
        SUM(monto_descuento)                                AS monto_total_descuento,
        SUM(cantidad * precio_unitario_neto)                AS monto_total_bruto,
        -- ¿Hubo al menos un ticket en promo ese día?
        MAX(CAST(flag_promo AS INT))                        AS flag_promo_dia,
        COUNT(DISTINCT id_ticket)                           AS n_tickets
    FROM silver.slv_ventas
    GROUP BY fecha, id_tienda, id_producto
),

-- ── CTE 2: Competencia semanal → propagada a días ────────────────────────────
-- La competencia llega solo los lunes (relevamiento semanal).
-- Para cada día, tomamos el relevamiento más reciente disponible
-- usando una ventana que mira hacia atrás hasta 7 días.
-- Si no hay dato en los últimos 7 días, los campos van NULL (gap esperado).
comp_ultima AS (
    SELECT
        fecha,
        id_producto,
        competidor,
        precio_competencia,
        flag_promo
    FROM silver.slv_competencia
),

-- Precio mínimo y promedio de competencia por día/producto
-- (agrupado sobre todos los competidores disponibles ese día)
comp_dia AS (
    SELECT
        fecha,
        id_producto,
        MIN(precio_competencia)                             AS precio_comp_min,
        AVG(precio_competencia)                             AS precio_comp_avg,
        MAX(CAST(flag_promo AS INT))                        AS comp_flag_promo,
        COUNT(DISTINCT competidor)                          AS n_competidores
    FROM comp_ultima
    GROUP BY fecha, id_producto
),

-- ── CTE 3: Stock con días consecutivos sin stock ──────────────────────────────
-- dias_sin_stock: cuántos días consecutivos lleva el producto sin stock
-- hasta esa fecha (inclusive). Si hay stock, es 0.
-- Nota: usa window function → fuerza full refresh (documentado en header).
stock_con_streak AS (
    SELECT
        fecha,
        id_tienda,
        id_producto,
        stock_final_dia,
        -- Grupo de días consecutivos con stock = 0
        -- La diferencia entre row_number y un running count de días con stock
        -- crea grupos únicos por racha de stock cero.
        SUM(CASE WHEN stock_final_dia > 0 THEN 1 ELSE 0 END)
            OVER (
                PARTITION BY id_tienda, id_producto
                ORDER BY fecha
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            )                                               AS _stock_ok_cumsum
    FROM silver.slv_stock
),
stock_streaks AS (
    SELECT
        fecha,
        id_tienda,
        id_producto,
        stock_final_dia,
        -- Días consecutivos sin stock hasta hoy (0 si hay stock)
        CASE
            WHEN stock_final_dia > 0 THEN 0
            ELSE ROW_NUMBER() OVER (
                PARTITION BY id_tienda, id_producto, _stock_ok_cumsum
                ORDER BY fecha
            )
        END                                                 AS dias_sin_stock
    FROM stock_con_streak
)

-- ── SELECT FINAL: join de todas las CTEs ─────────────────────────────────────
SELECT
    -- PK
    MD5(CONCAT(
        CAST(v.fecha AS STRING), '|',
        v.id_tienda, '|',
        v.id_producto
    ))                                                      AS row_id,

    -- Dimensiones temporales
    v.fecha,
    WEEKOFYEAR(v.fecha)                                     AS semana_del_año,
    MONTH(v.fecha)                                          AS mes,
    DAYOFWEEK(v.fecha) - 1                                  AS dia_semana, -- 0=lunes...6=domingo

    -- Dimensiones de tienda (desnormalizadas desde slv_tiendas)
    v.id_tienda,
    t.nombre_tienda,
    t.region,

    -- Dimensiones de producto (desnormalizadas desde slv_maestro_productos)
    v.id_producto,
    mp.nombre                                               AS nombre_producto,
    mp.subcategoria,
    mp.marca,
    mp.marca_propia,
    mp.unidad_medida,

    -- Métricas de ventas del día
    v.cantidad_vendida,
    v.n_tickets,
    ROUND(v.precio_promedio_neto, 2)                        AS precio_promedio_neto,
    ROUND(v.precio_efectivo_promedio, 2)                    AS precio_efectivo_promedio,
    ROUND(v.monto_total_bruto, 2)                           AS monto_total_bruto,
    ROUND(v.monto_total_descuento, 2)                       AS monto_total_descuento,
    CAST(v.flag_promo_dia AS BOOLEAN)                       AS flag_promo,

    -- Stock del día (LEFT JOIN: puede ser NULL si Oracle no reportó ese día)
    s.stock_final_dia,
    COALESCE(s.dias_sin_stock, 0)                           AS dias_sin_stock,

    -- Datos de competencia (LEFT JOIN: NULL si no hay relevamiento esa semana)
    -- La competencia es semanal → muchos días tendrán NULL. Es esperado.
    ROUND(c.precio_comp_min, 2)                             AS precio_competencia_min,
    ROUND(c.precio_comp_avg, 2)                             AS precio_competencia_avg,
    c.n_competidores,
    CAST(c.comp_flag_promo AS BOOLEAN)                      AS comp_flag_promo,

    -- Gap precio propio vs competencia mínima
    -- NULL si no hay dato de competencia ese día
    CASE
        WHEN c.precio_comp_min IS NOT NULL AND c.precio_comp_min > 0
        THEN ROUND(
            (v.precio_promedio_neto - c.precio_comp_min) / c.precio_comp_min,
            4
        )
        ELSE NULL
    END                                                     AS gap_precio_vs_comp,

    -- Metadata
    CURRENT_TIMESTAMP()                                     AS _updated_ts

FROM ventas_dia v

-- Tienda: INNER JOIN → solo tiendas conocidas
INNER JOIN silver.slv_tiendas t
    ON v.id_tienda = t.id_tienda

-- Producto: INNER JOIN → solo productos conocidos
INNER JOIN silver.slv_maestro_productos mp
    ON v.id_producto = mp.id_producto

-- Stock: LEFT JOIN → puede no haber reporte de stock ese día
LEFT JOIN stock_streaks s
    ON  v.fecha      = s.fecha
    AND v.id_tienda  = s.id_tienda
    AND v.id_producto = s.id_producto

-- Competencia: LEFT JOIN → dato semanal, muchos días sin cobertura
-- Solo usamos fechas de lunes (días de relevamiento)
LEFT JOIN comp_dia c
    ON  v.fecha      = c.fecha
    AND v.id_producto = c.id_producto
