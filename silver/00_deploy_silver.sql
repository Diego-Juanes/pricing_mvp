-- =============================================================================
-- deploy_silver.sql
-- Script maestro de despliegue Silver — ejecutar en orden estricto
--
-- Orden de ejecución (respeta dependencias):
--   1. slv_maestro_productos  → sin dependencias Silver
--   2. slv_tiendas            → sin dependencias Silver
--   3. slv_ventas             → depende de (1) y (2)
--   4. slv_stock              → depende de (1) y (2)
--   5. slv_competencia        → depende de (1)
--
-- Fabric gestiona el refresh automático respetando este orden una vez
-- desplegadas. Este script solo se necesita para el despliegue inicial
-- o cuando se hace un DROP + CREATE por cambio de definición.
--
-- Uso en Fabric Notebook:
--   spark.sql(open("silver/deploy_silver.sql").read())
--   O ejecutar cada bloque individualmente en celdas separadas.
-- =============================================================================


-- ── PASO 1: Maestro de productos ─────────────────────────────────────────────
-- Sin dependencias Silver. Primera en desplegarse.

CREATE OR REPLACE MATERIALIZED LAKE VIEW silver.slv_maestro_productos
(
    CONSTRAINT pk_id_producto      CHECK (id_producto IS NOT NULL)  ON MISMATCH DROP,
    CONSTRAINT nombre_no_nulo      CHECK (nombre IS NOT NULL)       ON MISMATCH DROP,
    CONSTRAINT unidad_medida_valid CHECK (unidad_medida IN ('LT', 'KG', 'UN')) ON MISMATCH DROP
)
PARTITIONED BY (subcategoria)
COMMENT "Maestro de productos SAP BW - capa Silver."
TBLPROPERTIES ("pricing_mvp.capa"="silver","pricing_mvp.fuente"="sap_bw","pricing_mvp.orden_refresh"="1")
AS
SELECT
    TRIM(id_producto)                                           AS id_producto,
    TRIM(nombre)                                                AS nombre,
    TRIM(marca)                                                 AS marca,
    CASE UPPER(TRIM(marca_propia))
        WHEN 'S' THEN TRUE WHEN '1' THEN TRUE ELSE FALSE
    END                                                         AS marca_propia,
    TRIM(subcategoria)                                          AS subcategoria,
    CASE UPPER(TRIM(unidad_medida))
        WHEN 'LT'  THEN 'LT' WHEN 'L'   THEN 'LT'
        WHEN 'KG'  THEN 'KG' WHEN 'KGS' THEN 'KG'
        WHEN 'UN'  THEN 'UN' WHEN 'UND' THEN 'UN' WHEN 'EA' THEN 'UN'
        ELSE UPPER(TRIM(unidad_medida))
    END                                                         AS unidad_medida,
    TRUE                                                        AS activo,
    _ingestion_id                                               AS _brz_ingestion_id,
    CAST(_ingestion_ts AS TIMESTAMP)                            AS _brz_ingestion_ts,
    CURRENT_TIMESTAMP()                                         AS _updated_ts
FROM bronze.brz_maestro_productos
WHERE TRIM(id_producto) IS NOT NULL AND TRIM(id_producto) != '';


-- ── PASO 2: Tiendas ───────────────────────────────────────────────────────────
-- Tabla de referencia. Sin dependencias Silver.
-- ON MISMATCH FAIL: cualquier problema en esta tabla es bloqueante.

CREATE OR REPLACE MATERIALIZED LAKE VIEW silver.slv_tiendas
(
    CONSTRAINT pk_id_tienda    CHECK (id_tienda IS NOT NULL)        ON MISMATCH FAIL,
    CONSTRAINT sap_no_nulo     CHECK (id_tienda_sap IS NOT NULL)    ON MISMATCH FAIL,
    CONSTRAINT oracle_no_nulo  CHECK (id_tienda_oracle IS NOT NULL) ON MISMATCH FAIL,
    CONSTRAINT nombre_no_nulo  CHECK (nombre_tienda IS NOT NULL)    ON MISMATCH FAIL
)
COMMENT "Referencia de tiendas. Unifica claves SAP vs Oracle."
TBLPROPERTIES ("pricing_mvp.capa"="silver","pricing_mvp.fuente"="referencia_manual","pricing_mvp.orden_refresh"="1")
AS
SELECT
    id_tienda,
    id_tienda_sap,
    id_tienda_oracle,
    TRIM(nombre_tienda)  AS nombre_tienda,
    TRIM(region)         AS region,
    CURRENT_TIMESTAMP()  AS _updated_ts
FROM bronze.brz_tiendas
WHERE id_tienda IS NOT NULL;


-- ── PASO 3a: Ventas ───────────────────────────────────────────────────────────
-- Depende de slv_tiendas (resolución clave SAP) y slv_maestro_productos (FK).

CREATE OR REPLACE MATERIALIZED LAKE VIEW silver.slv_ventas
(
    CONSTRAINT precio_valido    CHECK (precio_unitario_neto > 0) ON MISMATCH DROP,
    CONSTRAINT cantidad_valida  CHECK (cantidad >= 0)            ON MISMATCH DROP,
    CONSTRAINT descuento_valido CHECK (monto_descuento >= 0)     ON MISMATCH DROP,
    CONSTRAINT fecha_valida     CHECK (fecha IS NOT NULL)        ON MISMATCH DROP
)
PARTITIONED BY (fecha)
COMMENT "Ventas transaccionales SAP BW - capa Silver."
TBLPROPERTIES ("pricing_mvp.capa"="silver","pricing_mvp.fuente"="sap_bw","pricing_mvp.orden_refresh"="3")
AS
SELECT
    MD5(CONCAT(TRIM(v.id_ticket), '|', TRIM(v.id_producto)))    AS venta_id,
    TO_DATE(v.fecha, 'yyyyMMdd')                                 AS fecha,
    t.id_tienda                                                  AS id_tienda,
    mp.id_producto                                               AS id_producto,
    TRIM(v.id_ticket)                                            AS id_ticket,
    CAST(v.cantidad AS DECIMAL(12,3))                            AS cantidad,
    CAST(v.precio_unitario_neto AS DECIMAL(12,2))                AS precio_unitario_neto,
    COALESCE(NULLIF(CAST(
        CASE WHEN TRIM(v.monto_descuento)='' THEN '0' ELSE v.monto_descuento END
        AS DECIMAL(12,2)),0.0),0.0)                              AS monto_descuento,
    CASE WHEN TRIM(v.tipo_descuento)='' THEN NULL
         ELSE UPPER(TRIM(v.tipo_descuento)) END                  AS tipo_descuento,
    CASE TRIM(v.flag_promo) WHEN '1' THEN TRUE WHEN 'S' THEN TRUE ELSE FALSE END AS flag_promo,
    CAST(v.precio_unitario_neto AS DECIMAL(12,2)) -
        COALESCE(NULLIF(CAST(
            CASE WHEN TRIM(v.monto_descuento)='' THEN '0' ELSE v.monto_descuento END
            AS DECIMAL(12,2)),0.0),0.0)                          AS precio_con_descuento,
    v._ingestion_id                                              AS _brz_ingestion_id,
    CAST(v._ingestion_ts AS TIMESTAMP)                           AS _brz_ingestion_ts,
    CURRENT_TIMESTAMP()                                          AS _updated_ts
FROM bronze.brz_ventas v
INNER JOIN silver.slv_tiendas t         ON TRIM(v.id_tienda)   = t.id_tienda_sap
INNER JOIN silver.slv_maestro_productos mp ON TRIM(v.id_producto) = mp.id_producto
WHERE TRIM(v.id_ticket)!='' AND TRIM(v.id_producto)!=''
  AND TRIM(v.fecha)!=''
  AND CAST(v.precio_unitario_neto AS DECIMAL(12,2)) > 0;


-- ── PASO 3b: Stock ────────────────────────────────────────────────────────────
-- Depende de slv_tiendas (resolución clave Oracle) y slv_maestro_productos.

CREATE OR REPLACE MATERIALIZED LAKE VIEW silver.slv_stock
(
    CONSTRAINT stock_no_negativo CHECK (stock_final_dia >= 0) ON MISMATCH DROP,
    CONSTRAINT fecha_valida      CHECK (fecha IS NOT NULL)    ON MISMATCH DROP
)
PARTITIONED BY (fecha)
COMMENT "Stock EOD Oracle - capa Silver. Clave Oracle resuelta a clave unificada."
TBLPROPERTIES ("pricing_mvp.capa"="silver","pricing_mvp.fuente"="oracle_jdbc","pricing_mvp.orden_refresh"="3")
AS
SELECT
    MD5(CONCAT(
        CAST(TO_DATE(s.fecha,'yyyy-MM-dd') AS STRING),'|',
        t.id_tienda,'|',TRIM(s.id_producto)
    ))                                                           AS stock_id,
    TO_DATE(s.fecha, 'yyyy-MM-dd')                               AS fecha,
    t.id_tienda                                                  AS id_tienda,
    mp.id_producto                                               AS id_producto,
    CAST(s.stock_final_dia AS DECIMAL(12,3))                     AS stock_final_dia,
    s._ingestion_id                                              AS _brz_ingestion_id,
    CAST(s._ingestion_ts AS TIMESTAMP)                           AS _brz_ingestion_ts,
    CURRENT_TIMESTAMP()                                          AS _updated_ts
FROM bronze.brz_stock s
INNER JOIN silver.slv_tiendas t         ON TRIM(s.id_tienda)   = t.id_tienda_oracle
INNER JOIN silver.slv_maestro_productos mp ON TRIM(s.id_producto) = mp.id_producto
WHERE TRIM(s.fecha)!='' AND TRIM(s.id_producto)!='' AND TRIM(s.id_tienda)!='';


-- ── PASO 3c: Competencia ──────────────────────────────────────────────────────
-- Depende de slv_maestro_productos (FK).

CREATE OR REPLACE MATERIALIZED LAKE VIEW silver.slv_competencia
(
    CONSTRAINT precio_valido     CHECK (precio_competencia > 0)  ON MISMATCH DROP,
    CONSTRAINT fecha_valida      CHECK (fecha IS NOT NULL)       ON MISMATCH DROP,
    CONSTRAINT competidor_valido CHECK (competidor IS NOT NULL)  ON MISMATCH DROP
)
PARTITIONED BY (fecha)
COMMENT "Precios de competencia - capa Silver. Relevamiento semanal."
TBLPROPERTIES ("pricing_mvp.capa"="silver","pricing_mvp.fuente"="manual_externo","pricing_mvp.orden_refresh"="3")
AS
SELECT
    MD5(CONCAT(
        CAST(TO_DATE(c.fecha,'yyyy-MM-dd') AS STRING),'|',
        TRIM(c.id_producto_vital),'|',
        UPPER(TRIM(c.competidor))
    ))                                                           AS competencia_id,
    TO_DATE(c.fecha, 'yyyy-MM-dd')                               AS fecha,
    mp.id_producto                                               AS id_producto,
    UPPER(TRIM(c.competidor))                                    AS competidor,
    CAST(c.precio_competencia AS DECIMAL(12,2))                  AS precio_competencia,
    CASE TRIM(c.flag_promo) WHEN '1' THEN TRUE WHEN 'S' THEN TRUE ELSE FALSE END AS flag_promo,
    c._cargado_por                                               AS _cargado_por,
    c._ingestion_id                                              AS _brz_ingestion_id,
    CAST(c._ingestion_ts AS TIMESTAMP)                           AS _brz_ingestion_ts,
    CURRENT_TIMESTAMP()                                          AS _updated_ts
FROM bronze.brz_competencia c
INNER JOIN silver.slv_maestro_productos mp ON TRIM(c.id_producto_vital) = mp.id_producto
WHERE TRIM(c.fecha)!='' AND TRIM(c.id_producto_vital)!=''
  AND TRIM(c.competidor)!=''
  AND CAST(c.precio_competencia AS DECIMAL(12,2)) > 0;


-- =============================================================================
-- Verificación post-despliegue
-- =============================================================================
SHOW MATERIALIZED LAKE VIEWS IN silver;
