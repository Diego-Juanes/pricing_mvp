-- =============================================================================
-- deploy_all.sql
-- Script maestro de despliegue completo del proyecto
-- Orden estricto: Bronze setup → Silver → Gold
--
-- Ejecutar en un Fabric Notebook, celda por celda o completo.
-- Es idempotente: se puede re-ejecutar sin romper nada (OR REPLACE / IF NOT EXISTS).
--
-- Prerequisitos:
--   1. Workspace pricing_dev creado con capacidad F4 asignada
--   2. Lakehouse creado con esquemas: bronze, silver, gold
--   3. Tablas Bronze cargadas (via generate_bronze.py o pipelines de Data Factory)
--   4. brz_tiendas cargada manualmente (tabla de referencia SAP vs Oracle)
--
-- Autor: ingenieria-datos | pricing-mvp
-- =============================================================================


-- ════════════════════════════════════════════════════════════════════════════
-- BLOQUE 0: Setup inicial de esquemas
-- ════════════════════════════════════════════════════════════════════════════

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS control;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;


-- ════════════════════════════════════════════════════════════════════════════
-- BLOQUE 1: Habilitar CDF en tablas Bronze
-- Permite incremental refresh en las MLV Silver
-- ════════════════════════════════════════════════════════════════════════════

ALTER TABLE bronze.brz_maestro_productos
    SET TBLPROPERTIES (delta.enableChangeDataFeed = true);

ALTER TABLE bronze.brz_ventas
    SET TBLPROPERTIES (delta.enableChangeDataFeed = true);

ALTER TABLE bronze.brz_stock
    SET TBLPROPERTIES (delta.enableChangeDataFeed = true);

ALTER TABLE bronze.brz_competencia
    SET TBLPROPERTIES (delta.enableChangeDataFeed = true);

ALTER TABLE bronze.brz_tiendas
    SET TBLPROPERTIES (delta.enableChangeDataFeed = true);


-- ════════════════════════════════════════════════════════════════════════════
-- BLOQUE 2: Silver — orden estricto por dependencias
-- ════════════════════════════════════════════════════════════════════════════

-- 2.1 Sin dependencias Silver → primeras en desplegarse
-- Ver silver/01_slv_maestro_productos.sql
-- Ver silver/02_slv_tiendas.sql

-- [pegar contenido de 01_slv_maestro_productos.sql]
-- [pegar contenido de 02_slv_tiendas.sql]

-- 2.2 Dependen de maestro_productos y tiendas
-- Ver silver/03_slv_ventas.sql
-- Ver silver/04_slv_stock.sql
-- Ver silver/05_slv_competencia.sql

-- [pegar contenido de 03_slv_ventas.sql]
-- [pegar contenido de 04_slv_stock.sql]
-- [pegar contenido de 05_slv_competencia.sql]


-- ════════════════════════════════════════════════════════════════════════════
-- BLOQUE 3: Habilitar CDF en Silver
-- ════════════════════════════════════════════════════════════════════════════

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


-- ════════════════════════════════════════════════════════════════════════════
-- BLOQUE 4: Gold
-- ════════════════════════════════════════════════════════════════════════════

-- Ver gold/01_gld_pricing_dataset.sql
-- [pegar contenido de 01_gld_pricing_dataset.sql]


-- ════════════════════════════════════════════════════════════════════════════
-- BLOQUE 5: Refresh inicial y verificación
-- ════════════════════════════════════════════════════════════════════════════

-- Forzar refresh completo inicial en orden de dependencias
REFRESH MATERIALIZED LAKE VIEW silver.slv_maestro_productos FULL;
REFRESH MATERIALIZED LAKE VIEW silver.slv_tiendas FULL;
REFRESH MATERIALIZED LAKE VIEW silver.slv_ventas FULL;
REFRESH MATERIALIZED LAKE VIEW silver.slv_stock FULL;
REFRESH MATERIALIZED LAKE VIEW silver.slv_competencia FULL;
REFRESH MATERIALIZED LAKE VIEW gold.gld_pricing_dataset FULL;

-- Verificación final
SHOW MATERIALIZED LAKE VIEWS IN silver;
SHOW MATERIALIZED LAKE VIEWS IN gold;
