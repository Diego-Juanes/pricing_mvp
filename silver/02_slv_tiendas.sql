-- =============================================================================
-- slv_tiendas
-- Tabla de referencia: unificación de claves SAP vs Oracle
--
-- Este es el punto más crítico del proyecto desde ingeniería:
-- SAP usa claves tipo "S001" y Oracle usa "ORC01" para la misma tienda.
-- Sin esta tabla, el join entre ventas (SAP) y stock (Oracle) falla silenciosamente.
--
-- En el MVP esta tabla se carga desde el generador de datos simulados.
-- En producción viene de una tabla de referencia mantenida por el equipo
-- de ingeniería en coordinación con IT del cliente.
--
-- Esta MLV es la PRIMERA que debe refrescarse — todas las demás dependen de ella.
--
-- Dependencias: bronze.brz_tiendas (tabla de referencia manual)
-- Refresh: manual (cambios poco frecuentes)
-- Autor: ingenieria-datos | pricing-mvp
-- =============================================================================

CREATE OR REPLACE MATERIALIZED LAKE VIEW silver.slv_tiendas
(
    CONSTRAINT pk_id_tienda       CHECK (id_tienda IS NOT NULL)       ON MISMATCH FAIL,
    CONSTRAINT sap_no_nulo        CHECK (id_tienda_sap IS NOT NULL)   ON MISMATCH FAIL,
    CONSTRAINT oracle_no_nulo     CHECK (id_tienda_oracle IS NOT NULL) ON MISMATCH FAIL,
    CONSTRAINT nombre_no_nulo     CHECK (nombre_tienda IS NOT NULL)   ON MISMATCH FAIL
)
COMMENT "Tabla de referencia de tiendas. Unifica claves SAP vs Oracle. Dependencia base de todas las MLV Silver."
TBLPROPERTIES (
    "pricing_mvp.capa"    = "silver",
    "pricing_mvp.fuente"  = "referencia_manual",
    "pricing_mvp.entidad" = "tiendas",
    "pricing_mvp.orden_refresh" = "1"   -- primera en refrescarse
)
AS
SELECT
    id_tienda,
    id_tienda_sap,
    id_tienda_oracle,
    TRIM(nombre_tienda)  AS nombre_tienda,
    TRIM(region)         AS region,
    CURRENT_TIMESTAMP()  AS _updated_ts

FROM bronze.brz_tiendas
WHERE id_tienda IS NOT NULL
