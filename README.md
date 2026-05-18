# MVP Smart Pricing — Ingeniería de Datos

Proyecto de pricing dinámico sobre **Microsoft Fabric** para cadena de supermercados mayoristas.
Arquitectura medallion (Bronze → Silver → Gold) con Materialized Lake Views declarativas
y framework metadata-driven inspirado en *"Building Medallion Architectures"* (Strengholt, O'Reilly).

---

## Estructura del repositorio

```text
pricing_mvp/
├── config/
│   └── proyecto.yml              # Scope, fuentes y parámetros centrales
├── src/
│   ├── config.py                 # Módulo reutilizable — importar en todos los notebooks
│   └── generate_bronze.py        # Generador de datos simulados (5 entidades Bronze)
├── notebooks/
│   ├── 00_init_bronze_delta.py   # [FABRIC] Setup inicial: Parquet → Delta tables
│   ├── 01_watermark_manager.py   # Gestión de watermark para ingesta incremental
│   ├── 02_ingest_bronze.py       # Ingesta incremental Bronze (SAP BW + Oracle)
│   ├── 03_refresh_mlv.py         # Refresh de MLV Silver y Gold
│   ├── 05_init_metadata.py       # [FABRIC] Inicializa metastore en esquema control
│   └── 06_generate_mlv.py        # Generador metadata-driven de MLV Silver
├── silver/
│   ├── 00_deploy_silver.sql      # Deploy Silver (versión manual — referencia)
│   ├── 01_slv_maestro_productos.sql
│   ├── 02_slv_tiendas.sql
│   ├── 03_slv_ventas.sql
│   ├── 04_slv_stock.sql
│   ├── 05_slv_competencia.sql
│   └── generated/                # ← MLV generadas automáticamente por 06_generate_mlv.py
│       ├── 00_deploy_silver_generated.sql
│       └── *.sql
├── gold/
│   ├── 00_deploy_gold.sql        # Deploy Gold con CDF habilitado en Silver
│   └── 01_gld_pricing_dataset.sql
├── pipelines/
│   └── pl_ingest_bronze_diario.json  # Pipeline Data Factory (orquestador diario)
└── 00_deploy_all.sql             # Script maestro de despliegue completo
```

---

## Arquitectura

```text
Fuentes on-premise          Conectividad          Microsoft Fabric
─────────────────           ────────────          ──────────────────────────────────────
SAP BW (ventas,      ──→   Gateway /      ──→    Bronze (Delta tables, raw as-is)
  maestro productos)        ExpressRoute           ↓  [MLV generadas desde metadatos]
Oracle (stock EOD)   ──→                  ──→    Silver (tipado, DQ, FK validadas)
Competencia (manual) ──→   OneLake Files  ──→     ↓  [MLV con CTEs complejas]
                                                   Gold   (analítico, modelo + Power BI)
                                                   ↓
                                              Fabric Notebooks (XGBoost scoring)
                                                   ↓
                                              Copilot Studio + Azure OpenAI (agente)
```

### Esquemas del Lakehouse

| Esquema | Contenido |
| --- | --- |
| `bronze` | Tablas Delta raw as-is. Todos los campos STRING. Append-only. |
| `silver` | MLV tipadas, limpias, FK validadas. |
| `gold` | MLV analíticas desnormalizadas para modelo y Power BI. |
| `control` | Metastore (`_meta_*`) y watermark de ingesta. Sin datos de negocio. |

---

## Inicio rápido — desarrollo local

```bash
pip install -r requirements.txt

# Genera las 5 entidades Bronze simuladas (24 meses de historia)
python src/generate_bronze.py --meses 24 --seed 42

# Verifica los datos generados
python -c "import pandas as pd; print(pd.read_parquet('data/bronze/brz_ventas/brz_ventas.parquet').head())"
```

---

## Secuencia de setup en Fabric

Ejecutar en orden estricto. Cada paso depende del anterior.

### Paso 0 — Prerrequisitos

- Workspace `pricing_dev` creado con capacidad **F4** asignada
- Lakehouse creado y adjuntado al workspace
- Git conectado al repositorio

### Paso 1 — Subir datos simulados al Lakehouse

```text
Files/ del Lakehouse → subir carpeta data/bronze/ completa
```

### Paso 2 — Inicializar tablas Bronze como Delta

```text
Abrir notebooks/00_init_bronze_delta.py como Notebook en Fabric
Adjuntar el Lakehouse → Ejecutar todas las celdas
```

Resultado: 5 tablas Delta en esquema `bronze` con CDF habilitado.

### Paso 3 — Inicializar metastore

```text
Abrir notebooks/05_init_metadata.py → Ejecutar todas las celdas
```

Resultado: 3 tablas en esquema `control`:

- `control._meta_entidades` — catálogo de entidades
- `control._meta_columnas`  — definición de columnas y transformaciones
- `control._meta_dq_rules`  — reglas DQ de las MLV

### Paso 4 — Generar MLV Silver desde metadatos

```text
Abrir notebooks/06_generate_mlv.py → Ejecutar
```

Resultado: archivos `.sql` en `silver/generated/`.

### Paso 5 — Desplegar Silver

```sql
-- Ejecutar silver/generated/00_deploy_silver_generated.sql
```

Resultado: 5 MLV Silver activas en el Lakehouse.

### Paso 6 — Desplegar Gold

```sql
-- Ejecutar gold/00_deploy_gold.sql
```

Resultado: `gold.gld_pricing_dataset` activa. CDF habilitado en Silver.

### Paso 7 — Activar pipeline diario

```text
Importar pipelines/pl_ingest_bronze_diario.json en Data Factory
Activar trigger tr_diario_6am (6am Argentina = 9am UTC)
```

---

## Framework metadata-driven

Inspirado en *"Building Medallion Architectures"* (Strengholt).
Adaptado a Fabric MLV en lugar de notebooks genéricos en runtime.
Metastore en esquema `control` del mismo Lakehouse en lugar de Azure SQL externo.

### Cómo funciona

```text
control._meta_entidades   ┐
control._meta_columnas    ├──→ 06_generate_mlv.py ──→ silver/generated/*.sql ──→ Fabric
control._meta_dq_rules    ┘
```

### Agregar una nueva entidad Silver

1. Insertar fila en `control._meta_entidades`
2. Insertar columnas en `control._meta_columnas`
3. Insertar reglas en `control._meta_dq_rules`
4. Correr `notebooks/06_generate_mlv.py`
5. Re-desplegar `silver/generated/00_deploy_silver_generated.sql`

**Sin tocar código.**

### Cambiar una regla DQ

```sql
UPDATE control._meta_dq_rules
SET expresion = 'precio_unitario_neto > 0.01'
WHERE entidad_id = 'slv_ventas' AND rule_id = 'precio_valido';
```

→ Correr `06_generate_mlv.py` → Re-desplegar Silver.

### Transformaciones disponibles

| Tag | SQL generado |
| --- | --- |
| `PASSTHROUGH` | `col_origen` |
| `TRIM` | `TRIM(col_origen)` |
| `CAST` | `CAST(col_origen AS tipo)` |
| `UPPER_TRIM` | `UPPER(TRIM(col_origen))` |
| `UPPER_TRIM_NULL` | `CASE WHEN TRIM(...)='' THEN NULL ELSE UPPER(TRIM(...)) END` |
| `TO_DATE_SAP` | `TO_DATE(col, 'yyyyMMdd')` — formato SAP BW |
| `TO_DATE_ORA` | `TO_DATE(col, 'yyyy-MM-dd')` — formato Oracle |
| `FLAG_BOOL` | `CASE TRIM(...) WHEN '1' THEN TRUE WHEN 'S' THEN TRUE ...` |
| `FLAG_BOOL_SN` | Idem con S/N en lugar de 1/0 |
| `LITERAL_TRUE` | `TRUE` |
| `CURRENT_TIMESTAMP` | `CURRENT_TIMESTAMP()` |
| `COALESCE_ZERO` | Parsea STRING a decimal, default 0 si vacío |
| `ENUM_UM` | Normaliza LT/L/KG/KGS/UN/UND/EA al enum controlado |
| `FK_LOOKUP` | Resuelto por entidad en `FK_LOOKUP_SQL` del generador |
| `MD5_CONCAT` | Resuelto por entidad en `MD5_CONCAT_SQL` del generador |
| `CALCULATED` | Resuelto por entidad en `CALCULATED_SQL` del generador |

---

## Entidades del proyecto

### Bronze (raw as-is)

| Tabla | Fuente | Partición | Frecuencia |
| --- | --- | --- | --- |
| `brz_tiendas` | Manual | — | Una vez |
| `brz_maestro_productos` | SAP BW | — | Diaria |
| `brz_ventas` | SAP BW | `_partition_fecha` | Diaria |
| `brz_stock` | Oracle | `_partition_fecha` | Diaria |
| `brz_competencia` | Externo/manual | `fecha` | Semanal |

> `brz_tiendas` es la tabla crítica que resuelve la discrepancia entre claves SAP (`S001`)
> y Oracle (`ORC01`). Mantener manualmente en coordinación con IT del cliente.

### Silver (MLV declarativas, generadas desde metadatos)

| MLV | Dependencias Silver | Refresh | Orden |
| --- | --- | --- | --- |
| `slv_maestro_productos` | — | Incremental | 1 |
| `slv_tiendas` | — | Full | 1 |
| `slv_ventas` | slv_tiendas, slv_maestro_productos | Incremental | 3 |
| `slv_stock` | slv_tiendas, slv_maestro_productos | Incremental | 3 |
| `slv_competencia` | slv_maestro_productos | Incremental | 3 |

> `slv_tiendas` usa `ON MISMATCH FAIL` — cualquier error es bloqueante.
> Las demás usan `ON MISMATCH DROP`.

### Gold (MLV con CTEs — no generada, lógica custom)

| MLV | Fuente | Refresh | Consumidores |
| --- | --- | --- | --- |
| `gld_pricing_dataset` | Silver completo | Full | XGBoost + Power BI |

> Gold usa full refresh por sus `GROUP BY`, window functions y `LEFT JOIN`.
> Con 2-3 productos es instantáneo. Al escalar, evaluar mover agregaciones a Notebook Spark.

---

## Esquema control — Tablas de gestión

| Tabla | Propósito |
| --- | --- |
| `control._meta_entidades` | Catálogo de entidades del proyecto |
| `control._meta_columnas` | Definición de columnas, tipos y transformaciones |
| `control._meta_dq_rules` | Reglas DQ de las MLV (constraints) |
| `control._watermark` | Estado de ingesta incremental por pipeline |

---

## Ingesta incremental

El watermark en `control._watermark` asegura que cada pipeline sepa desde dónde
extraer en su próxima ejecución. Si un pipeline falla, el watermark no avanza
y la próxima ejecución reintenta desde el mismo punto.

```python
from notebooks.watermark_manager import WatermarkManager
wm = WatermarkManager(spark)

desde = wm.get("ingest_ventas_sap")        # última fecha procesada
# ... extraer y escribir datos ...
wm.set("ingest_ventas_sap", hasta, filas)  # registrar éxito
wm.fail("ingest_ventas_sap", str(error))   # en error: watermark NO avanza
```

---

## Conectividad SAP BW — Pendiente de confirmar con IT de Vital

| Opción | Cuándo usar | Estado |
| --- | --- | --- |
| SAP BW OpenHub | Si hay OpenHub Destinations configurables | Preferida |
| SAP CDC (via ADF) | Si ODP está habilitado en BW | Alternativa |
| SAP Table | Batch puro, sin incremental nativo | Último recurso |

Todos requieren **On-premises Data Gateway** con SAP .NET Connector instalado.
Placeholders en `notebooks/02_ingest_bronze.py` a completar cuando se confirme el conector.

---

## Próximos pasos pendientes

- [ ] Confirmar conector SAP BW con IT de Vital (OpenHub / SAP CDC / SAP Table)
- [ ] Confirmar conectividad Oracle (JDBC / On-premises Gateway)
- [ ] Confirmar fuente de datos de competencia (API externa o carga manual)
- [ ] Completar `extract_ventas_real()` y `extract_stock_real()` en `02_ingest_bronze.py`
- [ ] Proceso de carga de competencia (`07_ingest_competencia.py`)
- [ ] Monitoreo y alertas de DQ (`08_dq_monitor.py`)
- [ ] Proceso de backfill histórico 24 meses (`09_backfill.py`)
- [ ] Configurar Copilot Studio + Azure OpenAI (a cargo del científico de datos)

---

## Decisiones de arquitectura

| Decisión | Alternativa descartada | Motivo |
| --- | --- | --- |
| MLV para Silver y Gold | Notebooks Spark | SQL declarativo, versionable en Git, DQ integrada |
| Metastore en esquema `control` del mismo Lakehouse | Azure SQL externo | Sin dependencias externas, más simple |
| Generador de MLV en Python | MLV dinámicas en runtime | MLV son SQL estático — no se pueden auto-construir |
| Full refresh en Gold | Incremental | `GROUP BY` + window functions + `LEFT JOIN` fuerzan full refresh |
| Gold como OBT (One Big Table) | Star schema | Preferido por Data Scientists, mejor performance en Spark |
| `brz_tiendas` como tabla manual | Extraer de SAP/Oracle | Las claves SAP≠Oracle requieren mapeo explícito confirmado por IT |
| 3 workspaces (dev/test/prod) | 2 workspaces | Buena práctica Microsoft, cliente pidió arquitectura escalable |

---

## Convenciones de nombres

| Elemento | Patrón | Ejemplo |
| --- | --- | --- |
| Tablas Bronze | `brz_<entidad>` | `brz_ventas` |
| Tablas Silver | `slv_<entidad>` | `slv_ventas` |
| Tablas Gold | `gld_<nombre>` | `gld_pricing_dataset` |
| Tablas control | `_<nombre>` | `_watermark` |
| Columnas meta | `_<nombre>` (prefijo guión bajo) | `_ingestion_id` |
| Pipelines ADF | `pl_<dominio>_<accion>` | `pl_ingest_bronze_diario` |
| Notebooks | `NN_<nombre>.py` (numerados) | `02_ingest_bronze.py` |
| SQL Silver | `NN_slv_<entidad>.sql` | `03_slv_ventas.sql` |
| Workspaces | `pricing_<ambiente>` | `pricing_dev` |
