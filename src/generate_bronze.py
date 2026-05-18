"""
generate_bronze.py
Genera datos simulados para las 4 entidades Bronze del MVP de pricing.

Entidades generadas:
  - brz_ventas            (SAP BW simulado)
  - brz_maestro_productos (SAP BW simulado)
  - brz_stock             (Oracle simulado)
  - brz_competencia       (carga manual / fuente externa simulada)

Uso:
  python src/generate_bronze.py
  python src/generate_bronze.py --meses 12
  python src/generate_bronze.py --seed 99

Cuando los datos reales estén disponibles, este script se reemplaza
por los pipelines de Data Factory. El esquema de salida es idéntico.
"""

import argparse
import uuid
import random
import numpy as np
import pandas as pd
from pathlib import Path
from datetime import datetime, timedelta, date

import sys
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from src.config import (
    cfg, PRODUCTOS, TIENDAS, COMPETIDORES,
    HISTORIA_MESES, BRONZE_PATH
)


# ── Utilidades ────────────────────────────────────────────────────────────────

def make_ingestion_id() -> str:
    return str(uuid.uuid4())

def ingestion_ts() -> str:
    return datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")

def source_file(entidad: str, fecha: date) -> str:
    return f"{entidad}_{fecha.strftime('%Y%m%d')}_sim.csv"

def date_range(meses: int) -> list[date]:
    end   = date.today()
    start = date(end.year - meses // 12, end.month - meses % 12 or end.month, 1)
    if start.month <= 0:
        start = start.replace(year=start.year - 1, month=start.month + 12)
    days = (end - start).days
    return [start + timedelta(days=i) for i in range(days + 1)]


# ── Estacionalidad y variación de precios ────────────────────────────────────

def seasonal_factor(d: date) -> float:
    """Factor de demanda estacional: mayor en verano/invierno, menor en otoño."""
    day_of_year = d.timetuple().tm_yday
    return 1.0 + 0.25 * np.sin(2 * np.pi * day_of_year / 365)

def price_drift(base: float, d: date, seed: int) -> float:
    """Deriva el precio con inflación mensual ~5% y ruido."""
    rng = random.Random(seed + d.month + d.year * 12)
    months_elapsed = (d.year - 2023) * 12 + d.month
    inflation = base * (1.05 ** (months_elapsed / 12))
    noise = rng.uniform(-0.03, 0.03)
    return round(inflation * (1 + noise), 2)


# ── Generadores por entidad ───────────────────────────────────────────────────

def gen_maestro_productos() -> pd.DataFrame:
    """
    brz_maestro_productos — carga inicial desde SAP BW.
    Todos los campos llegan como STRING (raw as-is).
    """
    ts  = ingestion_ts()
    rows = []
    for p in PRODUCTOS:
        rows.append({
            "_ingestion_id":  make_ingestion_id(),
            "_ingestion_ts":  ts,
            "_source_file":   "0MATERIAL_ATTR_sim_full.csv",
            "id_producto":    p["id"],
            "nombre":         p["nombre"],
            "marca":          p["marca"],
            "marca_propia":   "S" if p["marca_propia"] else "N",   # raw SAP
            "subcategoria":   p["subcategoria"],
            "unidad_medida":  p["unidad_medida"],
        })
    return pd.DataFrame(rows)


def gen_ventas(dates: list[date], seed: int) -> pd.DataFrame:
    """
    brz_ventas — transaccional diario desde SAP BW.
    Simula múltiples tickets por día/tienda/producto.
    Todos los campos llegan como STRING (raw as-is).
    """
    rng = random.Random(seed)
    rows = []
    ts   = ingestion_ts()

    for d in dates:
        sf = seasonal_factor(d)
        # Menos ventas los lunes
        day_factor = 0.6 if d.weekday() == 0 else 1.0

        for tienda in TIENDAS:
            for prod in PRODUCTOS:
                # Cantidad de tickets ese día para esa tienda/producto
                n_tickets = max(0, int(rng.gauss(8 * sf * day_factor, 3)))
                if n_tickets == 0:
                    continue

                precio_base = price_drift(prod["precio_lista"], d, seed + hash(prod["id"]))
                tiene_promo = rng.random() < 0.12  # 12% de días con promo

                for _ in range(n_tickets):
                    ticket_id  = f"T-{d.strftime('%Y%m%d')}-{tienda['id_sap']}-{rng.randint(10000,99999)}"
                    cantidad   = round(rng.uniform(1, 6), 3)
                    descuento  = round(precio_base * rng.uniform(0.05, 0.20), 2) if tiene_promo else 0.0
                    tipo_desc  = rng.choice(["PORCENTAJE", "MONTO_FIJO"]) if tiene_promo else ""

                    rows.append({
                        "_ingestion_id":       make_ingestion_id(),
                        "_ingestion_ts":       ts,
                        "_source_file":        source_file("ventas", d),
                        "id_ticket":           ticket_id,
                        "fecha":               d.strftime("%Y%m%d"),   # formato raw SAP
                        "id_tienda":           tienda["id_sap"],        # clave SAP
                        "id_producto":         prod["id"],
                        "cantidad":            str(cantidad),
                        "precio_unitario_neto": str(precio_base),
                        "monto_descuento":     str(descuento),
                        "tipo_descuento":      tipo_desc,
                        "flag_promo":          "1" if tiene_promo else "0",
                    })

    return pd.DataFrame(rows)


def gen_stock(dates: list[date], seed: int) -> pd.DataFrame:
    """
    brz_stock — snapshot EOD desde Oracle.
    Nota: id_tienda usa clave Oracle (distinta a SAP → simula el problema real).
    """
    rng = random.Random(seed + 1)
    rows = []
    ts   = ingestion_ts()

    stock_actual: dict[tuple, float] = {}
    for tienda in TIENDAS:
        for prod in PRODUCTOS:
            stock_actual[(tienda["id"], prod["id"])] = rng.uniform(50, 300)

    for d in dates:
        sf = seasonal_factor(d)
        for tienda in TIENDAS:
            for prod in PRODUCTOS:
                key = (tienda["id"], prod["id"])
                # Simula consumo diario y reposición esporádica
                consumo     = rng.uniform(2, 15) * sf
                reposicion  = rng.uniform(80, 200) if rng.random() < 0.15 else 0
                stock_actual[key] = max(0, stock_actual[key] - consumo + reposicion)

                rows.append({
                    "_ingestion_id": make_ingestion_id(),
                    "_ingestion_ts": ts,
                    "_source_file":  source_file("stock", d),
                    "fecha":         d.strftime("%Y-%m-%d"),    # formato Oracle (distinto a SAP)
                    "id_tienda":     tienda["id_oracle"],        # ← clave Oracle, no SAP
                    "id_producto":   prod["id"],
                    "stock_final_dia": str(round(stock_actual[key], 3)),
                })

    return pd.DataFrame(rows)


def gen_competencia(dates: list[date], seed: int) -> pd.DataFrame:
    """
    brz_competencia — relevamiento semanal (solo lunes).
    Simula datos de fuente externa o carga manual.
    75% de los productos tienen dato de competencia (según info del cliente).
    """
    rng    = random.Random(seed + 2)
    rows   = []
    ts     = ingestion_ts()
    lunes  = [d for d in dates if d.weekday() == 0]

    # 75% de productos tienen dato de competencia
    prods_con_comp = rng.sample(PRODUCTOS, k=max(1, int(len(PRODUCTOS) * 0.75)))

    for d in lunes:
        for prod in prods_con_comp:
            for competidor in COMPETIDORES:
                if rng.random() < 0.15:   # 15% de ausencia por relevamiento incompleto
                    continue

                precio_base  = price_drift(prod["precio_lista"], d, seed + hash(prod["id"]) + hash(competidor))
                gap          = rng.uniform(-0.15, 0.10)
                precio_comp  = round(precio_base * (1 + gap), 2)
                tiene_promo  = rng.random() < 0.10

                rows.append({
                    "_ingestion_id":     make_ingestion_id(),
                    "_ingestion_ts":     ts,
                    "_cargado_por":      rng.choice(["ana.gomez", "carlos.ruiz", "sistema_externo"]),
                    "_source_file":      source_file("competencia", d),
                    "fecha":             d.strftime("%Y-%m-%d"),
                    "id_producto_vital": prod["id"],
                    "competidor":        competidor,
                    "precio_competencia": str(precio_comp),
                    "flag_promo":        "1" if tiene_promo else "0",
                })

    return pd.DataFrame(rows)


# ── Generador de tabla de referencia de tiendas ───────────────────────────────

def gen_tiendas() -> pd.DataFrame:
    """
    brz_tiendas — tabla de referencia manual.
    Esta es la tabla crítica que resuelve la discrepancia entre
    las claves de SAP (id_tienda_sap) y Oracle (id_tienda_oracle).
    
    En producción esta tabla la mantiene el equipo de ingeniería
    en coordinación con IT del cliente. No viene de SAP ni Oracle.
    Se carga una vez y se actualiza solo cuando hay nuevas tiendas.
    
    IMPORTANTE: las claves SAP y Oracle vienen del proyecto.yml,
    donde el cliente debe confirmar el mapeo correcto.
    """
    ts   = ingestion_ts()
    rows = []
    for t in TIENDAS:
        rows.append({
            "_ingestion_id":  make_ingestion_id(),
            "_ingestion_ts":  ts,
            "_source_file":   "brz_tiendas_referencia_manual.csv",
            "id_tienda":      t["id"],
            "id_tienda_sap":  t["id_sap"],
            "id_tienda_oracle": t["id_oracle"],
            "nombre_tienda":  t["nombre"],
            "region":         t["region"],
        })
    return pd.DataFrame(rows)


# ── Guardado ─────────────────────────────────────────────────────────────────

def save_parquet(df: pd.DataFrame, entidad: str) -> Path:
    """
    Guarda en Bronze como Parquet particionado.
    En Fabric esto será una tabla Delta en el Lakehouse.
    """
    out_dir = BRONZE_PATH / entidad
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"{entidad}.parquet"
    df.to_parquet(out_path, index=False, engine="pyarrow")
    return out_path


# ── Main ──────────────────────────────────────────────────────────────────────

def main(meses: int, seed: int):
    print(f"\n{'='*55}")
    print("  Generador Bronze — MVP Smart Pricing")
    print(f"  Ambiente : {cfg['ambiente']}")
    print(f"  Productos: {len(PRODUCTOS)} | Tiendas: {len(TIENDAS)}")
    print(f"  Historia : {meses} meses | Seed: {seed}")
    print(f"{'='*55}\n")

    dates = date_range(meses)
    print(f"  Rango de fechas: {dates[0]} → {dates[-1]} ({len(dates)} días)\n")

    # 0. Tabla de referencia de tiendas (estática, no tiene historia)
    print("  [0/5] Generando brz_tiendas (tabla de referencia)...")
    df_t  = gen_tiendas()
    path  = save_parquet(df_t, "brz_tiendas")
    print(f"        {len(df_t):,} registros → {path}")
    print("        IMPORTANTE: en producción esta tabla se mantiene manualmente.\n")

    # 1. Maestro de productos
    print("  [1/5] Generando brz_maestro_productos...")
    df_mp = gen_maestro_productos()
    path  = save_parquet(df_mp, "brz_maestro_productos")
    print(f"        {len(df_mp):,} registros → {path}\n")

    # 2. Ventas
    print("  [2/5] Generando brz_ventas...")
    df_v  = gen_ventas(dates, seed)
    path  = save_parquet(df_v, "brz_ventas")
    print(f"        {len(df_v):,} registros → {path}\n")

    # 3. Stock
    print("  [3/5] Generando brz_stock...")
    df_s  = gen_stock(dates, seed)
    path  = save_parquet(df_s, "brz_stock")
    print(f"        {len(df_s):,} registros → {path}\n")

    # 4. Competencia
    print("  [4/5] Generando brz_competencia...")
    df_c  = gen_competencia(dates, seed)
    path  = save_parquet(df_c, "brz_competencia")
    print(f"        {len(df_c):,} registros → {path}\n")

    print(f"{'='*55}")
    print("  Bronze generado correctamente (5 entidades).")
    print("  Para reapuntar a datos reales:")
    print("  → Cambiar 'tipo' en config/proyecto.yml (simulado → sap_bw / oracle_jdbc)")
    print("  → Cargar brz_tiendas manualmente con el mapeo SAP/Oracle real del cliente")
    print("  → Reemplazar este script por los pipelines de Data Factory")
    print(f"{'='*55}\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generador de datos Bronze simulados")
    parser.add_argument("--meses", type=int, default=HISTORIA_MESES,
                        help="Meses de historia a generar (default: config)")
    parser.add_argument("--seed",  type=int, default=42,
                        help="Semilla para reproducibilidad (default: 42)")
    args = parser.parse_args()
    main(meses=args.meses, seed=args.seed)
