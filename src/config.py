"""
config.py
Carga y expone la configuración del proyecto desde proyecto.yml.
Se importa en todos los notebooks y scripts del proyecto.
"""

import yaml
from pathlib import Path
from typing import Dict, Any


def _find_config() -> Path:
    """Busca proyecto.yml subiendo desde el directorio actual."""
    current = Path(__file__).resolve().parent
    for _ in range(4):
        candidate = current / "config" / "proyecto.yml"
        if candidate.exists():
            return candidate
        current = current.parent
    raise FileNotFoundError("No se encontró config/proyecto.yml")


def load_config(env: str = None) -> Dict[str, Any]:
    """Carga el YAML y opcionalmente sobreescribe el ambiente."""
    path = _find_config()
    with open(path, "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    if env:
        cfg["ambiente"] = env
    return cfg


# ── Accesos rápidos ──────────────────────────────────────────────────────────

cfg = load_config()

AMBIENTE         = cfg["ambiente"]
HISTORIA_MESES   = cfg["scope"]["historia_meses"]
PRODUCTOS        = cfg["scope"]["productos"]
TIENDAS          = cfg["scope"]["tiendas"]
COMPETIDORES     = cfg["scope"]["competidores"]

IDS_PRODUCTO     = [p["id"] for p in PRODUCTOS]
IDS_TIENDA       = [t["id"] for t in TIENDAS]

PATHS            = cfg["paths"]
BRONZE_PATH      = Path(PATHS["bronze"])
SILVER_PATH      = Path(PATHS["silver"])
GOLD_PATH        = Path(PATHS["gold"])

PRECIO_MIN       = cfg["calidad"]["precio_min"]
PRECIO_MAX       = cfg["calidad"]["precio_max"]
BANDA_MIN        = cfg["modelo"]["banda_precio_min"]
BANDA_MAX        = cfg["modelo"]["banda_precio_max"]


def producto_by_id(id_producto: str) -> Dict:
    return next((p for p in PRODUCTOS if p["id"] == id_producto), None)


def tienda_by_id(id_tienda: str) -> Dict:
    return next((t for t in TIENDAS if t["id"] == id_tienda), None)
