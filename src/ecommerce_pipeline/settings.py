"""Lokasi berkas dan konstanta bersama. Semua path relatif ke root repo, bisa ditimpa lewat env."""

from __future__ import annotations

import os
from datetime import date
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
DBT_PROJECT_DIR = REPO_ROOT / "dbt_project"
SEEDS_DIR = DBT_PROJECT_DIR / "seeds"

# Hari pertama "API" sumber mengirim drop. Semua tanggal drop memakai kalender WIB.
START_DATE = date(2026, 1, 5)
# Panjang simulasi penuh. Generator selalu mensimulasikan seluruh horizon lalu hanya menulis
# drop 1..UNTIL, sehingga isi drop ke-k identik berapa pun nilai UNTIL.
HORIZON_DAYS = 45
DEFAULT_UNTIL = 28
DEFAULT_SEED = 42

ENTITIES = ("customers", "products", "orders", "order_items", "payments", "shipments")


def data_dir() -> Path:
    return Path(os.environ.get("ECOMMERCE_DATA_DIR", REPO_ROOT / "data"))


def source_dir() -> Path:
    """Folder tempat "API" sumber menaruh drop harian."""
    return data_dir() / "source_api" / "drops"


def warehouse_path() -> Path:
    return Path(os.environ.get("DUCKDB_PATH", data_dir() / "warehouse.duckdb"))
