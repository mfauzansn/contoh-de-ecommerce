"""Uji paling penting untuk model incremental: hasil incremental harus sama dengan full refresh.

Skenario: muat 8 hari lalu dbt build, tambah 2 hari lalu dbt build lagi (incremental).
Bandingkan dengan warehouse kedua yang memuat 10 hari sekaligus dengan --full-refresh.
"""

import os
import subprocess
import sys
from pathlib import Path

import duckdb

from ecommerce_pipeline import settings
from ecommerce_pipeline.generator import generate
from ecommerce_pipeline.ingest import run_ingest

DBT = str(Path(sys.executable).parent / "dbt")

# customer_sk dan atribut provinsi sengaja tidak dibandingkan: riwayat snapshot SCD2
# bergantung pada seberapa sering snapshot dijalankan (lihat README, bagian SCD2).
COMPARED = """
    order_id, order_status, status_reason, order_date_wib, payment_method,
    items_net_amount, gmv_amount, net_gmv_amount, refunded_amount,
    shipped_at_utc, delivered_at_utc, delivery_hours, _last_batch_id
"""


def dbt_build(db_path: Path, *extra: str) -> None:
    env = {**os.environ, "DUCKDB_PATH": str(db_path)}
    subprocess.run(
        [DBT, "build", "--profiles-dir", ".", "--quiet", *extra],
        cwd=settings.DBT_PROJECT_DIR,
        env=env,
        check=True,
    )


def test_incremental_equals_full_refresh(data_dir):
    inc_db = data_dir / "incremental.duckdb"
    full_db = data_dir / "full.duckdb"

    generate(8)
    run_ingest(db_path=inc_db)
    dbt_build(inc_db)
    generate(10)
    run_ingest(db_path=inc_db)
    dbt_build(inc_db)

    run_ingest(db_path=full_db)
    dbt_build(full_db, "--full-refresh")

    with duckdb.connect(str(inc_db), read_only=True) as con:
        con.execute(f"attach '{full_db}' as full_wh (read_only)")
        only_inc = con.execute(
            f"select count(*) from (select {COMPARED} from marts.fct_orders "
            f"except all select {COMPARED} from full_wh.marts.fct_orders)"
        ).fetchone()[0]
        only_full = con.execute(
            f"select count(*) from (select {COMPARED} from full_wh.marts.fct_orders "
            f"except all select {COMPARED} from marts.fct_orders)"
        ).fetchone()[0]
        runs = con.execute(
            "select count(distinct _dbt_invocation_id) from marts.fct_orders"
        ).fetchone()[0]

    assert (only_inc, only_full) == (0, 0)
    # Bukti incremental: sebagian baris masih dari run pertama (tidak ditulis ulang).
    assert runs == 2
