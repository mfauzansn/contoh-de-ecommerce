"""Ringkasan isi warehouse: watermark, jumlah baris raw, dan efek run dbt terakhir.

Pemakaian: python -m ecommerce_pipeline.status   (atau: make status)
"""

import duckdb

from ecommerce_pipeline import settings
from ecommerce_pipeline.ingest import RAW_COLUMNS

MARTS = [
    "dim_customers",
    "dim_products",
    "dim_date",
    "fct_orders",
    "fct_order_items",
    "agg_daily_gmv_province",
    "agg_weekly_repeat_rate",
    "agg_cancellation_by_payment",
    "agg_delivery_sla",
]


def main() -> None:
    path = settings.warehouse_path()
    if not path.exists():
        print("Warehouse belum ada. Jalankan `make data` lalu `make run`.")
        return
    with duckdb.connect(str(path), read_only=True) as con:
        drop, batch = con.execute(
            "select last_drop_date, last_batch_id from raw._ingest_state"
        ).fetchone()
        print(f"watermark: drop {drop} (batch {batch})")
        print("\nraw (total baris | baris dari batch terakhir):")
        for entity in RAW_COLUMNS:
            total, last = con.execute(
                f"select count(*), count(*) filter (where _batch_id = ?) from raw.{entity}",
                [batch],
            ).fetchone()
            print(f"  {entity:<12} {total:>7} | {last:>5}")

        print("\nmarts (baris):")
        for name in MARTS:
            n = con.execute(f"select count(*) from marts.{name}").fetchone()[0]
            print(f"  {name:<28} {n:>7}")

        rows = con.execute(
            """
            select _dbt_invocation_id, count(*) as n, max(_dbt_loaded_at) as loaded_at
            from marts.fct_orders group by 1 order by loaded_at
            """
        ).fetchall()
        print("\nfct_orders per run dbt yang terakhir menulis barisnya:")
        for inv, n, loaded_at in rows:
            print(f"  run {inv[:8]} ({loaded_at:%Y-%m-%d %H:%M:%S} UTC): {n} baris")

        multi = con.execute(
            """
            select count(*) from (
                select customer_id from marts.dim_customers
                where customer_sk != 'unknown'
                group by 1 having count(*) > 1
            )
            """
        ).fetchone()[0]
        unknown = con.execute(
            "select count(*) from marts.fct_orders where customer_sk = 'unknown'"
        ).fetchone()[0]
        print(f"\npelanggan dengan >1 versi alamat (SCD2): {multi}")
        print(f"pesanan yang pelanggannya belum tiba (customer_sk unknown): {unknown}")


if __name__ == "__main__":
    main()
