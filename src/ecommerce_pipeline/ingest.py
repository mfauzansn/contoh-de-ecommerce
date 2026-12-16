"""Ingest incremental dari API sumber ke schema `raw` di DuckDB.

Aturan main:
- Watermark = tanggal drop terakhir yang sukses dimuat, disimpan di raw._ingest_state.
- Tiap drop dimuat dalam SATU transaksi bersama update watermark-nya. Kalau proses mati di
  tengah, drop itu tidak setengah masuk, dan run berikutnya mengulang dari drop yang sama.
- Raw bersifat append-only dan tidak dibersihkan di sini. Dedup, parsing waktu, dan
  normalisasi dikerjakan dbt, supaya raw tetap bisa dipakai untuk audit dan replay.
- Tiap baris diberi _batch_id (naik terus), dipakai model incremental dbt sebagai penanda
  "data baru", bukan jam sistem yang bisa mundur.

Pemakaian:
    python -m ecommerce_pipeline.ingest            # muat drop baru saja
    python -m ecommerce_pipeline.ingest --full-refresh
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path

import duckdb

from ecommerce_pipeline import settings
from ecommerce_pipeline.source_api import SourceApi

SOURCE_NAME = "marketplace_api"

# Kolom raw per entitas. Waktu sengaja disimpan sebagai teks/angka apa adanya dari sumber.
RAW_COLUMNS: dict[str, dict[str, str]] = {
    "customers": {
        "customer_id": "VARCHAR",
        "city": "VARCHAR",
        "province": "VARCHAR",
        "signup_at": "VARCHAR",
        "updated_at": "VARCHAR",
    },
    "products": {
        "product_id": "VARCHAR",
        "product_name": "VARCHAR",
        "category_id": "VARCHAR",
        "price": "BIGINT",
        "updated_at": "VARCHAR",
    },
    "orders": {
        "order_id": "VARCHAR",
        "customer_id": "VARCHAR",
        "status": "VARCHAR",
        "status_reason": "VARCHAR",
        "created_at": "VARCHAR",
        "updated_at": "VARCHAR",
        "shipping_fee": "BIGINT",
        "voucher_discount": "BIGINT",
    },
    "order_items": {
        "order_item_id": "VARCHAR",
        "order_id": "VARCHAR",
        "product_id": "VARCHAR",
        "quantity": "INTEGER",
        "unit_price": "BIGINT",
        "item_discount": "BIGINT",
        "created_at": "VARCHAR",
    },
    "payments": {
        "payment_id": "VARCHAR",
        "order_id": "VARCHAR",
        "method": "VARCHAR",
        "provider": "VARCHAR",
        "status": "VARCHAR",
        "amount": "BIGINT",
        "event_time_ms": "BIGINT",
    },
    "shipments": {
        "shipment_id": "VARCHAR",
        "order_id": "VARCHAR",
        "courier": "VARCHAR",
        "status": "VARCHAR",
        "event_time": "VARCHAR",
    },
}
META_COLUMNS = {
    "_drop_date": "DATE",
    "_source_file": "VARCHAR",
    "_batch_id": "BIGINT",
    "_ingested_at": "TIMESTAMP",
}


@dataclass
class IngestResult:
    watermark_before: date | None
    watermark_after: date | None
    drops_loaded: list[date] = field(default_factory=list)
    rows_loaded: dict[str, int] = field(default_factory=dict)


def ensure_schema(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("create schema if not exists raw")
    for entity, cols in RAW_COLUMNS.items():
        all_cols = {**cols, **META_COLUMNS}
        ddl = ", ".join(f"{name} {typ}" for name, typ in all_cols.items())
        con.execute(f"create table if not exists raw.{entity} ({ddl})")
    con.execute(
        """
        create table if not exists raw._ingest_state (
            source_name varchar primary key,
            last_drop_date date,
            last_batch_id bigint,
            updated_at timestamp
        )
        """
    )
    con.execute(
        """
        create table if not exists raw._ingest_log (
            batch_id bigint,
            drop_date date,
            entity varchar,
            row_count bigint,
            ingested_at timestamp
        )
        """
    )


def read_state(con: duckdb.DuckDBPyConnection) -> tuple[date | None, int]:
    row = con.execute(
        "select last_drop_date, last_batch_id from raw._ingest_state where source_name = ?",
        [SOURCE_NAME],
    ).fetchone()
    if row is None:
        return None, 0
    return row[0], row[1]


def full_refresh(con: duckdb.DuckDBPyConnection) -> None:
    for entity in RAW_COLUMNS:
        con.execute(f"drop table if exists raw.{entity}")
    con.execute("drop table if exists raw._ingest_state")
    con.execute("drop table if exists raw._ingest_log")


def run_ingest(
    db_path: Path | None = None,
    source_root: Path | None = None,
    refresh: bool = False,
) -> IngestResult:
    db_path = db_path or settings.warehouse_path()
    db_path.parent.mkdir(parents=True, exist_ok=True)
    api = SourceApi(source_root)

    with duckdb.connect(str(db_path)) as con:
        if refresh:
            full_refresh(con)
        ensure_schema(con)
        watermark, last_batch = read_state(con)
        result = IngestResult(watermark_before=watermark, watermark_after=watermark)
        result.rows_loaded = {e: 0 for e in RAW_COLUMNS}

        for drop in api.list_drops(after=watermark):
            batch_id = last_batch + 1
            ingested_at = datetime.now(UTC).replace(tzinfo=None)
            con.execute("begin transaction")
            try:
                for entity, cols in RAW_COLUMNS.items():
                    path = drop.file_for(entity)
                    if not path.exists() or path.stat().st_size == 0:
                        n = 0
                    else:
                        col_spec = "{" + ", ".join(f"'{c}': '{t}'" for c, t in cols.items()) + "}"
                        rel_file = f"drops/{drop.drop_date.isoformat()}/{entity}.jsonl"
                        con.execute(
                            f"""
                            insert into raw.{entity} by name
                            select *, ?::date as _drop_date, ? as _source_file,
                                   ? as _batch_id, ?::timestamp as _ingested_at
                            from read_json(?, format = 'newline_delimited', columns = {col_spec})
                            """,
                            [drop.drop_date, rel_file, batch_id, ingested_at, str(path)],
                        )
                        n = con.execute(
                            f"select count(*) from raw.{entity} where _batch_id = ?", [batch_id]
                        ).fetchone()[0]
                    expected = drop.row_counts.get(entity, 0)
                    if n != expected:
                        raise RuntimeError(
                            f"{drop.drop_date} {entity}: {n} baris dimuat, "
                            f"manifest bilang {expected}"
                        )
                    con.execute(
                        "insert into raw._ingest_log values (?, ?, ?, ?, ?)",
                        [batch_id, drop.drop_date, entity, n, ingested_at],
                    )
                    result.rows_loaded[entity] += n
                con.execute(
                    """
                    insert or replace into raw._ingest_state values (?, ?, ?, ?)
                    """,
                    [SOURCE_NAME, drop.drop_date, batch_id, ingested_at],
                )
                con.execute("commit")
            except Exception:
                con.execute("rollback")
                raise
            last_batch = batch_id
            result.drops_loaded.append(drop.drop_date)
            result.watermark_after = drop.drop_date
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest incremental drop harian ke DuckDB")
    parser.add_argument("--full-refresh", action="store_true", help="hapus raw lalu muat ulang")
    args = parser.parse_args()
    r = run_ingest(refresh=args.full_refresh)
    print(f"watermark sebelum: {r.watermark_before} | sesudah: {r.watermark_after}")
    print(f"drop dimuat: {len(r.drops_loaded)}")
    print("baris baru: " + ", ".join(f"{k}={v}" for k, v in r.rows_loaded.items()))


if __name__ == "__main__":
    main()
