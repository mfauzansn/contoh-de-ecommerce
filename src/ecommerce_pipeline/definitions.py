"""Definisi Dagster: asset ingest + asset dbt, asset check, job harian, dan schedule.

Jalankan UI lokal:      dagster dev            (baca [tool.dagster] di pyproject.toml)
Jalankan tanpa UI:      dagster job execute -m ecommerce_pipeline.definitions -j marketplace_daily
"""

import os
import shutil
import sys
from pathlib import Path

import duckdb
from dagster import (
    AssetCheckResult,
    AssetCheckSeverity,
    AssetExecutionContext,
    AssetKey,
    AssetSelection,
    AssetSpec,
    Definitions,
    MaterializeResult,
    MetadataValue,
    ScheduleDefinition,
    asset_check,
    define_asset_job,
    in_process_executor,
    multi_asset,
)
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets, get_asset_key_for_model

from ecommerce_pipeline import settings
from ecommerce_pipeline.ingest import RAW_COLUMNS, run_ingest
from ecommerce_pipeline.source_api import SourceApi

# dbt membaca path warehouse dari env; isi dengan path absolut yang sama dengan ingest.
os.environ.setdefault("DUCKDB_PATH", str(settings.warehouse_path().resolve()))

# Pakai dbt dari virtualenv yang sama dengan Dagster, walaupun venv tidak di-activate.
_venv_dbt = Path(sys.executable).parent / "dbt"
DBT_EXECUTABLE = str(_venv_dbt) if _venv_dbt.exists() else (shutil.which("dbt") or "dbt")

dbt_project = DbtProject(project_dir=settings.DBT_PROJECT_DIR)
# Saat `dagster dev`, manifest dbt dibuat otomatis. Di luar itu, jalankan `dbt parse` dulu
# (sudah diurus `make run`).
dbt_project.prepare_if_dev()

# Key asset ingest sengaja sama dengan key source dbt (["raw", <tabel>]),
# supaya lineage di Dagster tersambung dari ingest sampai mart.
RAW_SPECS = [
    AssetSpec(
        key=AssetKey(["raw", entity]),
        group_name="ingest",
        description=f"Tabel raw.{entity}: append-only dari drop harian API sumber.",
        kinds={"python", "duckdb"},
    )
    for entity in RAW_COLUMNS
]


@multi_asset(specs=RAW_SPECS, name="ingest_marketplace_api")
def ingest_marketplace_api(context: AssetExecutionContext):
    """Muat drop baru (setelah watermark) dari API sumber ke schema raw."""
    result = run_ingest()
    context.log.info(
        f"watermark {result.watermark_before} -> {result.watermark_after}, "
        f"{len(result.drops_loaded)} drop dimuat"
    )
    for entity in RAW_COLUMNS:
        yield MaterializeResult(
            asset_key=AssetKey(["raw", entity]),
            metadata={
                "rows_loaded": MetadataValue.int(result.rows_loaded[entity]),
                "drops_loaded": MetadataValue.int(len(result.drops_loaded)),
                "watermark": MetadataValue.text(str(result.watermark_after)),
            },
        )


@dbt_assets(manifest=dbt_project.manifest_path, project=dbt_project)
def marketplace_dbt_assets(context: AssetExecutionContext, dbt: DbtCliResource):
    """Seluruh proyek dbt: seed, staging, intermediate, snapshot, marts, dan test-nya."""
    yield from dbt.cli(["build"], context=context).stream()


def _query_one(sql: str):
    with duckdb.connect(str(settings.warehouse_path()), read_only=True) as con:
        return con.execute(sql).fetchone()


@asset_check(asset=AssetKey(["raw", "orders"]), blocking=True)
def ingest_watermark_caught_up() -> AssetCheckResult:
    """Watermark harus sama dengan drop lengkap terbaru: tidak ada drop yang tertinggal."""
    drops = SourceApi().list_drops()
    latest = drops[-1].drop_date if drops else None
    watermark = _query_one("select max(last_drop_date) from raw._ingest_state")[0]
    return AssetCheckResult(
        passed=latest == watermark,
        metadata={"latest_drop": str(latest), "watermark": str(watermark)},
    )


@asset_check(asset=AssetKey(["raw", "orders"]))
def raw_orders_have_keys() -> AssetCheckResult:
    """Record order tanpa order_id atau customer_id tidak bisa diproses dbt."""
    missing = _query_one(
        "select count(*) from raw.orders where order_id is null or customer_id is null"
    )[0]
    return AssetCheckResult(passed=missing == 0, metadata={"rows_without_keys": missing})


@asset_check(asset=get_asset_key_for_model([marketplace_dbt_assets], "agg_daily_gmv_province"))
def gmv_latest_day_not_empty() -> AssetCheckResult:
    """Hari terakhir di mart GMV harus punya pesanan. Nol biasanya tanda drop kosong."""
    day, orders = _query_one(
        """
        select order_date_wib, sum(orders_placed)
        from marts.agg_daily_gmv_province
        group by 1 order by 1 desc limit 1
        """
    )
    return AssetCheckResult(
        passed=bool(orders),
        severity=AssetCheckSeverity.WARN,
        metadata={"latest_day": str(day), "orders": int(orders or 0)},
    )


marketplace_daily = define_asset_job(
    name="marketplace_daily",
    selection=AssetSelection.all(),
    description="Ingest drop baru lalu dbt build (seed, snapshot, model, test).",
)

daily_schedule = ScheduleDefinition(
    name="marketplace_daily_0600_wib",
    job=marketplace_daily,
    cron_schedule="0 6 * * *",
    execution_timezone="Asia/Jakarta",
)

defs = Definitions(
    assets=[ingest_marketplace_api, marketplace_dbt_assets],
    asset_checks=[ingest_watermark_caught_up, raw_orders_have_keys, gmv_latest_day_not_empty],
    jobs=[marketplace_daily],
    schedules=[daily_schedule],
    resources={"dbt": DbtCliResource(project_dir=dbt_project, dbt_executable=DBT_EXECUTABLE)},
    # DuckDB hanya boleh satu penulis per berkas, jadi step dijalankan berurutan di satu proses.
    executor=in_process_executor,
)
