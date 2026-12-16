import pytest

from ecommerce_pipeline import settings

MANIFEST = settings.DBT_PROJECT_DIR / "target" / "manifest.json"

pytestmark = pytest.mark.skipif(
    not MANIFEST.exists(), reason="manifest dbt belum ada; jalankan `make run` atau `dbt parse`"
)


@pytest.fixture(scope="module")
def repo():
    from ecommerce_pipeline.definitions import defs

    return defs.get_repository_def()


def test_job_and_schedule(repo):
    job = repo.get_job("marketplace_daily")
    assert job is not None
    schedule = repo.get_schedule_def("marketplace_daily_0600_wib")
    assert schedule.execution_timezone == "Asia/Jakarta"
    assert schedule.cron_schedule == "0 6 * * *"


def test_ingest_assets_feed_dbt_staging(repo):
    from dagster import AssetKey

    graph = repo.asset_graph
    staging = AssetKey(["staging", "stg_marketplace__orders"])
    assert AssetKey(["raw", "orders"]) in graph.get(staging).parent_keys


def test_custom_and_dbt_asset_checks_are_registered(repo):
    names = {key.name for key in repo.asset_graph.asset_check_keys}
    assert {
        "ingest_watermark_caught_up",
        "raw_orders_have_keys",
        "gmv_latest_day_not_empty",
    } <= names
    assert {"assert_fct_orders_in_sync_with_sources", "assert_delivery_after_order"} <= names
