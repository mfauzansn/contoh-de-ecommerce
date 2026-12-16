import duckdb
import pytest

from ecommerce_pipeline import settings
from ecommerce_pipeline.generator import generate
from ecommerce_pipeline.ingest import run_ingest


def day(n):
    return settings.START_DATE.fromordinal(settings.START_DATE.toordinal() + n - 1)


def test_second_run_without_new_drops_loads_nothing(data_dir):
    generate(3)
    first = run_ingest()
    assert first.watermark_before is None
    assert first.watermark_after == day(3)
    assert len(first.drops_loaded) == 3
    assert first.rows_loaded["orders"] > 0

    second = run_ingest()
    assert second.drops_loaded == []
    assert sum(second.rows_loaded.values()) == 0


def test_only_new_drops_are_loaded(data_dir):
    generate(3)
    run_ingest()
    generate(5)
    result = run_ingest()
    assert result.watermark_before == day(3)
    assert result.drops_loaded == [day(4), day(5)]

    with duckdb.connect(str(settings.warehouse_path())) as con:
        batches = con.execute("select distinct _batch_id from raw.orders order by 1").fetchall()
        assert [b[0] for b in batches] == [1, 2, 3, 4, 5]
        logged = con.execute("select count(distinct drop_date) from raw._ingest_log").fetchone()
        assert logged[0] == 5


def test_incomplete_drop_without_manifest_is_skipped(data_dir):
    generate(4)
    (settings.source_dir() / day(4).isoformat() / "_manifest.json").unlink()
    result = run_ingest()
    assert result.watermark_after == day(3)


def test_failed_drop_rolls_back_and_keeps_watermark(data_dir):
    generate(3)
    run_ingest()
    generate(4)
    orders = settings.source_dir() / day(4).isoformat() / "orders.jsonl"
    lines = orders.read_text().splitlines(keepends=True)
    orders.write_text("".join(lines[:-1]))  # satu baris hilang, manifest tidak cocok

    with pytest.raises(RuntimeError, match="manifest"):
        run_ingest()

    with duckdb.connect(str(settings.warehouse_path())) as con:
        assert con.execute("select last_drop_date from raw._ingest_state").fetchone()[0] == day(3)
        assert (
            con.execute("select count(*) from raw.customers where _batch_id = 4").fetchone()[0] == 0
        )


def test_full_refresh_reloads_everything(data_dir):
    generate(2)
    run_ingest()
    result = run_ingest(refresh=True)
    assert len(result.drops_loaded) == 2
