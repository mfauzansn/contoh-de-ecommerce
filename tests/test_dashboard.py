import duckdb
import pytest

from ecommerce_pipeline import settings

APP = settings.REPO_ROOT / "dashboard" / "app.py"


def marts_ready() -> bool:
    path = settings.warehouse_path()
    if not path.exists():
        return False
    try:
        with duckdb.connect(str(path), read_only=True) as con:
            con.execute("select 1 from marts.agg_delivery_sla limit 1")
        return True
    except duckdb.Error:
        return False


@pytest.mark.skipif(not marts_ready(), reason="mart belum dibangun; jalankan `make run` dulu")
def test_dashboard_renders_without_error():
    from streamlit.testing.v1 import AppTest

    at = AppTest.from_file(str(APP), default_timeout=60).run()
    assert not at.exception
    assert len(at.metric) == 4
