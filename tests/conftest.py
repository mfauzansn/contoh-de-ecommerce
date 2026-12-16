import pytest


@pytest.fixture
def data_dir(tmp_path, monkeypatch):
    """Folder data terisolasi per test: generator, ingest, dan dbt menulis ke sini."""
    monkeypatch.setenv("ECOMMERCE_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("DUCKDB_PATH", str(tmp_path / "warehouse.duckdb"))
    return tmp_path
