import json
from datetime import date, datetime, timedelta

from ecommerce_pipeline import settings
from ecommerce_pipeline.generator import generate


def read_tree(root):
    return {p.relative_to(root).as_posix(): p.read_bytes() for p in sorted(root.rglob("*.jsonl"))}


def test_same_seed_gives_identical_files(tmp_path):
    generate(3, seed=7, out_dir=tmp_path / "a")
    generate(3, seed=7, out_dir=tmp_path / "b")
    assert read_tree(tmp_path / "a") == read_tree(tmp_path / "b")


def test_different_seed_gives_different_files(tmp_path):
    generate(2, seed=7, out_dir=tmp_path / "a")
    generate(2, seed=8, out_dir=tmp_path / "b")
    assert read_tree(tmp_path / "a") != read_tree(tmp_path / "b")


def test_earlier_drops_do_not_change_when_more_days_are_generated(tmp_path):
    generate(3, out_dir=tmp_path / "short")
    generate(5, out_dir=tmp_path / "long")
    short, long = read_tree(tmp_path / "short"), read_tree(tmp_path / "long")
    assert all(long[name] == content for name, content in short.items())
    assert len(long) > len(short)


def test_regenerating_fewer_days_removes_newer_drops(tmp_path):
    generate(5, out_dir=tmp_path)
    generate(3, out_dir=tmp_path)
    assert len([p for p in tmp_path.iterdir() if p.is_dir()]) == 3


def test_manifest_matches_file_contents(tmp_path):
    generate(2, out_dir=tmp_path)
    for folder in (p for p in tmp_path.iterdir() if p.is_dir()):
        manifest = json.loads((folder / "_manifest.json").read_text())
        for entity, n in manifest["row_counts"].items():
            lines = (folder / f"{entity}.jsonl").read_text().splitlines()
            assert len(lines) == n


def load(tmp_path, entity):
    rows = []
    for folder in sorted(p for p in tmp_path.iterdir() if p.is_dir()):
        for line in (folder / f"{entity}.jsonl").read_text().splitlines():
            rows.append((date.fromisoformat(folder.name), line, json.loads(line)))
    return rows


def test_planted_data_problems_are_present(tmp_path):
    generate(10, out_dir=tmp_path)
    orders = load(tmp_path, "orders")

    # duplikat persis
    lines = [line for _, line, _ in orders]
    assert len(lines) > len(set(lines))

    # late-arriving: record yang tiba >= 2 hari setelah kejadian (tanggal WIB)
    def wib_date(iso):
        return (datetime.fromisoformat(iso.replace("Z", "")) + timedelta(hours=7)).date()

    assert any((d - wib_date(r["updated_at"])).days >= 2 for d, _, r in orders)

    # status batal dan refund
    statuses = {r["status"] for _, _, r in orders}
    assert {"cancelled", "delivered"} <= statuses
    reasons = {r["status_reason"] for _, _, r in orders}
    assert {"payment_expired", "buyer_cancelled", "cod_rejected"} <= reasons

    # tiga format waktu yang berbeda
    payments = load(tmp_path, "payments")
    assert all(isinstance(r["event_time_ms"], int) for _, _, r in payments)
    shipments = load(tmp_path, "shipments")
    assert all("T" not in r["event_time"] and "Z" not in r["event_time"] for _, _, r in shipments)

    # metode bayar tidak seragam
    methods = {r["method"] for _, _, r in payments}
    assert {"QRIS", "qris"} & methods and len(methods) > 5

    # pelanggan pindah alamat: satu customer_id muncul lebih dari sekali
    customers = load(tmp_path, "customers")
    ids = [r["customer_id"] for _, _, r in customers]
    assert len(ids) > len(set(ids))


def test_default_window_fits_horizon():
    assert 1 <= settings.DEFAULT_UNTIL < settings.HORIZON_DAYS
