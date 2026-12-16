"""Generator data rekaan marketplace yang deterministik.

Generator ini berperan sebagai sistem sumber: ia mensimulasikan aktivitas marketplace selama
HORIZON_DAYS hari, lalu menulis "drop" harian ala API ke data/source_api/drops/<tanggal>/.

Masalah data yang sengaja ditanam (semuanya ditangani di dbt, lihat README):
- event duplikat, baik di drop yang sama maupun dikirim ulang di drop berikutnya;
- update yang datang terlambat (late-arriving), sehingga urutan kedatangan != urutan kejadian;
- pelanggan pindah alamat (bahan SCD2) dan pelanggan baru yang datanya telat datang;
- pesanan batal (pembayaran kedaluwarsa, dibatalkan pembeli, COD ditolak) dan refund;
- tiga format waktu: ISO UTC (orders), epoch milidetik (payments), WIB tanpa offset (shipments);
- penulisan metode bayar dan provinsi yang tidak seragam.

Pemakaian:
    python -m ecommerce_pipeline.generator --until 28
"""

from __future__ import annotations

import argparse
import csv
import json
import random
import shutil
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path

from ecommerce_pipeline import settings

WIB_OFFSET = timedelta(hours=7)
START_UTC = datetime.combine(settings.START_DATE, datetime.min.time()) - WIB_OFFSET

# (kota, provinsi, bobot). Nama kota dan provinsi nyata, semua angka lain rekaan.
CITIES: list[tuple[str, str, int]] = [
    ("Jakarta Selatan", "DKI Jakarta", 9),
    ("Jakarta Barat", "DKI Jakarta", 7),
    ("Jakarta Timur", "DKI Jakarta", 7),
    ("Bandung", "Jawa Barat", 8),
    ("Bekasi", "Jawa Barat", 7),
    ("Bogor", "Jawa Barat", 5),
    ("Depok", "Jawa Barat", 5),
    ("Tangerang", "Banten", 6),
    ("Tangerang Selatan", "Banten", 5),
    ("Semarang", "Jawa Tengah", 5),
    ("Surakarta", "Jawa Tengah", 3),
    ("Yogyakarta", "DI Yogyakarta", 3),
    ("Sleman", "DI Yogyakarta", 3),
    ("Surabaya", "Jawa Timur", 8),
    ("Malang", "Jawa Timur", 4),
    ("Sidoarjo", "Jawa Timur", 3),
    ("Denpasar", "Bali", 3),
    ("Mataram", "Nusa Tenggara Barat", 1),
    ("Medan", "Sumatera Utara", 5),
    ("Padang", "Sumatera Barat", 2),
    ("Palembang", "Sumatera Selatan", 3),
    ("Pekanbaru", "Riau", 2),
    ("Bandar Lampung", "Lampung", 2),
    ("Balikpapan", "Kalimantan Timur", 2),
    ("Samarinda", "Kalimantan Timur", 1),
    ("Pontianak", "Kalimantan Barat", 1),
    ("Makassar", "Sulawesi Selatan", 3),
    ("Manado", "Sulawesi Utara", 1),
    ("Ambon", "Maluku", 1),
    ("Jayapura", "Papua", 1),
]

# Kata benda produk dan rentang harga (Rupiah) per kategori. Kategori sendiri dibaca dari seed dbt.
CATEGORY_PRODUCTS: dict[str, tuple[list[str], int, int]] = {
    "CAT01": (
        ["Kaos Katun", "Kemeja Flanel", "Celana Chino", "Hoodie", "Jilbab Voal"],
        39_000,
        250_000,
    ),
    "CAT02": (
        ["Earphone", "Powerbank", "Kabel Data", "Mouse Wireless", "Smartwatch"],
        25_000,
        1_500_000,
    ),
    "CAT03": (
        ["Panci Set", "Sprei", "Rak Serbaguna", "Lampu LED", "Wajan Antilengket"],
        20_000,
        450_000,
    ),
    "CAT04": (["Serum Wajah", "Sunscreen", "Sabun Cair", "Sampo", "Lip Tint"], 15_000, 200_000),
    "CAT05": (
        ["Kopi Bubuk", "Keripik Singkong", "Sambal Botol", "Teh Celup", "Madu"],
        12_000,
        150_000,
    ),
    "CAT06": (
        ["Matras Yoga", "Botol Minum", "Sepatu Lari", "Tas Carrier", "Dumbbell"],
        30_000,
        900_000,
    ),
    "CAT07": (
        ["Popok Bayi", "Botol Susu", "Gendongan", "Tisu Basah", "Baju Bayi"],
        15_000,
        350_000,
    ),
    "CAT08": (["Puzzle", "Model Kit", "Kartu Koleksi", "Rubik", "Cat Akrilik"], 20_000, 600_000),
}

COURIERS = [("KILAT", 0.45, -0.3), ("NUSANTARA_XP", 0.35, 0.0), ("HEMAT", 0.20, 0.7)]

# Penulisan metode bayar dari payment gateway rekaan: bentuk utama + variasi yang tidak seragam.
METHOD_SPELLINGS = {
    "QRIS": ["QRIS", "qris", "Qris"],
    "VIRTUAL_ACCOUNT": ["VIRTUAL_ACCOUNT", "virtual_account", "VA"],
    "E_WALLET": ["E_WALLET", "ewallet", "E-WALLET"],
    "COD": ["COD", "cod"],
    "CREDIT_CARD": ["CREDIT_CARD", "credit_card"],
}
PROVIDERS = {
    "QRIS": ["QRIS"],
    "VIRTUAL_ACCOUNT": ["VA_BANK_1", "VA_BANK_2", "VA_BANK_3", "VA_BANK_4"],
    "E_WALLET": ["EWALLET_1", "EWALLET_2", "EWALLET_3"],
    "COD": ["COD"],
    "CREDIT_CARD": ["CC_GATEWAY"],
}
METHOD_WEIGHTS_JAWA = {
    "QRIS": 32,
    "VIRTUAL_ACCOUNT": 28,
    "E_WALLET": 20,
    "COD": 14,
    "CREDIT_CARD": 6,
}
METHOD_WEIGHTS_LUAR = {
    "QRIS": 25,
    "VIRTUAL_ACCOUNT": 25,
    "E_WALLET": 12,
    "COD": 33,
    "CREDIT_CARD": 5,
}
PAYMENT_SUCCESS = {"QRIS": 0.96, "E_WALLET": 0.95, "VIRTUAL_ACCOUNT": 0.87, "CREDIT_CARD": 0.93}

# Bobot jam pesanan dalam WIB (0..23): ramai siang dan malam.
HOUR_WEIGHTS_WIB = [2, 1, 1, 1, 1, 1, 2, 3, 4, 5, 6, 7, 8, 7, 6, 6, 6, 7, 8, 10, 11, 10, 7, 4]

N_INITIAL_CUSTOMERS = 5000
N_PRODUCTS = 150
BASE_ORDERS_PER_DAY = 160


@dataclass(frozen=True)
class Record:
    entity: str
    available_at: datetime  # kapan sumber "mengirim" record ini (UTC)
    key: str  # untuk urutan yang stabil
    payload: dict


def iso_utc(ts: datetime) -> str:
    return ts.strftime("%Y-%m-%dT%H:%M:%SZ")


def epoch_ms(ts: datetime) -> int:
    return int((ts - datetime(1970, 1, 1)).total_seconds() * 1000)


def wib_naive(ts: datetime) -> str:
    return (ts + WIB_OFFSET).strftime("%Y-%m-%d %H:%M:%S")


def load_seed(name: str) -> list[dict]:
    with open(settings.SEEDS_DIR / f"{name}.csv", newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


class Simulator:
    def __init__(self, seed: int):
        self.seed = seed
        self.rng = random.Random(f"{seed}-main")
        self.records: list[Record] = []
        provinces = load_seed("provinces")
        self.region = {p["province"]: p["region"] for p in provinces}
        self.sla_days = {p["province"]: int(p["sla_days"]) for p in provinces}
        self.categories = [c["category_id"] for c in load_seed("categories")]
        self.customers: dict[str, dict] = {}
        self.customer_weight: dict[str, float] = {}
        self.products: dict[str, dict] = {}
        self.product_weight: dict[str, float] = {}
        self.n_orders = 0
        self.n_payments = 0
        self.n_shipments = 0

    # ---------- utilitas ----------
    def emit(self, entity: str, event_time: datetime, key: str, payload: dict, kind: str) -> None:
        """Hitung kapan record tiba di sumber, termasuk keterlambatan sesekali."""
        rng = self.rng
        if kind == "shipment":
            lag = timedelta(minutes=rng.uniform(30, 360))
            if rng.random() < 0.05:
                lag += timedelta(days=rng.uniform(1, 2))
        elif kind == "signup":
            lag = timedelta(minutes=rng.uniform(1, 10))
            if rng.random() < 0.03:
                lag += timedelta(days=1)
        elif kind == "backfill":
            lag = timedelta(0)
        else:
            lag = timedelta(seconds=rng.uniform(10, 1200))
            if rng.random() < 0.03:
                lag += timedelta(days=rng.uniform(1, 3))
        self.records.append(Record(entity, event_time + lag, key, payload))

    def pick_city(self) -> tuple[str, str]:
        city, province, _ = self.rng.choices(CITIES, weights=[c[2] for c in CITIES])[0]
        return city, province

    def messy_province(self, province: str) -> str:
        r = self.rng.random()
        if r < 0.04:
            return province.upper()
        if r < 0.07:
            return f" {province} "
        return province

    def customer_payload(self, cid: str, updated_at: datetime) -> dict:
        c = self.customers[cid]
        return {
            "customer_id": cid,
            "city": c["city"],
            "province": self.messy_province(c["province"]),
            "signup_at": iso_utc(c["signup_at"]),
            "updated_at": iso_utc(updated_at),
        }

    def new_customer(self, signup_at: datetime) -> str:
        cid = f"C{len(self.customers) + 1:06d}"
        city, province = self.pick_city()
        self.customers[cid] = {"city": city, "province": province, "signup_at": signup_at}
        self.customer_weight[cid] = self.rng.paretovariate(1.3)
        return cid

    def product_payload(self, pid: str, updated_at: datetime) -> dict:
        p = self.products[pid]
        return {
            "product_id": pid,
            "product_name": p["name"],
            "category_id": p["category_id"],
            "price": p["price"],
            "updated_at": iso_utc(updated_at),
        }

    # ---------- simulasi ----------
    def run(self) -> list[Record]:
        rng = self.rng
        backfill_at = START_UTC + timedelta(hours=1)

        for _ in range(N_INITIAL_CUSTOMERS):
            signup = START_UTC - timedelta(days=rng.uniform(30, 540))
            cid = self.new_customer(signup)
            self.emit("customers", backfill_at, cid, self.customer_payload(cid, signup), "backfill")

        for i in range(1, N_PRODUCTS + 1):
            pid = f"P{i:04d}"
            cat = self.categories[(i - 1) % len(self.categories)]
            nouns, lo, hi = CATEGORY_PRODUCTS[cat]
            price = round(rng.uniform(lo, hi) / 500) * 500
            self.products[pid] = {
                "name": f"{rng.choice(nouns)} Tipe {i:03d}",
                "category_id": cat,
                "price": price,
            }
            self.product_weight[pid] = rng.paretovariate(1.2)
            created = START_UTC - timedelta(days=rng.uniform(10, 300))
            self.emit("products", backfill_at, pid, self.product_payload(pid, created), "backfill")

        for day in range(settings.HORIZON_DAYS):
            self.simulate_day(day)
        return self.records

    def simulate_day(self, day: int) -> None:
        rng = self.rng
        day_start = START_UTC + timedelta(days=day)
        local_date = settings.START_DATE + timedelta(days=day)

        # Perubahan harga produk berlaku sejak awal hari (00:05 WIB).
        for pid in rng.sample(sorted(self.products), k=rng.randint(1, 3)):
            p = self.products[pid]
            p["price"] = max(5_000, round(p["price"] * rng.uniform(0.85, 1.2) / 500) * 500)
            t = day_start + timedelta(minutes=5)
            self.emit("products", t, pid, self.product_payload(pid, t), "default")

        # Pelanggan lama pindah alamat (bahan SCD2).
        existing = sorted(self.customers)
        for cid in rng.sample(existing, k=rng.randint(3, 8)):
            c = self.customers[cid]
            while True:
                city, province = self.pick_city()
                if city != c["city"]:
                    break
            c["city"], c["province"] = city, province
            t = day_start + timedelta(seconds=rng.uniform(0, 86_400))
            self.emit("customers", t, cid, self.customer_payload(cid, t), "default")

        pool = sorted(self.customers)
        pool_cw = list(_cumulative(self.customer_weight[c] for c in pool))

        # Pelanggan baru; sebagian langsung belanja di hari yang sama.
        first_orders: list[tuple[str, datetime]] = []
        for _ in range(rng.randint(10, 20)):
            signup = day_start + timedelta(seconds=rng.uniform(0, 80_000))
            cid = self.new_customer(signup)
            self.emit("customers", signup, cid, self.customer_payload(cid, signup), "signup")
            if rng.random() < 0.4:
                first_orders.append((cid, signup + timedelta(minutes=rng.uniform(5, 120))))

        factor = 1.0
        if local_date.weekday() >= 5:
            factor *= 1.15
        if 25 <= local_date.day <= 27:
            factor *= 1.35  # gajian
        n_orders = max(50, round(BASE_ORDERS_PER_DAY * factor * rng.gauss(1.0, 0.08)))

        buyers = rng.choices(pool, cum_weights=pool_cw, k=n_orders)
        hours = rng.choices(range(24), weights=HOUR_WEIGHTS_WIB, k=n_orders)
        orders = [
            (cid, day_start + timedelta(hours=h, seconds=rng.uniform(0, 3600)))
            for cid, h in zip(buyers, hours, strict=True)
        ]
        orders.extend(first_orders)
        orders.sort(key=lambda x: (x[1], x[0]))

        product_ids = sorted(self.products)
        product_cw = list(_cumulative(self.product_weight[p] for p in product_ids))
        for cid, created in orders:
            self.simulate_order(cid, created, product_ids, product_cw)

    def simulate_order(
        self, cid: str, created: datetime, product_ids: list[str], product_cw: list[float]
    ) -> None:
        rng = self.rng
        self.n_orders += 1
        oid = f"O{self.n_orders:07d}"
        province = self.customers[cid]["province"]
        region = self.region[province]
        weights = METHOD_WEIGHTS_JAWA if region == "Jawa" else METHOD_WEIGHTS_LUAR
        method = rng.choices(list(weights), weights=list(weights.values()))[0]

        # Item pesanan
        n_items = rng.choices([1, 2, 3, 4], weights=[55, 28, 12, 5])[0]
        chosen: list[str] = []
        while len(chosen) < n_items:
            pid = rng.choices(product_ids, cum_weights=product_cw)[0]
            if pid not in chosen:
                chosen.append(pid)
        items_net = 0
        for n, pid in enumerate(chosen, start=1):
            qty = rng.choices([1, 2, 3], weights=[75, 20, 5])[0]
            unit_price = self.products[pid]["price"]
            discount = 0
            if rng.random() < 0.15:
                discount = round(unit_price * qty * rng.choice([0.05, 0.1]) / 100) * 100
            items_net += unit_price * qty - discount
            item = {
                "order_item_id": f"{oid}-{n}",
                "order_id": oid,
                "product_id": pid,
                "quantity": qty,
                "unit_price": unit_price,
                "item_discount": discount,
                "created_at": iso_utc(created),
            }
            self.emit("order_items", created, item["order_item_id"], item, "default")

        sla = self.sla_days[province]
        if region == "Jawa":
            shipping_fee = rng.choice([9_000, 10_000, 12_000, 15_000])
        else:
            lo, hi = {4: (18, 25), 5: (25, 35), 7: (38, 55)}[sla]
            shipping_fee = rng.randint(lo, hi) * 1_000
        voucher = 0
        if rng.random() < 0.12:
            voucher = min(rng.choice([5_000, 10_000, 15_000, 20_000]), items_net // 2 // 100 * 100)
        total = items_net + shipping_fee - voucher

        def order_event(status: str, t: datetime, reason: str | None = None) -> None:
            payload = {
                "order_id": oid,
                "customer_id": cid,
                "status": status,
                "status_reason": reason,
                "created_at": iso_utc(created),
                "updated_at": iso_utc(t),
                "shipping_fee": shipping_fee,
                "voucher_discount": voucher,
            }
            self.emit("orders", t, f"{oid}-{status}", payload, "default")

        self.n_payments += 1
        pay_id = f"PAY{self.n_payments:07d}"
        spelling = METHOD_SPELLINGS[method]
        method_raw = spelling[0] if rng.random() < 0.85 else rng.choice(spelling[1:])
        provider = rng.choice(PROVIDERS[method])

        def payment_event(status: str, t: datetime) -> None:
            payload = {
                "payment_id": pay_id,
                "order_id": oid,
                "method": method_raw,
                "provider": provider,
                "status": status,
                "amount": total,
                "event_time_ms": epoch_ms(t),
            }
            self.emit("payments", t, f"{pay_id}-{status}", payload, "default")

        order_event("created", created)
        payment_event("pending", created + timedelta(seconds=rng.uniform(5, 120)))

        if method != "COD":
            if rng.random() > PAYMENT_SUCCESS[method]:
                expired = created + timedelta(hours=24)
                payment_event("expired", expired)
                order_event("cancelled", expired, "payment_expired")
                return
            if method == "VIRTUAL_ACCOUNT":
                wait = min(rng.expovariate(1 / 150), 23 * 60)
            elif method == "CREDIT_CARD":
                wait = rng.uniform(1, 3)
            else:
                wait = min(rng.expovariate(1 / 4), 60)
            paid = created + timedelta(minutes=wait + 2)
            payment_event("settled", paid)
            order_event("paid", paid)
            if rng.random() < 0.03:
                cancelled = paid + timedelta(minutes=rng.uniform(10, 360))
                order_event("cancelled", cancelled, "buyer_cancelled")
                payment_event("refunded", cancelled + timedelta(hours=rng.uniform(1, 24)))
                return
            ready = paid
        else:
            if rng.random() < 0.04:
                cancelled = created + timedelta(minutes=rng.uniform(5, 180))
                order_event("cancelled", cancelled, "buyer_cancelled")
                payment_event("failed", cancelled)
                return
            ready = created

        # Pengiriman: event dari mitra logistik memakai jam WIB tanpa offset.
        self.n_shipments += 1
        ship_id = f"SHP{self.n_shipments:07d}"
        courier, _, courier_delay = rng.choices(COURIERS, weights=[c[1] for c in COURIERS])[0]

        def shipment_event(status: str, t: datetime) -> None:
            payload = {
                "shipment_id": ship_id,
                "order_id": oid,
                "courier": courier,
                "status": status,
                "event_time": wib_naive(t),
            }
            self.emit("shipments", t, f"{ship_id}-{status}", payload, "shipment")

        shipped = ready + timedelta(hours=rng.uniform(2, 24))
        shipment_event("picked_up", shipped)
        order_event("shipped", shipped)
        shipment_event("in_transit", shipped + timedelta(hours=rng.uniform(2, 10)))

        # Makin jauh dari gudang (Jawa), makin lama dan makin tidak pasti.
        spread = 0.8 if region == "Jawa" else 1.4
        days = max(1, round(rng.gauss(sla - 1.5 + courier_delay, spread)))
        arrival = shipped + timedelta(days=days)
        # Paket sampai antara 08.00 dan 20.00 WIB.
        arrival_local = datetime.combine((arrival + WIB_OFFSET).date(), datetime.min.time())
        delivered = arrival_local - WIB_OFFSET + timedelta(hours=rng.uniform(8, 20))
        delivered = max(delivered, shipped + timedelta(hours=12))

        if method == "COD" and rng.random() < 0.08:
            shipment_event("returned", delivered)
            order_event("cancelled", delivered, "cod_rejected")
            payment_event("failed", delivered)
            return

        shipment_event("delivered", delivered)
        order_event("delivered", delivered)
        if method == "COD":
            payment_event("settled", delivered)

        if rng.random() < 0.025:
            refunded = delivered + timedelta(days=rng.uniform(1, 5))
            order_event("refunded", refunded, "refund_approved")
            payment_event("refunded", refunded)


def _cumulative(values) -> list[float]:
    total = 0.0
    out = []
    for v in values:
        total += v
        out.append(total)
    return out


def drop_index(available_at: datetime) -> int:
    local_day = (available_at + WIB_OFFSET).date()
    return max(1, (local_day - settings.START_DATE).days + 1)


def drop_date(index: int) -> date:
    return settings.START_DATE + timedelta(days=index - 1)


def add_duplicates(records: list[Record], seed: int) -> list[Record]:
    """Duplikat persis: 1,5% dikirim dua kali di drop yang sama, 0,8% dikirim ulang besoknya."""
    rng = random.Random(f"{seed}-duplicates")
    out = list(records)
    for r in records:
        u = rng.random()
        if u < 0.015:
            out.append(Record(r.entity, r.available_at + timedelta(seconds=7), r.key, r.payload))
        elif u < 0.023:
            out.append(Record(r.entity, r.available_at + timedelta(days=1), r.key, r.payload))
    return out


def generate(until: int, seed: int = settings.DEFAULT_SEED, out_dir: Path | None = None) -> dict:
    if not 1 <= until <= settings.HORIZON_DAYS:
        raise ValueError(f"until harus di antara 1 dan {settings.HORIZON_DAYS}")
    out_dir = out_dir or settings.source_dir()
    records = add_duplicates(Simulator(seed).run(), seed)

    buckets: dict[int, dict[str, list[Record]]] = {}
    for r in records:
        idx = drop_index(r.available_at)
        if idx <= until:
            buckets.setdefault(idx, {e: [] for e in settings.ENTITIES})[r.entity].append(r)

    out_dir.mkdir(parents=True, exist_ok=True)
    # Sumber disimulasikan sebagai keadaan "drop 1..until"; drop yang lebih baru dihapus.
    for existing in out_dir.iterdir():
        if existing.is_dir() and existing.name > drop_date(until).isoformat():
            shutil.rmtree(existing)

    summary = {}
    for idx in range(1, until + 1):
        d = drop_date(idx)
        folder = out_dir / d.isoformat()
        folder.mkdir(parents=True, exist_ok=True)
        counts = {}
        for entity in settings.ENTITIES:
            rows = sorted(
                buckets.get(idx, {}).get(entity, []), key=lambda r: (r.available_at, r.key)
            )
            with open(folder / f"{entity}.jsonl", "w", encoding="utf-8") as f:
                for r in rows:
                    f.write(json.dumps(r.payload, ensure_ascii=False, sort_keys=True) + "\n")
            counts[entity] = len(rows)
        # Manifest ditulis paling akhir: penanda drop sudah lengkap (pola _SUCCESS).
        manifest = {"drop_date": d.isoformat(), "seed": seed, "row_counts": counts}
        (folder / "_manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        summary[d.isoformat()] = counts
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--until", type=int, default=settings.DEFAULT_UNTIL, help="tulis drop hari ke-1 sampai ke-N"
    )
    parser.add_argument("--seed", type=int, default=settings.DEFAULT_SEED)
    args = parser.parse_args()
    summary = generate(args.until, args.seed)
    total = {e: sum(c[e] for c in summary.values()) for e in settings.ENTITIES}
    last = max(summary)
    print(f"{len(summary)} drop ditulis ({min(summary)} s.d. {last}) ke {settings.source_dir()}")
    print("total record per entitas: " + ", ".join(f"{k}={v}" for k, v in total.items()))


if __name__ == "__main__":
    main()
