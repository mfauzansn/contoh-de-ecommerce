# contoh-de-ecommerce

> **Contoh proyek portfolio buatan tim anakdata untuk Bootcamp Data Engineering. Data rekaan (sintetis).**
> Bukan karya alumni atau peserta, dan bukan data marketplace sungguhan.

[![CI](https://github.com/mfauzansn/contoh-de-ecommerce/actions/workflows/ci.yml/badge.svg)](https://github.com/mfauzansn/contoh-de-ecommerce/actions/workflows/ci.yml) [![License: MIT](https://img.shields.io/badge/license-MIT-0F172A)](LICENSE) [![Python 3.12](https://img.shields.io/badge/python-3.12-4338CA)](https://www.python.org/) [![Data: rekaan](https://img.shields.io/badge/data-rekaan%20%28sintetis%29-BE123C)](#keterbatasan)

<p align="center">
  <img src="docs/img/hero.svg" width="100%"
       alt="Alur data: API rekaan mengirim drop harian, Python memuat drop baru ke DuckDB, dbt merapikan dan menghitung data sampai mart, Streamlit menampilkan dashboard. Dagster menjalankan semuanya tiap pagi, GitHub Actions menguji tiap push.">
</p>

Pipeline batch end-to-end untuk marketplace rekaan di Indonesia: sumber ala API yang mengirim
drop harian, ingest incremental dengan watermark ke DuckDB, transformasi dbt sampai star schema
(lengkap dengan snapshot SCD2 dan fact incremental), orkestrasi Dagster, CI di GitHub Actions,
dan dashboard Streamlit kecil. Semua jalan di laptop atau GitHub Codespaces tanpa Docker dan tanpa
akun cloud.

## Dalam 1 menit (untuk siapa saja)

Tim operasional sebuah marketplace ingin empat angka setiap pagi: nilai penjualan per provinsi,
berapa pembeli yang kembali belanja, metode bayar mana yang paling sering batal, dan apakah paket
sampai sesuai janji. Data dari sistem penjualan tidak bisa langsung dihitung, karena satu kejadian
bisa terkirim dua kali, jamnya memakai zona waktu yang berbeda-beda, dan ejaan metode bayar tidak
seragam. Kalau dijumlahkan mentah-mentah, angkanya meleset tanpa ada yang sadar. Pipeline di repo
ini merapikan data itu secara otomatis, memeriksanya dengan 82 test, lalu menaruh hasilnya di
dashboard yang bisa langsung dibaca orang non-teknis.

<p align="center">
  <img src="docs/img/sebelum-sesudah.svg" width="100%"
       alt="Satu pesanan sebelum dan sesudah pipeline: 11 baris mentah dengan duplikat, jam UTC, ejaan qris huruf kecil, dan jam WIB tanpa zona menjadi satu baris rapi di fct_orders, lalu masuk ke grafik pesanan batal per metode bayar.">
</p>

**Apa yang terjadi tiap pagi:**

1. **Data baru diambil.** Dagster memeriksa berkas yang dikirim sistem sumber, lalu memuat hanya
   berkas yang belum pernah dimuat.
2. **Data mentah disimpan apa adanya.** Semua baris masuk ke DuckDB tanpa diubah, jadi
   perhitungan bisa diulang dari awal kalau ada yang salah.
3. **Data dirapikan dan dihitung.** dbt membuang kiriman ganda, menyamakan zona waktu, menyeragamkan
   ejaan, lalu menghitung tabel ringkasan untuk dashboard.
4. **Diperiksa, baru disajikan.** Test dijalankan di tiap langkah. Kalau ada yang gagal, tabel
   sesudahnya tidak diperbarui dan run ditandai gagal, sehingga dashboard tidak menampilkan angka
   yang salah.

Jadwalnya sudah disiapkan untuk pukul 06.00 WIB. Di laptop, kamu menjalankan langkah yang sama
dengan `make run`.

## Tampilan

Semua gambar di bawah diambil dari pipeline repo ini setelah `make data && make run` (28 hari data
rekaan, 5 Januari s.d. 1 Februari 2026).

**Dashboard Streamlit** (`make dashboard`): ringkasan GMV, jumlah pesanan, cancellation rate, dan
SLA pengiriman, dibaca dari `fct_orders` dan empat mart reporting.

<p align="center"><img src="docs/img/dashboard.png" width="100%" alt="Dashboard Streamlit: GMV Rp2.572.863.700, 5.078 pesanan, cancellation rate 10,4%, sesuai SLA 80,8%, grafik GMV harian, provinsi teratas, batal per metode bayar, repeat rate mingguan, dan SLA per wilayah."></p>

**Lineage dbt** (`make docs`): dari tabel raw di kiri, lewat staging dan intermediate, sampai
`fct_orders`, mart reporting, singular test, dan exposure dashboard di kanan.

<p align="center"><img src="docs/img/dbt-lineage.png" width="100%" alt="Grafik lineage dbt untuk fct_orders: raw.orders, raw.payments, raw.shipments, raw.order_items ke model staging, intermediate, fct_orders, empat mart agg, dan exposure Dashboard marketplace (Streamlit)."></p>

**Asset graph Dagster** (`make dagster-ui`): asset `raw/orders` hasil ingest Python tersambung
langsung ke model dbt sesudahnya, jadi satu job menjalankan keduanya.

<p align="center"><img src="docs/img/dagster-lineage.png" width="80%" alt="Lineage Dagster dari asset raw orders di grup ingest ke stg_marketplace__orders, int_orders__current, fct_orders, lalu mart agg dan fct_order_items di grup default."></p>

## Coba sendiri dalam 3 perintah

Butuh Python 3.12 dan `make`. Tidak butuh Docker, database server, atau kredensial apa pun.

```bash
make setup   # buat .venv dan pasang dependensi (sekali saja)
make data    # tulis 28 hari data rekaan
make run     # ingest + dbt build (model dan test), lewat job Dagster
```

Lalu buka hasilnya dengan `make dashboard` (http://localhost:8501). Tidak mau memasang apa pun di
laptop? Buka repo ini di GitHub Codespaces; ketiga perintah di atas jalan otomatis
([caranya](#github-codespaces)).

---

**Bagian teknis:**
[Pertanyaan bisnis](#pertanyaan-bisnis) ·
[Arsitektur](#arsitektur) ·
[Model data](#model-data) ·
[Cara menjalankan](#cara-menjalankan) ·
[Masalah data](#masalah-data-yang-disimulasikan) ·
[Data quality](#strategi-data-quality) ·
[Keputusan desain](#keputusan-desain-dan-trade-off) ·
[Hasil run](#hasil-run-contoh) ·
[Keterbatasan](#keterbatasan) ·
[Ke production](#kalau-dibawa-ke-production)

## Pertanyaan bisnis

Tim operasional marketplace rekaan ini ingin empat angka yang bisa dipercaya setiap pagi:

| Pertanyaan | Mart | Definisi singkat |
|---|---|---|
| Berapa GMV harian per provinsi? | `agg_daily_gmv_province` | Nilai barang (setelah diskon item) dari pesanan yang tidak batal. Tanggal = tanggal WIB saat pesanan dibuat. Provinsi = domisili pelanggan **saat pesanan dibuat** (SCD2). |
| Berapa repeat rate pembeli? | `agg_weekly_repeat_rate` | Dari pembeli minggu itu, persentase yang sudah pernah belanja sebelumnya di dalam rentang data. |
| Metode bayar mana yang paling sering batal? | `agg_cancellation_by_payment` | Pesanan berstatus `cancelled` dibagi seluruh pesanan, per metode bayar (QRIS, VA, e-wallet, COD, kartu kredit) dan per minggu, dipecah per alasan batal. |
| Seberapa sering paket sampai sesuai janji (delivery SLA)? | `agg_delivery_sla` | Jam dari pembayaran (atau dari pesanan dibuat untuk COD) sampai paket diterima, dibanding janji SLA per provinsi di seed `provinces`. |

Keempat mart dibaca dashboard di `dashboard/app.py`. Pola yang terlihat di sana (misalnya
COD lebih banyak di luar Jawa) **ditanam oleh generator**, jadi jangan dibaca sebagai temuan
tentang pasar Indonesia.

## Arsitektur

Gambar di bagian atas halaman ini adalah ringkasan arsitekturnya. Versi teknis lengkap ada di
diagram Mermaid di bawah.

| Lapisan | Tool | Versi (dikunci di `requirements.txt`) |
|---|---|---|
| Bahasa | Python | 3.12 |
| Data warehouse | DuckDB | 2.0.1 |
| Transformasi | dbt-core + dbt-duckdb | 1.12.8 + 1.12.0 |
| Orchestration | Dagster + dagster-dbt | 1.13.34 + 0.29.34 |
| Dashboard | Streamlit + Altair | 1.68.0 + 6.4.0 |
| Lint & test | ruff, pytest | 0.17.7, 9.2.0 |
| CI | GitHub Actions | `.github/workflows/ci.yml` |

<details>
<summary><b>Diagram teknis (Mermaid)</b></summary>

```mermaid
flowchart LR
    gen["generator.py<br/>data rekaan, seed tetap"] -->|"drop harian JSONL<br/>+ _manifest.json"| src[("data/source_api<br/>(API sumber rekaan)")]
    src -->|"ingest.py<br/>watermark + _batch_id"| raw[("DuckDB<br/>schema raw")]
    raw --> stg["dbt staging<br/>dedup, parse waktu, normalisasi"]
    stg --> int["dbt intermediate<br/>status terakhir per pesanan"]
    int --> snap["snapshot SCD2<br/>snp_customers"]
    snap --> dim["dim_customers<br/>dim_products, dim_date"]
    int --> fct["fct_orders (incremental)<br/>fct_order_items"]
    dim --> fct
    fct --> agg["mart reporting<br/>agg_*"]
    agg --> dash["Dashboard Streamlit"]

    dag{{"Dagster: job marketplace_daily<br/>schedule 06.00 WIB, asset checks"}} -.->|orkestrasi| raw
    dag -.->|"dagster-dbt: dbt build"| stg
```

</details>

<details>
<summary><b>Struktur repo</b></summary>

```
.
├── src/ecommerce_pipeline/
│   ├── generator.py      # sistem sumber rekaan: simulasi 45 hari, tulis drop 1..UNTIL
│   ├── source_api.py     # "klien API": daftar drop lengkap (yang punya _manifest.json)
│   ├── ingest.py         # ingest incremental ke raw.*, satu transaksi per drop
│   ├── definitions.py    # Dagster: asset, asset check, job, schedule
│   ├── status.py         # ringkasan watermark dan jumlah baris (make status)
│   └── settings.py
├── dbt_project/
│   ├── models/staging/       # 1:1 dengan source, dedup + parsing
│   ├── models/intermediate/  # status terakhir, agregat per pesanan
│   ├── models/marts/core/    # dim_*, fct_*
│   ├── models/marts/reporting/  # agg_* untuk dashboard
│   ├── snapshots/            # snp_customers (SCD2)
│   ├── seeds/                # provinces.csv, categories.csv
│   ├── macros/               # konversi zona waktu, normalisasi metode bayar
│   └── tests/                # generic custom + singular
├── dashboard/app.py
├── docs/img/                 # gambar README
├── tests/                    # pytest: generator, ingest, incremental vs full refresh, Dagster, dashboard
├── .github/workflows/ci.yml
├── .devcontainer/devcontainer.json
└── Makefile
```

</details>

## Model data

Star schema di schema `marts`. Semua timestamp disimpan dalam UTC (kolom `*_utc`); tanggal
bisnis dihitung dalam WIB (kolom `*_wib`).

<p align="center"><img src="docs/img/model-data.svg" width="100%" alt="Star schema: fct_orders di tengah dengan grain satu baris per pesanan, dihubungkan ke dim_customers (SCD Type 2), dim_date, fct_order_items, dan dim_products, lalu ke empat mart reporting."></p>

| Tabel | Jenis | Grain | Catatan |
|---|---|---|---|
| `fct_orders` | fact, **incremental** | satu baris per pesanan | status terakhir, nilai, pembayaran, pengiriman, SLA |
| `fct_order_items` | fact | satu baris per item pesanan | harga saat transaksi (`unit_price`), dibangun ulang penuh |
| `dim_customers` | dimensi **SCD Type 2** | satu baris per versi alamat pelanggan | dari snapshot; ada baris `unknown` |
| `dim_products` | dimensi SCD Type 1 | satu baris per produk | nama dan kategori terbaru |
| `dim_date` | dimensi | satu baris per tanggal WIB | rentang dihitung dari data |
| `agg_*` | mart reporting | lihat tabel pertanyaan bisnis | dibaca dashboard |

**Surrogate key.** `customer_sk` = `dbt_scd_id` dari snapshot (hash `customer_id` + waktu
versi), jadi tiap versi alamat punya key sendiri. `product_sk` = `md5(product_id)`.
`fct_orders` mencari versi pelanggan dengan *point-in-time join*: versi yang `valid_from_utc <=
order_created_at_utc < valid_to_utc`.

<details>
<summary><b>Relasi lengkap (Mermaid)</b></summary>

`fct_order_items` juga membawa `customer_sk`. Relasi itu tidak digambar di diagram atas supaya
diagramnya tetap terbaca.

```mermaid
erDiagram
    dim_customers ||--o{ fct_orders : "customer_sk (versi saat pesanan dibuat)"
    dim_date ||--o{ fct_orders : "order_date_wib"
    fct_orders ||--o{ fct_order_items : "order_id"
    dim_products ||--o{ fct_order_items : "product_sk"
    dim_customers ||--o{ fct_order_items : "customer_sk"
```

</details>

## Cara menjalankan

### Lokal

Butuh Python 3.12 dan `make`. Tidak butuh Docker, database server, atau kredensial apa pun.

```bash
make setup          # buat .venv, pasang dependensi (sekali saja)
make data           # tulis drop rekaan hari ke-1..28 ke data/source_api/drops/
make run            # job Dagster: ingest drop baru, lalu dbt build (seed, snapshot, model, test)
make test           # ruff + pytest + dbt test
```

Kalau `python3.12` tidak ada di PATH, sebutkan path-nya: `make setup PYTHON=/path/ke/python3.12`.
Repo ini diuji dengan Python 3.12; Python 3.14 belum didukung tumpukan ini.

Simulasikan hari berikutnya dan lihat incremental bekerja:

```bash
make data UNTIL=29 && make run    # hanya drop 2026-02-02 yang dimuat
make status                       # watermark, jumlah baris, baris mana yang ditulis ulang
```

Lainnya:

| Perintah | Fungsi |
|---|---|
| `make dashboard` | dashboard Streamlit di http://localhost:8501 |
| `make dagster-ui` | UI Dagster di http://localhost:3000 (lineage, asset check, schedule) |
| `make docs` | dbt docs di http://localhost:8080 |
| `make ingest` / `make dbt-build` | jalankan satu langkah tanpa Dagster (untuk debugging) |
| `make reset` | hapus data dan warehouse, mulai dari nol |

### GitHub Codespaces

Buka repo di Codespaces (**Code → Codespaces → Create codespace on main**). Devcontainer
memakai image Python 3.12 dan otomatis menjalankan `make setup && make data && make run`.
Setelah selesai, jalankan `make dashboard` atau `make dagster-ui`; port 8501 dan 3000 sudah
diteruskan.

## Masalah data yang disimulasikan

Generator sengaja menanam masalah yang biasa kamu temui di data transaksi sungguhan:

| Masalah | Contoh di data | Ditangani di |
|---|---|---|
| Event duplikat | record yang sama dikirim dua kali, di drop yang sama atau drop besoknya | `stg_*`: `row_number()` per natural key + waktu event |
| Update yang datang terlambat | status `delivered` tiba 1–3 hari setelah kejadian, kadang setelah status yang lebih baru | `int_orders__current` memilih status terakhir berdasarkan `updated_at`, bukan urutan kedatangan; `fct_orders` menghitung ulang pesanan yang punya event baru |
| Pelanggan pindah alamat | `customer_id` sama, kota/provinsi berubah | snapshot `snp_customers` (SCD2) + point-in-time join |
| Pelanggan baru yang datanya telat | pesanan tiba lebih dulu daripada record pelanggannya | baris `unknown` di `dim_customers`, dicoba ulang di run berikutnya; test `warn_orders_with_unknown_customer` |
| Pesanan batal dan refund | pembayaran kedaluwarsa, dibatalkan pembeli, COD ditolak, refund setelah diterima | `status_reason`, `is_cancelled`, `is_refunded`, `net_gmv_amount` |
| Zona waktu | orders: ISO UTC (`...Z`); payments: epoch milidetik; shipments: jam WIB tanpa offset | macro `parse_iso_utc`, `epoch_ms()`, `wib_to_utc`; singular test `assert_delivery_after_order` |
| Ejaan tidak seragam | `QRIS`/`qris`, `VA`/`virtual_account`, provinsi huruf besar atau berspasi | macro `normalize_payment_method` (+ unit test), `province_key` dicocokkan ke seed |
| Drop belum lengkap | folder drop tanpa `_manifest.json` | `source_api.py` melewatinya sampai manifest ada |

## Strategi data quality

Pemeriksaan dipasang di setiap lapisan, dan yang paling mahal kalau lolos diberi penjaga sendiri.
Angka di gambar berasal dari keluaran `dbt test` pada run terakhir.

<p align="center"><img src="docs/img/kualitas-data.svg" width="100%" alt="82 test dbt: 21 unik, 36 not null, 6 relationships, 17 aturan bisnis, 2 unit test. Ditambah 17 pytest dan 3 asset check Python. Langkah CI: setup, lint, data rekaan, pipeline, test, incremental, dbt docs."></p>

| Kelompok di gambar | Isi dari `dbt test` |
|---|---|
| Unik (21) | 15 `unique` + 6 `unique_combination_of_columns` |
| Not null (36) | `not_null` di key dan kolom wajib |
| Relationships (6) | key di staging ke seed, key di fact ke dimensi |
| Aturan bisnis (17) | 5 `accepted_values` + 7 `non_negative` + 5 singular test |
| Unit test (2) | normalisasi metode bayar, konversi WIB ke UTC |

<details>
<summary><b>Rincian per lapisan</b></summary>

1. **Ingest.** Tiap drop dimuat dalam satu transaksi bersama update watermark. Jumlah baris
   yang masuk dicocokkan dengan `_manifest.json`; kalau beda, transaksi di-rollback dan watermark
   tidak bergerak (diuji di `tests/test_ingest.py`).
2. **dbt generic test.** `unique`, `not_null`, `accepted_values`, `relationships` di setiap
   key dan kolom status, plus dua generic test buatan sendiri (`non_negative`,
   `unique_combination_of_columns`).
3. **dbt singular test.**
   - `assert_fct_orders_in_sync_with_sources`: fact incremental harus sama dengan hitung penuh dari intermediate.
   - `assert_scd2_windows_do_not_overlap`: versi pelanggan tidak tumpang tindih, tepat satu yang current.
   - `assert_gmv_reconciles_with_items`: GMV di `fct_orders` = jumlah item yang tidak batal.
   - `assert_delivery_after_order`: menangkap konversi zona waktu yang salah arah.
   - `warn_orders_with_unknown_customer` (severity `warn`): late-arriving dimension.
4. **dbt unit test.** Normalisasi metode bayar dan konversi WIB ke UTC diuji dengan input tetap.
5. **Dagster asset check.** Semua data test dbt muncul sebagai asset check. Ditambah tiga check
   Python: watermark sudah mengejar drop terbaru (blocking), raw orders tanpa key kosong, dan
   hari terakhir di mart GMV tidak kosong.
6. **pytest.** Generator deterministik, ingest idempoten, dan uji paling penting:
   **hasil incremental = hasil full refresh** (`tests/test_incremental_matches_full_refresh.py`).
7. **CI.** Setiap push menjalankan lint, generate data, pipeline, test, lalu run incremental
   kedua dan test lagi.

</details>

## Keputusan desain dan trade-off

<details>
<summary><b>Kenapa DuckDB</b></summary>

Satu berkas, tanpa server, cepat untuk analitik kolumnar, dan dbt-duckdb matang. Cocok untuk
portfolio yang harus bisa dijalankan siapa saja dalam hitungan menit. Trade-off-nya: hanya satu
proses yang boleh menulis ke berkas yang sama. Karena itu job Dagster memakai
`in_process_executor` (step berjalan berurutan), dan dashboard membuka berkas dalam mode
read-only.

</details>

<details>
<summary><b>Kenapa Dagster, bukan Airflow</b></summary>

Dagster berpikir dalam *asset* (tabel yang dihasilkan), bukan task. Dengan `dagster-dbt`, setiap
model dbt jadi asset dan setiap test dbt jadi asset check, sehingga lineage dari `raw.orders`
sampai `agg_daily_gmv_province` terlihat di satu graf tanpa ditulis ulang. Untuk jalan lokal
cukup `dagster dev`, tanpa scheduler dan metadata database terpisah. Airflow juga umum dipakai di
industri; konsep yang kamu latih di sini (schedule, dependency, retry, idempotensi) tetap berlaku
di sana.

</details>

<details>
<summary><b>Strategi incremental</b></summary>

Ada dua lapis:
- *Ingest* memakai watermark tanggal drop. Raw append-only, tidak pernah di-update, sehingga
  bisa di-replay kapan saja dengan `--full-refresh`.
- *`fct_orders`* memakai `delete+insert` per `order_id`. Yang dihitung ulang: pesanan yang punya
  event baru di salah satu dari empat sumber (dideteksi lewat `_batch_id`, bukan jam sistem),
  pesanan dalam lookback window 3 hari, dan pesanan yang pelanggannya dulu belum diketahui.
  Event diproses berdasarkan *waktu kedatangan*, tapi status dipilih berdasarkan *waktu
  kejadian*, karena itulah cara menangani late-arriving data tanpa kehilangan update.
- `fct_order_items` dan mart reporting dibangun ulang penuh. Di skala ini itu lebih murah
  daripada kompleksitas incremental tambahan.

</details>

<details>
<summary><b>SCD2 lewat snapshot</b></summary>

Snapshot dbt menyimpan riwayat dari sumber yang hanya memberi keadaan terkini, dan itu pola yang
paling sering kamu temui. Konsekuensinya: snapshot hanya melihat keadaan *saat dijalankan*.
Backfill 28 hari dalam satu run membuat perubahan alamat di dalam rentang itu runtuh jadi satu
versi; riwayat baru terbentuk mulai run harian berikutnya. Versi pertama tiap pelanggan dibuka
sejak `1900-01-01` supaya pesanan lama tetap punya pasangan. Karena sumber di repo ini juga
mengirim CDC, alternatifnya adalah membangun SCD2 langsung dari riwayat raw dengan window
function: lebih akurat untuk backfill, tapi bergantung pada sumber yang selalu mengirim setiap
perubahan.

</details>

<details>
<summary><b>Streamlit, bukan Evidence</b></summary>

Rencana awalnya Evidence.dev. Saat repo ini dibuat (Desember 2026), template resminya
(`evidence-dev/template`) menandai `npm run sources` dan `npm run build` sebagai deprecated dan
mengarahkan ke CLI terpisah, jadi syarat kami (pasang dan build bersih lewat npm) tidak
terpenuhi. Streamlit dipilih karena satu bahasa dan satu virtualenv dengan pipeline, dan bisa
diuji otomatis lewat `streamlit.testing` di pytest.

</details>

<details>
<summary><b>Hal kecil yang disengaja</b></summary>

- WIB dikonversi dengan offset tetap +7 jam: WIB tidak memakai daylight saving, dan cara ini
  tidak bergantung pada extension zona waktu.
- Tidak memakai paket dbt (`dbt_utils` dsb.), supaya proyek bisa jalan tanpa `dbt deps` dan
  tanpa internet setelah setup.
- Seed `categories.csv` dibaca juga oleh generator, jadi daftar kategori hanya ada di satu tempat.

</details>

## Hasil run contoh

<details>
<summary><b>Keluaran <code>make status</code>: backfill 28 hari, lalu tiga run incremental</b></summary>

Keluaran `make status` dari clone bersih, dengan seed bawaan (42). Angkanya deterministik untuk
versi Python dan dependensi yang sama.

Setelah `make data && make run` (28 drop, 5 Januari s.d. 1 Februari 2026):

| Tabel | Baris |
|---|---|
| `raw.orders` / `raw.order_items` / `raw.payments` / `raw.shipments` | 18.473 / 8.686 / 10.448 / 13.249 |
| `raw.customers` / `raw.products` | 5.726 / 211 |
| `fct_orders` / `fct_order_items` | 5.078 / 8.508 |
| `dim_customers` (termasuk baris `unknown`) | 5.434 |

Lalu tiga run tambahan untuk menguji jalur incremental:

| Run | Drop baru dimuat ingest | Baris `raw.orders` baru | `fct_orders` ditulis ulang / total | Pelanggan dengan >1 versi (SCD2) |
|---|---|---|---|---|
| `make data UNTIL=29 && make run` | 1 (2026-02-02) | 623 | 715 / 5.215 | 4 |
| `make data UNTIL=30 && make run` | 1 (2026-02-03) | 618 | 733 / 5.392 | 7 |
| `make run` lagi tanpa drop baru | 0 | 0 | 518 / 5.392 | 7 |

Cara membacanya:
- Ingest hanya memuat drop setelah watermark; run tanpa drop baru memuat nol baris.
- `fct_orders` menulis ulang sebagian kecil baris: pesanan dengan event baru ditambah lookback
  window 3 hari. Karena lookback, run tanpa data baru pun tetap menghitung ulang pesanan 3 hari
  terakhir (518 baris di atas). Itu harga yang sengaja dibayar untuk menangkap perubahan alamat
  yang datang terlambat; kecilkan `fct_orders_lookback_days` kalau tidak dibutuhkan.
- Riwayat SCD2 mulai terbentuk sejak run harian pertama sesudah backfill.
- Di drop 2026-02-03 ada satu pesanan yang pelanggannya belum tiba, sehingga
  `warn_orders_with_unknown_customer` memberi WARN (bukan error) dan pesanan itu dicoba lagi di
  run berikutnya.

`make status` menampilkan semua angka ini, termasuk run dbt mana yang terakhir menulis tiap baris
`fct_orders` (kolom `_dbt_invocation_id`).

</details>

## Keterbatasan

- **Data rekaan.** Distribusi, tingkat batal, dan kecepatan kirim adalah parameter generator,
  bukan hasil observasi.
- **Angka hari-hari terakhir bisa berubah.** Pesanan yang masih menunggu pembayaran dihitung
  dalam GMV dan keluar kalau nanti batal; minggu terakhir di mart mingguan juga belum penuh.
- **Repeat rate tersensor di kiri.** Riwayat sebelum 5 Januari 2026 tidak ada, jadi minggu-minggu
  awal pasti terlihat rendah.
- **Riwayat SCD2 bergantung pada frekuensi snapshot** (lihat keputusan desain). Lookback 3 hari
  di `fct_orders` menutup sebagian kasus perubahan alamat yang datang terlambat, tidak semuanya.
- **Satu penulis DuckDB.** Membuka dashboard tepat saat pipeline menulis bisa memunculkan error
  lock; tunggu pipeline selesai lalu muat ulang.
- **Skala kecil.** Sekitar 5 ribu pesanan untuk 28 hari. Pilihan "bangun ulang penuh" di beberapa
  model tidak akan bertahan di volume production.

## Kalau dibawa ke production

- Ganti `source_api.py` dengan klien API sungguhan (pagination, retry dengan backoff, rate limit)
  dan simpan berkas mentah di object storage (S3/GCS) sebelum dimuat.
- Pindahkan warehouse ke BigQuery, Snowflake, atau Postgres. Model dbt hampir tidak berubah;
  `delete+insert` bisa diganti `merge`, dan fact dipartisi per tanggal.
- Simpan state ingest dan metadata Dagster di Postgres, deploy Dagster sebagai service
  (atau Dagster+), dan nyalakan schedule `marketplace_daily_0600_wib`.
- Tambahkan alert (Slack/email) untuk asset check yang gagal dan source freshness (`dbt source
  freshness` sudah dikonfigurasi di `_sources.yml`).
- Buat data contract dengan tim sumber: skema, format waktu, dan ejaan enum yang disepakati,
  sehingga masalah seperti `qris` vs `QRIS` ditolak di pintu masuk.
- Tangani PII pelanggan (nama, alamat lengkap, nomor HP) dengan masking dan kontrol akses; data
  rekaan di sini sengaja tidak memuatnya.
- Pisahkan environment dev/staging/prod dan jalankan `dbt build --select state:modified+` di CI
  supaya build tetap cepat saat proyek membesar.

## Lisensi

MIT, lihat [LICENSE](LICENSE).
