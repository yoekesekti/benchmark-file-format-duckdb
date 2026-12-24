# Eksperimen 1 — Benchmark Performa Pemrosesan Data: CSV vs Parquet vs Avro vs ORC

> **Mata Kuliah:** Desain Aplikasi & Big Data
> **Engine pemrosesan:** DuckDB 1.5.5
> **Dataset:** `air_quality_kalimantan_combined.csv` (26,19 MB / 248.640 baris)

---

## Daftar Isi

1. [Tujuan Eksperimen](#1-tujuan-eksperimen)
2. [Dataset yang Digunakan](#2-dataset-yang-digunakan)
3. [Struktur Project](#3-struktur-project)
4. [Instalasi Dependency](#4-instalasi-dependency)
5. [Cara Menjalankan Inspeksi Data](#5-cara-menjalankan-inspeksi-data)
6. [Cara Menjalankan Konversi Format](#6-cara-menjalankan-konversi-format)
7. [Cara Menjalankan Benchmark](#7-cara-menjalankan-benchmark)
8. [Penjelasan Setiap Operasi Benchmark](#8-penjelasan-setiap-operasi-benchmark)
9. [Cara Membaca Hasil Benchmark](#9-cara-membaca-hasil-benchmark)
10. [Keterbatasan Eksperimen](#10-keterbatasan-eksperimen)

---

## 1. Tujuan Eksperimen

Membandingkan performa pemrosesan **dataset yang sama** ketika disimpan dalam
empat format file:

| # | Format | Tipe penyimpanan |
|---|--------|------------------|
| 1 | **CSV** | Baris (row-based), teks, tanpa kompresi |
| 2 | **Parquet** | Kolom (columnar), biner, SNAPPY |
| 3 | **Avro** | Baris (row-based), biner, SNAPPY |
| 4 | **ORC** | Kolom (columnar), biner, SNAPPY |

Empat format diproses **menggunakan DuckDB yang sama** sehingga perbedaan hasil
murni berasal dari **perbedaan format file**, bukan perbedaan processing engine.

Hal-hal yang dijaga agar perbandingan fair:

- Dataset yang sama persis untuk keempat format (divalidasi lewat checksum md5
  seluruh isi data).
- Operasi SQL yang logika identik antar format — hanya ekspresi sumber file
  yang berbeda (`read_csv` vs `read_parquet` vs `read_avro` vs tabel ORC).
- Threshold filter, kolom agregasi, dan kolom sorting yang sama.
- Satu koneksi DuckDB yang sama, dijalankan pada komputer yang sama.
- 5 run per kombinasi format × operasi, tanpa warm-up terpisah.

---

## 2. Dataset yang Digunakan

**Sumber:** `data/raw/air_quality_kalimantan_combined.csv`

Salinan byte-identik (md5 `97e2f84ea48a70682d2c1cb02f73ae69`) ditaruh di
`data/converted/air_quality_kalimantan_combined.csv` supaya keempat format
berada di folder yang sama.

| Atribut | Nilai |
|---------|-------|
| Ukuran | 27.464.783 bytes (**26,19 MB**) |
| Jumlah baris | **248.640** |
| Jumlah kolom | **14** |
| Missing value | **0** (semua kolom) |

### Struktur kolom (hasil `inspect_data.py`)

| # | Kolom | Tipe DuckDB | Rentang / nilai unik |
|---|-------|-------------|----------------------|
| 1 | `nama_lokasi` | VARCHAR | 56 nilai unik |
| 2 | `provinsi` | VARCHAR | **5 nilai unik** |
| 3 | `latitude` | DOUBLE | -3,8 s/d 4,1333 |
| 4 | `longitude` | DOUBLE | 108,95 s/d 117,6667 |
| 5 | `time` | TIMESTAMP | per jam, 2026-03-16 dst. |
| 6 | `pm10` | DOUBLE | 0,0 s/d 2391,6 |
| 7 | `pm2_5` | DOUBLE | 0,0 s/d 2391,6 |
| 8 | `carbon_monoxide` | DOUBLE | 0,0 s/d 33244,0 |
| 9 | `carbon_dioxide` | BIGINT | 401 s/d 958 |
| 10 | `nitrogen_dioxide` | DOUBLE | 0,0 s/d 680,1 |
| 11 | `sulphur_dioxide` | DOUBLE | 0,0 s/d 373,1 |
| 12 | `ozone` | DOUBLE | 0,0 s/d 1027,0 |
| 13 | `dust` | DOUBLE | 0,0 s/d 4,0 |
| 14 | `uv_index` | DOUBLE | 0,0 s/d 14,15 |

### Apakah data perlu dibersihkan?

**Tidak.** Berdasarkan hasil inspeksi:

- 0 missing value di seluruh 14 kolom.
- Tidak ada duplikat header atau kolom kosong.
- Seluruh kolom numerik sudah terdeteksi bertipe benar oleh DuckDB
  (`carbon_dioxide` terbaca BIGINT, kolom lain DOUBLE).
- Kolom `time` terdeteksi otomatis sebagai TIMESTAMP.

Karena itu **tidak ada tahapan cleaning** — data dikonversi apa adanya tanpa
penambahan, pengurangan, maupun perubahan nilai. Jumlah baris dan seluruh nilai
dijaga konsisten, dibuktikan oleh validasi checksum (lihat bagian 6).

---

## 3. Struktur Project

```
benchmark_data/
│
├── data/
│   ├── raw/
│   │   └── air_quality_kalimantan_combined.csv      ← sumber (26,19 MB)
│   │
│   └── converted/
│       ├── air_quality_kalimantan_combined.csv      ← 26,19 MB (salinan identik)
│       ├── air_quality_kalimantan_combined.parquet  ←  2,45 MB
│       ├── air_quality_kalimantan_combined.avro     ←  8,50 MB
│       └── air_quality_kalimantan_combined.orc      ←  4,70 MB
│
├── src/
│   ├── inspect_data.py          ← Tahap 1: inspeksi struktur dataset
│   ├── convert_formats.py       ← Tahap 2: konversi + validasi 4 format
│   └── benchmark_duckdb.py      ← Tahap 3-5: ukur ukuran file + benchmark
│
├── results/
│   ├── file_sizes.csv
│   ├── duckdb_benchmark_raw.csv
│   └── duckdb_benchmark_summary.csv
│
├── requirements.txt
└── README.md
```

### Dukungan DuckDB 1.5.5 terhadap keempat format

Status ini **diverifikasi langsung**, bukan asumsi:

| Format | Dibaca DuckDB | Ditulis DuckDB | Keterangan |
|--------|---------------|----------------|------------|
| CSV | ✅ native `read_csv` | ✅ native | — |
| Parquet | ✅ native | ✅ native | kompresi SNAPPY |
| Avro | ✅ ekstensi `avro` (`read_avro`) | ⚠️ ada, tapi **tanpa opsi kompresi** | `INSTALL avro` perlu internet sekali |
| ORC | ❌ **tidak ada** | ❌ **tidak ada** | `INSTALL orc` → **HTTP 404** |

Dua konsekuensi nyata dari tabel di atas, dan solusi yang dipakai:

**a. Avro ditulis dengan fastavro, bukan DuckDB.**
Writer Avro milik DuckDB hanya menghasilkan `avro.codec=null`. File Avronya
mencapai **35,3 MB — lebih besar dari CSV (26,19 MB)** karena tanpa kompresi,
sementara Parquet dan ORC memakai SNAPPY. Itu membuat perbandingan tidak fair.
Karena itu penulisan Avro memakai `fastavro` dengan `codec="snappy"` agar
kompresi seragam. **Pembacaan dan seluruh pemrosesan Avro tetap 100% DuckDB**
lewat `read_avro`.

**b. ORC ditangani pyarrow untuk I/O file, DuckDB untuk query.**
DuckDB 1.5.5 benar-benar tidak memiliki ekstensi ORC. File ORC dibaca
`pyarrow.orc.read_table()` lalu didaftarkan ke DuckDB, dan query-nya tetap
dijalankan DuckDB. Waktu baca pyarrow ikut dihitung dalam benchmark agar
beban I/O ORC setara dengan format lain yang dibaca langsung dari file.

---

## 4. Instalasi Dependency

```powershell
pip install -r requirements.txt
```

Isi `requirements.txt`:

```
duckdb>=1.5.0      # engine utama benchmark + ekstensi avro
pyarrow>=14.0.0    # I/O file ORC (DuckDB tidak punya ekstensi ORC)
fastavro>=1.9      # tulis Avro ber-kompresi SNAPPY
tzdata>=2024.1     # database timezone untuk pyarrow di Windows
```

### Catatan instalasi

**Ekstensi DuckDB `avro`** — dibundel di dalam paket DuckDB, tetapi file
ekstensinya diunduh saat pertama kali dipakai. Jalankan sekali saat online:

```powershell
python -c "import duckdb; duckdb.connect().execute('INSTALL avro')"
```

Jika internet tidak tersedia, kedua script akan berhenti dengan pesan error
yang jelas (bukan diam-diam melewati).

**Paket `tzdata` wajib di Windows.** `pyarrow.orc` membaca/menulis timestamp
dengan merujuk database timezone IANA. Windows tidak menyediakan
`/usr/share/zoneinfo`, sehingga tanpa `tzdata` konversi ORC gagal dengan pesan:

```
Time zone file /usr/share/zoneinfo/GMT does not exist.
Please install IANA time zone database and set TZDIR env.
```

Kedua script sudah otomatis mengeset `TZDIR` ke folder `zoneinfo` milik paket
`tzdata`, jadi tidak perlu set environment variable secara manual.

---

## 5. Cara Menjalankan Inspeksi Data

```powershell
python src\inspect_data.py
```

Script ini **hanya membaca**, tidak mengubah apa pun. Output yang ditampilkan:

- nama file, path, dan ukuran
- jumlah baris dan jumlah kolom
- nama kolom beserta tipe data DuckDB
- 5 contoh baris pertama
- jumlah missing value (NULL) per kolom
- nilai unik kolom kategorikal
- rentang min/max tiap kolom numerik

Data terakhir ini menjadi dasar pemilihan kolom untuk benchmark (bagian 8).

---

## 6. Cara Menjalankan Konversi Format

```powershell
python src\convert_formats.py
```

Script ini menjalankan dua hal: konversi, lalu validasi.

### Konversi (4 langkah)

| Langkah | Dari → Ke | Alat | Alasan |
|---------|-----------|------|--------|
| 1 | CSV → CSV | salinan byte-identik | sumber sudah CSV; menulis ulang via DuckDB berisiko mengubah format teks timestamp |
| 2 | CSV → Parquet | DuckDB `COPY ... TO` | native, `COMPRESSION snappy` |
| 3 | CSV → Avro | `fastavro` `codec=snappy` | writer DuckDB tanpa opsi kompresi (lihat bagian 3) |
| 4 | CSV → ORC | `pyarrow.orc` `compression=snappy` | DuckDB tidak punya ekstensi ORC (lihat bagian 3) |

### Validasi (7 pemeriksaan)

Konversi dianggap **lulus** hanya jika seluruh pemeriksaan lolos. Script exit
dengan kode 1 jika ada satu saja yang gagal.

1. **Jumlah baris** — harus 248.640 di keempat format.
2. **Jumlah & nama kolom** — harus 14, urutan identik.
3. **Tipe data per kolom** — ditampilkan per format.
4. **Jumlah missing value** — harus 0 di keempat format.
5. **Checksum md5 seluruh isi data** — seluruh nilai 14 kolom diubah ke string,
   diurutkan berdasarkan `(time, nama_lokasi)`, digabung, lalu di-hash.
   md5 identik **hanya mungkin jika isinya identik**.
6. **Contoh 3 baris** — dibandingkan antar format.
7. **Kesetaraan tipe semantik** — VARCHAR / DOUBLE / BIGINT / TIMESTAMP setara.

### Hasil validasi yang diperoleh

```
[5] Checksum seluruh data (md5 dari semua nilai, diurutkan)
    CSV        0e1550bb8d087d7be06daafa2df0bdac  OK
    Parquet    0e1550bb8d087d7be06daafa2df0bdac  OK
    Avro       0e1550bb8d087d7be06daafa2df0bdac  OK
    ORC        0e1550bb8d087d7be06daafa2df0bdac  OK

VALIDASI LULUS — keempat format identik isinya
```

Satu-satunya perbedaan tipe adalah kolom `time` pada ORC yang terbaca
`TIMESTAMP_NS` (ORC menyimpan timestamp dengan presisi nanosecond) —
**nilainya identik**, dibuktikan oleh checksum yang sama.

---

## 7. Cara Menjalankan Benchmark

```powershell
python src\benchmark_duckdb.py
```

Alur script:

1. **Preflight** — memastikan keempat format terbaca dan berisi 248.640 baris
   *sebelum* benchmark dimulai, supaya tidak ada hasil parsial yang menyesatkan.
2. **Benchmark** — 4 format × 4 operasi × 5 run = 80 pengukuran.
3. **Simpan hasil** ke `results/`.
4. **Cetak ringkasan** ke terminal.

Perkiraan waktu eksekusi: **±2 menit** (total waktu terukur 80 run ≈ 62 detik,
ditambah preflight, penulisan hasil, dan inisialisasi DuckDB).

### Jika terjadi error

Script berhenti dan menampilkan diagnosis, bukan diam-diam melewati error:

```
[ERROR] Format ORC gagal dibaca.
  Tipe error : ArrowException
  Pesan      : ...
  Kemungkinan: database timezone IANA tidak ditemukan (khas Windows).
  Solusi     : `pip install tzdata` ...
```

Pesan diagnosis mencakup tipe error, pesan asli, kemungkinan penyebab, dan
langkah perbaikan. Hasil **tidak disimpan** ketika ada kegagalan.

---

## 8. Penjelasan Setiap Operasi Benchmark

Kolom pemilihan berdasarkan hasil inspeksi (bukan asumsi):

- **`pm2_5`** — DOUBLE, rentang 0 – 2391,6. Dipakai untuk filter dan sorting.
- **`provinsi`** — VARCHAR, tepat **5 nilai unik**. Dipakai untuk GROUP BY.

### Operasi 1 — Read (baca seluruh dataset)

```sql
SELECT * FROM sumber;
```

Membaca seluruh 248.640 baris × 14 kolom dan mem-materialisasi seluruh hasil.
Ini mengukur kecepatan mentransfer isi file dari disk ke memori.

### Operasi 2 — Filter

```sql
SELECT * FROM sumber WHERE pm2_5 > 25.0;
```

**Threshold `25.0`** dipilih karena 25 µg/m³ adalah ambang harian PM2.5 yang
umum dipakai, dan pada dataset ini menyisakan **51.393 dari 248.640 baris
(20,7%)** — selektif cukup untuk membuktikan filter benar-benar bekerja, tetapi
tidak ekstrem sehingga hasilnya representatif.

Filter ini menguji apakah format mendukung **predicate pushdown**: format
columnar (Parquet, ORC) menyimpan statistik per blok sehingga DuckDB bisa
melewati blok yang tidak memenuhi syarat tanpa membacanya.

### Operasi 3 — Aggregation

```sql
SELECT provinsi,
       COUNT(*)            AS jumlah,
       AVG(pm2_5)          AS avg_pm2_5,
       AVG(pm10)           AS avg_pm10
FROM sumber
GROUP BY provinsi
ORDER BY provinsi;
```

Mengelompokkan ke 5 provinsi lalu menghitung rata-rata dua kolom metrik
kualitas udara. Operasi ini menguji **column pruning** — DuckDB cukup membaca
3 dari 14 kolom (`provinsi`, `pm2_5`, `pm10`). Format columnar hanya membaca
3 kolom tersebut dari disk, sedangkan format row-based tetap harus mem-parse
seluruh baris lalu membuang 11 kolom yang tidak dipakai.

### Operasi 4 — Sort

```sql
SELECT * FROM sumber ORDER BY pm2_5 DESC;
```

Mengurutkan seluruh 248.640 baris menurut `pm2_5` menurun. Operasi ini
membaca seluruh kolom seperti Read, tetapi menambahkan biaya pengurutan
sehingga menjadi operasi paling berat secara komputasi.

### Metode pengukuran

| Aspek | Keputusan | Alasan |
|-------|-----------|--------|
| Jumlah run | 5 per kombinasi format × operasi | satu kali eksekusi mudah terpengaruh kondisi komputer |
| Warm-up | **tidak ada** run terpisah yang dibuang | agar run 1 (first run) dan run 2-5 (subsequent) bisa dibandingkan |
| Timer | `time.perf_counter()` | resolusi tinggi, tidak terpengaruh perubahan jam sistem |
| Pencatatan | tiap run dicatat satu per satu ke `duckdb_benchmark_raw.csv` | memungkinkan analisis ulang tanpa mengulang benchmark |
| Pemanfaatan hasil | `.to_arrow_table()` | memaksa seluruh hasil ter-materialisasi |

**Mengapa bukan `.fetchall()`?** Sudah diuji: `fetchall()` menambah konversi ke
objek Python yang memakan **±1,8 detik untuk semua format** (CSV 2,78 detik
vs 0,95 detik dengan `to_arrow_table()`). Biaya konstan sebesar itu menutupi
perbedaan nyata antar format sehingga hasil benchmark jadi tidak informatif.
`to_arrow_table()` tetap mem-materialisasi seluruh 248.640 baris, hanya saja
tanpa lapisan konversi Python.

---

## 9. Cara Membaca Hasil Benchmark

### `results/file_sizes.csv`

| Kolom | Keterangan |
|-------|------------|
| `format` | CSV / Parquet / Avro / ORC |
| `file_size_bytes` | ukuran file dalam bytes |
| `file_size_mb` | ukuran file dalam MB (1024²) |

Isi yang dihasilkan:

| Format | file_size_bytes | file_size_mb |
|--------|----------------:|-------------:|
| CSV | 27.464.783 | 26,192 |
| Parquet | 2.573.640 | 2,454 |
| Avro | 8.911.721 | 8,499 |
| ORC | 4.932.184 | 4,704 |

### `results/duckdb_benchmark_raw.csv`

Satu baris per run — 80 baris data (4 format × 4 operasi × 5 run).

| Kolom | Keterangan |
|-------|------------|
| `format` | CSV / Parquet / Avro / ORC |
| `operation` | Read / Filter / Aggregation / Sort |
| `run` | 1 s/d 5 |
| `execution_time_seconds` | waktu eksekusi dalam detik |

### `results/duckdb_benchmark_summary.csv`

Satu baris per kombinasi format × operasi — 16 baris.

| Kolom | Keterangan |
|-------|------------|
| `mean_seconds` | rata-rata 5 run |
| `median_seconds` | nilai tengah — lebih tahan terhadap outlier |
| `std_seconds` | standar deviasi — semakin kecil semakin konsisten |
| `min_seconds` / `max_seconds` | run tercepat / terlambat |
| `first_run_seconds` | **run ke-1** (kondisi paling tidak hangat) |
| `subsequent_mean_seconds` | rata-rata **run 2-5** (kondisi sudah hangat) |

### Efek cache: first run vs subsequent run

Kolom `first_run_seconds` dan `subsequent_mean_seconds` sengaja dipisah karena
**filesystem/OS cache dan buffer pool DuckDB** memengaruhi hasil:

- **Run pertama** harus membaca dari disk dan mengisi cache, sehingga sering
  lebih lambat.
- **Run 2-5** membaca dari cache sehingga biasanya lebih cepat.

Pada hasil aktual, efek ini terlihat nyata pada beberapa kombinasi, misalnya:

| Format | Operasi | first run | subsequent mean | Selisih |
|--------|---------|----------:|----------------:|--------:|
| CSV | Read | 1,3739 | 1,2436 | -9,5% |
| ORC | Read | 0,3165 | 0,2853 | -9,9% |
| Parquet | Read | 0,1835 | 0,1713 | -6,6% |

Namun efeknya **tidak konsisten ke satu arah**. Pada beberapa kombinasi justru
run pertama yang lebih cepat (misalnya Avro Read: first run 1,3646 vs
subsequent 1,5908, atau CSV Sort: 0,9931 vs 1,1377). Ini wajar karena
benchmark dijalankan berurutan, sehingga file yang baru saja diukur pada
operasi sebelumnya masih hangat di cache, dan kondisi latar belakang sistem
juga berubah selama benchmark berjalan.

Karena efeknya dua arah, **`median_seconds` lebih representatif** daripada
`mean_seconds` untuk dipakai sebagai angka utama perbandingan.

### Hasil aktual benchmark

Semua angka di bawah diambil dari `results/duckdb_benchmark_summary.csv`
(mean 5 run, satuan detik, **makin kecil makin cepat**):

| Operasi | CSV | Parquet | Avro | ORC |
|---------|----:|--------:|-----:|----:|
| Read | 1,2696 | **0,1737** | 1,5455 | 0,2916 |
| Filter | 1,2430 | **0,0795** | 1,4168 | 0,1795 |
| Aggregation | 0,6468 | **0,0202** | 1,4419 | 0,1847 |
| Sort | 1,1087 | **0,4171** | 1,7221 | 0,5587 |

Selisih tercepat vs terlambat per operasi: Read 8,9×, Filter 17,8×,
Aggregation 71,4×, Sort 4,1×.

Pembacaan singkat berdasarkan angka tersebut:

- **Parquet tercepat di keempat operasi**, dengan selisih terbesar pada
  Aggregation (0,0202 vs 1,4419 detik).
- **Avro paling lambat di keempat operasi** meskipun ukurannya lebih kecil
  dari CSV.
- **ORC konsisten di posisi kedua** untuk Read, Filter, dan Aggregation.
- **Peringkat tidak sama dengan urutan ukuran file.** Avro (8,50 MB) lebih
  kecil dari CSV (26,19 MB) tetapi lebih lambat, dan Parquet (2,45 MB) yang
  terkecil juga yang tercepat.

> Catatan: angka benchmark dipengaruhi kondisi mesin saat dijalankan. Jika
> script dijalankan ulang, angkanya akan sedikit berbeda tetapi peringkat
> antar format konsisten. Tabel di atas mengikuti isi terakhir
> `results/duckdb_benchmark_summary.csv`.

---

## 10. Keterbatasan Eksperimen

1. **ORC tidak diproses sepenuhnya oleh DuckDB.** DuckDB 1.5.5 tidak memiliki
   ekstensi ORC (`INSTALL orc` mengembalikan HTTP 404), sehingga file ORC dibaca
   pyarrow lalu didaftarkan ke DuckDB. Waktu baca pyarrow ikut dihitung agar
   beban I/O setara, tetapi lapisan decode-nya berbeda dari tiga format lain
   yang dibaca native oleh DuckDB. Komponen pyarrow inilah yang paling mungkin
   memengaruhi posisi ORC dalam hasil.

2. **Penulisan Avro bukan oleh DuckDB.** Writer Avro DuckDB tidak mengekspos
   opsi kompresi (menghasilkan `codec=null`, file 35,3 MB). fastavro dipakai
   agar kompresi seragam SNAPPY. Pembacaan tetap oleh DuckDB.

3. **Ukuran kompresi berbeda antar format biner.** Meski sama-sama SNAPPY,
   Parquet (2,45 MB), ORC (4,70 MB), dan Avro (8,50 MB) menghasilkan ukuran
   berbeda karena struktur encoding-nya berbeda. Ini bagian sah dari karakter
   format, tetapi berarti waktu baca dipengaruhi *dua* faktor sekaligus:
   ukuran file dan struktur encoding.

4. **Tidak ada pengendalian cache.** Cache OS tidak bisa di-flush antar run
   tanpa hak administrator, sehingga run pertama belum tentu benar-benar cold.
   Selain itu keempat file sudah terbaca seluruhnya pada tahap validasi sebelum
   benchmark dimulai. Karena itu `first_run_seconds` bukan ukuran cold-start
   yang murni.

5. **Urutan eksekusi tetap, bukan acak.** Format dijalankan selalu dalam urutan
   CSV → Parquet → Avro → ORC pada tiap operasi. Format yang berjalan belakangan
   berpotensi mendapat keuntungan dari cache yang terisi format sebelumnya.

6. **Satu mesin, satu koneksi, satu proses.** Hasil tidak mewakili kondisi
   cluster (Spark, Hive, Trino) atau mesin dengan spesifikasi berbeda.

7. **Satu ukuran dataset (26,19 MB).** Pada dataset jauh lebih besar,
   perbandingan bisa bergeser karena faktor memori dan I/O yang berbeda.

8. **Hanya membaca seluruh file tiap run.** Tidak ada pengujian paralelisme,
   partition pruning, atau skenario kueri yang hanya membaca sebagian kecil data.

---

## Perintah Cepat

```powershell
# 1. Install dependency
pip install -r requirements.txt

# 2. Unduh ekstensi DuckDB (sekali saja, butuh internet)
python -c "import duckdb; duckdb.connect().execute('INSTALL avro')"

# 3. Inspeksi dataset
python src\inspect_data.py

# 4. Konversi + validasi 4 format
python src\convert_formats.py

# 5. Benchmark + simpan hasil
python src\benchmark_duckdb.py
```

---
---

# Eksperimen 2 — Benchmark Polars

> **Mata Kuliah:** Desain Aplikasi & Big Data
> **Engine pemrosesan:** Polars 1.44.2 (eager API)
> **Input:** `data/converted/air_quality_kalimantan_combined.parquet` (2,454 MB / 248.640 baris)

Bagian ini **tidak mengubah** Eksperimen 1. Seluruh file, kode, dan hasil
Eksperimen 1 tetap apa adanya — Eksperimen 2 hanya **menambahkan** file baru
(`src/benchmark_polars.py`) dan hasil baru (`results/polars_benchmark_*.csv`,
`results/plots/polars_*.png`).

## Daftar Isi Eksperimen 2

1. [Tujuan](#1-tujuan)
2. [Dataset](#2-dataset)
3. [Input Format dan Alasan Memakai Parquet](#3-input-format-dan-alasan-memakai-parquet)
4. [Alasan Memilih Polars](#4-alasan-memilih-polars)
5. [Skenario Benchmark](#5-skenario-benchmark)
6. [Jumlah Pengulangan dan Metode Pengukuran](#6-jumlah-pengulangan-dan-metode-pengukuran)
7. [Cara Menjalankan Benchmark](#7-cara-menjalankan-benchmark)
8. [Cara Membaca Hasil](#8-cara-membaca-hasil)
9. [Hasil Aktual](#9-hasil-aktual)
10. [Analisis Hasil](#10-analisis-hasil)
11. [Keterbatasan Eksperimen](#11-keterbatasan-eksperimen)

---

## 1. Tujuan

Mengukur performa pemrosesan data **menggunakan Polars** pada dataset yang sama
dengan Eksperimen 1, melalui 4 skenario operasi (Read, Filter, Aggregation,
Sort), masing-masing dijalankan 5 kali.

Fokus eksperimen ini adalah **performa Polars**, bukan perbandingan format file
dan bukan perbandingan engine:

| Eksperimen | Variabel yang dibuat bervariasi | Engine |
|---|---|---|
| Eksperimen 1 | format file (CSV/Parquet/Avro/ORC) | DuckDB (satu engine) |
| Eksperimen 2 | operasi (Read/Filter/Aggregation/Sort) | Polars (satu engine), input selalu Parquet |

## 2. Dataset

Identik dengan Eksperimen 1 — **tidak ada dataset baru**.

| Atribut | Nilai |
|---------|-------|
| Nama | `air_quality_kalimantan_combined` |
| Baris | **248.640** |
| Kolom | **14** |
| File input | `data/converted/air_quality_kalimantan_combined.parquet` |
| Ukuran input | 2.573.640 bytes (**2,454 MB**) |

Schema yang diverifikasi langsung dengan Polars (`pl.read_parquet`):

| # | Kolom | Tipe Polars |
|---|-------|-------------|
| 1 | `nama_lokasi` | String |
| 2 | `provinsi` | String |
| 3 | `latitude` | Float64 |
| 4 | `longitude` | Float64 |
| 5 | `time` | Datetime (µs) |
| 6 | `pm10` | Float64 |
| 7 | `pm2_5` | Float64 |
| 8 | `carbon_monoxide` | Float64 |
| 9 | `carbon_dioxide` | Int64 |
| 10 | `nitrogen_dioxide` | Float64 |
| 11 | `sulphur_dioxide` | Float64 |
| 12 | `ozone` | Float64 |
| 13 | `dust` | Float64 |
| 14 | `uv_index` | Float64 |

Tipe data Polars di atas setara dengan tipe DuckDB yang tercatat di Eksperimen 1
(String↔VARCHAR, Float64↔DOUBLE, Int64↔BIGINT, Datetime↔TIMESTAMP).

## 3. Input Format dan Alasan Memakai Parquet

Alasan pemilihan Parquet sebagai **satu-satunya** input Eksperimen 2:

1. **Dataset tetap sama** dengan Eksperimen 1 — tidak ada pembuatan dataset baru.
2. **Cocok untuk analytical processing** — format columnar memang dirancang untuk
   beban analitik seperti yang diukur di sini.
3. **Input dibuat tetap (konstan)** sehingga benchmark **fokus pada performa
   Polars**, bukan pada perbedaan format file.
4. **Tidak mencampurkan variabel format** ke dalam eksperimen ini — jika
   keempat format ikut diuji, perbedaan hasil akan dibaurkan antara
   karakteristik format dan karakteristik engine.

Karena itu **Eksperimen 2 tidak membandingkan Polars dengan Pandas atau Dask**,
dan tidak mengulang perbandingan format.

## 4. Alasan Memilih Polars

- Engine data columnar modern berbasis Apache Arrow, dirancang untuk operasi
  analytical pada DataFrame dengan eksekusi multithreaded.
- API lengkap untuk keempat skenario yang diuji: `read_parquet`, `filter`,
  `group_by().agg()`, `sort()`.
- Pembacaan Parquet native (`pl.read_parquet`) sehingga I/O dan decoding
  ditangani oleh engine yang sama dengan yang memproses query.
- Satu dependency tambahan (`polars>=1.0`) tanpa mengubah dependency
  Eksperimen 1.

## 5. Skenario Benchmark

Kolom dan threshold dipilih berdasarkan **hasil inspeksi schema aktual**, bukan
asumsi.

| # | Skenario | Ekspresi Polars | Hasil |
|---|----------|-----------------|-------|
| 1 | **Read** | `pl.read_parquet(path)` | 248.640 baris × 14 kolom |
| 2 | **Filter** | `df.filter(pl.col("pm2_5") > 25.0)` | 51.393 baris (20,7%) |
| 3 | **Aggregation** | `df.group_by("provinsi").agg(count, mean(pm2_5), mean(pm10))` | 5 baris (5 provinsi) |
| 4 | **Sort** | `df.sort("pm2_5", descending=True)` | 248.640 baris, terurut menurun |

**Alasan pemilihan kolom & threshold:**

- `pm2_5` (Float64, rentang 0,0 – 2391,6, median 11,7) dipakai untuk filter dan
  sort. Threshold **25,0** adalah ambang harian PM2.5 yang umum dipakai dan
  pada dataset ini menyisakan **51.393 dari 248.640 baris (20,7%)** — selektif
  namun tidak ekstrem, sehingga hasil filter terverifikasi dan representatif.
  Threshold ini **sama persis dengan Eksperimen 1** sehingga konteksnya sebanding.
- `provinsi` (String, tepat **5 nilai unik**) dipakai untuk GROUP BY — jumlah
  group kecil dan wajar untuk dataset wilayah Kalimantan.

**Validasi tiap run** (bukan hanya mengukur waktu):

- Read harus menghasilkan 248.640 baris.
- Filter harus menghasilkan 51.393 baris (> 0).
- Aggregation harus menghasilkan 5 baris = jumlah nilai unik `provinsi`.
- Sort harus menghasilkan 248.640 baris dengan `pm2_5` benar-benar terurut
  menurun (dicek lewat selisih antar elemen ≤ 0).

Semua pemeriksaan di atas dijalankan pada preflight **sebelum** benchmark dan
divalidasi ulang pada **setiap run**. Jika satu saja gagal, benchmark berhenti
dan hasil tidak disimpan.

## 6. Jumlah Pengulangan dan Metode Pengukuran

| Aspek | Keputusan | Alasan |
|-------|-----------|--------|
| Jumlah run | **5 per operasi** (4 × 5 = 20 pengukuran) | satu kali eksekusi mudah terpengaruh kondisi komputer |
| Warm-up | **tidak ada** run terpisah yang dibuang | konsisten dengan Eksperimen 1; run 1 vs run 2-5 tetap dicatat |
| Timer | `time.perf_counter()` | resolusi tinggi, tidak terpengaruh jam sistem |
| API | Polars **eager** | operasi dieksekusi dan di-materialisasi penuh saat dipanggil |
| Pemisahan waktu | `read_seconds` dan `process_seconds` dicatat terpisah | agar kontribusi I/O vs komputasi terlihat jelas |
| Angka utama summary | `time_seconds` = read + process | waktu total satu operasi end-to-end |
| Setup/import | **tidak dihitung** | import library dan inisialisasi program di luar timer |

Karena tiap run membaca ulang file dari disk, skenario Filter/Aggregation/Sort
mencatat dua komponen: waktu baca Parquet (`read_seconds`) dan waktu proses pada
DataFrame yang sudah ada (`process_seconds`). Waktu baca pada tiap operasi juga
bisa dibandingkan dengan skenario Read.

## 7. Cara Menjalankan Benchmark

```powershell
# install dependency (polars ditambahkan, dependency Eksperimen 1 tidak diubah)
pip install -r requirements.txt

# jalankan benchmark Eksperimen 2
python src\benchmark_polars.py
```

Alur script:

1. **Tahap 3 — Inspeksi**: baca Parquet dengan Polars, tampilkan jumlah baris,
   jumlah kolom, nama kolom, schema, dan 5 baris pertama.
2. **Preflight**: validasi struktur (248.640 × 14) dan baseline hasil tiap
   operasi sebelum timer berjalan.
3. **Benchmark**: 4 operasi × 5 run, setiap run divalidasi.
4. **Simpan hasil** ke `results/`.
5. **Grafik** dibuat dari `polars_benchmark_summary.csv` (tanpa angka manual).

Perkiraan waktu eksekusi: **di bawah 1 menit** (seluruh 20 run terukur ≈ 0,47 detik; sisanya inspeksi, preflight, dan pembuatan grafik).

### Jika terjadi error

Script berhenti dengan pesan jelas (jumlah baris salah, hasil operasi tidak
valid, file tidak ditemukan) dan **tidak menyimpan hasil parsial**.

## 8. Cara Membaca Hasil

### `results/polars_benchmark_raw.csv`

Satu baris per run — **20 baris data** (4 operasi × 5 run).

| Kolom | Keterangan |
|-------|------------|
| `operation` | Read / Filter / Aggregation / Sort |
| `run` | 1 s/d 5 |
| `time_seconds` | total waktu run (baca + proses) — angka utama |
| `read_seconds` | waktu membaca Parquet saja |
| `process_seconds` | waktu operasi pada DataFrame yang sudah terbaca (0 untuk Read) |
| `result_rows` | jumlah baris hasil — bukti operasi benar-benar valid |

### `results/polars_benchmark_summary.csv`

Satu baris per operasi — **4 baris**.

| Kolom | Keterangan |
|-------|------------|
| `mean_seconds` | rata-rata 5 run |
| `median_seconds` | nilai tengah — lebih tahan outlier |
| `std_seconds` | standar deviasi — semakin kecil semakin stabil |
| `min_seconds` / `max_seconds` | run tercepat / terlambat |
| `first_run_seconds` | run ke-1 (kondisi paling tidak hangat) |
| `subsequent_mean_seconds` | rata-rata run 2-5 (kondisi sudah hangat) |
| `mean_read_seconds` | rata-rata komponen baca per run |
| `mean_process_seconds` | rata-rata komponen proses per run |

### Grafik (`results/plots/`)

| File | Isi |
|------|-----|
| `polars_mean_time.png` | bar chart waktu rata-rata tiap operasi |
| `polars_run_variation.png` | mean ± std dev antar-run |
| `polars_run_distribution.png` | boxplot distribusi 5 run tiap operasi |

Ketiganya dibuat **setelah** CSV hasil tersedia, dibaca langsung dari
`polars_benchmark_summary.csv` / `polars_benchmark_raw.csv`.

## 9. Hasil Aktual

Semua angka diambil dari `results/polars_benchmark_summary.csv` (satuan detik,
**makin kecil makin cepat**), Polars 1.44.2, 5 run per operasi:

| Operasi | mean | median | std | min | max |
|---------|-----:|-------:|----:|----:|----:|
| Read | 0,013868 | 0,012503 | 0,002411 | 0,011774 | 0,017469 |
| Filter | 0,020686 | 0,017909 | 0,007619 | 0,014331 | 0,032656 |
| Aggregation | 0,020605 | 0,019739 | 0,001753 | 0,019450 | 0,023653 |
| Sort | 0,042551 | 0,044437 | 0,008206 | 0,033876 | 0,053145 |

Pemisahan read vs process (rata-rata 5 run):

| Operasi | mean_read | mean_process | process share |
|---------|----------:|-------------:|--------------:|
| Read | 0,013868 | 0,000000 | — |
| Filter | 0,016846 | 0,003840 | 18,6% |
| Aggregation | 0,012463 | 0,008143 | 39,5% |
| Sort | 0,013046 | 0,029505 | 69,4% |

> Catatan: angka dipengaruhi kondisi mesin saat dijalankan. Jika script
> dijalankan ulang, angkanya sedikit berbeda tetapi peringkat antar operasi
> konsisten. Tabel di atas mengikuti isi terakhir
> `results/polars_benchmark_summary.csv`.

## 10. Analisis Hasil

Dibuat **setelah** benchmark selesai, berdasarkan angka pada bagian 9:

1. **Operasi tercepat: Read** (mean 0,013868 s). Polars cukup memindahkan isi
   Parquet (2,454 MB) ke memori tanpa transformasi.
2. **Operasi terlambat: Sort** (mean 0,042551 s ≈ 3,1× Read). Sorting mensyaratkan
   membaca seluruh kolom seperti Read **plus** pengurutan 248.640 baris;
   komponen prosesnya sendiri 0,029505 s (69,4% dari total) — memang operasi
   paling berat secara komputasi.
3. **Stabilitas antar-run** (std): Aggregation paling stabil (std 0,001753,
   CV 8,5%), diikuti Read (CV 17,4%), Sort (CV 19,3%), dan **Filter paling
   fluktuatif** (CV 36,8%) karena run-4 (0,032656 s) jauh lebih lambat dari
   run lain — nilai itu membengkak pada komponen `read_seconds` (0,030651 s),
   bukan pada prosesnya.
4. **Mean vs median**: pada Read (+10,9%), Filter (+15,5%), dan Aggregation
   (+4,4%) mean lebih tinggi dari median — tertarik ke atas oleh satu run
   lambat. Pada Sort mean justru 4,2% di **bawah** median. Karena deviasinya
   dua arah, **median lebih representatif** sebagai angka utama (sama seperti
   temuan Eksperimen 1).
5. **Outlier**: satu kandidat nyata, yaitu **Filter run-4** (0,032656 s vs
   median 0,017909 s = 1,82× median). Sisanya berada dalam rentang wajar.
   Read run-3 (0,017469 s) juga sedikit tinggi tetapi belum ekstrem.
6. **Kemungkinan penyebab perbedaan waktu**: (a) Sort butuh alokasi memori dan
   algoritma pengurutan yang jauh lebih besar daripada filter/agregasi;
   (b) Aggregation hanya memproses 3 kolom (column pruning pada format
   columnar) meski tetap membaca file; (c) fluktuasi run disebabkan beban
   sistem latar belakang dan status cache filesystem — karena setiap run
   membaca ulang file, cache OS ikut berperan dan tidak bisa di-flush tanpa
   hak administrator.
7. **Pengaruh karakteristik Parquet + Polars**: file Parquet berukuran hanya
   2,454 MB (vs CSV 26,19 MB) karena kolom numerik disimpan columnar terkompresi
   SNAPPY, sehingga tahap baca seluruh operasi hanya ~0,012–0,017 detik.
   Polars membaca Parquet secara parallel dan men-materialisasi hasil secara
   lazy-per-kolom, sehingga komponen `read_seconds` relatif konstan di keempat
   operasi, dan perbedaan waktu antar operasi lebih banyak ditentukan oleh
   komponen `process_seconds` (0,0 → 0,0295 detik dari Read ke Sort).

## 11. Keterbatasan Eksperimen

1. **Hanya Polars, hanya satu versi** — tidak ada perbandingan dengan Pandas,
   Dask, DuckDB, maupun versi Polars lain; tidak ada mode Lazy API yang diuji
   (eager saja).
2. **Hanya format Parquet** — hasil ini tidak berlaku untuk CSV/Avro/ORC;
   format file sengaja dikonstan agar fokus ke engine.
3. **Satu ukuran dataset (248.640 baris / 2,454 MB Parquet).** Pada dataset
   jauh lebih besar, rasio read vs process bisa bergeser (I/O dan memori lebih
   dominan).
4. **Tidak ada pengendalian cache** — cache OS tidak bisa di-flush tanpa hak
   administrator, dan file sudah terbaca saat inspeksi/preflight sehingga
   `first_run_seconds` bukan ukuran cold-start murni.
5. **Urutan eksekusi tetap** (Read → Filter → Aggregation → Sort), bukan acak.
6. **5 run per operasi** — sampel kecil; std dev dan median punya ketidakpastian
   yang wajar.
7. **Satu mesin, satu proses.** Tidak mewakili kondisi cluster atau mesin dengan
   spesifikasi berbeda.
8. **Waktu baca dihitung per run** (baca ulang file tiap run) sehingga total
   tiap operasi adalah read + process — komponennya sudah dipisah agar bisa
   dianalisis terpisah.

### Perbandingan konteks dengan Eksperimen 1 (bukan kesimpulan)

Kedua eksperimen memiliki **tujuan berbeda** sehingga angka di bawah hanya
sebagai konteks, bukan kesimpulan "engine X lebih cepat dari engine Y":

| | Eksperimen 1 | Eksperimen 2 |
|---|---|---|
| Variabel | format file (4 format) | operasi (4 operasi) |
| Engine | DuckDB 1.5.5 | Polars 1.44.2 |
| Input | CSV/Parquet/Avro/ORC | Parquet saja |
| Faktor yang dijaga konstan | engine | format file |

Angka mean untuk format Parquet pada Eksperimen 1 vs Eksperimen 2 (detik):
Read 0,173726 vs 0,013868; Filter 0,079534 vs 0,020686; Aggregation 0,020194
vs 0,020605; Sort 0,417066 vs 0,042551. Desain keduanya berbeda (ukuran
materialisasi, jumlah kolom yang diproses, dan API yang berbeda), sehingga
**tidak disimpulkan** bahwa satu engine lebih cepat dari engine lain hanya
dari angka ini.

---

## Perintah Cepat Eksperimen 2

```powershell
# 1. Install dependency (termasuk polars)
pip install -r requirements.txt

# 2. Jalankan benchmark Polars + grafik
python src\benchmark_polars.py
```
