"""
convert_formats.py
==================
Tahap 2 — Mengkonversi dataset yang SAMA menjadi 4 format:
    CSV, Parquet, Avro, ORC

Sumber : data/raw/air_quality_kalimantan_combined.csv
Output : data/converted/air_quality_kalimantan_combined.{csv,parquet,avro,orc}

Dukungan DuckDB 1.5.5 (diverifikasi, bukan asumsi):
    CSV     -> native read + native write
    Parquet -> native read + native write
    Avro    -> native read (ekstensi `avro`) + native write, TETAPI
               writer DuckDB tidak mengekspos opsi kompresi sehingga
               menghasilkan avro.codec=null (tanpa kompresi).
               Karena itu PENULISAN Avro memakai fastavro (codec=snappy)
               agar kompresi seragam SNAPPY dengan Parquet dan ORC.
               PEMBACAAN/pemrosesan tetap 100% DuckDB (read_avro).
    ORC     -> TIDAK didukung DuckDB sama sekali (INSTALL orc -> HTTP 404).
               Penulisan dan pembacaan file memakai pyarrow.orc;
               seluruh query tetap dijalankan DuckDB.

Catatan Windows: penulisan ORC oleh pyarrow membutuhkan database timezone
IANA. Set TZDIR ke paket `tzdata` sebelum pyarrow dipakai.
"""

import os
import sys
import time
import shutil
import hashlib
import datetime

# ─── TIMEZONE (harus sebelum import pyarrow) ─────────────────────────────────
# pyarrow.orc menulis timestamp dengan merujuk database timezone IANA.
# Windows tidak menyediakan /usr/share/zoneinfo, sehingga perlu TZDIR.
try:
    import tzdata  # noqa: F401

    _TZDIR = os.path.join(os.path.dirname(tzdata.__file__), "zoneinfo")
    if os.path.isdir(_TZDIR):
        os.environ.setdefault("TZDIR", _TZDIR)
except ImportError:
    _TZDIR = None

import duckdb
import fastavro
import pyarrow as pa
import pyarrow.orc as orc

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

# ─── PATH ────────────────────────────────────────────────────────────────────
BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW_PATH = os.path.join(BASE, "data", "raw", "air_quality_kalimantan_combined.csv")
OUT_DIR = os.path.join(BASE, "data", "converted")
STEM = "air_quality_kalimantan_combined"

PATHS = {
    "CSV": os.path.join(OUT_DIR, STEM + ".csv"),
    "Parquet": os.path.join(OUT_DIR, STEM + ".parquet"),
    "Avro": os.path.join(OUT_DIR, STEM + ".avro"),
    "ORC": os.path.join(OUT_DIR, STEM + ".orc"),
}
FORMATS = ["CSV", "Parquet", "Avro", "ORC"]

# Skema Avro — diturunkan langsung dari hasil inspect_data.py.
# `time` memakai logicalType timestamp-micros agar terbaca DuckDB sebagai
# TIMESTAMP, sama persis dengan Parquet dan ORC.
AVRO_SCHEMA = {
    "type": "record",
    "name": "AirQualityRecord",
    "fields": [
        {"name": "nama_lokasi", "type": "string"},
        {"name": "provinsi", "type": "string"},
        {"name": "latitude", "type": "double"},
        {"name": "longitude", "type": "double"},
        {"name": "time", "type": {"type": "long", "logicalType": "timestamp-micros"}},
        {"name": "pm10", "type": "double"},
        {"name": "pm2_5", "type": "double"},
        {"name": "carbon_monoxide", "type": "double"},
        {"name": "carbon_dioxide", "type": "long"},
        {"name": "nitrogen_dioxide", "type": "double"},
        {"name": "sulphur_dioxide", "type": "double"},
        {"name": "ozone", "type": "double"},
        {"name": "dust", "type": "double"},
        {"name": "uv_index", "type": "double"},
    ],
}

CON: duckdb.DuckDBPyConnection = duckdb.connect()


def sql_path(p: str) -> str:
    return p.replace("\\", "/")


def source_expr(fmt: str) -> str:
    """Ekspresi SQL untuk membaca file format `fmt` langsung dari disk."""
    p = sql_path(PATHS[fmt])
    if fmt == "CSV":
        return f"read_csv('{p}', header=true)"
    if fmt == "Parquet":
        return f"read_parquet('{p}')"
    if fmt == "Avro":
        return f"read_avro('{p}')"
    raise ValueError(f"source_expr tidak tersedia untuk {fmt} (ORC butuh register)")


def load_orc() -> str:
    """Baca file ORC via pyarrow lalu daftarkan ke DuckDB. Mengembalikan nama tabel."""
    tbl = orc.read_table(PATHS["ORC"])
    CON.register("orc_src", tbl)
    return "orc_src"


# ─── KONVERSI ────────────────────────────────────────────────────────────────

def convert() -> None:
    os.makedirs(OUT_DIR, exist_ok=True)
    raw_size = os.path.getsize(RAW_PATH)

    print("=" * 72)
    print("  TAHAP 2 — KONVERSI FORMAT")
    print(f"  sumber : {os.path.basename(RAW_PATH)} ({raw_size / (1024*1024):.2f} MB)")
    print("=" * 72)

    # 1. CSV -> CSV : salinan byte-identik.
    #    Sumber sudah CSV, jadi menulis ulang lewat DuckDB justru berisiko
    #    mengubah representasi teks (mis. 2026-03-16T00:00 menjadi
    #    2026-03-16 00:00:00). Salinan identik menjamin nol perubahan data.
    print("\n[1/4] CSV -> CSV (salinan byte-identik)")
    t0 = time.perf_counter()
    shutil.copyfile(RAW_PATH, PATHS["CSV"])
    _assert_identical(RAW_PATH, PATHS["CSV"])
    _print_done(PATHS["CSV"], t0)

    # 2. CSV -> Parquet (DuckDB native, SNAPPY = default Parquet DuckDB)
    print("\n[2/4] CSV -> Parquet (DuckDB, COMPRESSION snappy)")
    t0 = time.perf_counter()
    CON.execute(f"""
        COPY (SELECT * FROM read_csv('{sql_path(RAW_PATH)}', header=true))
        TO '{sql_path(PATHS["Parquet"])}'
        (FORMAT PARQUET, COMPRESSION snappy)
    """)
    _print_done(PATHS["Parquet"], t0)

    # 3. CSV -> Avro (fastavro, SNAPPY)
    #    Alasan fastavro: writer Avro milik DuckDB hanya menghasilkan
    #    avro.codec=null sehingga file justru lebih besar dari CSV.
    print("\n[3/4] CSV -> Avro (fastavro, codec=snappy)")
    print("       (DuckDB menulis Avro tanpa opsi kompresi -> tidak adil dibanding"
          " Parquet/ORC yang ber-SNAPPY)")
    t0 = time.perf_counter()
    table = CON.execute(
        f"SELECT * FROM read_csv('{sql_path(RAW_PATH)}', header=true)"
    ).to_arrow_table()
    schema = fastavro.parse_schema(AVRO_SCHEMA)
    with open(PATHS["Avro"], "wb") as f:
        fastavro.writer(f, schema, table.to_pylist(), codec="snappy")
    _print_done(PATHS["Avro"], t0)

    # 4. CSV -> ORC (pyarrow, SNAPPY)
    #    DuckDB 1.5.5 tidak memiliki ekstensi ORC sama sekali.
    print("\n[4/4] CSV -> ORC (pyarrow.orc, compression=snappy)")
    print("       (DuckDB 1.5.5 tidak menyediakan ekstensi ORC)")
    t0 = time.perf_counter()
    orc.write_table(table, PATHS["ORC"], compression="snappy")
    _print_done(PATHS["ORC"], t0)

    if _TZDIR is None:
        print("\n[PERINGATAN] Paket `tzdata` tidak terpasang. Penulisan timestamp "
              "ORC mungkin gagal.")


def _assert_identical(a: str, b: str) -> None:
    ha = _md5_file(a)
    hb = _md5_file(b)
    if ha != hb:
        raise RuntimeError(
            f"Salinan CSV tidak identik!\n  sumber : {ha}\n  hasil  : {hb}\n"
            "  Kemungkinan: file sumber berubah atau proses copy terputus."
        )
    print(f"       md5 identik: {ha}")


def _md5_file(path: str) -> str:
    h = hashlib.md5()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _print_done(path: str, t0: float) -> None:
    size = os.path.getsize(path)
    print(f"       selesai {time.perf_counter() - t0:6.2f}s | "
          f"{size:>12,} bytes ({size / (1024*1024):6.2f} MB)")


# ─── VALIDASI ────────────────────────────────────────────────────────────────

def validate() -> bool:
    print("\n" + "=" * 72)
    print("  VALIDASI — memastikan keempat format berisi data yang sama")
    print("=" * 72)

    # Pastikan ekstensi avro aktif sebelum validasi
    try:
        CON.execute("INSTALL avro")
        CON.execute("LOAD avro")
    except Exception as e:
        print(f"\n[ERROR] Gagal memuat ekstensi avro DuckDB: {e}")
        print("        Kemungkinan: tidak ada koneksi internet untuk mengunduh "
              "ekstensi.\n        Solusi: jalankan `python -c \"import duckdb; "
              "duckdb.connect().execute('INSTALL avro')\"` saat online.")
        return False

    info = {}
    for fmt in FORMATS:
        if fmt == "ORC":
            table = orc.read_table(PATHS["ORC"])
            CON.register("orc_src", table)
            src = "orc_src"
        else:
            src = source_expr(fmt)
        info[fmt] = _profile(fmt, src)

    ok = True

    # ── Referensi: CSV (salinan identik dari sumber) ──────────────────────
    ref = info["CSV"]

    # 1. Jumlah baris
    print(f"\n  [1] Jumlah baris")
    print(f"      {'format':<10} {'rows':>10}  status")
    for fmt in FORMATS:
        n = info[fmt]["rows"]
        good = n == ref["rows"]
        ok &= good
        print(f"      {fmt:<10} {n:>10,}  {'OK' if good else 'BEDA!'}")

    # 2. Jumlah & nama kolom
    print(f"\n  [2] Kolom ({ref['ncols']} kolom)")
    ref_cols = ref["columns"]
    for fmt in FORMATS:
        cols = info[fmt]["columns"]
        good = cols == ref_cols
        ok &= good
        detail = "identik dengan CSV" if good else (
            f"SELISIH -> {set(cols) ^ set(ref_cols)}")
        print(f"      {fmt:<10} {len(cols):>2} kolom  {detail}")

    # 3. Tipe data
    print(f"\n  [3] Tipe data per kolom")
    print(f"      {'kolom':<20} " + " ".join(f"{f:<14}" for f in FORMATS))
    for i, col in enumerate(ref_cols):
        types = [info[f]["dtypes"][i] for f in FORMATS]
        print(f"      {col:<20} " + " ".join(f"{t:<14}" for t in types))
    print("\n      Catatan: ORC menyimpan timestamp dengan presisi nanosecond")
    print("      sehingga terbaca DuckDB sebagai TIMESTAMP_NS. Nilai waktunya")
    print("      identik (divalidasi lewat checksum di bawah).")

    # 4. Missing value
    print(f"\n  [4] Missing value (NULL) total")
    for fmt in FORMATS:
        nulls = info[fmt]["nulls"]
        good = nulls == ref["nulls"]
        ok &= good
        print(f"      {fmt:<10} {nulls:>10,}  {'OK' if good else 'BEDA!'}")

    # 5. Checksum seluruh isi data
    print(f"\n  [5] Checksum seluruh data (md5 dari semua nilai, diurutkan)")
    for fmt in FORMATS:
        c = info[fmt]["checksum"]
        good = c == ref["checksum"]
        ok &= good
        print(f"      {fmt:<10} {c}  {'OK' if good else 'BEDA!'}")

    # 6. Sample baris
    print(f"\n  [6] Contoh 3 baris pertama (dipilih deterministik)")
    for fmt in FORMATS:
        print(f"      {fmt}:")
        for row in info[fmt]["sample"]:
            print(f"        {row}")

    # 7. Tipe kolom penting harus setara secara semantik
    print(f"\n  [7] Kesetaraan tipe semantik")
    semantic_ok = True
    for fmt in FORMATS:
        pairs = list(zip(ref_cols, info[fmt]["dtypes"]))
        for col, dt in pairs:
            if col == "time":
                good = "TIMESTAMP" in dt
            elif col in ("nama_lokasi", "provinsi"):
                good = dt == "VARCHAR"
            elif col == "carbon_dioxide":
                good = "INT" in dt
            else:
                good = dt == "DOUBLE"
            if not good:
                semantic_ok = False
                print(f"      {fmt:<10} {col:<20} tipe {dt} TIDAK setara")
    ok &= semantic_ok
    if semantic_ok:
        print("      Semua format: VARCHAR / DOUBLE / BIGINT / TIMESTAMP setara")

    print("\n" + "=" * 72)
    if ok:
        print("  VALIDASI LULUS — keempat format identik isinya")
    else:
        print("  VALIDASI GAGAL — terdapat perbedaan, periksa pesan di atas")
    print("=" * 72)
    return ok


def _profile(fmt: str, src: str) -> dict:
    t0 = time.perf_counter()
    rows = CON.execute(f"SELECT COUNT(*) FROM {src}").fetchone()[0]

    schema = CON.execute(f"DESCRIBE SELECT * FROM {src}").fetchall()
    columns = [r[0] for r in schema]
    dtypes = [r[1] for r in schema]

    null_expr = ", ".join(
        f'SUM(CASE WHEN "{c}" IS NULL THEN 1 ELSE 0 END)' for c in columns
    )
    nulls = CON.execute(f"SELECT {null_expr} FROM {src}").fetchone()
    nulls = sum(nulls)

    # Checksum: md5 dari seluruh nilai semua kolom, diurutkan kunci unik.
    # CAST double/timestamp ke VARCHAR memberi representasi stabil, sehingga
    # md5 identik hanya jika ISINYA identik.
    concat_cols = ", ".join(f'CAST("{c}" AS VARCHAR)' for c in columns)
    checksum = CON.execute(f"""
        SELECT md5(string_agg(row_repr, chr(10) ORDER BY time, nama_lokasi))
        FROM (
            SELECT concat_ws('|', {concat_cols}) AS row_repr,
                   time, nama_lokasi
            FROM {src}
        )
    """).fetchone()[0]

    sample_cast = ", ".join(f'CAST("{c}" AS VARCHAR)' for c in columns)
    sample = CON.execute(
        f"SELECT {sample_cast} FROM {src} ORDER BY time, nama_lokasi LIMIT 3"
    ).fetchall()

    dt = time.perf_counter() - t0
    print(f"      {fmt:<10} {rows:>9,} rows  {len(columns)} kolom  "
          f"{nulls} NULL  md5={checksum[:12]}...  ({dt:.1f}s)")
    return {
        "rows": rows,
        "ncols": len(columns),
        "columns": columns,
        "dtypes": dtypes,
        "nulls": nulls,
        "checksum": checksum,
        "sample": sample,
    }


if __name__ == "__main__":
    if not os.path.exists(RAW_PATH):
        print(f"[ERROR] File sumber tidak ditemukan: {RAW_PATH}")
        sys.exit(1)

    try:
        CON.execute("INSTALL avro")
        CON.execute("LOAD avro")
    except Exception as e:
        print(f"[ERROR] Ekstensi avro DuckDB gagal dimuat: {e}")
        print("        Kemungkinan: tidak ada koneksi internet untuk unduh ekstensi.")
        sys.exit(1)

    convert()
    passed = validate()
    print(f"\nFile hasil konversi:")
    for fmt in FORMATS:
        p = PATHS[fmt]
        print(f"  {fmt:<10} {p}  ({os.path.getsize(p):,} bytes)")
    sys.exit(0 if passed else 1)
