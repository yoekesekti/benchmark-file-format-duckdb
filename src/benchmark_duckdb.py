"""
benchmark_duckdb.py
===================
Tahap 4 — Benchmark pemrosesan dengan DuckDB untuk 4 format file:
    CSV | Parquet | Avro | ORC

Dataset: data/converted/air_quality_kalimantan_combined.* (248.640 baris, 14 kolom)
         Keempat format sudah divalidasi identik isi oleh convert_formats.py.

4 operasi benchmark (SQL identik antar format, hanya sumber file berbeda):
    1. Read        SELECT * FROM sumber
    2. Filter      SELECT * FROM sumber WHERE pm2_5 > 25.0
    3. Aggregation SELECT provinsi, COUNT(*), AVG(pm2_5), AVG(pm10)
                   FROM sumber GROUP BY provinsi
    4. Sort        SELECT * FROM sumber ORDER BY pm2_5 DESC

Metode pengukuran:
    - 5 run per (format x operasi), TANPA warm-up terpisah.
      Run 1 = first run, run 2-5 = subsequent run, dicatat terpisah karena
      cache filesystem/OS dan buffer pool DuckDB memengaruhi hasil.
    - Hasil di-materialisasi penuh dengan .to_arrow_table() sehingga seluruh
      data benar-benar diproses. fetchall() SENGAJA tidak dipakai karena
      konversi ke objek Python menambah ~1,8 detik biaya yang sama untuk
      semua format sehingga menutupi perbedaan nyata antar format.
    - Waktu dihitung dengan time.perf_counter() (resolusi tinggi).

Catatan fairness:
    - CSV/Parquet/Avro dibaca langsung oleh DuckDB dari file tiap run.
    - ORC: DuckDB 1.5.5 TIDAK memiliki ekstensi ORC (INSTALL orc -> HTTP 404),
      jadi file dibaca pyarrow lalu didaftarkan ke DuckDB. Waktu baca pyarrow
      ikut dihitung agar beban I/O-nya setara dengan format lain. Query-nya
      tetap dijalankan DuckDB. Ini satu-satunya jalan dan didokumentasikan
      sebagai keterbatasan eksperimen.
"""

import csv
import os
import statistics
import sys
import time
import traceback

# pyarrow.orc membaca/menulis timestamp dengan merujuk database timezone IANA.
# Windows tidak punya /usr/share/zoneinfo, jadi TZDIR diarahkan ke `tzdata`.
try:
    import tzdata  # noqa: F401

    _TZDIR = os.path.join(os.path.dirname(tzdata.__file__), "zoneinfo")
    if os.path.isdir(_TZDIR):
        os.environ.setdefault("TZDIR", _TZDIR)
except ImportError:
    pass

import duckdb
import pyarrow.orc as orc

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

# ─── PATH ────────────────────────────────────────────────────────────────────
BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CONV_DIR = os.path.join(BASE, "data", "converted")
RESULTS_DIR = os.path.join(BASE, "results")
STEM = "air_quality_kalimantan_combined"

PATHS = {
    "CSV": os.path.join(CONV_DIR, STEM + ".csv"),
    "Parquet": os.path.join(CONV_DIR, STEM + ".parquet"),
    "Avro": os.path.join(CONV_DIR, STEM + ".avro"),
    "ORC": os.path.join(CONV_DIR, STEM + ".orc"),
}
FORMATS = ["CSV", "Parquet", "Avro", "ORC"]
N_RUNS = 5

# ─── OPERASI BENCHMARK ───────────────────────────────────────────────────────
# Kolom pemilihan berdasarkan hasil inspect_data.py (STEP 2):
#   - pm2_5  : DOUBLE, rentang 0 - 2391.6 -> filter > 25.0 menyisakan 51.393
#              dari 248.640 baris (20,7%), cukup selektif namun tidak ekstrem.
#              25.0 adalah ambang harian PM2.5 yang umum dipakai.
#   - provinsi : VARCHAR, tepat 5 nilai unik -> GROUP BY yang wajar.
OPERATIONS = [
    ("Read", "SELECT * FROM {src}"),
    ("Filter", "SELECT * FROM {src} WHERE pm2_5 > 25.0"),
    ("Aggregation",
     "SELECT provinsi, COUNT(*) AS jumlah, AVG(pm2_5) AS avg_pm2_5, "
     "AVG(pm10) AS avg_pm10 FROM {src} GROUP BY provinsi ORDER BY provinsi"),
    ("Sort", "SELECT * FROM {src} ORDER BY pm2_5 DESC"),
]

CON = duckdb.connect()


def source_of(fmt: str) -> str:
    """Ekspresi SQL sumber data untuk format tertentu."""
    p = PATHS[fmt].replace("\\", "/")
    if fmt == "CSV":
        return f"read_csv('{p}', header=true)"
    if fmt == "Parquet":
        return f"read_parquet('{p}')"
    if fmt == "Avro":
        return f"read_avro('{p}')"
    return "orc_src"  # ORC: sudah didaftarkan oleh make_runner()


def make_runner(fmt: str, sql_template: str):
    """Kembalikan fungsi tanpa argumen yang mengeksekusi satu run penuh."""
    if fmt == "ORC":
        def run():
            # Baca file ORC tiap run (setara I/O format lain) lalu proses DuckDB.
            tbl = orc.read_table(PATHS["ORC"])
            CON.register("orc_src", tbl)
            return CON.execute(sql_template.format(src="orc_src")).to_arrow_table()
        return run

    src = source_of(fmt)

    def run():
        return CON.execute(sql_template.format(src=src)).to_arrow_table()
    return run


def preflight() -> None:
    """Pastikan keempat format bisa dibaca SEBELUM benchmark dimulai.

    Gagal di sini lebih baik daripada gagal di tengah dan meninggalkan
    hasil parsial yang menyesatkan.
    """
    print("[INFO] Preflight: memeriksa keterbacaan keempat format")
    for fmt in FORMATS:
        runner = make_runner(fmt, "SELECT * FROM {src}")
        try:
            t0 = time.perf_counter()
            tbl = runner()
            dt = time.perf_counter() - t0
            print(f"[INFO]   {fmt:<8} OK — {tbl.num_rows:,} baris "
                  f"({len(tbl.column_names)} kolom) dalam {dt:.2f}s")
            if tbl.num_rows != 248_640:
                raise RuntimeError(
                    f"Jumlah baris {fmt} = {tbl.num_rows}, expected 248640.\n"
                    "  Kemungkinan: file konversi korup atau tidak lengkap.\n"
                    "  Solusi: jalankan ulang convert_formats.py."
                )
        except Exception as e:
            raise RuntimeError(_diagnose(fmt, e)) from e


def _diagnose(fmt: str, err: Exception) -> str:
    msg = (
        f"\n[ERROR] Format {fmt} gagal dibaca.\n"
        f"  Tipe error : {type(err).__name__}\n"
        f"  Pesan      : {err}\n"
    )
    low = str(err).lower()
    if "avro" in low or "extension" in low:
        msg += ("  Kemungkinan: ekstensi DuckDB `avro` belum terunduh.\n"
                "  Solusi     : jalankan `python -c \"import duckdb; "
                "duckdb.connect().execute('INSTALL avro')\"` saat online.\n")
    elif "zoneinfo" in low or "tzdir" in low or "timezone" in low:
        msg += ("  Kemungkinan: database timezone IANA tidak ditemukan (khas Windows).\n"
                "  Solusi     : `pip install tzdata` lalu set env TZDIR ke "
                "folder zoneinfo paket tzdata.\n")
    elif isinstance(err, FileNotFoundError) or "no such file" in low:
        msg += ("  Kemungkinan: file konversi belum dibuat.\n"
                "  Solusi     : jalankan `python src/convert_formats.py` dulu.\n")
    elif "no function" in low or "binder error" in low:
        msg += ("  Kemungkinan: nama kolom tidak ada atau ekstensi belum diload.\n"
                "  Solusi     : cek hasil `python src/inspect_data.py`.\n")
    else:
        msg += "  Kemungkinan: lihat traceback lengkap di bawah.\n"
    msg += "\n" + traceback.format_exc()
    return msg


def benchmark() -> list:
    rows = []
    print("\n[INFO] Memulai benchmark — 4 format x 4 operasi x 5 run")
    for op_name, sql_template in OPERATIONS:
        print(f"\n[INFO] Running {op_name} benchmark")
        for fmt in FORMATS:
            runner = make_runner(fmt, sql_template)
            print(f"[INFO]   {fmt:<8} ", end="", flush=True)
            run_times = []
            for run in range(1, N_RUNS + 1):
                t0 = time.perf_counter()
                try:
                    runner()
                except Exception as e:
                    raise RuntimeError(_diagnose(fmt, e)) from e
                elapsed = time.perf_counter() - t0
                run_times.append(elapsed)
                rows.append({
                    "format": fmt,
                    "operation": op_name,
                    "run": run,
                    "execution_time_seconds": round(elapsed, 6),
                })
                print(f"run{run}={elapsed:.4f}s", end="  ", flush=True)
            print()
    return rows


def write_results(rows: list) -> None:
    os.makedirs(RESULTS_DIR, exist_ok=True)

    # ── file_sizes.csv ─────────────────────────────────────────────────────
    fs_path = os.path.join(RESULTS_DIR, "file_sizes.csv")
    with open(fs_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["format", "file_size_bytes", "file_size_mb"])
        for fmt in FORMATS:
            b = os.path.getsize(PATHS[fmt])
            w.writerow([fmt, b, round(b / (1024 * 1024), 3)])
    print(f"[INFO] Disimpan: {fs_path}")

    # ── duckdb_benchmark_raw.csv ───────────────────────────────────────────
    raw_path = os.path.join(RESULTS_DIR, "duckdb_benchmark_raw.csv")
    with open(raw_path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(
            f, fieldnames=["format", "operation", "run", "execution_time_seconds"])
        w.writeheader()
        w.writerows(rows)
    print(f"[INFO] Disimpan: {raw_path}")

    # ── duckdb_benchmark_summary.csv ───────────────────────────────────────
    grouped = {}
    for r in rows:
        grouped.setdefault((r["format"], r["operation"]), []).append(
            r["execution_time_seconds"])

    sum_path = os.path.join(RESULTS_DIR, "duckdb_benchmark_summary.csv")
    with open(sum_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["format", "operation", "mean_seconds", "median_seconds",
                    "std_seconds", "min_seconds", "max_seconds",
                    "first_run_seconds", "subsequent_mean_seconds"])
        for (fmt, op), times in grouped.items():
            first = times[0]
            rest = times[1:] if len(times) > 1 else times
            w.writerow([
                fmt, op,
                round(statistics.mean(times), 6),
                round(statistics.median(times), 6),
                round(statistics.stdev(times), 6) if len(times) > 1 else 0.0,
                round(min(times), 6),
                round(max(times), 6),
                round(first, 6),
                round(statistics.mean(rest), 6),
            ])
    print(f"[INFO] Disimpan: {sum_path}")
    return grouped


def print_summary(grouped: dict) -> None:
    print("\n" + "=" * 78)
    print("  RINGKASAN — mean 5 run (detik), lebih kecil = lebih cepat")
    print("=" * 78)
    for op_name, _ in OPERATIONS:
        print(f"\n  {op_name}")
        print(f"    {'format':<10}{'mean':>12}{'median':>12}{'std':>10}"
              f"{'min':>12}{'max':>12}")
        print(f"    {'-'*10}{'-'*12}{'-'*12}{'-'*10}{'-'*12}{'-'*12}")
        vals = []
        for fmt in FORMATS:
            t = grouped[(fmt, op_name)]
            m = statistics.mean(t)
            vals.append((fmt, m))
            print(f"    {fmt:<10}{m:>12.4f}{statistics.median(t):>12.4f}"
                  f"{(statistics.stdev(t) if len(t) > 1 else 0):>10.4f}"
                  f"{min(t):>12.4f}{max(t):>12.4f}")
        best = min(vals, key=lambda x: x[1])[0]
        worst = max(vals, key=lambda x: x[1])[0]
        ratio = max(v for _, v in vals) / min(v for _, v in vals)
        print(f"    -> tercepat: {best} | terlambat: {worst} | "
              f"selisih {ratio:.1f}x")


if __name__ == "__main__":
    for fmt in FORMATS:
        if not os.path.exists(PATHS[fmt]):
            print(f"[ERROR] File tidak ditemukan: {PATHS[fmt]}")
            print("        Jalankan `python src/convert_formats.py` terlebih dahulu.")
            sys.exit(1)

    try:
        CON.execute("INSTALL avro")
        CON.execute("LOAD avro")
    except Exception as e:
        print(f"[ERROR] Ekstensi avro DuckDB gagal dimuat: {e}")
        print("        Kemungkinan: tidak ada koneksi internet untuk unduh ekstensi.")
        sys.exit(1)

    print("=" * 78)
    print("  EKSPERIMEN 1 — BENCHMARK PEMROSESAN DUCKDB")
    print(f"  Dataset : {STEM} (248.640 baris, 14 kolom)")
    print(f"  Format  : {', '.join(FORMATS)}")
    print(f"  Engine  : DuckDB {duckdb.__version__}")
    print(f"  Run     : {N_RUNS}x per (format x operasi), tanpa warm-up")
    print("=" * 78)

    try:
        preflight()
        rows = benchmark()
        grouped = write_results(rows)
    except Exception as e:
        print(str(e))
        print("\n[BATAL] Benchmark dihentikan — hasil tidak disimpan karena "
              "terdapat kegagalan.")
        sys.exit(1)

    print_summary(grouped)
    print("\n[INFO] Benchmark selesai. Semua hasil tersimpan di:", RESULTS_DIR)
