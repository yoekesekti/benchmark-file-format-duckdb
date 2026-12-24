"""
benchmark_polars.py
===================
EKSPERIMEN 2 — Benchmark pemrosesan dataset dengan POLARS.

Dataset : data/converted/air_quality_kalimantan_combined.parquet
          (hasil konversi Eksperimen 1; 248.640 baris, 14 kolom, 2.573.640 bytes)

Mengapa Parquet sebagai input:
    - dataset identik dengan Eksperimen 1 (tidak ada dataset baru)
    - format cocok untuk analytical processing
    - input DIBUAT TETAP sehingga benchmark ini fokus pada performa Polars,
      bukan pada perbedaan format file
    - tidak mencampurkan variabel format ke dalam eksperimen ini

4 skenario benchmark (kolom dipilih dari hasil inspeksi schema, bukan asumsi):
    1. Read         pl.read_parquet(...)            -> 248.640 baris
    2. Filter       filter(pm2_5 > 25.0)            -> 51.393 baris (20,7%)
    3. Aggregation  group_by(provinsi).agg(count, mean)
    4. Sort         sort(pm2_5, descending=True)

Kolom yang dipakai (diverifikasi terhadap schema aktual Parquet):
    - pm2_5     : Float64, rentang 0,0 - 2391,6 (median 11,7).
                  Threshold 25,0 = ambang harian PM2.5 yang umum dipakai,
                  menyisakan 51.393 dari 248.640 baris (20,7%) — identik
                  dengan threshold Eksperimen 1 sehingga konteks perbandingan
                  tetap sebanding.
    - provinsi  : String, tepat 5 nilai unik -> GROUP BY yang wajar.

Metode pengukuran:
    - 5 run per operasi, TANPA warm-up terpisah (konsisten dengan Eksperimen 1;
      run 1 = first run, run 2-5 = subsequent run).
    - Timer time.perf_counter() (resolusi tinggi).
    - Pemisahan waktu (Tahap 6):
        * Read  : hanya waktu membaca Parquet (read_seconds).
        * Filter/Aggregation/Sort dicatat dua komponen per run:
            - read_seconds   : waktu membaca Parquet ke DataFrame
            - process_seconds: waktu operasi pada DataFrame yang sudah ada
            - time_seconds   : total (read + process) -> angka utama summary
    - Setiap run divalidasi (Tahap 8): jumlah baris hasil disimpan di kolom
      result_rows dan dicek terhadap nilai yang benar, sehingga benchmark tidak
      hanya mengukur waktu operasi yang salah.

Output:
    results/polars_benchmark_raw.csv       (satu baris per run)
    results/polars_benchmark_summary.csv   (satu baris per operasi)
    results/plots/polars_mean_time.png     (bar chart mean per operasi)
    results/plots/polars_run_variation.png (variasi antar-run)

Catatan:
    Eksperimen 2 HANYA memakai Polars. Tidak ada Pandas dan tidak ada Dask.
    Hasil Eksperimen 1 (DuckDB) tidak diubah maupun ditimpa.
"""

import csv
import os
import statistics
import sys
import time

import polars as pl

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

# ─── PATH ────────────────────────────────────────────────────────────────────
BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CONV_DIR = os.path.join(BASE, "data", "converted")
RESULTS_DIR = os.path.join(BASE, "results")
PLOTS_DIR = os.path.join(RESULTS_DIR, "plots")
STEM = "air_quality_kalimantan_combined"
PARQUET_PATH = os.path.join(CONV_DIR, STEM + ".parquet")

N_RUNS = 5
EXPECTED_ROWS = 248_640      # diverifikasi dari Eksperimen 1 + preflight
FILTER_THRESHOLD = 25.0      # ambang harian PM2.5 (µg/m³)

# ─── OPERASI BENCHMARK ───────────────────────────────────────────────────────
# Setiap operasi = (nama, fungsi(df) -> DataFrame hasil, jenis validasi)
OPERATIONS = [
    ("Read", "read"),
    ("Filter", "filter"),
    ("Aggregation", "aggregation"),
    ("Sort", "sort"),
]


def op_filter(df: pl.DataFrame) -> pl.DataFrame:
    return df.filter(pl.col("pm2_5") > FILTER_THRESHOLD)


def op_aggregation(df: pl.DataFrame) -> pl.DataFrame:
    return (
        df.group_by("provinsi")
        .agg(
            pl.len().alias("jumlah"),
            pl.col("pm2_5").mean().alias("avg_pm2_5"),
            pl.col("pm10").mean().alias("avg_pm10"),
        )
        .sort("provinsi")
    )


def op_sort(df: pl.DataFrame) -> pl.DataFrame:
    return df.sort("pm2_5", descending=True)


PROCESS_OPS = {
    "Filter": op_filter,
    "Aggregation": op_aggregation,
    "Sort": op_sort,
}


# ─── TAHAP 3: INPEKSI DATA DENGAN POLARS ─────────────────────────────────────
def inspect_parquet() -> pl.DataFrame:
    """Baca Parquet, tampilkan struktur, kembalikan DataFrame-nya."""
    print("=" * 78)
    print("  TAHAP 3 — INPEKSI DATA DENGAN POLARS")
    print("=" * 78)
    df = pl.read_parquet(PARQUET_PATH)
    print(f"  File        : {PARQUET_PATH}")
    print(f"  Ukuran      : {os.path.getsize(PARQUET_PATH):,} bytes "
          f"({os.path.getsize(PARQUET_PATH) / (1024 * 1024):.3f} MB)")
    print(f"  Jumlah baris: {df.height:,}")
    print(f"  Jumlah kolom: {df.width}")
    print("  Schema:")
    for name, dtype in df.schema.items():
        print(f"    - {name:<18} {dtype}")
    print("  5 baris pertama:")
    print(df.head(5))
    print("=" * 78)
    return df


def preflight(df: pl.DataFrame) -> dict:
    """Validasi SEBELUM benchmark: struktur dan baseline tiap operasi."""
    print("\n[INFO] Preflight: memvalidasi struktur dan hasil tiap operasi")
    if df.height != EXPECTED_ROWS:
        raise RuntimeError(
            f"Jumlah baris {df.height} != expected {EXPECTED_ROWS}.\n"
            "  Kemungkinan: file Parquet bukan hasil Eksperimen 1.\n"
            "  Solusi      : jalankan ulang `python src/convert_formats.py`."
        )
    if df.width != 14:
        raise RuntimeError(
            f"Jumlah kolom {df.width} != expected 14.\n"
            "  Kemungkinan: file Parquet tidak lengkap.\n"
            "  Solusi      : jalankan ulang `python src/convert_formats.py`."
        )
    for col in ("pm2_5", "pm10", "provinsi"):
        if col not in df.columns:
            raise RuntimeError(
                f"Kolom '{col}' tidak ada di Parquet.\n"
                "  Solusi: cek schema dengan `python src/benchmark_polars.py` "
                "bagian Tahap 3."
            )

    baseline = {
        "Read": df.height,
        "Filter": op_filter(df).height,
        "Aggregation": op_aggregation(df).height,
        "Sort": op_sort(df).height,
    }

    if baseline["Filter"] <= 0:
        raise RuntimeError("Filter pm2_5 > 25.0 menghasilkan 0 baris.")
    if baseline["Aggregation"] != df["provinsi"].n_unique():
        raise RuntimeError(
            "Jumlah group aggregation != jumlah nilai unik provinsi."
        )
    sorted_check = op_sort(df)["pm2_5"]
    if not (sorted_check.diff().drop_nulls() <= 0).all():
        raise RuntimeError("Sort descending tidak menghasilkan urutan benar.")

    for op, n in baseline.items():
        print(f"[INFO]   {op:<12} OK — {n:,} baris hasil")
    return baseline


# ─── TAHAP 5-8: BENCHMARK ────────────────────────────────────────────────────
def benchmark(baseline: dict) -> list:
    rows = []
    print(f"\n[INFO] Memulai benchmark — 4 operasi x {N_RUNS} run "
          "(Polars eager, tanpa warm-up)")
    for op_name, kind in OPERATIONS:
        print(f"\n[INFO] Running {op_name}")
        for run in range(1, N_RUNS + 1):
            # ── READ (diukur terpisah, Tahap 6) ────────────────────────────
            t0 = time.perf_counter()
            df = pl.read_parquet(PARQUET_PATH)
            _ = df.height  # materialisasi penuh
            t1 = time.perf_counter()
            read_seconds = t1 - t0

            # ── PROCESSING ─────────────────────────────────────────────────
            if kind == "read":
                result = df
                process_seconds = 0.0
                total_seconds = read_seconds
            else:
                result = PROCESS_OPS[op_name](df)
                t2 = time.perf_counter()
                process_seconds = t2 - t1
                total_seconds = t2 - t0

            # ── VALIDASI (Tahap 8) ─────────────────────────────────────────
            result_rows = result.height
            if result_rows <= 0:
                raise RuntimeError(f"{op_name} run {run}: hasil 0 baris.")
            if result_rows != baseline[op_name]:
                raise RuntimeError(
                    f"{op_name} run {run}: hasil {result_rows} baris != "
                    f"baseline {baseline[op_name]} baris."
                )
            if kind == "sort":
                s = result["pm2_5"]
                if not (s.diff().drop_nulls() <= 0).all():
                    raise RuntimeError(f"Sort run {run}: urutan tidak benar.")
            if kind == "aggregation" and result_rows != 5:
                raise RuntimeError(
                    f"Aggregation run {run}: {result_rows} group != 5 provinsi."
                )

            rows.append({
                "operation": op_name,
                "run": run,
                "time_seconds": round(total_seconds, 6),
                "read_seconds": round(read_seconds, 6),
                "process_seconds": round(process_seconds, 6),
                "result_rows": result_rows,
            })
            print(f"    run{run}: total={total_seconds:.4f}s "
                  f"(read={read_seconds:.4f}s, process={process_seconds:.4f}s) "
                  f"-> {result_rows:,} baris")
    return rows


def write_results(rows: list) -> dict:
    os.makedirs(RESULTS_DIR, exist_ok=True)

    # ── polars_benchmark_raw.csv ────────────────────────────────────────────
    raw_path = os.path.join(RESULTS_DIR, "polars_benchmark_raw.csv")
    with open(raw_path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(
            f,
            fieldnames=["operation", "run", "time_seconds", "read_seconds",
                        "process_seconds", "result_rows"])
        w.writeheader()
        w.writerows(rows)
    print(f"\n[INFO] Disimpan: {raw_path}")

    # ── polars_benchmark_summary.csv ────────────────────────────────────────
    grouped = {}
    for r in rows:
        grouped.setdefault(r["operation"], []).append(r["time_seconds"])
    proc_grouped = {}
    for r in rows:
        proc_grouped.setdefault(r["operation"], []).append(
            (r["read_seconds"], r["process_seconds"]))

    sum_path = os.path.join(RESULTS_DIR, "polars_benchmark_summary.csv")
    with open(sum_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["operation", "mean_seconds", "median_seconds",
                    "std_seconds", "min_seconds", "max_seconds",
                    "first_run_seconds", "subsequent_mean_seconds",
                    "mean_read_seconds", "mean_process_seconds"])
        for op_name, _ in OPERATIONS:
            times = grouped[op_name]
            rest = times[1:] if len(times) > 1 else times
            reads = [p[0] for p in proc_grouped[op_name]]
            procs = [p[1] for p in proc_grouped[op_name]]
            w.writerow([
                op_name,
                round(statistics.mean(times), 6),
                round(statistics.median(times), 6),
                round(statistics.stdev(times), 6) if len(times) > 1 else 0.0,
                round(min(times), 6),
                round(max(times), 6),
                round(times[0], 6),
                round(statistics.mean(rest), 6),
                round(statistics.mean(reads), 6),
                round(statistics.mean(procs), 6),
            ])
    print(f"[INFO] Disimpan: {sum_path}")
    return grouped


def print_summary(grouped: dict) -> None:
    print("\n" + "=" * 78)
    print("  RINGKASAN EKSPERIMEN 2 — mean 5 run (detik), lebih kecil = lebih cepat")
    print("=" * 78)
    print(f"  {'operation':<14}{'mean':>12}{'median':>12}{'std':>10}"
          f"{'min':>12}{'max':>12}")
    print(f"  {'-' * 14}{'-' * 12}{'-' * 12}{'-' * 10}{'-' * 12}{'-' * 12}")
    for op_name, _ in OPERATIONS:
        t = grouped[op_name]
        print(f"  {op_name:<14}{statistics.mean(t):>12.6f}"
              f"{statistics.median(t):>12.6f}"
              f"{(statistics.stdev(t) if len(t) > 1 else 0):>10.6f}"
              f"{min(t):>12.6f}{max(t):>12.6f}")
    print("=" * 78)


# ─── TAHAP 10: VISUALISASI ───────────────────────────────────────────────────
def make_plots() -> None:
    """Baca summary yang SUDAH tersimpan lalu plot (tanpa angka manual)."""
    sum_path = os.path.join(RESULTS_DIR, "polars_benchmark_summary.csv")
    raw_path = os.path.join(RESULTS_DIR, "polars_benchmark_raw.csv")
    if not (os.path.exists(sum_path) and os.path.exists(raw_path)):
        print("[WARN] Hasil benchmark belum ada — grafik tidak dibuat.")
        return
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("[WARN] matplotlib tidak terpasang — grafik dilewati.")
        return

    summary = pl.read_csv(sum_path)
    raw = pl.read_csv(raw_path)
    os.makedirs(PLOTS_DIR, exist_ok=True)

    ops = summary["operation"].to_list()
    means = summary["mean_seconds"].to_list()

    # Grafik 1 — bar chart waktu rata-rata per operasi
    fig, ax = plt.subplots(figsize=(8, 5))
    bars = ax.bar(ops, means, color="#4C72B0")
    ax.bar_label(bars, fmt="%.4f s", padding=3, fontsize=9)
    ax.set_ylabel("Mean time (seconds)")
    ax.set_title("Eksperimen 2 — Polars: Mean Benchmark Time per Operation\n"
                 "(Parquet input, 5 runs each)")
    ax.set_ylim(0, max(means) * 1.2)
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    fig.tight_layout()
    p1 = os.path.join(PLOTS_DIR, "polars_mean_time.png")
    fig.savefig(p1, dpi=150)
    plt.close(fig)
    print(f"[INFO] Disimpan: {p1}")

    # Grafik 2 — variasi antar-run (mean +/- std)
    fig, ax = plt.subplots(figsize=(8, 5))
    yerr = summary["std_seconds"].to_list()
    bars = ax.bar(ops, means, yerr=yerr, capsize=6, color="#55A868",
                  error_kw={"ecolor": "#333333"})
    ax.bar_label(bars, fmt="%.4f s", padding=10, fontsize=9)
    ax.set_ylabel("Mean time (seconds)")
    ax.set_title("Eksperimen 2 — Polars: Run-to-Run Variation "
                 "(error bar = std dev, 5 runs)")
    ax.set_ylim(0, (max(m + s for m, s in zip(means, yerr))) * 1.2)
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    fig.tight_layout()
    p2 = os.path.join(PLOTS_DIR, "polars_run_variation.png")
    fig.savefig(p2, dpi=150)
    plt.close(fig)
    print(f"[INFO] Disimpan: {p2}")

    # Grafik 3 — boxplot distribusi tiap run
    fig, ax = plt.subplots(figsize=(8, 5))
    data = [raw.filter(pl.col("operation") == op)["time_seconds"].to_list()
            for op in ops]
    ax.boxplot(data, tick_labels=ops)
    ax.set_ylabel("Time (seconds)")
    ax.set_title("Eksperimen 2 — Polars: Distribution of 5 Runs per Operation")
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    fig.tight_layout()
    p3 = os.path.join(PLOTS_DIR, "polars_run_distribution.png")
    fig.savefig(p3, dpi=150)
    plt.close(fig)
    print(f"[INFO] Disimpan: {p3}")


if __name__ == "__main__":
    if not os.path.exists(PARQUET_PATH):
        print(f"[ERROR] File Parquet tidak ditemukan: {PARQUET_PATH}")
        print("        Jalankan `python src/convert_formats.py` (Eksperimen 1) "
              "terlebih dahulu.")
        sys.exit(1)

    print("=" * 78)
    print("  EKSPERIMEN 2 — BENCHMARK PEMROSESAN POLARS")
    print(f"  Dataset : {STEM} (248.640 baris, 14 kolom)")
    print(f"  Input   : Parquet hasil Eksperimen 1 "
          f"({os.path.getsize(PARQUET_PATH):,} bytes)")
    print(f"  Engine  : Polars {pl.__version__} (eager API)")
    print(f"  Run     : {N_RUNS}x per operasi, tanpa warm-up")
    print("=" * 78)

    df = inspect_parquet()
    try:
        baseline = preflight(df)
        del df  # benchmark membaca ulang file tiap run, bukan memakai df ini
        rows = benchmark(baseline)
        grouped = write_results(rows)
    except Exception as e:
        print(f"\n[ERROR] {e}")
        print("\n[BATAL] Benchmark dihentikan — hasil tidak disimpan karena "
              "terdapat kegagalan.")
        sys.exit(1)

    print_summary(grouped)
    make_plots()
    print("\n[INFO] Benchmark selesai. Hasil tersimpan di:", RESULTS_DIR)
