"""
inspect_data.py
===============
Tahap 1 — Inspeksi dataset sebelum konversi format.

Menampilkan:
  - nama file & ukuran
  - jumlah baris / kolom
  - nama kolom & tipe data
  - contoh baris
  - jumlah missing value per kolom

Tidak melakukan cleaning apa pun.
"""

import os
import sys

import duckdb

# Konsol Windows memakai cp1252 secara default — paksa UTF-8 agar karakter
# box-drawing (─) tidak membuat UnicodeEncodeError.
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW_PATH = os.path.join(BASE, "data", "raw", "air_quality_kalimantan_combined.csv")


def fmt_size(n_bytes: int) -> str:
    if n_bytes >= 1024 * 1024:
        return f"{n_bytes / (1024 * 1024):.2f} MB"
    if n_bytes >= 1024:
        return f"{n_bytes / 1024:.2f} KB"
    return f"{n_bytes} bytes"


def main() -> int:
    if not os.path.exists(RAW_PATH):
        print(f"[ERROR] File tidak ditemukan: {RAW_PATH}")
        return 1

    con = duckdb.connect()
    path = RAW_PATH.replace("\\", "/")

    print("=" * 70)
    print("  TAHAP 1 — INSPEKSI DATA")
    print("=" * 70)

    # ── 1. Nama file & ukuran ──────────────────────────────────────────────
    size = os.path.getsize(RAW_PATH)
    print(f"\n[FILE]")
    print(f"  nama  : {os.path.basename(RAW_PATH)}")
    print(f"  path  : {RAW_PATH}")
    print(f"  ukuran: {size:,} bytes ({fmt_size(size)})")

    # ── 2. Jumlah baris & kolom ────────────────────────────────────────────
    n_rows = con.execute(f"SELECT COUNT(*) FROM read_csv('{path}', header=true)").fetchone()[0]
    schema = con.execute(f"DESCRIBE SELECT * FROM read_csv('{path}', header=true)").fetchall()
    n_cols = len(schema)
    col_names = [r[0] for r in schema]

    print(f"\n[DIMENSI]")
    print(f"  jumlah baris : {n_rows:,}")
    print(f"  jumlah kolom : {n_cols}")

    # ── 3. Nama kolom & tipe data ──────────────────────────────────────────
    print(f"\n[SKEMA]")
    print(f"  {'#':<4}{'kolom':<20}{'tipe DuckDB':<16}{'null?'}")
    print(f"  {'─'*3}{'─'*20}{'─'*16}{'─'*8}")
    for i, (name, dtype, *_rest) in enumerate(schema, start=1):
        nullable = _rest[0] if _rest else "?"
        print(f"  {i:<4}{name:<20}{dtype:<16}{nullable}")

    # ── 4. Contoh baris ────────────────────────────────────────────────────
    sample = con.execute(f"SELECT * FROM read_csv('{path}', header=true) LIMIT 5").fetchall()
    print(f"\n[CONTOH 5 BARIS PERTAMA]")
    print("  | " + " | ".join(col_names))
    print("  |" + "|".join(["---"] * n_cols) + "|")
    for row in sample:
        print("  | " + " | ".join("" if v is None else str(v) for v in row))

    # ── 5. Missing value per kolom ─────────────────────────────────────────
    # COUNT(*) - COUNT(col) menghitung NULL. Kolom kosong pada CSV terbaca
    # sebagai NULL oleh DuckDB.
    null_exprs = ", ".join(
        f"(COUNT(*) - COUNT(\"{c}\")) AS \"{c}\"" for c in col_names
    )
    nulls = con.execute(
        f"SELECT {null_exprs} FROM read_csv('{path}', header=true)"
    ).fetchone()

    print(f"\n[MISSING VALUE (NULL) PER KOLOM]")
    print(f"  {'kolom':<20}{'null':>10}{'persen':>10}")
    print(f"  {'─'*20}{'─'*10}{'─'*10}")
    total_null = 0
    for name, cnt in zip(col_names, nulls):
        total_null += cnt
        pct = (cnt / n_rows * 100) if n_rows else 0.0
        print(f"  {name:<20}{cnt:>10,}{pct:>9.2f}%")
    print(f"  {'─'*20}{'─'*10}{'─'*10}")
    print(f"  {'TOTAL':<20}{total_null:>10,}")

    # ── 6. Nilai unik kolom kategorikal (untuk memilih operasi benchmark) ──
    print(f"\n[KATEGORI — kolom string]")
    for c in col_names:
        dtype = next(r[1] for r in schema if r[0] == c)
        if "VARCHAR" in dtype.upper() or "STRING" in dtype.upper():
            n_uniq = con.execute(
                f"SELECT COUNT(DISTINCT \"{c}\") FROM read_csv('{path}', header=true)"
            ).fetchone()[0]
            if n_uniq <= 30:
                vals = con.execute(
                    f"SELECT DISTINCT \"{c}\" FROM read_csv('{path}', header=true) "
                    f"ORDER BY 1"
                ).fetchall()
                print(f"  {c} ({n_uniq} unik): {[v[0] for v in vals]}")
            else:
                print(f"  {c}: {n_uniq} nilai unik (terlalu banyak untuk daftar)")

    # ── 7. Rentang kolom numerik (untuk memilih threshold filter) ──────────
    print(f"\n[NUMERIK — min / max]")
    num_cols = [
        (r[0], r[1]) for r in schema
        if any(t in r[1].upper() for t in ("INT", "DOUBLE", "DECIMAL", "FLOAT", "REAL"))
    ]
    if num_cols:
        exprs = ", ".join(
            f"MIN(\"{c}\"), MAX(\"{c}\")" for c, _ in num_cols
        )
        stats = con.execute(
            f"SELECT {exprs} FROM read_csv('{path}', header=true)"
        ).fetchone()
        print(f"  {'kolom':<20}{'min':>14}{'max':>14}")
        print(f"  {'─'*20}{'─'*14}{'─'*14}")
        for i, (c, _) in enumerate(num_cols):
            print(f"  {c:<20}{stats[2*i]:>14}{stats[2*i+1]:>14}")

    print("\n" + "=" * 70)
    print("  Inspeksi selesai. Tidak ada data yang diubah.")
    print("=" * 70)
    return 0


if __name__ == "__main__":
    sys.exit(main())
