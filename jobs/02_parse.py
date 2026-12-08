"""Step 1. Parse every downloaded release file into Parquet, many files at a time.

Spark gets one task per release file. Each task streams its file through the parser
in clinvar_watch/xmlparse.py and writes that file's rows straight to the Parquet
store (one folder per release, seq=NNN). Only the counts travel back to the driver,
so nothing large moves between Python and the JVM. Finished files are skipped.

The extra file ClinVarVCVRelease_2025-07 (July 2025 in the newest layout) is parsed into
a separate store, crosscheck/, and is used only to compare the two layouts of one month.

Usage: python jobs/02_parse.py [--cores 14] [--only rcv|vcv_old|vcv_new] [--limit N]
"""
import argparse
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from clinvar_watch.config import PARQUET_DIR, RAW_DIR, RESULTS_DIR  # noqa: E402
from clinvar_watch.plan import load_plan  # noqa: E402
from clinvar_watch.spark import get_spark  # noqa: E402


def parse_one(job):
    from clinvar_watch.xmlparse import parse_release
    seq, month, layout, path, out_root = job
    return parse_release(path, layout, seq, month, out_root)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--cores", type=int, default=None)
    ap.add_argument("--only", default=None)
    ap.add_argument("--limit", type=int, default=None)
    a = ap.parse_args()

    plan = load_plan()
    out_root = PARQUET_DIR / "raw"
    jobs, missing, done = [], 0, 0
    for r in plan:
        if a.only and r.layout != a.only:
            continue
        path = RAW_DIR / r.name
        if (out_root / "meta" / f"seq={r.seq:03d}.json").exists():
            done += 1
        elif not path.exists() or path.stat().st_size != r.bytes:
            missing += 1
        else:
            jobs.append((r.seq, r.month, r.layout, str(path), str(out_root), r.bytes))
    extra = RAW_DIR / "ClinVarVCVRelease_2025-07.xml.gz"
    cross_root = PARQUET_DIR / "crosscheck"
    if extra.exists() and not a.only and not (cross_root / "meta" / "seq=900.json").exists():
        jobs.append((900, "2025-07", "vcv_new", str(extra), str(cross_root), extra.stat().st_size))
    print(f"{done} files already parsed, {len(jobs)} to parse, {missing} not downloaded yet", flush=True)
    if a.limit:
        jobs = jobs[:a.limit]
    if jobs:
        # Largest files first, so the long tasks start early and the cores stay busy.
        jobs.sort(key=lambda j: -j[5])
        spark = get_spark("clinvar-watch parse", cores=a.cores, driver_memory="4g")
        sc = spark.sparkContext
        sc.addPyFile(str(Path(__file__).resolve().parents[1] / "clinvar_watch" / "xmlparse.py"))
        t0 = time.time()
        rdd = sc.parallelize([j[:5] for j in jobs], numSlices=len(jobs))
        metas = [m for m in rdd.map(parse_one).collect() if m["seq"] < 900]
        wall = time.time() - t0
        gb = sum(m["bytes"] for m in metas) / 1e9
        print(f"parsed {len(metas)} files ({gb:.1f} GB compressed) in {wall / 60:.1f} min wall time; "
              f"{sum(m['seconds'] for m in metas) / 3600:.2f} core-hours of parsing; "
              f"{sum(m['submission_rows'] for m in metas):,} submission rows", flush=True)
        run_log = RESULTS_DIR / "parse_runs.jsonl"
        with open(run_log, "a") as f:
            f.write(json.dumps({"when": time.strftime("%Y-%m-%d %H:%M:%S"), "files": len(metas),
                                "compressed_gb": round(gb, 2), "wall_minutes": round(wall / 60, 2),
                                "task_seconds": round(sum(m["seconds"] for m in metas), 1),
                                "cores": sc.defaultParallelism,
                                "submission_rows": sum(m["submission_rows"] for m in metas),
                                "variant_rows": sum(m["variant_rows"] for m in metas)}) + "\n")
        spark.stop()

    metas = [json.loads(p.read_text()) for p in sorted((out_root / "meta").glob("seq=*.json"))]
    (RESULTS_DIR / "parse_meta.json").write_text(json.dumps(metas, indent=0))
    print(f"store now holds {len(metas)} releases, "
          f"{sum(m['submission_rows'] for m in metas):,} submission rows, "
          f"{sum(m['variant_rows'] for m in metas):,} variant-record rows", flush=True)


if __name__ == "__main__":
    main()
