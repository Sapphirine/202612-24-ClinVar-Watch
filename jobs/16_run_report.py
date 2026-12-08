"""Last step of a scheduled run: one short summary of what the new copy changed.

Reads the files jobs/15_export.py just wrote, prints the summary (it lands in the Airflow
log) and appends it to results/run_reports.jsonl.

Usage: python jobs/16_run_report.py [--seq 165]
"""
import argparse
import json
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from clinvar_watch.config import DASHBOARD_DATA_DIR, RESULTS_DIR  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seq", type=int, default=None)
    a = ap.parse_args()
    latest = json.loads((DASHBOARD_DATA_DIR / "latest.json").read_text())
    r, lb = latest["release"], latest["lookback"]
    if a.seq is not None and r["seq"] != a.seq:
        sys.exit(f"the dashboard files describe release {r['seq']}, not {a.seq}: run jobs/15_export.py first")
    report = {"when": time.strftime("%Y-%m-%d %H:%M:%S"), "run_id": os.environ.get("AIRFLOW_CTX_DAG_RUN_ID"),
              "seq": r["seq"], "month": r["month"],
              "release_date": r["release_date"], "file": r["file"], "variants": r["n_variants"],
              "submissions": r["n_submissions"], "submissions_new": r["submissions_new"],
              "submissions_changed": r["submissions_changed"], "submissions_removed": r["submissions_removed"],
              "labs_changed_side": r["submission_crossings"], "labels_changed": r["variant_label_changes"],
              "labels_across_line": r["variant_crossings"],
              "crossed_and_in_top_10000_before": lb.get("in_top_10000"),
              "crossed_and_scored_before": lb.get("crossed_and_were_scored")}
    with open(RESULTS_DIR / "run_reports.jsonl", "a") as f:
        f.write(json.dumps(report) + "\n")
    print(f"ClinVar copy {r['month']} (stamped {r['release_date']}) loaded.")
    print(f"  {r['n_variants']:,} variants, {r['n_submissions']:,} lab submissions")
    print(f"  {r['submissions_new']:,} new submissions, {r['submissions_changed']:,} label changes by labs "
          f"({r['submission_crossings']:,} across the line), {r['submissions_removed']:,} withdrawn")
    print(f"  ClinVar's label changed for {r['variant_label_changes']:,} variants; "
          f"{r['variant_crossings']:,} crossed the care-changing line")
    if lb.get("crossed_and_were_scored"):
        print(f"  {lb['in_top_10000']:,} of the {lb['crossed_and_were_scored']:,} that crossed were among the "
              f"10,000 highest scores of the copy before")


if __name__ == "__main__":
    main()
