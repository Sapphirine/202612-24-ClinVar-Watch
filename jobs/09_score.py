"""Step 3c. Score one release with the saved model (used when a new copy arrives).

Builds the numeric design rows for that release from its feature rows, applies the
model that jobs/08_train.py saved, and writes the ranking (the watch list) with the
three features that push each of the top variants up the most.

Usage: python jobs/09_score.py            the newest release
       python jobs/09_score.py --seq 165
"""
import argparse
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from clinvar_watch.config import PARQUET_DIR, RESULTS_DIR  # noqa: E402
from clinvar_watch.modeling import score_release, write_design  # noqa: E402
from clinvar_watch.spark import get_spark  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seq", type=int, default=None)
    a = ap.parse_args()
    spark = get_spark("clinvar-watch score", shuffle_partitions=32)
    seq = a.seq
    if seq is None:
        seq = spark.read.parquet(str(PARQUET_DIR / "features")).agg({"cutoff_seq": "max"}).collect()[0][0]
    t0 = time.time()
    write_design(spark, PARQUET_DIR, seqs=[seq])
    spark.stop()
    out = score_release(PARQUET_DIR, seq)
    out["seconds"] = round(time.time() - t0, 1)
    out["when"] = time.strftime("%Y-%m-%d %H:%M:%S")
    with open(RESULTS_DIR / "score_runs.jsonl", "a") as f:
        f.write(json.dumps(out) + "\n")
    print(out)


if __name__ == "__main__":
    main()
