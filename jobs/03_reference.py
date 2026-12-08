"""Load the published study's history table into Parquet, once, for the checks.

The study's pipeline wrote one CSV row per variant per monthly copy (144.8 million
rows, 14.4 GB). Spark reads it in parallel and stores it as Parquet so that the
checks in step 2 can join against it quickly.

Usage: python jobs/03_reference.py
"""
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from clinvar_watch.config import PARQUET_DIR, PAPER_HISTORY_CSV, PAPER_EVENTS_CSV  # noqa: E402
from clinvar_watch.spark import get_spark  # noqa: E402


def main():
    out = PARQUET_DIR / "paper_history"
    spark = get_spark("clinvar-watch paper reference")
    t0 = time.time()
    if not (out / "_SUCCESS").exists():
        schema = ("Variation_ID LONG, VCV_ID STRING, Gene STRING, Snapshot_Date STRING, "
                  "Classification STRING, Category STRING, Review_Status STRING, Num_Submissions INT")
        df = (spark.read.option("header", True).option("escape", '"').schema(schema)
              .csv(str(PAPER_HISTORY_CSV)))
        (df.selectExpr("Variation_ID AS variation_id", "Snapshot_Date AS month",
                       "Classification AS classification", "Category AS category",
                       "Review_Status AS review_status", "Num_Submissions AS n_submissions",
                       "Gene AS gene")
           .repartition(64, "variation_id").write.mode("overwrite").parquet(str(out)))
    ev_out = PARQUET_DIR / "paper_events"
    if not (ev_out / "_SUCCESS").exists():
        ev = spark.read.option("header", True).csv(str(PAPER_EVENTS_CSV))
        (ev.selectExpr("CAST(Variation_ID AS LONG) AS variation_id", "Prev_Date AS prev_month",
                       "Curr_Date AS month", "Prev_Category AS prev_category",
                       "Curr_Category AS category")
           .write.mode("overwrite").parquet(str(ev_out)))
    n = spark.read.parquet(str(out)).count()
    m = spark.read.parquet(str(ev_out)).count()
    print(f"paper history: {n:,} rows; paper events: {m:,} rows; {time.time() - t0:.0f}s")
    spark.stop()


if __name__ == "__main__":
    main()
