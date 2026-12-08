"""Step 2a. Build the two history tables with Spark SQL.

  variant_month     one row per variant per release: ClinVar's combined label, read
                    the way the published study read it
  submission_month  one row per lab submission per release: the lab's own label

Both get the 9-category label (see clinvar_watch/labels.py) and the side of the
care-changing line. variant_month also keeps the study's own category, paper_category,
which differs only for the wording ClinVar used before December 2013.

The oldest layout stores one record per variant and condition pair. The study chose
one record per variant: highest review status first, then the latest update date,
then file order. The same choice is made here with a window function.

Usage: python jobs/04_history.py            all parsed releases
       python jobs/04_history.py --seq 165  only this release (used when a new copy arrives)
"""
import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from clinvar_watch.config import PARQUET_DIR  # noqa: E402
from clinvar_watch.labels import (category_sql, paper_category_sql, review_weight_sql,  # noqa: E402
                                  side_sql)
from clinvar_watch.plan import load_plan  # noqa: E402
from clinvar_watch.spark import get_spark  # noqa: E402


def register_plan(spark):
    rows = [(r.seq, r.month, r.layout, r.in_paper, r.name) for r in load_plan()]
    spark.createDataFrame(rows, "seq INT, month STRING, layout STRING, in_paper BOOLEAN, file STRING") \
         .createOrReplaceTempView("releases")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seq", type=int, nargs="*", default=None)
    a = ap.parse_args()

    spark = get_spark("clinvar-watch history")
    register_plan(spark)
    raw = PARQUET_DIR / "raw"
    # Only releases whose parse has finished (they have a marker file) are read.
    done = sorted(int(p.stem.split("=")[1]) for p in (raw / "meta").glob("seq=*.json"))
    seqs = [q for q in done if a.seq is None or q in a.seq]
    if not seqs:
        sys.exit("nothing to do: no parsed release matches")
    mode = "static" if a.seq is None else "dynamic"
    for name in ("variants", "submissions"):
        (spark.read.option("basePath", str(raw / name)).option("mergeSchema", "true")
         .parquet(*[str(raw / name / f"seq={q:03d}") for q in seqs])
         .createOrReplaceTempView(f"raw_{name}"))
    t0 = time.time()

    # The study's own reading of the label (see xmlparse._paper_label_vcv).
    paper_label = "coalesce(CASE WHEN layout = 'vcv_old' THEN paper_classification ELSE classification END, '')"
    variant_month = spark.sql(f"""
        WITH v AS (
            SELECT /*+ BROADCAST(r) */ v.*, r.month, r.layout, r.in_paper,
                   {review_weight_sql('v.review_status')} AS review_weight
            FROM raw_variants v JOIN releases r USING (seq)
        ),
        ranked AS (
            SELECT *,
                   row_number() OVER (
                       PARTITION BY seq, variation_id
                       ORDER BY CASE WHEN layout = 'rcv' THEN review_weight END DESC,
                                CASE WHEN layout = 'rcv' THEN coalesce(date_updated, '') END DESC,
                                CASE WHEN layout = 'rcv' THEN rec_idx ELSE -rec_idx END ASC) AS rn,
                   sum(n_submissions) OVER (PARTITION BY seq, variation_id) AS n_submissions_all,
                   count(*) OVER (PARTITION BY seq, variation_id) AS n_records
            FROM v
        )
        SELECT seq, month, layout, in_paper, variation_id,
               coalesce(classification, '') AS classification,
               -- a label that is not about inherited disease (somatic impact, oncogenicity)
               -- is not placed on either side of the line
               CASE WHEN class_source IN ('somatic', 'oncogenicity') THEN 'Other'
                    ELSE {category_sql('classification')} END AS category,
               coalesce(review_status, '') AS review_status,
               CASE WHEN layout = 'rcv' THEN n_submissions_all ELSE n_submissions END AS n_submissions,
               n_records, record_type, variant_type, gene, n_genes, consequence, chrom,
               somatic_classification, oncogenicity_classification, class_source,
               date_created, date_updated, date_last_evaluated, name,
               {paper_label} AS paper_classification,
               coalesce(CASE WHEN layout = 'vcv_old' THEN paper_review_status ELSE review_status END, '')
                   AS paper_review_status
        FROM ranked WHERE rn = 1
    """)
    variant_month = variant_month.selectExpr(
        "*", f"{paper_category_sql('paper_classification')} AS paper_category")
    variant_month = variant_month.selectExpr("*", f"{side_sql('category')} AS side")
    # Rows are sorted by variant inside each release folder, so a later lookup of one
    # variant can skip most of each file using the Parquet min/max statistics.
    (variant_month.repartition("seq").sortWithinPartitions("seq", "variation_id")
     .write.mode("overwrite").option("partitionOverwriteMode", mode).partitionBy("seq")
     .parquet(str(PARQUET_DIR / "variant_month")))
    t1 = time.time()

    submission_month = spark.sql(f"""
        WITH s AS (
            SELECT /*+ BROADCAST(r) */ s.*, r.month, r.layout, r.in_paper,
                   row_number() OVER (PARTITION BY seq, scv
                                      ORDER BY CASE WHEN classification IS NULL THEN 1 ELSE 0 END,
                                               assertion_id) AS rn
            FROM raw_submissions s JOIN releases r USING (seq)
            WHERE scv IS NOT NULL
        )
        SELECT seq, month, layout, in_paper, variation_id, scv, scv_version, submitter_id, submitter,
               org_category, coalesce(classification, '') AS classification,
               CASE WHEN class_type IN ('somatic', 'oncogenicity') THEN 'Other'
                    ELSE {category_sql('classification')} END AS category,
               class_type, coalesce(review_status, '') AS review_status,
               date_last_evaluated, date_created, date_updated, submission_date, contributes,
               origin, method, assertion_method, condition, n_citations, comment_hash, comment_len
        FROM s WHERE rn = 1
    """)
    submission_month = submission_month.selectExpr("*", f"{side_sql('category')} AS side")
    (submission_month.repartition("seq").sortWithinPartitions("seq", "variation_id", "scv")
     .write.mode("overwrite").option("partitionOverwriteMode", mode).partitionBy("seq")
     .parquet(str(PARQUET_DIR / "submission_month")))
    t2 = time.time()

    vm = spark.read.parquet(str(PARQUET_DIR / "variant_month"))
    sm = spark.read.parquet(str(PARQUET_DIR / "submission_month"))
    print(f"variant_month: {vm.count():,} rows in {t1 - t0:.0f}s; "
          f"submission_month: {sm.count():,} rows in {t2 - t1:.0f}s; "
          f"{vm.select('seq').distinct().count()} releases", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
