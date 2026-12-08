"""Step 2b. Compare each release with the one before, with Spark SQL window functions.

  variant_events     ClinVar's combined label of a variant changed category
                     (the published study's definition of a reclassification)
  submission_events  what happened to one lab's own report: it appeared (new),
                     its label changed category (label_changed), or it was
                     withdrawn (removed)
  release_summary    counts per release, for the dashboard

Every event carries the tier used in the study:
  care_changing      between {P, LP} and {VUS, LB, B}
  not_care_changing  between VUS and {LB, B}
  adjacent           P <-> LP or B <-> LB
  composite          anything that involves P/LP, B/LB, Conflicting or Other
and a wider flag, crosses_line, which also counts the combined categories
(P/LP is on the disease-causing side, B/LB on the other side).

variant_events holds a row when the category changed under either rule of
clinvar_watch/labels.py:
  in_paper_rule  changed under the published study's rule (paper_category, paper_tier);
                 these rows reproduce the study's list of 697,698 changes
  changed        changed under this project's rule (category, tier, crosses_line),
                 which does not count the December 2013 change of wording as a change

layout_change marks the one release where the source files switch from one record per
variant and condition (through 2019-12) to one record per variant (from 2020-01). Before
the switch the combined label of a variant is picked from several records, after it NCBI
gives it directly, so that month shows changes that are not changes of label. The later
switch between the two per-variant layouts (2025-08) is not marked: jobs/06_checks.py
reads July 2025 in both layouts and finds the same category for every variant (check E).

Usage: python jobs/05_events.py
"""
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from clinvar_watch.config import PARQUET_DIR  # noqa: E402
from clinvar_watch.spark import get_spark  # noqa: E402

def tier_sql(prev, cur):
    return TIER_SQL.replace("prev_category", "@P@").replace("category", cur).replace("@P@", prev)


TIER_SQL = """CASE
    WHEN (prev_category = 'P' AND category = 'LP') OR (prev_category = 'LP' AND category = 'P')
        THEN 'adjacent'
    WHEN (prev_category = 'B' AND category = 'LB') OR (prev_category = 'LB' AND category = 'B')
        THEN 'adjacent'
    WHEN (prev_category IN ('P', 'LP') AND category IN ('VUS', 'LB', 'B'))
      OR (category IN ('P', 'LP') AND prev_category IN ('VUS', 'LB', 'B'))
        THEN 'care_changing'
    WHEN (prev_category = 'VUS' AND category IN ('LB', 'B'))
      OR (category = 'VUS' AND prev_category IN ('LB', 'B'))
        THEN 'not_care_changing'
    ELSE 'composite' END"""

CROSS_SQL = "(prev_side IN ('path', 'not_path') AND side IN ('path', 'not_path') AND prev_side <> side)"


def main():
    spark = get_spark("clinvar-watch events")
    spark.read.parquet(str(PARQUET_DIR / "variant_month")).createOrReplaceTempView("variant_month")
    spark.read.parquet(str(PARQUET_DIR / "submission_month")).createOrReplaceTempView("submission_month")
    releases = spark.sql("""SELECT seq, first(month) AS month, first(layout) AS layout,
                                   first(in_paper) AS in_paper
                            FROM variant_month GROUP BY seq""").cache()
    releases.createOrReplaceTempView("rel")
    max_seq = releases.agg({"seq": "max"}).collect()[0][0]
    t0 = time.time()

    # --- combined label per variant: the study's rule -------------------------------
    # Every release that holds the variant is compared with the one before, in time
    # order; an event is a change of category. A record without any label counts as
    # category Other, as it did in the study; such events are flagged (unlabelled) so
    # that later steps can leave them out.
    variant_events = spark.sql(f"""
        WITH l AS (
            SELECT variation_id, seq, month, layout, in_paper, classification, paper_category,
                   category, side, review_status, n_submissions,
                   lag(seq) OVER w AS prev_seq, lag(month) OVER w AS prev_month,
                   lag(layout) OVER w AS prev_layout,
                   lag(classification) OVER w AS prev_classification,
                   lag(paper_category) OVER w AS prev_paper_category,
                   lag(category) OVER w AS prev_category, lag(side) OVER w AS prev_side,
                   lag(review_status) OVER w AS prev_review_status,
                   lag(n_submissions) OVER w AS prev_n_submissions
            FROM variant_month WINDOW w AS (PARTITION BY variation_id ORDER BY seq)
        )
        SELECT variation_id, seq, month, layout, in_paper, prev_seq, prev_month, prev_layout,
               prev_classification, classification,
               prev_paper_category, paper_category,
               (paper_category <> prev_paper_category) AS in_paper_rule,
               {tier_sql('prev_paper_category', 'paper_category')} AS paper_tier,
               prev_category, category, (category <> prev_category) AS changed,
               {TIER_SQL} AS tier,
               (category <> prev_category AND {CROSS_SQL}) AS crosses_line,
               prev_side, side, prev_review_status, review_status, prev_n_submissions, n_submissions,
               (classification = '' OR prev_classification = '') AS unlabelled,
               (prev_layout = 'rcv' AND layout <> 'rcv') AS layout_change
        FROM l
        WHERE prev_seq IS NOT NULL
          AND (category <> prev_category OR paper_category <> prev_paper_category)
    """)
    variant_events.repartition(8).write.mode("overwrite").parquet(str(PARQUET_DIR / "variant_events"))
    t1 = time.time()

    # --- each lab's own report -------------------------------------------------------
    submission_events = spark.sql(f"""
        WITH l AS (
            SELECT scv, seq, month, layout, variation_id, submitter_id, submitter, scv_version,
                   classification, category, side, review_status, date_last_evaluated,
                   comment_hash,
                   lag(seq) OVER w AS prev_seq, lag(month) OVER w AS prev_month,
                   lag(layout) OVER w AS prev_layout,
                   lag(classification) OVER w AS prev_classification,
                   lag(category) OVER w AS prev_category, lag(side) OVER w AS prev_side,
                   lag(scv_version) OVER w AS prev_scv_version,
                   lag(date_last_evaluated) OVER w AS prev_date_last_evaluated,
                   lag(comment_hash) OVER w AS prev_comment_hash,
                   lead(seq) OVER w AS next_seq
            FROM submission_month WINDOW w AS (PARTITION BY scv ORDER BY seq)
        )
        SELECT 'new' AS event, scv, seq, month, layout, variation_id, submitter_id, submitter,
               CAST(NULL AS INT) AS prev_seq, CAST(NULL AS STRING) AS prev_month,
               CAST(NULL AS STRING) AS prev_classification, classification,
               CAST(NULL AS STRING) AS prev_category, category,
               CAST(NULL AS STRING) AS prev_side, side,
               CAST(NULL AS INT) AS prev_scv_version, scv_version,
               CAST(NULL AS STRING) AS prev_date_last_evaluated, date_last_evaluated,
               CAST(NULL AS LONG) AS prev_comment_hash, comment_hash,
               CAST(NULL AS STRING) AS tier, false AS crosses_line
        FROM l WHERE prev_seq IS NULL AND seq > 0
        UNION ALL
        SELECT 'label_changed', scv, seq, month, layout, variation_id, submitter_id, submitter,
               prev_seq, prev_month, prev_classification, classification, prev_category, category,
               prev_side, side, prev_scv_version, scv_version, prev_date_last_evaluated,
               date_last_evaluated, prev_comment_hash, comment_hash,
               {TIER_SQL}, {CROSS_SQL}
        FROM l WHERE prev_seq IS NOT NULL AND category <> prev_category
        UNION ALL
        SELECT /*+ BROADCAST(r) */ 'removed', l.scv, l.seq + 1, r.month, r.layout, l.variation_id,
               l.submitter_id, l.submitter, l.seq, l.month, l.classification, CAST(NULL AS STRING),
               l.category, CAST(NULL AS STRING), l.side, CAST(NULL AS STRING), l.scv_version,
               CAST(NULL AS INT), l.date_last_evaluated, CAST(NULL AS STRING), l.comment_hash,
               CAST(NULL AS LONG), CAST(NULL AS STRING), false
        FROM l JOIN rel r ON r.seq = l.seq + 1
        WHERE l.next_seq IS NULL AND l.seq < {max_seq}
    """)
    (submission_events.repartition(16).write.mode("overwrite").partitionBy("event")
     .parquet(str(PARQUET_DIR / "submission_events")))
    t2 = time.time()

    # --- per-release counts -----------------------------------------------------------
    spark.read.parquet(str(PARQUET_DIR / "variant_events")).createOrReplaceTempView("variant_events")
    spark.read.parquet(str(PARQUET_DIR / "submission_events")).createOrReplaceTempView("submission_events")
    summary = spark.sql("""
        WITH v AS (
            SELECT seq, count(*) AS n_variants,
                   sum(CASE WHEN side = 'path' THEN 1 ELSE 0 END) AS n_path,
                   sum(CASE WHEN category = 'VUS' THEN 1 ELSE 0 END) AS n_vus,
                   sum(CASE WHEN category IN ('B', 'LB', 'B/LB') THEN 1 ELSE 0 END) AS n_benign,
                   sum(CASE WHEN category = 'Conflicting' THEN 1 ELSE 0 END) AS n_conflicting
            FROM variant_month GROUP BY seq
        ),
        s AS (
            SELECT seq, count(*) AS n_submissions, count(DISTINCT submitter_id) AS n_submitters,
                   sum(CASE WHEN comment_hash IS NOT NULL THEN 1 ELSE 0 END) AS n_with_comment
            FROM submission_month GROUP BY seq
        ),
        ve AS (
            SELECT seq, count(*) AS variant_label_changes,
                   sum(CASE WHEN tier = 'care_changing' THEN 1 ELSE 0 END) AS variant_care_changing,
                   sum(CASE WHEN crosses_line THEN 1 ELSE 0 END) AS variant_crossings,
                   sum(CASE WHEN crosses_line AND side = 'path' THEN 1 ELSE 0 END) AS variant_to_path,
                   sum(CASE WHEN crosses_line AND side = 'not_path' THEN 1 ELSE 0 END) AS variant_from_path
            FROM variant_events WHERE changed GROUP BY seq
        ),
        se AS (
            SELECT seq,
                   sum(CASE WHEN event = 'new' THEN 1 ELSE 0 END) AS submissions_new,
                   sum(CASE WHEN event = 'label_changed' THEN 1 ELSE 0 END) AS submissions_changed,
                   sum(CASE WHEN event = 'removed' THEN 1 ELSE 0 END) AS submissions_removed,
                   sum(CASE WHEN event = 'label_changed' AND crosses_line THEN 1 ELSE 0 END)
                       AS submission_crossings,
                   sum(CASE WHEN event = 'label_changed' AND crosses_line AND side = 'path' THEN 1 ELSE 0 END)
                       AS submission_to_path,
                   sum(CASE WHEN event = 'label_changed' AND crosses_line AND side = 'not_path' THEN 1 ELSE 0 END)
                       AS submission_from_path
            FROM submission_events GROUP BY seq
        )
        SELECT r.seq, r.month, r.layout, r.in_paper, v.n_variants, v.n_path, v.n_vus, v.n_benign,
               v.n_conflicting, s.n_submissions, s.n_submitters, s.n_with_comment,
               coalesce(ve.variant_label_changes, 0) AS variant_label_changes,
               coalesce(ve.variant_care_changing, 0) AS variant_care_changing,
               coalesce(ve.variant_crossings, 0) AS variant_crossings,
               coalesce(ve.variant_to_path, 0) AS variant_to_path,
               coalesce(ve.variant_from_path, 0) AS variant_from_path,
               coalesce(se.submission_to_path, 0) AS submission_to_path,
               coalesce(se.submission_from_path, 0) AS submission_from_path,
               coalesce(lag(r.layout) OVER (ORDER BY r.seq) = 'rcv' AND r.layout <> 'rcv', false) AS layout_change,
               coalesce(se.submissions_new, 0) AS submissions_new,
               coalesce(se.submissions_changed, 0) AS submissions_changed,
               coalesce(se.submissions_removed, 0) AS submissions_removed,
               coalesce(se.submission_crossings, 0) AS submission_crossings
        FROM rel r LEFT JOIN v USING (seq) LEFT JOIN s USING (seq)
             LEFT JOIN ve USING (seq) LEFT JOIN se USING (seq)
        ORDER BY r.seq
    """)
    summary.coalesce(1).write.mode("overwrite").parquet(str(PARQUET_DIR / "release_summary"))

    n_ve = spark.table("variant_events").where("changed").count()
    n_se = {r["event"]: r["n"] for r in
            spark.sql("SELECT event, count(*) AS n FROM submission_events GROUP BY event").collect()}
    print(f"variant_events: {n_ve:,} in {t1 - t0:.0f}s; submission_events: {n_se} in {t2 - t1:.0f}s",
          flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
