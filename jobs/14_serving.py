"""Serving tables: compact, sorted copies of the history that answer one variant fast.

The history tables hold one row per variant (or submission) per release: hundreds of
millions of rows. A person looks at one variant at a time. This job compresses each
history into runs (a run = consecutive releases with the same label) with the classic
gaps-and-islands window pattern, sorts the runs by variant and writes small Parquet row
groups, so a lookup by variant reads a few kilobytes instead of the whole table.

  serving/variant_runs      one row per run of ClinVar's combined label
  serving/submission_runs   one row per run of one lab's own label
  serving/variant_index     one row per variant in the newest release: names, current
                            label, how the labs split, watch-list score and rank
  serving/releases          one row per release

Usage: python jobs/14_serving.py
"""
import shutil
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from clinvar_watch.config import PARQUET_DIR, gene_sql  # noqa: E402
from clinvar_watch.spark import get_spark  # noqa: E402

ROW_GROUP_BYTES = 4 * 1024 * 1024


def write_sorted(df, path, key="variation_id"):
    (df.orderBy(key).write.mode("overwrite")
       .option("parquet.block.size", ROW_GROUP_BYTES).parquet(str(path)))


def main():
    spark = get_spark("clinvar-watch serving", shuffle_partitions=96)
    for t in ("variant_month", "submission_month", "release_summary"):
        spark.read.parquet(str(PARQUET_DIR / t)).createOrReplaceTempView(t)
    # Build beside the live tables and swap at the end, so the dashboard keeps answering
    # from the old tables while this job runs.
    live, old = PARQUET_DIR / "serving", PARQUET_DIR / "serving_old"
    out = PARQUET_DIR / "serving_next"
    for leftover in (out, old):
        if leftover.exists():
            shutil.rmtree(leftover)
    t0 = time.time()
    last = spark.sql("SELECT max(seq) FROM variant_month").collect()[0][0]

    # Runs of the combined label: a new run starts when the category changes or the
    # variant was missing from the release before.
    runs = spark.sql("""
        WITH f AS (
            SELECT variation_id, seq, month, classification, category, review_status, n_submissions,
                   CASE WHEN lag(category) OVER w = category AND lag(seq) OVER w = seq - 1
                        THEN 0 ELSE 1 END AS starts
            FROM variant_month WINDOW w AS (PARTITION BY variation_id ORDER BY seq)
        ),
        g AS (SELECT *, sum(starts) OVER (PARTITION BY variation_id ORDER BY seq) AS run FROM f)
        SELECT variation_id, min(seq) AS start_seq, max(seq) AS end_seq,
               min(month) AS start_month, max(month) AS end_month,
               first(category) AS category, min_by(classification, seq) AS classification,
               max_by(review_status, seq) AS review_status, max_by(n_submissions, seq) AS n_submissions
        FROM g GROUP BY variation_id, run
    """)
    write_sorted(runs, out / "variant_runs")
    t1 = time.time()

    sub_runs = spark.sql("""
        WITH f AS (
            SELECT variation_id, scv, seq, month, submitter, submitter_id, classification, category,
                   review_status, date_last_evaluated, comment_hash,
                   CASE WHEN lag(category) OVER w = category AND lag(seq) OVER w = seq - 1
                        THEN 0 ELSE 1 END AS starts
            FROM submission_month WINDOW w AS (PARTITION BY scv ORDER BY seq)
        ),
        g AS (SELECT *, sum(starts) OVER (PARTITION BY scv ORDER BY seq) AS run FROM f)
        SELECT max_by(variation_id, seq) AS variation_id, scv, max_by(submitter, seq) AS submitter,
               max(submitter_id) AS submitter_id,
               min(seq) AS start_seq, max(seq) AS end_seq, min(month) AS start_month,
               max(month) AS end_month, first(category) AS category,
               min_by(classification, seq) AS classification, max_by(review_status, seq) AS review_status,
               max_by(date_last_evaluated, seq) AS date_last_evaluated,
               max(CASE WHEN comment_hash IS NOT NULL THEN 1 ELSE 0 END) AS has_comment
        FROM g GROUP BY scv, run
    """)
    write_sorted(sub_runs, out / "submission_runs")
    t2 = time.time()

    # One row per variant of the newest release.
    scores = PARQUET_DIR / "scores"
    have = sorted(int(p.name.split("=")[1]) for p in scores.glob("seq=*")) if scores.exists() else []
    cur = [q for q in have if q == last]
    prev = [q for q in have if q < last][-1:]
    for name, seqs in (("score_now", cur), ("score_prev", prev)):
        if seqs:
            spark.read.parquet(str(scores / f"seq={seqs[0]:03d}")).createOrReplaceTempView(name)
        else:
            spark.sql("SELECT CAST(NULL AS LONG) AS variation_id, CAST(NULL AS FLOAT) AS score, "
                      "CAST(NULL AS INT) AS rank WHERE false").createOrReplaceTempView(name)
    index = spark.sql(f"""
        WITH labs AS (
            SELECT variation_id, count(*) AS n_scv, count(DISTINCT submitter_id) AS n_labs,
                   sum(CASE WHEN side = 'path' THEN 1 ELSE 0 END) AS n_path,
                   sum(CASE WHEN category = 'VUS' THEN 1 ELSE 0 END) AS n_vus,
                   sum(CASE WHEN category IN ('LB', 'B', 'B/LB') THEN 1 ELSE 0 END) AS n_benign,
                   sum(CASE WHEN side = 'none' THEN 1 ELSE 0 END) AS n_other,
                   max(date_last_evaluated) AS newest_evaluation
            FROM submission_month WHERE seq = {last} GROUP BY variation_id
        ),
        first AS (SELECT variation_id, min(month) AS first_month FROM variant_month GROUP BY variation_id)
        SELECT v.variation_id, {gene_sql('v')} AS gene, v.name, v.variant_type, v.consequence, v.chrom,
               v.classification, v.category, v.side, v.review_status, v.n_submissions,
               f.first_month, coalesce(l.n_scv, 0) AS n_scv, coalesce(l.n_labs, 0) AS n_labs,
               coalesce(l.n_path, 0) AS n_path, coalesce(l.n_vus, 0) AS n_vus,
               coalesce(l.n_benign, 0) AS n_benign, coalesce(l.n_other, 0) AS n_other,
               l.newest_evaluation,
               (coalesce(l.n_path, 0) > 0 AND coalesce(l.n_vus, 0) + coalesce(l.n_benign, 0) > 0)
                   AS labs_on_both_sides,
               s.score, s.rank, p.rank AS prev_rank, p.score AS prev_score
        FROM variant_month v
             JOIN first f USING (variation_id)
             LEFT JOIN labs l USING (variation_id)
             LEFT JOIN score_now s USING (variation_id)
             LEFT JOIN score_prev p USING (variation_id)
        WHERE v.seq = {last}
    """)
    write_sorted(index, out / "variant_index")

    (spark.sql("SELECT * FROM release_summary ORDER BY seq").coalesce(1)
     .write.mode("overwrite").parquet(str(out / "releases")))
    counts = {n: spark.read.parquet(str(out / n)).count()
              for n in ("variant_runs", "submission_runs", "variant_index")}
    print(f"serving tables: {counts}; runs {t1 - t0:.0f}s, lab runs {t2 - t1:.0f}s, "
          f"index {time.time() - t2:.0f}s; newest release {last}", flush=True)
    spark.stop()
    if live.exists():
        live.rename(old)
    out.rename(live)
    if old.exists():
        shutil.rmtree(old)


if __name__ == "__main__":
    main()
