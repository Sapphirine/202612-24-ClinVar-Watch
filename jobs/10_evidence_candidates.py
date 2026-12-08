"""Step 4a. Collect the changes that the language model will read.

A candidate is one lab changing its own label across the care-changing line, where the
lab wrote a comment after the change. For each one this job looks up the comment before
and after the change (comments are stored once per text and release, keyed by a hash)
and adds the gene and the variant name.

Writes PARQUET/evidence_candidates (one row per change, newest first when read by
jobs/11_evidence_tag.py).

Usage: python jobs/10_evidence_candidates.py
"""
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from clinvar_watch.config import PARQUET_DIR, gene_sql  # noqa: E402
from clinvar_watch.spark import get_spark  # noqa: E402


def main():
    spark = get_spark("clinvar-watch evidence candidates")
    raw = PARQUET_DIR / "raw"
    done = sorted(int(p.stem.split("=")[1]) for p in (raw / "meta").glob("seq=*.json"))
    (spark.read.option("basePath", str(raw / "comments"))
     .parquet(*[str(raw / "comments" / f"seq={q:03d}") for q in done])
     .createOrReplaceTempView("comments"))
    spark.read.parquet(str(PARQUET_DIR / "submission_events")).createOrReplaceTempView("submission_events")
    spark.read.parquet(str(PARQUET_DIR / "variant_month")).createOrReplaceTempView("variant_month")
    t0 = time.time()

    ev = spark.sql("""
        SELECT concat(scv, '@', CAST(seq AS STRING)) AS event_id, scv, variation_id, seq, month,
               prev_seq, prev_month, submitter_id, submitter,
               prev_classification, classification, prev_category, category, prev_side, side,
               prev_scv_version, scv_version, prev_date_last_evaluated, date_last_evaluated,
               prev_comment_hash, comment_hash
        FROM submission_events
        WHERE event = 'label_changed' AND crosses_line AND comment_hash IS NOT NULL
    """).cache()
    ev.createOrReplaceTempView("ev")
    n_all = spark.sql("SELECT count(*) FROM submission_events WHERE event = 'label_changed' AND crosses_line").collect()[0][0]
    n = ev.count()

    # The (release, hash) pairs that are needed, small enough to broadcast.
    spark.sql("""SELECT DISTINCT seq, comment_hash FROM ev
                 UNION SELECT DISTINCT prev_seq, prev_comment_hash FROM ev
                 WHERE prev_comment_hash IS NOT NULL""").createOrReplaceTempView("need")
    spark.sql("""SELECT /*+ BROADCAST(n) */ c.seq, c.comment_hash, first(c.text) AS text
                 FROM comments c JOIN need n ON c.seq = n.seq AND c.comment_hash = n.comment_hash
                 GROUP BY c.seq, c.comment_hash""").createOrReplaceTempView("texts")

    out = spark.sql("""
        SELECT /*+ BROADCAST(e) */ e.*, GENE_SQL AS gene, v.name AS variant_name, v.variant_type,
               v.classification AS combined_label, v.category AS combined_category,
               a.text AS comment, b.text AS prev_comment,
               CASE WHEN e.side = 'path' THEN 'toward disease-causing'
                    ELSE 'away from disease-causing' END AS direction
        FROM ev e
             LEFT JOIN texts a ON a.seq = e.seq AND a.comment_hash = e.comment_hash
             LEFT JOIN texts b ON b.seq = e.prev_seq AND b.comment_hash = e.prev_comment_hash
             LEFT JOIN variant_month v ON v.seq = e.seq AND v.variation_id = e.variation_id
    """.replace("GENE_SQL", gene_sql("v")))
    out.repartition(4).write.mode("overwrite").parquet(str(PARQUET_DIR / "evidence_candidates"))
    got = spark.read.parquet(str(PARQUET_DIR / "evidence_candidates"))
    stats = got.selectExpr("count(*) AS n", "sum(CASE WHEN comment IS NOT NULL THEN 1 ELSE 0 END) AS with_text",
                           "sum(CASE WHEN prev_comment IS NOT NULL THEN 1 ELSE 0 END) AS with_prev_text",
                           "sum(CASE WHEN prev_comment_hash IS NOT NULL AND prev_comment_hash <> comment_hash THEN 1 ELSE 0 END) AS comment_changed",
                           "avg(length(comment)) AS mean_len", "max(length(comment)) AS max_len").collect()[0]
    print(f"labs changed side {n_all:,} times; {n:,} of these have a comment after the change")
    print(stats.asDict(), f"in {time.time() - t0:.0f}s", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
