"""Step 3a. Build the table the prediction models learn from, with Spark SQL.

Question asked of every variant on a cut-off date: within the next 12 months, will
ClinVar's combined label move to the other side of the line that changes care?

  one row     = one variant on one cut-off date, if its combined label on that date is
                on a side (disease-causing: P, LP, P/LP; other side: VUS, LB, B, B/LB)
  label       = 1 if any release in the following 12 months shows the variant on the
                opposite side, else 0
  cut-offs    = the July release of each year; the newest release is added without a
                label, to score the current watch list

Every feature uses only releases up to the cut-off, so nothing from the future leaks in.
Feature groups:
  combined record    current category, review status, number of submissions, variant type,
                     consequence, age of the record
  variant history    earlier changes of the combined label
  lab submissions    how many labs, how their own labels split across the line, how old the
                     newest evaluation is, comments and citations      (new in this project)
  recent activity    submissions added, changed or withdrawn in the last 12 months
  lab track record   how often the labs that reported this variant changed side before
  gene track record  how often variants of this gene crossed in the last 36 months

Usage: python jobs/07_features.py            every cut-off (first build, or before retraining)
       python jobs/07_features.py --latest   only the newest release (when a new copy arrives)
"""
import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from clinvar_watch.config import PARQUET_DIR  # noqa: E402
from clinvar_watch.spark import get_spark  # noqa: E402

MI = "(CAST(substr({0}, 1, 4) AS INT) * 12 + CAST(substr({0}, 6, 2) AS INT) - 1)"
HORIZON = 12
FIRST_CUTOFF_YEAR = 2015


def consequence_sql(col):
    c = f"lower({col})"
    return f"""CASE
        WHEN {col} IS NULL THEN 'unknown'
        WHEN {c} LIKE '%missense%' THEN 'missense'
        WHEN {c} LIKE '%nonsense%' OR {c} LIKE '%stop_gained%' OR {c} LIKE '%stop gained%' THEN 'nonsense'
        WHEN {c} LIKE '%frameshift%' THEN 'frameshift'
        WHEN {c} LIKE '%splice%' THEN 'splice'
        WHEN {c} LIKE '%synonymous%' THEN 'synonymous'
        WHEN {c} LIKE '%inframe%' THEN 'inframe'
        WHEN {c} LIKE '%utr%' OR {c} LIKE '%intron%' THEN 'noncoding'
        ELSE 'other' END"""


def review_tier_sql(col):
    r = f"lower({col})"
    return f"""CASE
        WHEN {r} LIKE '%practice guideline%' OR {r} LIKE '%expert panel%' THEN 'expert'
        WHEN {r} LIKE '%multiple submitters%' THEN 'multiple_labs_agree'
        WHEN {r} LIKE '%conflicting%' THEN 'conflicting'
        WHEN {r} LIKE 'criteria provided%' THEN 'single_lab_with_criteria'
        ELSE 'no_criteria' END"""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--latest", action="store_true")
    a = ap.parse_args()
    spark = get_spark("clinvar-watch features", shuffle_partitions=128)
    for t in ("variant_month", "submission_month", "variant_events", "submission_events"):
        spark.read.parquet(str(PARQUET_DIR / t)).createOrReplaceTempView(t)
    t0 = time.time()

    # Releases with a month index, and the cut-offs chosen from them.
    spark.sql(f"""SELECT seq, first(month) AS month, {MI.format('first(month)')} AS mi
                  FROM variant_month GROUP BY seq""").cache().createOrReplaceTempView("rel")
    last = spark.sql("SELECT max(seq) AS seq, max(mi) AS mi FROM rel").collect()[0]
    # Cut-offs: the first release of each July, and the two newest releases (to score;
    # the one before the newest shows how the watch list moved).
    which = (f"seq = {last['seq']}" if a.latest else
             f"""seq IN (SELECT min(seq) FROM rel WHERE month LIKE '%-07'
                          AND CAST(substr(month, 1, 4) AS INT) >= {FIRST_CUTOFF_YEAR} GROUP BY month)
                 OR seq >= {last['seq']} - 1""")
    spark.sql(f"""
        SELECT seq AS cutoff_seq, month AS cutoff_month, mi AS cutoff_mi,
               (mi + {HORIZON} <= {last['mi']}) AS labelled
        FROM rel WHERE {which}
    """).cache().createOrReplaceTempView("cutoffs")
    cut = spark.sql("SELECT * FROM cutoffs ORDER BY cutoff_seq").collect()
    print("cut-offs:", [(c["cutoff_month"], "labelled" if c["labelled"] else "to score") for c in cut],
          flush=True)

    # Cohort: variants whose combined label is on a side at the cut-off.
    spark.sql(f"""
        SELECT /*+ BROADCAST(c) */ c.cutoff_seq, c.cutoff_month, c.cutoff_mi, c.labelled,
               v.variation_id, v.category, v.side, v.n_submissions, v.variant_type, v.gene,
               coalesce(v.n_genes, 0) AS n_genes,
               {consequence_sql('v.consequence')} AS consequence_class,
               {review_tier_sql('v.review_status')} AS review_tier
        FROM variant_month v JOIN cutoffs c ON v.seq = c.cutoff_seq
        WHERE v.side IN ('path', 'not_path')
    """).createOrReplaceTempView("cohort")

    # Label: on the opposite side in any release of the next 12 months.
    spark.sql(f"""
        WITH future AS (
            SELECT /*+ BROADCAST(c) */ c.cutoff_seq, f.variation_id,
                   max(CASE WHEN f.side = 'path' THEN 1 ELSE 0 END) AS any_path,
                   max(CASE WHEN f.side = 'not_path' THEN 1 ELSE 0 END) AS any_not_path,
                   min(CASE WHEN f.side = 'path' THEN {MI.format('f.month')} END) AS first_path_mi,
                   min(CASE WHEN f.side = 'not_path' THEN {MI.format('f.month')} END) AS first_not_path_mi
            FROM variant_month f JOIN cutoffs c
              ON {MI.format('f.month')} > c.cutoff_mi AND {MI.format('f.month')} <= c.cutoff_mi + {HORIZON}
            WHERE c.labelled
            GROUP BY c.cutoff_seq, f.variation_id
        )
        SELECT co.cutoff_seq, co.variation_id,
               CASE WHEN NOT co.labelled THEN NULL
                    WHEN co.side = 'path' THEN coalesce(fu.any_not_path, 0)
                    ELSE coalesce(fu.any_path, 0) END AS label,
               CASE WHEN co.side = 'path' THEN fu.first_not_path_mi ELSE fu.first_path_mi END
                   - co.cutoff_mi AS months_to_cross
        FROM cohort co LEFT JOIN future fu
          ON fu.cutoff_seq = co.cutoff_seq AND fu.variation_id = co.variation_id
    """).createOrReplaceTempView("labels")

    # Age of the record.
    spark.sql(f"""SELECT variation_id, min({MI.format('month')}) AS first_mi
                  FROM variant_month GROUP BY variation_id""").createOrReplaceTempView("variant_first")

    # Earlier changes of the combined label.
    spark.sql(f"""
        SELECT /*+ BROADCAST(c) */ c.cutoff_seq, e.variation_id,
               count(*) AS past_changes,
               sum(CASE WHEN e.crosses_line THEN 1 ELSE 0 END) AS past_crossings,
               sum(CASE WHEN e.prev_category = 'Conflicting' OR e.category = 'Conflicting' THEN 1 ELSE 0 END)
                   AS past_conflict_changes,
               sum(CASE WHEN {MI.format('e.month')} > c.cutoff_mi - 24 THEN 1 ELSE 0 END) AS changes_24m,
               c.cutoff_mi - max({MI.format('e.month')}) AS months_since_change
        FROM variant_events e JOIN cutoffs c ON e.seq <= c.cutoff_seq
        WHERE e.changed AND NOT e.layout_change   -- a change of file layout is not a change of label
        GROUP BY c.cutoff_seq, c.cutoff_mi, e.variation_id
    """).createOrReplaceTempView("f_history")

    # Lab track record up to each cut-off: submissions ever made, and how many of the
    # lab's own labels changed side.
    spark.sql("""SELECT scv, min(seq) AS first_seq, first(submitter_id) AS submitter_id
                 FROM submission_month GROUP BY scv""").createOrReplaceTempView("scv_first")
    spark.sql("""
        WITH made AS (
            SELECT /*+ BROADCAST(c) */ c.cutoff_seq, s.submitter_id, count(*) AS lab_submissions
            FROM scv_first s JOIN cutoffs c ON s.first_seq <= c.cutoff_seq
            GROUP BY c.cutoff_seq, s.submitter_id
        ),
        moved AS (
            SELECT /*+ BROADCAST(c) */ c.cutoff_seq, e.submitter_id,
                   count(*) AS lab_label_changes,
                   sum(CASE WHEN e.crosses_line THEN 1 ELSE 0 END) AS lab_crossings
            FROM submission_events e JOIN cutoffs c ON e.seq <= c.cutoff_seq
            WHERE e.event = 'label_changed'
            GROUP BY c.cutoff_seq, e.submitter_id
        )
        SELECT m.cutoff_seq, m.submitter_id, m.lab_submissions,
               coalesce(v.lab_label_changes, 0) / (m.lab_submissions + 50.0) AS lab_change_rate,
               coalesce(v.lab_crossings, 0) / (m.lab_submissions + 50.0) AS lab_cross_rate
        FROM made m LEFT JOIN moved v USING (cutoff_seq, submitter_id)
    """).createOrReplaceTempView("lab_record")

    # What the labs report on the cut-off date.
    spark.sql("""
        SELECT /*+ BROADCAST(c) */ c.cutoff_seq, s.variation_id,
               count(*) AS n_scv,
               count(DISTINCT s.submitter_id) AS n_labs,
               sum(CASE WHEN s.side = 'path' THEN 1 ELSE 0 END) AS n_sub_path,
               sum(CASE WHEN s.category = 'VUS' THEN 1 ELSE 0 END) AS n_sub_vus,
               sum(CASE WHEN s.category IN ('LB', 'B', 'B/LB') THEN 1 ELSE 0 END) AS n_sub_benign,
               sum(CASE WHEN s.side = 'none' THEN 1 ELSE 0 END) AS n_sub_other,
               count(DISTINCT CASE WHEN s.side <> 'none' THEN s.category END) AS n_sub_categories,
               sum(CASE WHEN lower(s.review_status) LIKE 'criteria provided%' THEN 1 ELSE 0 END) AS n_sub_criteria,
               sum(CASE WHEN lower(s.review_status) LIKE '%expert panel%'
                          OR lower(s.review_status) LIKE '%practice guideline%' THEN 1 ELSE 0 END) AS n_sub_expert,
               sum(CASE WHEN s.method = 'clinical testing' THEN 1 ELSE 0 END) AS n_sub_clinical_testing,
               sum(CASE WHEN s.method = 'literature only' THEN 1 ELSE 0 END) AS n_sub_literature_only,
               sum(CASE WHEN s.comment_hash IS NOT NULL THEN 1 ELSE 0 END) AS n_sub_comment,
               coalesce(avg(s.comment_len), 0) AS mean_comment_len,
               coalesce(sum(s.n_citations), 0) AS n_citations,
               coalesce(max(s.scv_version), 1) AS max_scv_version,
               months_between(to_date(concat(c.cutoff_month, '-01')),
                              max(to_date(s.date_last_evaluated))) / 12.0 AS years_since_newest_eval,
               months_between(to_date(concat(c.cutoff_month, '-01')),
                              min(to_date(s.date_last_evaluated))) / 12.0 AS years_since_oldest_eval,
               max(l.lab_cross_rate) AS max_lab_cross_rate,
               avg(l.lab_cross_rate) AS mean_lab_cross_rate,
               max(l.lab_change_rate) AS max_lab_change_rate,
               max(l.lab_submissions) AS max_lab_size
        FROM submission_month s JOIN cutoffs c ON s.seq = c.cutoff_seq
             LEFT JOIN lab_record l ON l.cutoff_seq = c.cutoff_seq AND l.submitter_id = s.submitter_id
        GROUP BY c.cutoff_seq, c.cutoff_month, s.variation_id
    """).createOrReplaceTempView("f_labs")

    # Recent activity on the lab submissions of the variant.
    spark.sql(f"""
        SELECT /*+ BROADCAST(c) */ c.cutoff_seq, e.variation_id,
               sum(CASE WHEN e.event = 'new' AND {MI.format('e.month')} > c.cutoff_mi - 12 THEN 1 ELSE 0 END) AS sub_new_12m,
               sum(CASE WHEN e.event = 'label_changed' AND {MI.format('e.month')} > c.cutoff_mi - 12 THEN 1 ELSE 0 END) AS sub_changed_12m,
               sum(CASE WHEN e.event = 'removed' AND {MI.format('e.month')} > c.cutoff_mi - 12 THEN 1 ELSE 0 END) AS sub_removed_12m,
               sum(CASE WHEN e.event = 'label_changed' THEN 1 ELSE 0 END) AS sub_changed_ever,
               sum(CASE WHEN e.event = 'label_changed' AND e.crosses_line THEN 1 ELSE 0 END) AS sub_crossings_ever
        FROM submission_events e JOIN cutoffs c ON e.seq <= c.cutoff_seq
        GROUP BY c.cutoff_seq, e.variation_id
    """).createOrReplaceTempView("f_activity")

    # Gene track record: crossings of the combined label in the last 36 months per
    # variant of the gene that is on a side at the cut-off.
    spark.sql(f"""
        WITH size AS (SELECT cutoff_seq, gene, count(*) AS gene_variants FROM cohort
                      WHERE gene IS NOT NULL GROUP BY cutoff_seq, gene),
             g AS (SELECT seq, variation_id, max(gene) AS gene FROM variant_month
                   WHERE gene IS NOT NULL GROUP BY seq, variation_id),
             crossed AS (
                 SELECT /*+ BROADCAST(c) */ c.cutoff_seq, g.gene, count(*) AS gene_crossings_36m
                 FROM variant_events e JOIN cutoffs c
                   ON e.seq <= c.cutoff_seq AND {MI.format('e.month')} > c.cutoff_mi - 36
                 JOIN g ON g.seq = e.seq AND g.variation_id = e.variation_id
                 WHERE e.crosses_line AND NOT e.layout_change
                 GROUP BY c.cutoff_seq, g.gene)
        SELECT s.cutoff_seq, s.gene, s.gene_variants,
               coalesce(x.gene_crossings_36m, 0) AS gene_crossings_36m,
               coalesce(x.gene_crossings_36m, 0) / (s.gene_variants + 20.0) AS gene_cross_rate_36m
        FROM size s LEFT JOIN crossed x USING (cutoff_seq, gene)
    """).createOrReplaceTempView("f_gene")

    features = spark.sql("""
        SELECT co.cutoff_month, co.cutoff_seq, co.variation_id, la.label, la.months_to_cross,
               co.gene, co.category, co.side, co.review_tier, co.variant_type, co.consequence_class,
               co.n_submissions, co.n_genes,
               (co.cutoff_mi - vf.first_mi) AS age_months,
               coalesce(h.past_changes, 0) AS past_changes,
               coalesce(h.past_crossings, 0) AS past_crossings,
               coalesce(h.past_conflict_changes, 0) AS past_conflict_changes,
               coalesce(h.changes_24m, 0) AS changes_24m,
               coalesce(h.months_since_change, -1) AS months_since_change,
               coalesce(l.n_scv, 0) AS n_scv, coalesce(l.n_labs, 0) AS n_labs,
               coalesce(l.n_sub_path, 0) AS n_sub_path, coalesce(l.n_sub_vus, 0) AS n_sub_vus,
               coalesce(l.n_sub_benign, 0) AS n_sub_benign, coalesce(l.n_sub_other, 0) AS n_sub_other,
               coalesce(l.n_sub_categories, 0) AS n_sub_categories,
               CASE WHEN co.side = 'path' THEN coalesce(l.n_sub_vus + l.n_sub_benign, 0)
                    ELSE coalesce(l.n_sub_path, 0) END AS n_sub_opposite,
               CASE WHEN coalesce(l.n_scv, 0) = 0 THEN 0.0
                    WHEN co.side = 'path' THEN (l.n_sub_vus + l.n_sub_benign) / l.n_scv
                    ELSE l.n_sub_path / l.n_scv END AS share_sub_opposite,
               coalesce(l.n_sub_criteria, 0) AS n_sub_criteria, coalesce(l.n_sub_expert, 0) AS n_sub_expert,
               coalesce(l.n_sub_clinical_testing, 0) AS n_sub_clinical_testing,
               coalesce(l.n_sub_literature_only, 0) AS n_sub_literature_only,
               coalesce(l.n_sub_comment, 0) AS n_sub_comment,
               coalesce(l.mean_comment_len, 0) AS mean_comment_len,
               coalesce(l.n_citations, 0) AS n_citations,
               coalesce(l.max_scv_version, 1) AS max_scv_version,
               coalesce(l.years_since_newest_eval, -1) AS years_since_newest_eval,
               coalesce(l.years_since_oldest_eval, -1) AS years_since_oldest_eval,
               coalesce(l.max_lab_cross_rate, 0) AS max_lab_cross_rate,
               coalesce(l.mean_lab_cross_rate, 0) AS mean_lab_cross_rate,
               coalesce(l.max_lab_change_rate, 0) AS max_lab_change_rate,
               coalesce(l.max_lab_size, 0) AS max_lab_size,
               coalesce(a.sub_new_12m, 0) AS sub_new_12m,
               coalesce(a.sub_changed_12m, 0) AS sub_changed_12m,
               coalesce(a.sub_removed_12m, 0) AS sub_removed_12m,
               coalesce(a.sub_changed_ever, 0) AS sub_changed_ever,
               coalesce(a.sub_crossings_ever, 0) AS sub_crossings_ever,
               coalesce(g.gene_variants, 0) AS gene_variants,
               coalesce(g.gene_cross_rate_36m, 0) AS gene_cross_rate_36m
        FROM cohort co
             JOIN labels la ON la.cutoff_seq = co.cutoff_seq AND la.variation_id = co.variation_id
             JOIN variant_first vf ON vf.variation_id = co.variation_id
             LEFT JOIN f_history h ON h.cutoff_seq = co.cutoff_seq AND h.variation_id = co.variation_id
             LEFT JOIN f_labs l ON l.cutoff_seq = co.cutoff_seq AND l.variation_id = co.variation_id
             LEFT JOIN f_activity a ON a.cutoff_seq = co.cutoff_seq AND a.variation_id = co.variation_id
             LEFT JOIN f_gene g ON g.cutoff_seq = co.cutoff_seq AND g.gene = co.gene
    """)
    out = PARQUET_DIR / "features"
    (features.repartition("cutoff_seq").write.mode("overwrite")
     .option("partitionOverwriteMode", "dynamic" if a.latest else "static")
     .partitionBy("cutoff_seq").parquet(str(out)))

    f = spark.read.parquet(str(out))
    rows = (f.groupBy("cutoff_seq", "cutoff_month").agg({"*": "count", "label": "sum"})
            .orderBy("cutoff_seq").collect())
    for r in rows:
        n, pos = r["count(1)"], r["sum(label)"]
        tail = "to score" if pos is None else f"{pos:,} cross within 12 months ({100 * pos / n:.2f}%)"
        print(f"  {r['cutoff_month']} (release {r['cutoff_seq']}): {n:,} variants on a side; {tail}",
              flush=True)
    print(f"features written in {time.time() - t0:.0f}s", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
