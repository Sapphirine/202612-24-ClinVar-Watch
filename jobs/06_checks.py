"""Checks for steps 1 and 2: does this pipeline reproduce the published study?

The study's own output files are the reference:
  A. variants per monthly copy          (monthly_timeseries.csv, 148 months)
  B. the history table, row by row      (classification_history CSV, 144.8 million rows)
  C. the list of label changes          (reclassification_events_detail.csv, 697,698 rows)
  D. headline counts                    (3,678,303 variants, 342,057 ever changed,
                                         25,105 with a care-changing change)
  E. July 2025 parsed from two layouts  (the layout change must not create changes)
  F. no row twice                       (each variant and each lab submission once per copy)

Writes results/checks.json and prints a short report.

Usage: python jobs/06_checks.py
"""
import csv
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from clinvar_watch.config import PARQUET_DIR, PAPER_MONTHLY_CSV, RESULTS_DIR  # noqa: E402
from clinvar_watch.labels import category_sql, side_sql  # noqa: E402
from clinvar_watch.spark import get_spark  # noqa: E402

PAPER = {"total_variants": 3678303, "variants_with_changes": 342057, "label_changes": 697698,
         "care_changing_events": 48989, "care_changing_variants": 25105,
         "july_2025_variants": 3594583, "july_2025_submissions": 5432536}


def main():
    spark = get_spark("clinvar-watch checks")
    for t in ("variant_month", "submission_month", "variant_events", "paper_history", "paper_events"):
        spark.read.parquet(str(PARQUET_DIR / t)).createOrReplaceTempView(t)
    out = {"paper": PAPER, "generated": time.strftime("%Y-%m-%d %H:%M:%S")}
    q = lambda sql: spark.sql(sql).collect()  # noqa: E731

    # Releases in the store, and which of the study's months are complete.
    rel = q("SELECT seq, first(month) AS month, first(in_paper) AS in_paper, count(*) AS n "
            "FROM variant_month GROUP BY seq ORDER BY seq")
    out["releases_in_store"] = len(rel)
    out["releases_in_paper_span"] = sum(1 for r in rel if r["in_paper"])
    last_paper_month = max((r["month"] for r in rel if r["in_paper"]), default=None)
    out["last_paper_month_in_store"] = last_paper_month

    # A. variants per month
    paper_month = {r["month"]: int(r["n_variants"]) for r in csv.DictReader(open(PAPER_MONTHLY_CSV))}
    mine = {}
    for r in rel:
        if r["in_paper"]:
            mine.setdefault(r["month"], []).append(r["n"])
    match = sum(1 for m, ns in mine.items() if paper_month.get(m) in ns)
    out["A_monthly_counts"] = {
        "months_compared": len(mine), "months_equal": match,
        "months_different": sorted(m for m, ns in mine.items() if paper_month.get(m) not in ns),
        "months_in_paper": len(paper_month)}

    # B. row by row, for months that have exactly one file
    b = q("""
        WITH single AS (SELECT month FROM (SELECT DISTINCT seq, month FROM variant_month WHERE in_paper)
                        GROUP BY month HAVING count(*) = 1),
             m AS (SELECT month, variation_id, paper_classification AS classification,
                          paper_category AS category, paper_review_status AS review_status,
                          n_submissions
                   FROM variant_month WHERE in_paper AND month IN (SELECT month FROM single)),
             p AS (SELECT month, variation_id, coalesce(classification, '') AS classification, category,
                          coalesce(review_status, '') AS review_status, n_submissions
                   FROM paper_history WHERE month IN (SELECT month FROM single))
        SELECT count(*) AS rows_compared,
               sum(CASE WHEN m.variation_id IS NULL THEN 1 ELSE 0 END) AS only_in_paper,
               sum(CASE WHEN p.variation_id IS NULL THEN 1 ELSE 0 END) AS only_here,
               sum(CASE WHEN m.classification = p.classification THEN 1 ELSE 0 END) AS same_label,
               sum(CASE WHEN m.category = p.category THEN 1 ELSE 0 END) AS same_category,
               sum(CASE WHEN m.review_status = p.review_status THEN 1 ELSE 0 END) AS same_review_status,
               sum(CASE WHEN m.n_submissions = p.n_submissions THEN 1 ELSE 0 END) AS same_n_submissions
        FROM m FULL OUTER JOIN p ON m.month = p.month AND m.variation_id = p.variation_id
    """)[0].asDict()
    out["B_history_rows"] = b

    # C. label changes, as a multiset of (variant, month, from, to)
    c = q(f"""
        WITH m AS (SELECT variation_id, month, prev_paper_category AS prev_category,
                          paper_category AS category, count(*) AS c
                   FROM variant_events WHERE in_paper AND in_paper_rule GROUP BY 1, 2, 3, 4),
             p AS (SELECT variation_id, month, prev_category, category, count(*) AS c
                   FROM paper_events WHERE month <= '{last_paper_month}' GROUP BY 1, 2, 3, 4)
        SELECT coalesce(sum(m.c), 0) AS events_here, coalesce(sum(p.c), 0) AS events_in_paper,
               coalesce(sum(CASE WHEN m.c = p.c THEN m.c ELSE 0 END), 0) AS identical,
               coalesce(sum(CASE WHEN p.c IS NULL THEN m.c ELSE 0 END), 0) AS only_here,
               coalesce(sum(CASE WHEN m.c IS NULL THEN p.c ELSE 0 END), 0) AS only_in_paper
        FROM m FULL OUTER JOIN p ON m.variation_id = p.variation_id AND m.month = p.month
             AND m.prev_category = p.prev_category AND m.category = p.category
    """)[0].asDict()
    out["C_label_changes"] = c

    # D. headline counts over the study's span
    d = q("""
        SELECT count(DISTINCT variation_id) AS total_variants FROM variant_month WHERE in_paper
    """)[0].asDict()
    d.update(q("""
        SELECT count(*) AS label_changes,
               sum(CASE WHEN paper_tier = 'care_changing' THEN 1 ELSE 0 END) AS care_changing_events,
               count(DISTINCT CASE WHEN paper_tier = 'care_changing' THEN variation_id END)
                   AS care_changing_variants
        FROM variant_events WHERE in_paper AND in_paper_rule
    """)[0].asDict())
    # "ever changed" in the study skips releases where the variant had no label at all
    d.update(q("""
        WITH h AS (SELECT variation_id, seq, paper_category AS category FROM variant_month
                   WHERE in_paper AND classification <> ''),
             l AS (SELECT variation_id, category,
                          lag(category) OVER (PARTITION BY variation_id ORDER BY seq) AS prev
                   FROM h)
        SELECT count(DISTINCT variation_id) AS variants_with_changes
        FROM l WHERE prev IS NOT NULL AND prev <> category
    """)[0].asDict())
    out["D_headline"] = d

    # July 2025 counts
    j = q("""SELECT (SELECT count(*) FROM variant_month WHERE month = '2025-07' AND in_paper) AS variants,
                    (SELECT count(*) FROM submission_month WHERE month = '2025-07' AND in_paper) AS submissions,
                    (SELECT count(*) FROM submission_month WHERE month = '2025-07' AND in_paper
                                                             AND comment_hash IS NOT NULL) AS with_comment,
                    (SELECT count(*) FROM submission_month WHERE month = '2025-07' AND in_paper
                                                             AND classification <> '') AS with_label""")[0].asDict()
    out["july_2025"] = j

    # E. July 2025 in the middle layout against the same month in the newest layout
    cross = PARQUET_DIR / "crosscheck" / "variants"
    if cross.exists() and j["variants"]:
        spark.read.parquet(str(cross)).createOrReplaceTempView("cross_raw")
        spark.sql(f"""SELECT variation_id, classification,
                             CASE WHEN class_source IN ('somatic', 'oncogenicity') THEN 'Other'
                                  ELSE {category_sql('classification')} END AS category
                      FROM (SELECT *, row_number() OVER (PARTITION BY variation_id ORDER BY rec_idx DESC) AS rn
                            FROM cross_raw) WHERE rn = 1""").createOrReplaceTempView("cross_cat")
        e = q(f"""
            WITH o AS (SELECT variation_id, category, side FROM variant_month
                       WHERE month = '2025-07' AND in_paper),
                 n AS (SELECT variation_id, category, {side_sql('category')} AS side FROM cross_cat)
            SELECT count(*) AS variants_compared,
                   sum(CASE WHEN o.variation_id IS NULL THEN 1 ELSE 0 END) AS only_newest_layout,
                   sum(CASE WHEN n.variation_id IS NULL THEN 1 ELSE 0 END) AS only_middle_layout,
                   sum(CASE WHEN o.category = n.category THEN 1 ELSE 0 END) AS same_category,
                   sum(CASE WHEN o.category <> n.category THEN 1 ELSE 0 END) AS different_category,
                   sum(CASE WHEN o.side IN ('path', 'not_path') AND n.side IN ('path', 'not_path')
                             AND o.side <> n.side THEN 1 ELSE 0 END) AS opposite_side
            FROM o FULL OUTER JOIN n USING (variation_id)
        """)[0].asDict()
        e["top_differences"] = [r.asDict() for r in q("""
            SELECT o.category AS middle_layout, n.category AS newest_layout, count(*) AS n
            FROM (SELECT variation_id, category FROM variant_month WHERE month = '2025-07' AND in_paper) o
                 JOIN cross_cat n USING (variation_id)
            WHERE o.category <> n.category GROUP BY 1, 2 ORDER BY n DESC LIMIT 12""")]
        out["E_two_layouts_july_2025"] = e

    # F. No row twice. A history table must hold each variant, and each lab submission, once
    # per copy. (A sync program once put files of an older write back into a table folder,
    # which doubled the rows of the early years without any error; this check stops that.)
    import re
    f = {}
    for t, key in (("variant_month", "variation_id"), ("submission_month", "scv")):
        r = q(f"SELECT count(*) AS n, count(DISTINCT seq, {key}) AS d FROM {t}")[0]
        writes = {}
        for part in (PARQUET_DIR / t).glob("seq=*/part-*.parquet"):
            m = re.match(r"part-\d+-([0-9a-f-]{36})", part.name)
            writes.setdefault(part.parent.name, set()).add(m.group(1) if m else part.name)
        f[t] = {"rows": r["n"], "distinct_keys": r["d"], "duplicate_rows": r["n"] - r["d"],
                "folders_with_files_of_two_writes": sum(1 for v in writes.values() if len(v) > 1)}
    out["F_no_row_twice"] = f

    (RESULTS_DIR / "checks.json").write_text(json.dumps(out, indent=1, default=str))
    print(json.dumps(out, indent=1, default=str))
    spark.stop()
    bad = {t: v for t, v in f.items() if v["duplicate_rows"] or v["folders_with_files_of_two_writes"]}
    if bad:
        sys.exit(f"duplicate rows in the history tables: {bad}")


if __name__ == "__main__":
    main()
