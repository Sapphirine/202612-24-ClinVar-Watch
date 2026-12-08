"""Write the small files the dashboard reads (dashboard/data/*.json).

Spark does the aggregations over the big tables; everything written here is small
(kilobytes to a few megabytes), so the dashboard is a set of static files that any web
server can serve. Variants outside the pre-written set are fetched live from the
serving tables by dashboard/serve.py.

Usage: python jobs/15_export.py [--details 300]
"""
import argparse
import json
import os
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from clinvar_watch import serving  # noqa: E402
from clinvar_watch.config import DASHBOARD_DATA_DIR, PARQUET_DIR, RESULTS_DIR  # noqa: E402
from clinvar_watch.evidence import REASONS  # noqa: E402
from clinvar_watch.spark import get_spark  # noqa: E402

TOP_LABS = 12


def dump(name, obj):
    DASHBOARD_DATA_DIR.mkdir(parents=True, exist_ok=True)
    path = DASHBOARD_DATA_DIR / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, separators=(",", ":"), default=str))
    return path.stat().st_size


def read_json(path, default=None):
    return json.loads(path.read_text()) if path.exists() else default


def build_evidence_table():
    """Join the candidates with the model's answers into PARQUET/evidence. Returns the rows."""
    import pyarrow as pa
    import pyarrow.dataset as ds
    import pyarrow.parquet as pq
    cand_path, tag_path = PARQUET_DIR / "evidence_candidates", PARQUET_DIR / "evidence_tags.jsonl"
    if not cand_path.exists() or not tag_path.exists():
        return [], 0, {}
    tags = {}
    with open(tag_path) as f:
        for line in f:
            rec = json.loads(line)
            if "reason" in rec:
                tags[rec["event_id"]] = rec
    cols = ["event_id", "scv", "variation_id", "seq", "month", "prev_month", "submitter", "gene",
            "variant_name", "prev_classification", "classification", "prev_category", "category",
            "direction", "comment", "prev_comment"]
    cands = ds.dataset(str(cand_path)).to_table(columns=cols).to_pylist()
    rows = []
    for c in cands:
        t = tags.get(c["event_id"])
        if t:
            rows.append({**c, "reason": t["reason"], "quote": t["quote"], "model": t.get("model")})
    if rows:
        out = PARQUET_DIR / "evidence"
        out.mkdir(exist_ok=True)
        # Written under a name that readers skip (it starts with "_"), then swapped in: the dashboard's
        # server, which keeps running, never reads half a file.
        tmp = out / "_evidence.parquet.writing"
        pq.write_table(pa.Table.from_pylist(rows), str(tmp))
        os.replace(tmp, out / "evidence.parquet")
    return rows, len(cands), dict(Counter(c["month"] for c in cands))


def table_sizes():
    """Rows and size on disk of every table in the store (row counts come from the Parquet
    footers, so this takes seconds)."""
    import pyarrow.dataset as ds
    out = {}
    for name in ("variant_month", "submission_month", "variant_events", "submission_events", "features",
                 "serving/variant_runs", "serving/submission_runs", "serving/variant_index"):
        path = PARQUET_DIR / name
        if not path.exists():
            continue
        files = [f for f in path.rglob("*.parquet")]
        out[name] = {"rows": ds.dataset(str(path), partitioning="hive").count_rows(),
                     "gb": round(sum(f.stat().st_size for f in files) / 1e9, 2), "files": len(files)}
    raw = PARQUET_DIR / "raw"
    for name in ("submissions", "variants", "comments"):
        files = [f for f in (raw / name).rglob("*.parquet")]
        out[f"raw/{name}"] = {"gb": round(sum(f.stat().st_size for f in files) / 1e9, 2), "files": len(files)}
    out["all_parquet_gb"] = round(sum(f.stat().st_size for f in PARQUET_DIR.rglob("*.parquet")) / 1e9, 1)
    (RESULTS_DIR / "table_sizes.json").write_text(json.dumps(out, indent=1))
    return out


def serving_runs():
    try:
        from clinvar_watch import serving
        return serving.airflow_runs()
    except Exception as e:  # noqa: BLE001
        print("scheduled runs not read:", e)
        return []


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--details", type=int, default=300, help="variants to write ahead of time")
    a = ap.parse_args()
    t0 = time.time()
    sizes = {}

    evidence_rows, n_candidates, candidate_months = build_evidence_table()

    spark = get_spark("clinvar-watch export", shuffle_partitions=64)
    for t in ("variant_month", "submission_month", "variant_events", "submission_events"):
        spark.read.parquet(str(PARQUET_DIR / t)).createOrReplaceTempView(t)
    spark.read.parquet(str(PARQUET_DIR / "serving" / "variant_index")).createOrReplaceTempView("variant_index")
    q = lambda sql: [r.asDict() for r in spark.sql(sql).collect()]  # noqa: E731

    rel = serving.releases()
    last, prev = rel[-1], rel[-2]
    last_seq = last["seq"]

    # ---- releases over time -------------------------------------------------------------
    sizes["releases.json"] = dump("releases.json", [
        {k: r[k] for k in ("seq", "month", "layout", "release_date", "n_variants", "n_path", "n_vus",
                           "n_benign", "n_conflicting", "n_submissions", "n_submitters", "n_with_comment",
                           "variant_label_changes", "variant_care_changing", "variant_crossings",
                           "submissions_new", "submissions_changed", "submissions_removed",
                           "submission_crossings", "variant_to_path", "variant_from_path",
                           "submission_to_path", "submission_from_path", "layout_change")} for r in rel])

    # ---- what the newest release changed -------------------------------------------------
    crossings = q(f"""
        SELECT e.variation_id, i.gene, i.name, e.prev_classification, e.classification,
               e.prev_category, e.category, e.prev_month, e.month, i.n_labs, i.n_path, i.n_vus,
               i.n_benign, i.prev_rank, i.prev_score, i.rank, i.score
        FROM variant_events e LEFT JOIN variant_index i USING (variation_id)
        WHERE e.seq = {last_seq} AND e.changed AND e.crosses_line
        ORDER BY i.prev_rank IS NULL, i.prev_rank
    """)
    by_tier = q(f"""SELECT tier, count(*) AS n FROM variant_events
                    WHERE seq = {last_seq} AND changed GROUP BY tier""")
    lab_moves = q(f"""SELECT prev_category, category, count(*) AS n FROM submission_events
                      WHERE seq = {last_seq} AND event = 'label_changed' AND crosses_line
                      GROUP BY 1, 2 ORDER BY n DESC""")
    # Was the watch list of the release before pointing at the variants that crossed now?
    scored_prev = q("SELECT count(*) AS n FROM variant_index WHERE prev_rank IS NOT NULL")[0]["n"]
    ranks = sorted(c["prev_rank"] for c in crossings if c["prev_rank"] is not None)
    lookback = {"scored_in_release_before": scored_prev, "crossed_now": len(crossings),
                "crossed_and_were_scored": len(ranks)}
    for k in (1000, 10000, 100000):
        hits = sum(1 for r in ranks if r <= k)
        lookback[f"in_top_{k}"] = hits
        lookback[f"expected_by_chance_top_{k}"] = round(len(ranks) * k / scored_prev, 2) if scored_prev else None
    sizes["latest.json"] = dump("latest.json", {
        "release": {k: last[k] for k in ("seq", "month", "release_date", "file", "n_variants",
                                         "n_submissions", "n_submitters", "variant_label_changes",
                                         "variant_care_changing", "variant_crossings", "submissions_new",
                                         "submissions_changed", "submissions_removed",
                                         "submission_crossings")},
        "previous": {k: prev[k] for k in ("seq", "month", "release_date", "n_variants", "n_submissions")},
        "label_changes_by_tier": {r["tier"]: r["n"] for r in by_tier},
        "lab_moves_across_line": lab_moves, "crossings": crossings, "lookback": lookback})

    # ---- where labs disagree --------------------------------------------------------------
    over_time = q("""
        WITH v AS (
            SELECT seq, variation_id,
                   max(CASE WHEN side = 'path' THEN 1 ELSE 0 END) AS p,
                   max(CASE WHEN category = 'VUS' THEN 1 ELSE 0 END) AS u,
                   max(CASE WHEN category IN ('LB', 'B', 'B/LB') THEN 1 ELSE 0 END) AS b,
                   count(DISTINCT submitter_id) AS labs
            FROM submission_month
            WHERE substr(month, 6, 2) IN ('01', '04', '07', '10') OR seq = (SELECT max(seq) FROM submission_month)
            GROUP BY seq, variation_id
        )
        SELECT seq, sum(CASE WHEN labs >= 2 THEN 1 ELSE 0 END) AS with_two_or_more_labs,
               sum(CASE WHEN p = 1 AND (u = 1 OR b = 1) THEN 1 ELSE 0 END) AS both_sides,
               sum(CASE WHEN p = 1 AND b = 1 THEN 1 ELSE 0 END) AS path_vs_benign,
               sum(CASE WHEN p = 1 AND u = 1 AND b = 0 THEN 1 ELSE 0 END) AS path_vs_vus_only
        FROM v GROUP BY seq ORDER BY seq
    """)
    month_of = {r["seq"]: r["month"] for r in rel}
    for r in over_time:
        r["month"] = month_of[r["seq"]]
    genes = q("""
        SELECT gene, count(*) AS variants, sum(CASE WHEN labs_on_both_sides THEN 1 ELSE 0 END) AS both_sides,
               sum(CASE WHEN n_path > 0 AND n_benign > 0 THEN 1 ELSE 0 END) AS path_vs_benign
        FROM variant_index WHERE gene IS NOT NULL GROUP BY gene
        HAVING both_sides >= 5 ORDER BY both_sides DESC LIMIT 25
    """)
    spark.sql(f"""
        SELECT variation_id, submitter_id, max(submitter) AS submitter,
               max(CASE WHEN side = 'path' THEN 1 ELSE 0 END) AS p,
               max(CASE WHEN side = 'not_path' THEN 1 ELSE 0 END) AS n
        FROM submission_month WHERE seq = {last_seq} AND side IN ('path', 'not_path')
              AND submitter_id IS NOT NULL
        GROUP BY variation_id, submitter_id
    """).createOrReplaceTempView("lab_variant")
    top_labs = q(f"""SELECT submitter_id, max(submitter) AS submitter, count(*) AS variants
                     FROM lab_variant GROUP BY submitter_id ORDER BY variants DESC LIMIT {TOP_LABS}""")
    ids = ", ".join(str(r["submitter_id"]) for r in top_labs) or "-1"
    pairs = q(f"""
        SELECT a.submitter_id AS lab_a, b.submitter_id AS lab_b, count(*) AS shared,
               sum(CASE WHEN (a.p = 1 AND a.n = 0 AND b.n = 1 AND b.p = 0)
                          OR (a.n = 1 AND a.p = 0 AND b.p = 1 AND b.n = 0) THEN 1 ELSE 0 END) AS opposite
        FROM lab_variant a JOIN lab_variant b
          ON a.variation_id = b.variation_id AND a.submitter_id < b.submitter_id
        WHERE a.submitter_id IN ({ids}) AND b.submitter_id IN ({ids})
        GROUP BY 1, 2
    """)
    now = q("""SELECT count(*) AS variants, sum(CASE WHEN n_labs >= 2 THEN 1 ELSE 0 END) AS with_two_or_more_labs,
                      sum(CASE WHEN labs_on_both_sides THEN 1 ELSE 0 END) AS both_sides,
                      sum(CASE WHEN n_path > 0 AND n_benign > 0 THEN 1 ELSE 0 END) AS path_vs_benign
               FROM variant_index""")[0]
    examples = q("""
        SELECT variation_id, gene, name, classification, category, n_labs, n_path, n_vus, n_benign, rank, score
        FROM variant_index WHERE n_path > 0 AND n_benign > 0
        ORDER BY least(n_path, n_benign) DESC, n_labs DESC LIMIT 60
    """)
    sizes["disagreement.json"] = dump("disagreement.json", {
        "now": now, "over_time": over_time, "genes": genes, "labs": top_labs, "pairs": pairs,
        "examples": examples})
    spark.stop()

    # ---- watch list -----------------------------------------------------------------------
    watch = serving.watchlist(500)
    sizes["watchlist.json"] = dump("watchlist.json", {
        "release": last["month"], "release_date": last["release_date"], "scored": serving.n_scored(),
        "rows": watch})

    # ---- evidence behind the lab changes ----------------------------------------------------
    agreement = read_json(RESULTS_DIR / "evidence_agreement.json")
    ev = {"candidates": n_candidates, "tagged": len(evidence_rows), "reasons": REASONS,
          "agreement": agreement, "model": evidence_rows[0]["model"] if evidence_rows else None}
    if evidence_rows:
        ev["by_reason"] = dict(Counter(r["reason"] for r in evidence_rows))
        by_dir, by_year, by_lab = defaultdict(Counter), defaultdict(Counter), defaultdict(Counter)
        for r in evidence_rows:
            by_dir[r["direction"]][r["reason"]] += 1
            by_year[r["month"][:4]][r["reason"]] += 1
            by_lab[r["submitter"]][r["reason"]] += 1
        ev["by_direction"] = {k: dict(v) for k, v in by_dir.items()}
        ev["by_year"] = {k: dict(v) for k, v in sorted(by_year.items())}
        top = sorted(by_lab.items(), key=lambda kv: -sum(kv[1].values()))[:10]
        ev["by_lab"] = [{"submitter": k, "total": sum(v.values()), "reasons": dict(v)} for k, v in top]
        newest = sorted(evidence_rows, key=lambda r: (-r["seq"], r["event_id"]))
        ev["examples"] = [{k: r[k] for k in ("variation_id", "gene", "variant_name", "submitter", "month",
                                             "prev_classification", "classification", "direction",
                                             "reason", "quote")}
                          for r in newest if r["reason"] != "not_stated"][:400]
        ev["first_month"] = min(r["month"] for r in evidence_rows)
        ev["last_month"] = max(r["month"] for r in evidence_rows)
        # Which part of the history has been read: per monthly copy, the lab moves with a
        # note and how many of them have an answer.
        read = Counter(r["month"] for r in evidence_rows)
        ev["coverage"] = [{"month": m, "candidates": n, "tagged": read.get(m, 0)}
                          for m, n in sorted(candidate_months.items())]
    sizes["evidence.json"] = dump("evidence.json", ev)

    # ---- model, checks, pipeline -------------------------------------------------------------
    sizes["model.json"] = dump("model.json", read_json(RESULTS_DIR / "model_report.json", {}))
    metas = read_json(RESULTS_DIR / "parse_meta.json", [])
    by_layout = defaultdict(lambda: {"files": 0, "compressed_gb": 0.0, "submission_rows": 0,
                                     "variant_rows": 0, "core_hours": 0.0})
    for m in metas:
        b = by_layout[m["layout"]]
        b["files"] += 1
        b["compressed_gb"] += m["bytes"] / 1e9
        b["submission_rows"] += m["submission_rows"]
        b["variant_rows"] += m["variant_rows"]
        b["core_hours"] += m["seconds"] / 3600
    runs = [json.loads(line) for line in open(RESULTS_DIR / "parse_runs.jsonl")] \
        if (RESULTS_DIR / "parse_runs.jsonl").exists() else []
    sizes["pipeline.json"] = dump("pipeline.json", {
        "generated": time.strftime("%Y-%m-%d %H:%M"),
        "parse": {"by_layout": by_layout, "files": len(metas),
                  "compressed_gb": round(sum(m["bytes"] for m in metas) / 1e9, 1),
                  "submission_rows": sum(m["submission_rows"] for m in metas),
                  "variant_rows": sum(m["variant_rows"] for m in metas),
                  "core_hours": round(sum(m["seconds"] for m in metas) / 3600, 2),
                  "wall_minutes": round(sum(r["wall_minutes"] for r in runs), 1), "runs": runs},
        "checks": read_json(RESULTS_DIR / "checks.json", {}),
        "tables": table_sizes(),
        "airflow_runs": serving_runs()})

    # ---- variants written ahead of time --------------------------------------------------------
    wanted = [r["variation_id"] for r in watch[:a.details]]
    wanted += [c["variation_id"] for c in crossings[:200]]
    wanted += [e["variation_id"] for e in examples[:40]]
    written = 0
    for vid in dict.fromkeys(wanted):
        d = serving.variant_detail(vid)
        if d:
            dump(f"variants/{vid}.json", d)
            written += 1
    sizes["variants/"] = written
    dump("manifest.json", {"generated": time.strftime("%Y-%m-%d %H:%M:%S"), "newest_release": last["month"],
                           "newest_release_date": last["release_date"], "releases": len(rel),
                           "files": sizes})
    print(f"dashboard data written in {time.time() - t0:.0f}s: {sizes}")


if __name__ == "__main__":
    main()
