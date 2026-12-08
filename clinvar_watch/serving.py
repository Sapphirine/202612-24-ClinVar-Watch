"""Fast lookups on the serving tables (see jobs/14_serving.py). Uses pyarrow only.

The dashboard's small web server and the export job both call these functions, so a
variant looks the same whether it was written to a file ahead of time or fetched live.
"""
import functools
import json
import os
import re

import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from .config import PARQUET_DIR

SERVING = PARQUET_DIR / "serving"
INDEX_COLUMNS = ["variation_id", "gene", "name", "variant_type", "consequence", "classification",
                 "category", "side", "review_status", "first_month", "n_scv", "n_labs", "n_path",
                 "n_vus", "n_benign", "n_other", "newest_evaluation", "labs_on_both_sides",
                 "score", "rank", "prev_rank", "prev_score"]


_WATCHED = ("serving", "evidence", "watch_reasons")
_stamp = None


def _newest_change(path, depth=2):
    """The latest change time of a folder, of what it holds, and of what its sub-folders hold.
    A folder's own time does not move when a file inside it is written again under the same name,
    so the files have to be looked at too."""
    try:
        newest = os.stat(path).st_mtime_ns
        if depth:
            with os.scandir(path) as entries:
                for e in entries:
                    if e.is_dir(follow_symlinks=False):
                        newest = max(newest, _newest_change(e.path, depth - 1))
                    else:
                        newest = max(newest, e.stat().st_mtime_ns)
        return newest
    except FileNotFoundError:
        return 0


def refresh_if_changed(force=False):
    """The schedule rebuilds the tables while the dashboard's server keeps running. This
    forgets the opened tables when they have changed, so the next request reads the new
    ones. Costs a few hundred file-system calls, well under a millisecond."""
    global _stamp
    now = tuple(_newest_change(PARQUET_DIR / n) for n in _WATCHED)
    if force or now != _stamp:
        for cached in (_dataset, releases, _reasons, _evidence):
            cached.cache_clear()
        _stamp = now
        return True
    return False


@functools.lru_cache(maxsize=None)
def _dataset(name):
    return ds.dataset(str(SERVING / name), format="parquet")


@functools.lru_cache(maxsize=1)
def releases():
    rows = _dataset("releases").to_table().to_pylist()
    rows.sort(key=lambda r: r["seq"])
    meta = {}
    for p in (PARQUET_DIR / "raw" / "meta").glob("seq=*.json"):
        m = json.loads(p.read_text())
        meta[m["seq"]] = m
    for r in rows:
        r["release_date"] = (meta.get(r["seq"]) or {}).get("release_date")
        r["file"] = (meta.get(r["seq"]) or {}).get("file")
    return rows


@functools.lru_cache(maxsize=1)
def _reasons():
    last = releases()[-1]["seq"]
    path = PARQUET_DIR / "watch_reasons" / f"seq={last:03d}" / "reasons.parquet"
    if not path.exists():
        return {}
    return {r["variation_id"]: json.loads(r["reasons"]) for r in pq.read_table(str(path)).to_pylist()}


@functools.lru_cache(maxsize=1)
def _evidence():
    path = PARQUET_DIR / "evidence"
    if not path.exists():
        return {}
    by_variant = {}
    cols = ["variation_id", "scv", "seq", "month", "submitter", "prev_classification", "classification",
            "direction", "reason", "quote"]
    for r in ds.dataset(str(path)).to_table(columns=cols).to_pylist():
        by_variant.setdefault(r["variation_id"], []).append(r)
    return by_variant


def n_scored():
    return _dataset("variant_index").count_rows(filter=pc.field("score").is_valid())


def _index_rows(filter_, limit=None, columns=INDEX_COLUMNS):
    table = _dataset("variant_index").to_table(columns=columns, filter=filter_)
    rows = table.to_pylist()
    rows.sort(key=lambda r: (r["rank"] is None, r["rank"] or 0, r["variation_id"]))
    return rows[:limit] if limit else rows


def variant_detail(variation_id):
    """Everything the dashboard shows for one variant, or None if it is not in the newest release."""
    vid = int(variation_id)
    f = pc.field("variation_id") == vid
    idx = _dataset("variant_index").to_table(columns=INDEX_COLUMNS, filter=f).to_pylist()
    combined = _dataset("variant_runs").to_table(filter=f).to_pylist()
    if not idx and not combined:
        return None
    combined.sort(key=lambda r: r["start_seq"])
    labs = {}
    for r in _dataset("submission_runs").to_table(filter=f).to_pylist():
        lab = labs.setdefault(r["scv"], {"scv": r["scv"], "submitter": r["submitter"], "runs": []})
        lab["submitter"] = r["submitter"] or lab["submitter"]
        lab["runs"].append({k: r[k] for k in ("start_seq", "end_seq", "start_month", "end_month",
                                               "category", "classification", "review_status",
                                               "date_last_evaluated", "has_comment")})
    for lab in labs.values():
        lab["runs"].sort(key=lambda x: x["start_seq"])
    lab_list = sorted(labs.values(), key=lambda l: (l["runs"][0]["start_seq"], l["scv"]))
    head = idx[0] if idx else {"variation_id": vid}
    return {**head, "in_newest_release": bool(idx), "reasons": _reasons().get(vid, []),
            "combined": [{k: r[k] for k in ("start_seq", "end_seq", "start_month", "end_month", "category",
                                            "classification", "review_status", "n_submissions")}
                         for r in combined],
            "labs": lab_list, "evidence": sorted(_evidence().get(vid, []), key=lambda r: r["seq"])}


def watchlist(limit=200, gene=None):
    f = pc.field("rank").is_valid()
    if gene:
        f = f & (pc.field("gene") == gene)
    else:
        f = f & (pc.field("rank") <= limit)
    rows = _index_rows(f, limit)
    reasons = _reasons()
    for r in rows:
        r["reasons"] = reasons.get(r["variation_id"], [])
    return rows


def search(q, limit=40):
    """Find variants by Variation ID, VCV accession, gene symbol, or part of the name.
    Rows come with the reasons behind their score where those are kept (the 5,000 highest)."""
    q = (q or "").strip()
    if not q:
        return []
    m = re.fullmatch(r"(?:VCV0*)?(\d+)(?:\.\d+)?", q, flags=re.I)
    if m:
        rows = _index_rows(pc.field("variation_id") == int(m.group(1)), limit)
    else:
        rows = _index_rows(pc.field("gene") == q.upper(), limit)
        if not rows and len(q) >= 4:
            rows = _index_rows(pc.match_substring(pc.field("name"), q, ignore_case=True), limit)
    reasons = _reasons()
    for r in rows:
        r["reasons"] = reasons.get(r["variation_id"], [])
    return rows


def airflow_runs(limit=12):
    """The scheduled runs, newest first, read from Airflow's own database (SQLite file in
    the data folder). For each run: when it started, how long it took, its longest steps,
    and which copy it loaded (from results/run_reports.jsonl, written by the last step)."""
    import json
    import sqlite3
    from datetime import datetime, timezone

    from .config import DATA_ROOT, RESULTS_DIR

    def utc(text):                       # Airflow stores its times in UTC, without saying so
        t = datetime.fromisoformat(text)
        return t if t.tzinfo else t.replace(tzinfo=timezone.utc)
    db = DATA_ROOT / "airflow" / "airflow.db"
    if not db.exists():
        return []
    loaded = {}
    rep = RESULTS_DIR / "run_reports.jsonl"
    if rep.exists():
        for line in open(rep):
            r = json.loads(line)
            if r.get("run_id"):
                loaded[r["run_id"]] = r
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=5)
    try:
        runs = con.execute(
            "SELECT run_id, state, start_date, end_date, run_type FROM dag_run "
            "WHERE dag_id = 'clinvar_watch' AND start_date IS NOT NULL "
            "ORDER BY start_date DESC LIMIT ?", (limit,)).fetchall()
        out = []
        for run_id, state, start, end, run_type in runs:
            timed = con.execute(
                "SELECT task_id, state, duration, start_date, end_date FROM task_instance "
                "WHERE dag_id = 'clinvar_watch' AND run_id = ?", (run_id,)).fetchall()
            tasks = [(t, s_, d) for t, s_, d, _, _ in timed]
            st = {t: s_ for t, s_, _ in tasks}
            done = sorted(((d or 0, t) for t, s_, d in tasks if s_ == "success" and d), reverse=True)
            t0 = utc(start)
            steps = sorted(
                ({"step": t, "state": s_,
                  "start_min": round((utc(a_) - t0).total_seconds() / 60, 2),
                  "minutes": round(((utc(b_) if b_ else datetime.now(timezone.utc))
                                    - utc(a_)).total_seconds() / 60, 2)}
                 for t, s_, d, a_, b_ in timed if a_ and s_ in ("success", "running", "failed")),
                key=lambda x: x["start_min"])
            t1 = utc(end) if end else None
            minutes = round(((t1 or datetime.now(timezone.utc)) - t0).total_seconds() / 60, 1)
            if state == "running":
                now = [t for t, s_ in st.items() if s_ == "running"]
                result = "running" + (f": {now[0]}" if now else "")
            elif state == "success" and st.get("download") == "skipped":
                result = "no new copy at NCBI"
            elif state == "success":
                result = "finished"
            else:
                bad = [t for t, s_ in st.items() if s_ in ("failed", "upstream_failed")]
                result = "failed" + (f": {bad[0]}" if bad else "")
            r = loaded.get(run_id, {})
            out.append({"run_id": run_id, "kind": "scheduled" if run_type == "scheduled" else "started by hand",
                        "start": t0.astimezone().strftime("%Y-%m-%d %H:%M"), "minutes": minutes,
                        "release": (f"{r['month']} (stamped {r['release_date']})" if r else ""),
                        "longest": ", ".join(f"{t} {d / 60:.0f} min" for d, t in done[:3] if d >= 30),
                        "state": result, "steps": steps})
        return out
    finally:
        con.close()
