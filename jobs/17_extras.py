"""A few measured facts for the slides and the report that no other job records.

  lookup_ms       median time to read the full history of one variant from the serving
                  tables (500 variants drawn at random, the way the dashboard reads them)
  label_strings   how many different spellings of the label the store holds
  newest_file_gb  size of the newest release file
  earlier_crossers  how many hits of the watch list are records that had flipped sides before
  test_year_groups  how often variants of the test cut-off crossed, by what the labs reported
  cutoff_outcomes   per cut-off of the feature table: variants on a side, and how many of them
                    crossed the line in the next 12 months (none yet for the newest cut-offs)

Writes results/deck_extra.json.

Usage: python jobs/17_extras.py                   every fact (several minutes)
       python jobs/17_extras.py --cutoffs-only    only cutoff_outcomes; the rest is kept as it is
"""
import argparse
import json
import random
import statistics
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from clinvar_watch import serving  # noqa: E402
from clinvar_watch.config import PARQUET_DIR, RESULTS_DIR  # noqa: E402
from clinvar_watch.plan import load_plan  # noqa: E402


def cutoff_outcomes():
    """Per cut-off: the variants the models learn from or are tested on, and how many crossed."""
    import pyarrow.dataset as ds
    t = ds.dataset(str(PARQUET_DIR / "features"), partitioning="hive").to_table(
        columns=["cutoff_month", "label"]).to_pandas()
    rows = []
    for month, g in t.groupby("cutoff_month", sort=True):
        known = bool(g.label.notna().any())
        rows.append({"month": month, "variants": int(len(g)),
                     "crossed": int(g.label.sum()) if known else None})
    return rows


def main():
    import pyarrow.dataset as ds
    ap = argparse.ArgumentParser()
    ap.add_argument("--cutoffs-only", action="store_true",
                    help="refresh only the count of crossings per cut-off")
    a = ap.parse_args()
    out_file = RESULTS_DIR / "deck_extra.json"
    out = json.loads(out_file.read_text()) if out_file.exists() else {}

    out["cutoff_outcomes"] = cutoff_outcomes()
    if a.cutoffs_only:
        out_file.write_text(json.dumps(out, indent=1))
        print(json.dumps(out["cutoff_outcomes"]))
        return

    ids = ds.dataset(str(PARQUET_DIR / "serving" / "variant_index")).to_table(columns=["variation_id"])
    ids = ids["variation_id"].to_pylist()
    sample = random.Random(6893).sample(ids, 500)
    serving.variant_detail(sample[0])                      # first call opens the files
    times = []
    for v in sample:
        t0 = time.perf_counter()
        serving.variant_detail(v)
        times.append((time.perf_counter() - t0) * 1000)
    times.sort()
    out["lookup_ms"] = round(statistics.median(times), 1)
    out["lookup_ms_p95"] = round(times[int(len(times) * 0.95)], 1)
    out["lookup_variants_in_index"] = len(ids)

    labels = set()
    for table, col in (("variant_month", "classification"), ("submission_month", "classification")):
        d = ds.dataset(str(PARQUET_DIR / table), partitioning="hive")
        for batch in d.to_batches(columns=[col], batch_size=1_000_000):
            labels.update(batch.column(0).dictionary_encode().dictionary.to_pylist())
    labels.discard(None)
    out["label_strings"] = len(labels)

    # Variants with labs on both sides of the line today: how many does ClinVar label "conflicting"
    # (on neither side), and how many still carry a label on one side?
    import pyarrow.compute as pc
    both = ds.dataset(str(PARQUET_DIR / "serving" / "variant_index")).to_table(
        columns=["side", "category"], filter=pc.field("labs_on_both_sides") == True).to_pylist()  # noqa: E712
    out["labs_on_both_sides"] = {"variants": len(both),
                                 "labelled_conflicting": sum(1 for x in both if x["category"] == "Conflicting"),
                                 "label_on_one_side": sum(1 for x in both if x["side"] in ("path", "not_path"))}

    # Does the test result rest on records that had already flipped sides before the cut-off?
    report = json.loads((RESULTS_DIR / "model_report.json").read_text()) if (RESULTS_DIR / "model_report.json").exists() else {}
    pred = PARQUET_DIR / "test_predictions" / "xgb_all.parquet"
    if report.get("split") and pred.exists():
        import pyarrow.compute as pc
        import pyarrow.parquet as pq
        f = ds.dataset(str(PARQUET_DIR / "features"), partitioning="hive").to_table(
            columns=["variation_id", "past_crossings", "sub_crossings_ever", "n_sub_benign", "n_sub_opposite"],
            filter=pc.field("cutoff_month") == report["split"]["test"][0]).to_pandas()
        t = f.merge(pq.read_table(str(pred)).to_pandas(), on="variation_id")
        before = (t.past_crossings.fillna(0) >= 1) | (t.sub_crossings_ever.fillna(0) >= 1)
        top = t["rank"] <= 10000
        hit = t.label == 1
        out["earlier_crossers"] = {
            "what": "variants whose combined label or a lab's label had crossed the line before the test cut-off",
            "variants": int(before.sum()), "crossed_in_test_year": int((before & hit).sum()),
            "hits_top_10000": int((top & hit).sum()),
            "hits_top_10000_never_crossed_before": int((top & hit & ~before).sum()),
            "all_crossings_never_crossed_before": int((hit & ~before).sum())}
        # How often variants of the test cut-off crossed, by what the labs reported at the cut-off.
        def group(mask):
            return {"variants": int(mask.sum()), "crossed": int((mask & hit).sum())}
        out["test_year_groups"] = {
            "all": group(t.label >= 0),
            "a_lab_says_harmless": group(t.n_sub_benign.fillna(0) > 0),
            "a_lab_on_the_other_side": group(t.n_sub_opposite.fillna(0) > 0),
            "a_lab_changed_side_before": group(t.sub_crossings_ever.fillna(0) > 0)}

    plan = load_plan()
    newest = max(plan, key=lambda r: r.seq)
    out["newest_file_gb"] = round(newest.bytes / 1e9, 2)
    out["newest_file"] = newest.name
    out_file.write_text(json.dumps(out, indent=1))
    print(json.dumps(out))


if __name__ == "__main__":
    main()
