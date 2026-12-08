"""Step 4d. Compare the model's reasons with the labels a person made by hand.

Reads labeling/hand_labels.csv (downloaded from labeling/label_sheet.html) and the
model's answers, and writes results/evidence_agreement.json: how often they agree,
Cohen's kappa (agreement beyond what chance alone would give; 1 = perfect, 0 = chance),
and the table of hand label against model label.

Usage: python jobs/13_agreement.py
"""
import csv
import json
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from clinvar_watch.config import PARQUET_DIR, PROJECT_ROOT, RESULTS_DIR  # noqa: E402
from clinvar_watch.evidence import REASONS  # noqa: E402


def main():
    hand_file = PROJECT_ROOT / "labeling" / "hand_labels.csv"
    if not hand_file.exists():
        sys.exit(f"{hand_file} not found: label the changes in labeling/label_sheet.html first")
    hand = {r["event_id"]: r["reason"] for r in csv.DictReader(open(hand_file)) if r.get("reason") in REASONS}
    model = {}
    with open(PARQUET_DIR / "evidence_tags.jsonl") as f:
        for line in f:
            rec = json.loads(line)
            if "reason" in rec:
                model[rec["event_id"]] = rec["reason"]
    pairs = [(hand[k], model[k]) for k in hand if k in model]
    n = len(pairs)
    if not n:
        sys.exit("no labelled change has a model answer")
    agree = sum(1 for h, m in pairs if h == m)
    ph, pm = Counter(h for h, _ in pairs), Counter(m for _, m in pairs)
    expected = sum(ph[k] * pm[k] for k in REASONS) / (n * n)
    kappa = (agree / n - expected) / (1 - expected) if expected < 1 else 1.0
    table = {h: {m: 0 for m in REASONS} for h in REASONS}
    for h, m in pairs:
        table[h][m] += 1
    out = {"n": n, "agree": agree, "accuracy": round(agree / n, 4), "kappa": round(kappa, 4),
           "expected_by_chance": round(expected, 4), "hand_counts": dict(ph), "model_counts": dict(pm),
           "table_hand_rows_model_columns": table, "labelled_by": "hand (project author)"}
    (RESULTS_DIR / "evidence_agreement.json").write_text(json.dumps(out, indent=1))
    print(json.dumps({k: out[k] for k in ("n", "agree", "accuracy", "kappa")}))


if __name__ == "__main__":
    main()
