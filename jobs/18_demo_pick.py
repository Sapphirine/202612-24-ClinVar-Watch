"""Pick the variant to open in the live demo, and write the sentence that describes it.

The demo types a gene into the watch list and opens one of the first rows. This job picks
the gene and the row ahead of time, by rule and not by hand, so the script's sentence
about the variant comes from the data:

  * the gene is the first of a list of well-known genes that has a fitting row
  * the row is among the first eight shown for that gene (its highest scores)
  * labs report the variant on both sides of the care-changing line
  * it has between 3 and 24 lab submissions, so the timeline fits on one screen
  * a row for which the language model has read a lab's note is preferred

Writes results/demo_pick.json.

Usage: python jobs/18_demo_pick.py [--gene BRCA2]
"""
import argparse
import json
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from clinvar_watch import serving  # noqa: E402
from clinvar_watch.config import RESULTS_DIR  # noqa: E402

GENES = ["BRCA2", "BRCA1", "TP53", "MLH1", "MSH2", "MSH6", "ATM", "PALB2", "CHEK2", "APC",
         "LDLR", "MYH7", "MYBPC3", "CFTR", "PTEN"]
ROWS_SHOWN = 8
ORDINAL = ["first", "second", "third", "fourth", "fifth", "sixth", "seventh", "eighth"]


def plural(n, one, many=None):
    return f"{n:,} {one if n == 1 else (many or one + 's')}"


def candidates(gene):
    out = []
    for pos, r in enumerate(serving.watchlist(gene=gene)[:ROWS_SHOWN]):
        if not r.get("labs_on_both_sides") or not 3 <= (r.get("n_scv") or 0) <= 24:
            continue
        d = serving.variant_detail(r["variation_id"])
        r["row"] = pos
        r["quotes"] = d.get("evidence") or []
        out.append(r)
    return out


MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September",
          "October", "November", "December"]


def short_name(lab):
    """A lab's name as one would say it: its acronym if the name ends with one in brackets."""
    m = re.search(r"\(([A-Z][A-Za-z0-9-]{1,11})\)\s*$", lab or "")
    return m.group(1) if m else (lab or "a lab")


def sentence(r):
    parts = []
    if r.get("n_path"): parts.append(f"{r['n_path']:,} on the disease-causing side")
    if r.get("n_vus"): parts.append(f"{r['n_vus']:,} uncertain")
    if r.get("n_benign"): parts.append(f"{r['n_benign']:,} on the harmless side")
    s = (f"{plural(r['n_labs'], 'lab')}: " + ", ".join(parts) + f". ClinVar’s combined label is "
         f"“{r['classification']}”. It is number {r['rank']:,} of {serving.n_scored() / 1e6:.1f} million "
         f"on the watch list. On the right: why the model put it there")
    if r["quotes"]:
        q = r["quotes"][-1]
        when = f"{MONTHS[int(q['month'][5:7]) - 1]} {q['month'][:4]}"
        s += f", and what {short_name(q.get('submitter'))} wrote when it changed side in {when}."
    else:
        s += "."
    return s


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--gene", default=None, help="take this gene; otherwise the first gene of the list that has a fitting row")
    a = ap.parse_args()
    for gene in ([a.gene.upper()] if a.gene else GENES):
        c = candidates(gene)
        if not c:
            continue
        c.sort(key=lambda r: (-(len(r["quotes"]) > 0), r["row"]))
        r = c[0]
        name = r.get("name") or f"Variation {r['variation_id']}"
        pick = {"variation_id": r["variation_id"], "gene": gene, "name": name, "rank": r["rank"],
                "score": round(r["score"], 4), "row": r["row"] + 1, "quotes": len(r["quotes"]),
                "label": f"the {ORDINAL[r['row']]} row, {name}", "say": sentence(r),
                "url": f"http://127.0.0.1:8765/?v={r['variation_id']}",
                "others_considered": [x["variation_id"] for x in c[1:6]]}
        (RESULTS_DIR / "demo_pick.json").write_text(json.dumps(pick, indent=1, ensure_ascii=False))
        print(json.dumps(pick, indent=1, ensure_ascii=False))
        return
    print("no fitting variant found")


if __name__ == "__main__":
    main()
