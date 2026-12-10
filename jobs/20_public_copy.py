"""Write a copy of the dashboard that needs no server, for a static web host.

The dashboard looks variants up live through dashboard/serve.py. A static host such as
GitHub Pages cannot do that, so this job saves, as small files, the look-ups a visitor
can reach from the page:

  * every variant named on the page (watch list, newest crossings, examples)
  * for every gene named on the page, the rows the gene box shows for it (its
    highest-ranked variants), and each of those variants

When no server answers, the page reads these files (see app.js). Variants and genes that
are not named on the page are not in the copy, and the page says so.

Writes OUT/index.html, app.js, styles.css, lib/ and data/. Other files in OUT (a README,
.git) are left alone. Run jobs/15_export.py first: this job copies its files.

Usage: python jobs/20_public_copy.py OUT
"""
import argparse
import json
import re
import shutil
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from clinvar_watch import serving  # noqa: E402
from clinvar_watch.config import DASHBOARD_DATA_DIR, PROJECT_ROOT  # noqa: E402

PAGE_FILES = ["index.html", "app.js", "styles.css", "lib/d3.v7.min.js"]
DATA_FILES = ["releases", "latest", "watchlist", "disagreement", "evidence", "model"]
# pipeline.json: the parts the last section of the page shows
PIPELINE_KEYS = ["generated", "parse", "tables", "airflow_runs"]
CHECK_KEYS = ["generated", "paper", "releases_in_paper_span", "A_monthly_counts", "B_history_rows",
              "C_label_changes", "D_headline"]
FILE_NAME = re.compile(r"[A-Z0-9][A-Z0-9._-]*")     # a gene symbol that is safe as a file name


def read(name):
    return json.loads((DASHBOARD_DATA_DIR / f"{name}.json").read_text())


def write(path, obj):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, separators=(",", ":"), default=str))
    return path.stat().st_size


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("out", type=Path, help="folder to write the copy into")
    a = ap.parse_args()
    out = a.out.resolve()
    dashboard = PROJECT_ROOT / "dashboard"
    if out == dashboard or dashboard in out.parents:
        sys.exit("OUT must be a folder outside dashboard/")
    t0 = time.time()

    for f in PAGE_FILES:
        (out / f).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(dashboard / f, out / f)
    data = out / "data"
    for folder in ("variants", "genes"):                 # files of an earlier run
        for old in (data / folder).glob("*.json"):
            old.unlink()

    page = {name: read(name) for name in DATA_FILES}
    for name, obj in page.items():
        write(data / f"{name}.json", obj)
    pipe = read("pipeline")
    kept = {k: pipe[k] for k in PIPELINE_KEYS if k in pipe}
    kept["checks"] = {k: v for k, v in pipe.get("checks", {}).items() if k in CHECK_KEYS}
    write(data / "pipeline.json", kept)

    named = (page["watchlist"]["rows"] + page["latest"]["crossings"] + page["evidence"]["examples"]
             + page["disagreement"].get("examples", []))
    ids = {r["variation_id"] for r in named if r.get("variation_id")}
    genes = {r["gene"].upper() for r in named + page["disagreement"]["genes"] if r.get("gene")}

    gene_bytes, saved_genes = 0, 0
    for gene in sorted(genes):
        if not FILE_NAME.fullmatch(gene):
            print(f"  skipped (not a file name): {gene}")
            continue
        rows = serving.search(gene)
        if not rows:
            continue
        gene_bytes += write(data / "genes" / f"{gene}.json", {"gene": gene, "rows": rows})
        saved_genes += 1
        ids.update(r["variation_id"] for r in rows)

    variant_bytes, saved_variants = 0, 0
    for vid in sorted(ids):
        d = serving.variant_detail(vid)
        if d:
            variant_bytes += write(data / "variants" / f"{vid}.json", d)
            saved_variants += 1

    manifest = {k: v for k, v in read("manifest").items() if k != "files"}
    manifest["saved"] = {"written": time.strftime("%Y-%m-%d %H:%M:%S"), "variants": saved_variants,
                         "genes": saved_genes}
    write(data / "manifest.json", manifest)
    (out / ".nojekyll").touch()          # GitHub Pages: serve the files as they are

    print(f"{out}: {saved_variants:,} variants ({variant_bytes / 1e6:.1f} MB), "
          f"{saved_genes:,} genes ({gene_bytes / 1e6:.1f} MB), {time.time() - t0:.0f} s")


if __name__ == "__main__":
    main()
