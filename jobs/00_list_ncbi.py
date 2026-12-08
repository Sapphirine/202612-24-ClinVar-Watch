"""List every ClinVar XML release file on the NCBI site.

Writes manifest/ncbi_listing.csv with one row per .xml.gz file:
path (relative to the xml/ folder), name, bytes, released, modified.

Usage: python jobs/00_list_ncbi.py
"""
import csv
import re
import sys
import urllib.request
from pathlib import Path

BASE = "https://ftp.ncbi.nlm.nih.gov/pub/clinvar/xml/"
ROW = re.compile(
    r'<tr><td><a href="([^"]+)">[^<]*</a></td><td class="rj">([^<]*)</td>'
    r'<td>([^<]*)</td><td>([^<]*)</td></tr>')
OUT = Path(__file__).resolve().parents[1] / "manifest" / "ncbi_listing.csv"


def fetch(url):
    req = urllib.request.Request(url, headers={"User-Agent": "clinvar-watch/0.1"})
    with urllib.request.urlopen(req, timeout=120) as r:
        return r.read().decode("utf-8", "replace")


def crawl(url, depth=0, rows=None):
    rows = [] if rows is None else rows
    for href, size, released, modified in ROW.findall(fetch(url)):
        if href.startswith("/") or href.startswith(".."):
            continue
        if href.endswith("/"):
            if depth < 3 and not href.startswith("sample"):
                crawl(url + href, depth + 1, rows)
        elif href.endswith(".xml.gz"):
            rows.append([(url + href).replace(BASE, ""), href,
                         int(size.replace(",", "")), released.strip(), modified.strip()])
    return rows


def main():
    rows = sorted(crawl(BASE))
    OUT.parent.mkdir(parents=True, exist_ok=True)
    with open(OUT, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["path", "name", "bytes", "released", "modified"])
        w.writerows(rows)
    print(f"wrote {OUT} with {len(rows)} files, {sum(r[2] for r in rows) / 1e9:.1f} GB", file=sys.stderr)


if __name__ == "__main__":
    main()
