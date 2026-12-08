"""Choose which NCBI release files make up the history.

NCBI has published ClinVar in three XML layouts:
  rcv      ClinVarFullRelease       one record per variant and condition pair
  vcv_old  ClinVarVariationRelease  one record per variant
  vcv_new  ClinVarVCVRelease        one record per variant, germline and somatic
                                    classifications kept apart

The published study used the rcv files to 2019-12 and the vcv_old files from 2020-01
to 2025-07 (149 files, 148 distinct months: August 2013 has two files). This project
keeps those files, so the study can be reproduced, and adds the vcv_new files from
2025-08 to the month named in config.BACKFILL_LAST_MONTH. Copies published after that
are added one at a time by the scheduled pipeline (see clinvar_watch/ingest.py).
"""
import csv
import re
from dataclasses import dataclass

from .config import BACKFILL_LAST_MONTH, MANIFEST_DIR, PAPER_LAST_MONTH

LISTING = MANIFEST_DIR / "ncbi_listing.csv"
PLAN = MANIFEST_DIR / "file_plan.csv"
ADDED = MANIFEST_DIR / "added_releases.csv"   # copies that arrived after the first build
MONTH = re.compile(r"_(\d{4}-\d{2})(?![0-9])")


@dataclass(frozen=True)
class ReleaseFile:
    seq: int          # position in time order; ties within a month follow the file name
    month: str        # YYYY-MM
    layout: str       # rcv, vcv_old or vcv_new
    name: str
    path: str         # relative to the NCBI xml/ folder
    bytes: int
    in_paper: bool


def _pick(row):
    path, name = row["path"], row["name"]
    m = MONTH.search(name)
    if not m or "latest" in name or "_replaced" in name:
        return None   # NCBI replaced one May 2019 file; the study used the replacement only
    month = m.group(1)
    if name.startswith("ClinVarFullRelease_") and path.startswith("RCV_xml_old_format/archive/"):
        return ("rcv", month) if month <= "2019-12" else None
    if name.startswith("ClinVarVariationRelease_") and "weekly" not in path and "beta" not in path:
        return ("vcv_old", month) if "2020-01" <= month <= PAPER_LAST_MONTH else None
    if name.startswith("ClinVarVCVRelease_") and "/" not in path:
        return ("vcv_new", month) if PAPER_LAST_MONTH < month <= BACKFILL_LAST_MONTH else None
    return None


def build_plan():
    picked = []
    with open(LISTING) as f:
        for row in csv.DictReader(f):
            hit = _pick(row)
            if hit:
                picked.append((hit[1], row["name"], hit[0], row["path"], int(row["bytes"])))
    picked.sort()
    files = [ReleaseFile(i, month, layout, name, path, size, month <= PAPER_LAST_MONTH)
             for i, (month, name, layout, path, size) in enumerate(picked)]
    with open(PLAN, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["seq", "month", "layout", "name", "path", "bytes", "in_paper"])
        for r in files:
            w.writerow([r.seq, r.month, r.layout, r.name, r.path, r.bytes, int(r.in_paper)])
    return files


def _read(path):
    with open(path) as f:
        return [ReleaseFile(int(r["seq"]), r["month"], r["layout"], r["name"], r["path"],
                            int(r["bytes"]), r["in_paper"] == "1") for r in csv.DictReader(f)]


def load_plan(with_added=True):
    """The first build's files, followed by the copies added since, in time order."""
    plan = _read(PLAN)
    if with_added and ADDED.exists():
        plan += _read(ADDED)
    return plan


def add_release(month, name, path, size):
    """Give a newly published copy the next position and remember it. Returns the entry."""
    plan = load_plan()
    for r in plan:
        if r.name == name:
            return r
    entry = ReleaseFile(plan[-1].seq + 1, month, "vcv_new", name, path, int(size), False)
    new_file = not ADDED.exists()
    with open(ADDED, "a", newline="") as f:
        w = csv.writer(f)
        if new_file:
            w.writerow(["seq", "month", "layout", "name", "path", "bytes", "in_paper"])
        w.writerow([entry.seq, entry.month, entry.layout, entry.name, entry.path, entry.bytes, 0])
    return entry


if __name__ == "__main__":
    plan = build_plan()
    for layout in ("rcv", "vcv_old", "vcv_new"):
        part = [r for r in plan if r.layout == layout]
        print(f"{layout:8s} {len(part):3d} files  {sum(r.bytes for r in part) / 1e9:7.2f} GB  "
              f"{part[0].month} to {part[-1].month}")
    print(f"total    {len(plan):3d} files  {sum(r.bytes for r in plan) / 1e9:7.2f} GB  "
          f"{len({r.month for r in plan})} distinct months")
