"""Finding and fetching a newly published ClinVar copy.

NCBI publishes a monthly copy on the first Thursday of the month and a weekly copy
(one file, always under the same name) in between. find_new_release() looks at NCBI's
folder pages and at what the store already holds, and returns the next copy to load,
or None when there is nothing new.
"""
import json
import re
import subprocess
import urllib.request
import zlib

from .config import NCBI_XML_BASE, PARQUET_DIR, RAW_DIR
from .plan import add_release, load_plan

_ROW = re.compile(r'<a href="([^"]+)">[^<]*</a></td>\s*<td[^>]*>\s*([\d,]+)\s*</td>\s*<td[^>]*>([^<]*)</td>')
_MONTHLY = re.compile(r"^ClinVarVCVRelease_(\d{4}-\d{2})\.xml\.gz$")
_DATE = re.compile(rb'(?:ReleaseDate|Dated)="(\d{4}-\d{2}-\d{2})"')
WEEKLY_PATH = "weekly_release/ClinVarVCVRelease_00-latest_weekly.xml.gz"
AGENT = {"User-Agent": "clinvar-watch (course project)"}


def _listing(folder=""):
    """Files in one NCBI folder page: {name: (bytes, released)}."""
    with urllib.request.urlopen(urllib.request.Request(NCBI_XML_BASE + folder, headers=AGENT),
                                timeout=60) as resp:
        html = resp.read().decode("utf-8", "replace")
    return {name: (int(size.replace(",", "")), released.strip())
            for name, size, released in _ROW.findall(html) if name.endswith(".xml.gz")}


def remote_release_date(path):
    """Release date stamped inside a remote file, read from its first 64 KB only."""
    req = urllib.request.Request(NCBI_XML_BASE + path, headers={**AGENT, "Range": "bytes=0-65535"})
    with urllib.request.urlopen(req, timeout=60) as resp:
        head = resp.read()
    text = zlib.decompressobj(16 + zlib.MAX_WBITS).decompress(head, 8192)
    m = _DATE.search(text)
    return m.group(1).decode() if m else None


def stored_state():
    """Newest month and newest release date among the copies already parsed."""
    metas = [json.loads(p.read_text()) for p in (PARQUET_DIR / "raw" / "meta").glob("seq=*.json")]
    return {"last_month": max((m["month"] for m in metas), default=None),
            "last_release_date": max((m["release_date"] or "" for m in metas), default=""),
            "releases": len(metas)}


def find_new_release():
    """The next copy to load as a dict, or None. Monthly copies come before weekly ones."""
    state = stored_state()
    known = {r.name for r in load_plan()}
    root = _listing("")
    months = sorted((m.group(1), name) for name in root
                    if (m := _MONTHLY.match(name)) and m.group(1) > state["last_month"]
                    and name not in known)
    if months:
        month, name = months[0]
        return {"kind": "monthly", "month": month, "name": name, "path": name,
                "bytes": root[name][0], "released": root[name][1]}
    date = remote_release_date(WEEKLY_PATH)
    if date and date > state["last_release_date"]:
        size, released = _listing("weekly_release/")[WEEKLY_PATH.split("/")[1]]
        return {"kind": "weekly", "month": date[:7], "name": f"ClinVarVCVRelease_weekly_{date}.xml.gz",
                "path": WEEKLY_PATH, "bytes": size, "released": released, "release_date": date}
    return None


def register(found):
    """Add the copy to the plan; returns its position (seq) in the history."""
    return add_release(found["month"], found["name"], found["path"], found["bytes"]).seq


def download(found):
    """Fetch the copy into the raw folder (resumes a partial file; skips a complete one)."""
    dest = RAW_DIR / found["name"]
    if dest.exists() and dest.stat().st_size == found["bytes"]:
        return {"file": str(dest), "bytes": found["bytes"], "downloaded": False}
    part = dest.with_suffix(dest.suffix + ".part")
    subprocess.run(["curl", "-sS", "-L", "--fail", "--retry", "5", "-C", "-", "-o", str(part),
                    NCBI_XML_BASE + found["path"]], check=True)
    if part.stat().st_size != found["bytes"]:
        raise RuntimeError(f"{found['name']}: got {part.stat().st_size} bytes, expected {found['bytes']}")
    part.rename(dest)
    return {"file": str(dest), "bytes": found["bytes"], "downloaded": True}


def main(argv=None):
    """Command line used by the scheduled pipeline.

      python -m clinvar_watch.ingest check      print the next copy as JSON; exit code 99 = nothing new
      python -m clinvar_watch.ingest download   fetch the copy that 'check' registered last
    """
    import argparse
    import sys

    from .config import DATA_ROOT
    ap = argparse.ArgumentParser()
    ap.add_argument("action", choices=["check", "download"])
    a = ap.parse_args(argv)
    pending = DATA_ROOT / "pending_release.json"
    if a.action == "check":
        found = find_new_release()
        if found is None:
            print("no new ClinVar copy at NCBI")
            sys.exit(99)
        found["seq"] = register(found)
        pending.write_text(json.dumps(found))
        print(json.dumps(found))
    else:
        found = json.loads(pending.read_text())
        print(json.dumps(dict(download(found), seq=found["seq"])))


if __name__ == "__main__":
    main()
