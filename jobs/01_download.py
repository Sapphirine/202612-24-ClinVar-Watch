"""Download the release files in the plan from NCBI into RAW_DIR.

Each file is fetched with curl into NAME.part, resumed if a part exists, checked
against the size NCBI lists, then renamed. Finished files are skipped, so the job
can be stopped and started again at any time.

Usage: python jobs/01_download.py [--workers 5] [--only rcv|vcv_old|vcv_new]
"""
import argparse
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from clinvar_watch.config import NCBI_XML_BASE, RAW_DIR, LOG_DIR  # noqa: E402
from clinvar_watch.plan import build_plan  # noqa: E402

# One extra file: July 2025 in the newest layout. The plan uses the older layout for
# that month, so parsing both gives a direct check that a layout change adds no events.
EXTRA = [("ClinVarVCVRelease_2025-07.xml.gz", "ClinVarVCVRelease_2025-07.xml.gz")]


def fetch(name, path, size):
    dest, part = RAW_DIR / name, RAW_DIR / (name + ".part")
    if dest.exists() and (size is None or dest.stat().st_size == size):
        return name, "present", 0.0
    t0 = time.time()
    for attempt in range(8):
        r = subprocess.run(["curl", "-sS", "-L", "--fail", "-C", "-", "--retry", "5",
                            "--retry-delay", "10", "-A", "clinvar-watch/0.1",
                            "-o", str(part), NCBI_XML_BASE + path],
                           capture_output=True, text=True)
        got = part.stat().st_size if part.exists() else 0
        if r.returncode == 0 and (size is None or got == size):
            part.rename(dest)
            return name, "downloaded", time.time() - t0
        if size is not None and got > size:
            part.unlink()
        time.sleep(15 * (attempt + 1))
    return name, f"FAILED rc={r.returncode} got={got} want={size} {r.stderr.strip()[:200]}", time.time() - t0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--workers", type=int, default=5)
    ap.add_argument("--only", default=None)
    a = ap.parse_args()

    plan = build_plan()
    jobs = [(r.name, r.path, r.bytes, r.layout, r.month) for r in plan]
    # Small early files first, so there is a sample of each layout to develop against,
    # then the newest layout, then the large files of 2020 to 2025.
    order = {"rcv": 0, "vcv_new": 2, "vcv_old": 3}
    first = {"ClinVarVariationRelease_2020-01.xml.gz", "ClinVarVCVRelease_2025-08.xml.gz"}
    jobs.sort(key=lambda j: (1 if j[0] in first else order[j[3]], j[4], j[0]))
    if a.only:
        jobs = [j for j in jobs if j[3] == a.only]
    todo = [(n, p, s) for n, p, s, _, _ in jobs] + ([(n, p, None) for n, p in EXTRA] if not a.only else [])

    log = open(LOG_DIR / "download.log", "a")
    total = sum(s or 0 for _, _, s in todo)
    print(f"{len(todo)} files, {total / 1e9:.1f} GB listed, {a.workers} connections", flush=True)
    done_bytes, failed = 0, 0
    t0 = time.time()
    with ThreadPoolExecutor(a.workers) as ex:
        futs = {ex.submit(fetch, n, p, s): (n, s) for n, p, s in todo}
        for i, fut in enumerate(as_completed(futs), 1):
            name, status, secs = fut.result()
            size = (RAW_DIR / name).stat().st_size if (RAW_DIR / name).exists() else 0
            done_bytes += size
            failed += status.startswith("FAILED")
            line = (f"{time.strftime('%H:%M:%S')} [{i}/{len(todo)}] {name} {status} "
                    f"{size / 1e9:.2f} GB in {secs:.0f}s | total {done_bytes / 1e9:.1f} GB, "
                    f"{(time.time() - t0) / 60:.0f} min")
            print(line, flush=True)
            log.write(line + "\n")
            log.flush()
    print(f"finished: {failed} failed", flush=True)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
