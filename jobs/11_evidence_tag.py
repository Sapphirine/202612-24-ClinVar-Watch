"""Step 4b. Let an open language model name the evidence behind each change.

Reads PARQUET/evidence_candidates, sends each change to a model served on this machine
through the OpenAI-style chat API (llama.cpp server, vLLM or similar), and appends one
line per answer to PARQUET/evidence_tags.jsonl. The answer must be one reason from the
fixed list in clinvar_watch/evidence.py; the server enforces this with a JSON schema.

A stopped run can be started again: changes that already have an answer are skipped.
Newest changes go first, so a run that is cut short still covers the most recent ones.

  LLM_URL    default http://127.0.0.1:8081/v1/chat/completions
  LLM_MODEL  default qwen3.8-27b

Usage: python jobs/11_evidence_tag.py [--limit N] [--workers 4] [--only-seq 165] [--from-seq 149] [--minutes 240]
"""
import argparse
import json
import os
import sys
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from clinvar_watch.config import PARQUET_DIR, RESULTS_DIR  # noqa: E402
from clinvar_watch.evidence import parse_answer, request_body  # noqa: E402

URL = os.environ.get("LLM_URL", "http://127.0.0.1:8081/v1/chat/completions")
MODEL = os.environ.get("LLM_MODEL", "qwen3.8-27b")
OUT = PARQUET_DIR / "evidence_tags.jsonl"


def ask(row):
    body = json.dumps(request_body(row, MODEL)).encode()
    last = None
    for attempt in range(3):
        try:
            req = urllib.request.Request(URL, data=body, headers={"Content-Type": "application/json"})
            t0 = time.time()
            with urllib.request.urlopen(req, timeout=300) as resp:
                data = json.loads(resp.read())
            reason, quote = parse_answer(data["choices"][0]["message"]["content"])
            usage = data.get("usage", {})
            return {"event_id": row["event_id"], "reason": reason, "quote": quote,
                    "seconds": round(time.time() - t0, 2),
                    "prompt_tokens": usage.get("prompt_tokens"),
                    "completion_tokens": usage.get("completion_tokens"), "model": MODEL}
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(2 * (attempt + 1))
    return {"event_id": row["event_id"], "error": str(last)[:200]}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=None)
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--only-seq", type=int, default=None)
    ap.add_argument("--from-seq", type=int, default=None, help="only changes in this copy or a later one")
    ap.add_argument("--minutes", type=float, default=None, help="stop after this much time")
    a = ap.parse_args()

    import pyarrow.dataset as ds
    cols = ["event_id", "seq", "gene", "month", "prev_month", "prev_classification", "classification",
            "prev_comment", "comment"]
    rows = ds.dataset(str(PARQUET_DIR / "evidence_candidates")).to_table(columns=cols).to_pylist()
    done = set()
    if OUT.exists():
        with open(OUT) as f:
            for line in f:
                rec = json.loads(line)
                if "reason" in rec:
                    done.add(rec["event_id"])
    todo = [r for r in rows if r["event_id"] not in done
            and (a.only_seq is None or r["seq"] == a.only_seq)
            and (a.from_seq is None or r["seq"] >= a.from_seq)]
    todo.sort(key=lambda r: (-r["seq"], r["event_id"]))
    if a.limit:
        todo = todo[:a.limit]
    print(f"{len(rows):,} candidates, {len(done):,} already answered, {len(todo):,} to ask now", flush=True)
    if not todo:
        return

    lock = threading.Lock()
    t0 = time.time()
    stats = {"ok": 0, "failed": 0, "prompt_tokens": 0, "completion_tokens": 0}
    deadline = t0 + a.minutes * 60 if a.minutes else None

    def work(row):
        if deadline and time.time() > deadline:
            return
        rec = ask(row)
        with lock:
            with open(OUT, "a") as f:
                f.write(json.dumps(rec) + "\n")
            if "reason" in rec:
                stats["ok"] += 1
                stats["prompt_tokens"] += rec.get("prompt_tokens") or 0
                stats["completion_tokens"] += rec.get("completion_tokens") or 0
            else:
                stats["failed"] += 1
            n = stats["ok"] + stats["failed"]
            if n % 200 == 0:
                rate = n / (time.time() - t0)
                print(f"  {n:,} answered, {rate * 60:.0f} per minute, "
                      f"{(len(todo) - n) / rate / 60:.0f} min left", flush=True)

    with ThreadPoolExecutor(max_workers=a.workers) as pool:
        list(pool.map(work, todo))
    wall = time.time() - t0
    n = stats["ok"] + stats["failed"]
    run = {"when": time.strftime("%Y-%m-%d %H:%M:%S"), "model": MODEL, "answered": stats["ok"],
           "failed": stats["failed"], "wall_minutes": round(wall / 60, 2), "workers": a.workers,
           "per_minute": round(n / wall * 60, 1) if wall else None,
           "prompt_tokens": stats["prompt_tokens"], "completion_tokens": stats["completion_tokens"]}
    with open(RESULTS_DIR / "evidence_runs.jsonl", "a") as f:
        f.write(json.dumps(run) + "\n")
    print(run, flush=True)


if __name__ == "__main__":
    main()
