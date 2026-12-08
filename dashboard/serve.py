"""Serve the dashboard: the static files, plus live lookups of any variant.

  /                      the dashboard (index.html, app.js, data/*.json)
  /api/variant/<id>      one variant: combined label, every lab's history, evidence, score
  /api/search?q=BRCA1    variants by gene symbol, Variation ID, VCV accession or name
  /api/runs              the scheduled runs, read live from Airflow's database
  /api/status            what the store holds

The lookups read the serving tables with pyarrow (see clinvar_watch/serving.py); no
Spark is running while the dashboard is open.

Usage: bin/run dashboard/serve.py [--port 8765]
"""
import argparse
import json
import sys
import time
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlparse

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT.parent))
from clinvar_watch import serving  # noqa: E402


class Handler(SimpleHTTPRequestHandler):
    def log_message(self, fmt, *args):  # quiet: one line per API call only
        if "/api/" in (args[0] if args else ""):
            sys.stderr.write("%s %s\n" % (time.strftime("%H:%M:%S"), args[0]))

    def end_headers(self):
        self.send_header("Cache-Control", "no-store")
        super().end_headers()

    def _json(self, obj, status=200):
        body = json.dumps(obj, default=str).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        url = urlparse(self.path)
        if not url.path.startswith("/api/"):
            return super().do_GET()
        t0 = time.time()
        try:
            serving.refresh_if_changed()
            return self._answer(url, t0)
        except FileNotFoundError:
            # a table was swapped between the check and the read: open the new one and answer once more
            try:
                serving.refresh_if_changed(force=True)
                return self._answer(url, time.time())
            except Exception as e:  # noqa: BLE001
                return self._json({"error": str(e)}, 500)
        except Exception as e:  # noqa: BLE001
            return self._json({"error": str(e)}, 500)

    def _answer(self, url, t0):
        if url.path.startswith("/api/variant/"):
            key = unquote(url.path.rsplit("/", 1)[1])
            if not key.isdigit():
                return self._json({"error": "a Variation ID is a number"}, 400)
            detail = serving.variant_detail(int(key))
            if detail is None:
                return self._json({"error": f"variant {key} is not in the store"}, 404)
            detail["lookup_ms"] = round((time.time() - t0) * 1000)
            return self._json(detail)
        if url.path == "/api/search":
            q = (parse_qs(url.query).get("q") or [""])[0]
            rows = serving.search(q)
            return self._json({"q": q, "rows": rows, "lookup_ms": round((time.time() - t0) * 1000)})
        if url.path == "/api/runs":
            return self._json({"runs": serving.airflow_runs()})
        if url.path == "/api/status":
            rel = serving.releases()
            return self._json({"releases": len(rel), "newest": rel[-1]["month"],
                               "newest_release_date": rel[-1]["release_date"],
                               "variants": rel[-1]["n_variants"]})
        return self._json({"error": "unknown address"}, 404)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8765)
    a = ap.parse_args()
    server = ThreadingHTTPServer(("127.0.0.1", a.port), partial(Handler, directory=str(ROOT)))
    print(f"ClinVar Watch dashboard: http://127.0.0.1:{a.port}/  (Ctrl-C to stop)", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
