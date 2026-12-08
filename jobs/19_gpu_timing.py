"""Step 3c. Time the training of the boosted trees on a CPU and on a GPU.

The proposal planned to train on a GPU. This job measures what a GPU buys for this model.
The laptop has no NVIDIA GPU, which XGBoost needs for GPU training, so the GPU run happens
on another machine (a free Colab T4 was used). The job therefore has three parts:

  --pack FILE     on the laptop: copy the rows and columns the timing needs from the design
                  table into one Parquet file. The model's settings and the split by time
                  are written into the file, so the timing needs nothing else of the project.
  --data FILE     on any machine: run the timing on that file, with --device cpu or
                  --device cuda, and write the result as JSON (--out).
  --colab DIR     on the laptop: write a Colab notebook that holds this file and runs the timing
                  on the GPU and on the CPU of the Colab machine. With --split-mb the data file
                  is also cut into parts of that size, for upload paths that limit the file size;
                  the notebook puts the parts together again and checks the result.
  --collect F...  on the laptop: put the JSON files of the runs into results/training_time.json.

Two timings, the same on every machine:

  tested   the tested model of jobs/08_train.py: five fits that differ only in the random
           seed, each stopped by the validation cut-off. The test numbers are computed too,
           to show whether the model trained on the GPU is as good as the one from the CPU.
  fixed    one fit with a fixed number of trees on the rows of the training, validation and
           test cut-offs together, with no stopping rule: plain training speed.

Only the training loop is timed, as in jobs/08_train.py; reading the file and handing the
data to XGBoost are reported beside it. The part that runs with --data imports nothing
from this project, so this one file can be copied to the other machine.

Memory. A free Colab machine has 12 GB. The file is therefore read one column at a time,
and the fixed timing hands the rows to XGBoost already cut into bins (a QuantileDMatrix,
1 byte per value in place of 8), so its cutting into bins is counted as "build" and not
as "fit". The result file is written after each timing; --only runs one of the two and
keeps the other from an earlier run on the same machine.

Usage:
  python jobs/19_gpu_timing.py --pack gpu_timing_input.parquet
  python jobs/19_gpu_timing.py --data gpu_timing_input.parquet --device cpu  --out timing_laptop_cpu.json
  python jobs/19_gpu_timing.py --data gpu_timing_input.parquet --device cuda --out timing_t4_gpu.json
  python jobs/19_gpu_timing.py --data gpu_timing_input.parquet --device cuda --out timing_t4_gpu.json --only fixed
  python jobs/19_gpu_timing.py --colab colab/ --data gpu_timing_input.parquet [--split-mb 9]
  python jobs/19_gpu_timing.py --collect timing_laptop_cpu.json timing_t4_gpu.json
"""
import argparse
import gc
import json
import os
import platform
import subprocess
import sys
import time
from pathlib import Path

import numpy as np

FIXED_ROUNDS = 300          # trees of the "fixed" timing
PARTS = ("train", "validation", "test")
META_KEY = b"clinvar_watch_timing"


# ---------------------------------------------------------------------------
# --pack: on the laptop
# ---------------------------------------------------------------------------

def pack(out_file):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    import pyarrow as pa
    import pyarrow.dataset as ds
    import pyarrow.parquet as pq
    from clinvar_watch.config import PARQUET_DIR, RESULTS_DIR
    from clinvar_watch.modeling import ALL_FEATURES, MAX_ROUNDS, PATIENCE, SEEDS, XGB_PARAMS

    # The split is the one the tested model used, read from its report.
    split = json.loads((RESULTS_DIR / "model_report.json").read_text())["split"]
    dataset = ds.dataset(str(PARQUET_DIR / "design"), partitioning="hive")
    months = dataset.to_table(columns=["cutoff_seq", "cutoff_month"]).group_by(
        ["cutoff_seq", "cutoff_month"]).aggregate([]).to_pylist()
    seq_of = {r["cutoff_month"]: int(r["cutoff_seq"]) for r in months}
    seqs = {part: [seq_of[m] for m in split[part]] for part in ("train", "validation", "test")}
    settings = {"params": XGB_PARAMS, "seeds": list(SEEDS), "max_rounds": MAX_ROUNDS,
                "patience": PATIENCE, "fixed_rounds": FIXED_ROUNDS, "columns": list(ALL_FEATURES),
                "split_months": {p: split[p] for p in seqs}, "split_seqs": seqs}

    fields = ([pa.field("part", pa.int8()), pa.field("label", pa.int8())]
              + [pa.field(c, pa.float32()) for c in ALL_FEATURES])
    schema = pa.schema(fields, metadata={META_KEY: json.dumps(settings).encode()})
    rows = 0
    with pq.ParquetWriter(out_file, schema, compression="zstd", compression_level=19) as writer:
        for k, part in enumerate(PARTS):
            # Read exactly as load_design() of jobs/08_train.py reads, so the rows come in the same
            # order. The order matters: each tree is grown on a random 80% of the rows, and which
            # rows a seed picks depends on where they stand.
            t = dataset.to_table(columns=["label"] + list(ALL_FEATURES),
                                 filter=ds.field("cutoff_seq").isin(seqs[part]))
            cols = [pa.array(np.full(t.num_rows, k, dtype=np.int8)),
                    pa.array(t["label"].to_numpy(zero_copy_only=False).astype(np.int8))]
            cols += [pa.array(t[c].to_numpy(zero_copy_only=False).astype(np.float32)) for c in ALL_FEATURES]
            writer.write_table(pa.Table.from_arrays(cols, schema=schema), row_group_size=1 << 20)
            rows += t.num_rows
    print(f"{rows:,} rows, {len(ALL_FEATURES)} features, {os.path.getsize(out_file) / 1e6:.0f} MB: {out_file}")


# ---------------------------------------------------------------------------
# --data: on any machine (uses numpy, pyarrow, xgboost and scikit-learn only)
# ---------------------------------------------------------------------------

def load(data_file, parts, columns):
    """The rows of some parts of the split ("train", "validation", "test") as X (float32) and y."""
    import pyarrow.parquet as pq
    keep = [("part", "in", [PARTS.index(p) for p in parts])]

    def column(name):       # one column at a time: the most memory in use is X and one column
        return pq.read_table(data_file, columns=[name], filters=keep)[name].to_numpy(zero_copy_only=False)

    y = column("label").astype(np.int8)
    X = np.empty((len(y), len(columns)), dtype=np.float32)
    for j, c in enumerate(columns):
        X[:, j] = column(c)
    return X, y


def measures(y, p, ks=(1000, 10000, 100000)):
    """The measures of jobs/08_train.py: AUROC and hits among the highest scores."""
    from sklearn.metrics import roc_auc_score
    order = np.argsort(-p, kind="stable")
    out = {"n": int(len(y)), "positives": int(y.sum()), "auroc": round(float(roc_auc_score(y, p)), 4)}
    for k in ks:
        if k <= len(y):
            out[f"hits_top_{k}"] = int(y[order[:k]].sum())
    return out


def machine(device):
    import xgboost as xgb
    info = {"device": device, "system": platform.system(), "machine": platform.machine(),
            "cpu_threads": os.cpu_count(), "python": platform.python_version(),
            "xgboost": xgb.__version__, "xgboost_built_with_cuda": bool(xgb.build_info().get("USE_CUDA"))}
    try:
        if platform.system() == "Darwin":
            info["cpu"] = subprocess.run(["sysctl", "-n", "machdep.cpu.brand_string"], capture_output=True,
                                         text=True, timeout=10).stdout.strip()
        else:
            for line in open("/proc/cpuinfo"):
                if line.startswith("model name"):
                    info["cpu"] = line.split(":", 1)[1].strip()
                    break
    except Exception:  # noqa: BLE001
        pass
    if device == "cuda":
        try:
            gpu = subprocess.run(["nvidia-smi", "--query-gpu=name,memory.total", "--format=csv,noheader"],
                                 capture_output=True, text=True, timeout=30).stdout.strip()
            info["gpu"] = gpu.splitlines()[0] if gpu else None
        except Exception:  # noqa: BLE001
            info["gpu"] = None
    return info


def timing(data_file, device, out_file, only=None):
    import pyarrow.parquet as pq
    import xgboost as xgb
    s = json.loads(pq.read_schema(data_file).metadata[META_KEY])
    cols = s["columns"]
    params = dict(s["params"], device=device)
    out = {"when": time.strftime("%Y-%m-%d %H:%M:%S"), "machine": machine(device),
           "settings": {k: s[k] for k in ("params", "seeds", "max_rounds", "patience", "fixed_rounds")},
           "split_months": s["split_months"], "features": len(cols)}
    print(json.dumps(out["machine"]), flush=True)
    if only and Path(out_file).exists():        # keep the other timing of an earlier run on this machine
        earlier = json.loads(Path(out_file).read_text())
        other = "fixed" if only == "tested" else "tested"
        if earlier.get("machine") == out["machine"] and earlier.get("settings") == out["settings"] and other in earlier:
            out[other] = earlier[other]

    def save():
        Path(out_file).write_text(json.dumps(out, indent=1))

    if only != "fixed":
        _tested(xgb, data_file, s, cols, params, out)
        save()
    if only != "tested":
        _fixed(xgb, data_file, s, cols, params, out)
        save()
    print("wrote", out_file, flush=True)
    print("RESULT_JSON:", json.dumps(out, separators=(",", ":")), flush=True)


def _tested(xgb, data_file, s, cols, params, out):
    """Five fits, each stopped by the validation cut-off: the tested model of jobs/08_train.py."""
    t0 = time.time()
    Xt, yt = load(data_file, ["train"], cols)
    Xv, yv = load(data_file, ["validation"], cols)
    Xe, ye = load(data_file, ["test"], cols)
    read_seconds = time.time() - t0
    t0 = time.time()
    dtrain = xgb.DMatrix(Xt, label=yt, feature_names=cols, nthread=-1)
    dvalid = xgb.DMatrix(Xv, label=yv, feature_names=cols, nthread=-1)
    dtest = xgb.DMatrix(Xe, feature_names=cols, nthread=-1)
    n_train, n_valid = len(yt), len(yv)
    del Xt, Xv, Xe
    hand_over_seconds = time.time() - t0
    fits, kept, per_fit = [], [], []
    for seed in s["seeds"]:
        t0 = time.time()
        booster = xgb.train(dict(params, seed=seed), dtrain, s["max_rounds"], evals=[(dvalid, "valid")],
                            early_stopping_rounds=s["patience"], verbose_eval=False)
        n = booster.best_iteration + 1
        fits.append(booster[:n])
        kept.append(n)
        per_fit.append(round(time.time() - t0, 2))
        print(f"  tested, seed {seed}: {n} trees kept ({n + s['patience']} grown), {per_fit[-1]} s", flush=True)
    t0 = time.time()
    margin = np.mean([b.predict(dtest, output_margin=True) for b in fits], axis=0)
    predict_seconds = time.time() - t0
    p = 1.0 / (1.0 + np.exp(-margin.astype(np.float64)))
    out["tested"] = {"train_rows": n_train, "validation_rows": n_valid, "fit_seconds": round(sum(per_fit), 1),
                     "fit_seconds_each": per_fit, "trees_kept_each": kept,
                     "trees_grown": int(sum(kept) + s["patience"] * len(kept)),
                     "read_seconds": round(read_seconds, 1), "hand_over_seconds": round(hand_over_seconds, 1),
                     "predict_test_seconds": round(predict_seconds, 2), "test": measures(ye, p)}
    print("tested:", json.dumps(out["tested"]), flush=True)
    del dtrain, dvalid, dtest, fits
    gc.collect()


def _fixed(xgb, data_file, s, cols, params, out):
    """One fit of a fixed number of trees on all the rows, with no stopping rule."""
    t0 = time.time()
    X, y = load(data_file, list(PARTS), cols)
    read_seconds = time.time() - t0
    t0 = time.time()
    d = xgb.QuantileDMatrix(X, label=y, feature_names=cols, max_bin=params["max_bin"], nthread=-1)
    build_seconds = time.time() - t0
    rows = len(y)
    del X
    gc.collect()
    t0 = time.time()
    xgb.train(dict(params, seed=s["seeds"][0]), d, s["fixed_rounds"])
    seconds = time.time() - t0
    out["fixed"] = {"rows": rows, "trees": s["fixed_rounds"], "fit_seconds": round(seconds, 1),
                    "build_seconds": round(build_seconds, 1), "read_seconds": round(read_seconds, 1),
                    "million_rows_times_trees_per_second": round(rows * s["fixed_rounds"] / seconds / 1e6, 1)}
    print("fixed:", json.dumps(out["fixed"]), flush=True)


# ---------------------------------------------------------------------------
# --colab: on the laptop
# ---------------------------------------------------------------------------

def colab(folder, data_file, split_mb):
    import hashlib
    import xgboost as xgb
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    data = Path(data_file)
    blob = data.read_bytes()
    digest = hashlib.sha256(blob).hexdigest()
    if split_mb:
        size = int(split_mb * 1e6)
        for old in folder.glob(data.name + ".part*"):
            old.unlink()
        n = 0
        for n, start in enumerate(range(0, len(blob), size)):
            (folder / f"{data.name}.part{n:02d}").write_bytes(blob[start:start + size])
        print(f"{n + 1} parts of at most {split_mb} MB in {folder}")
    name = data.name
    cells = [
        ("markdown", "# ClinVar Watch: training time of the boosted trees on a GPU\n\n"
                     f"Upload `{name}` (or its parts `{name}.part00`, ...) to the session storage "
                     "(the folder icon on the left, then the upload button), then run all cells. "
                     "The runtime type must be a GPU (T4)."),
        ("code", "!nvidia-smi --query-gpu=name,memory.total --format=csv\n"
                 "!nproc; grep -m1 'model name' /proc/cpuinfo; free -g | head -2\n"
                 f"%pip install -q xgboost=={xgb.__version__}\n"
                 "import xgboost as xgb\n"
                 "print('xgboost', xgb.__version__, '| built with CUDA:', xgb.build_info().get('USE_CUDA'))"),
        ("code", "%%writefile gpu_timing.py\n" + Path(__file__).read_text()),
        ("code", "import glob, hashlib, os\n"
                 f"name, expected = '/content/{name}', '{digest}'\n"
                 "parts = sorted(glob.glob(name + '.part*'))\n"
                 "if parts:\n"
                 "    with open(name, 'wb') as out:\n"
                 "        for part in parts:\n"
                 "            out.write(open(part, 'rb').read())\n"
                 "digest = hashlib.sha256(open(name, 'rb').read()).hexdigest()\n"
                 "print(len(parts), 'parts |', os.path.getsize(name), 'bytes |', 'file is complete' if digest == expected else 'FILE DIFFERS')\n"
                 "assert digest == expected"),
        ("code", f"!python gpu_timing.py --data {name} --device cuda --out timing_t4_gpu.json"),
        ("code", f"!python gpu_timing.py --data {name} --device cpu --out timing_colab_cpu.json"),
    ]
    nb = {"nbformat": 4, "nbformat_minor": 0,
          "metadata": {"accelerator": "GPU", "colab": {"gpuType": "T4", "provenance": []},
                       "kernelspec": {"name": "python3", "display_name": "Python 3"},
                       "language_info": {"name": "python"}},
          "cells": [dict({"cell_type": kind, "metadata": {}, "source": text.splitlines(keepends=True)},
                         **({"outputs": [], "execution_count": None} if kind == "code" else {}))
                    for kind, text in cells]}
    out = folder / "gpu_timing_colab.ipynb"
    out.write_text(json.dumps(nb, indent=1))
    print(f"wrote {out} ({out.stat().st_size / 1e3:.0f} kB); the data file's SHA-256 is {digest[:16]}...")


# ---------------------------------------------------------------------------
# --collect: on the laptop
# ---------------------------------------------------------------------------

def collect(files):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from clinvar_watch.config import RESULTS_DIR
    runs = [json.loads(Path(f).read_text()) for f in files]
    for r, f in zip(runs, files):
        r["file"] = Path(f).name
    out = {"what": "training time of the boosted trees on a CPU and on a GPU: the same data, settings "
                   "and XGBoost version on every machine (jobs/19_gpu_timing.py)",
           "runs": runs}
    (RESULTS_DIR / "training_time.json").write_text(json.dumps(out, indent=1))
    for r in runs:
        m, t, f = r["machine"], r.get("tested"), r.get("fixed")
        said = ([f"tested {t['fit_seconds']} s, AUROC {t['test']['auroc']}, top 10,000 {t['test']['hits_top_10000']}"]
                if t else []) + ([f"fixed {f['fit_seconds']} s (build {f.get('build_seconds')} s)"] if f else [])
        print(f"{m.get('gpu') or m.get('cpu')} ({m['device']}, {m['cpu_threads']} threads): " + "; ".join(said))
    print("wrote", RESULTS_DIR / "training_time.json")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--pack", metavar="FILE")
    ap.add_argument("--data", metavar="FILE")
    ap.add_argument("--device", choices=["cpu", "cuda"], default="cpu")
    ap.add_argument("--out", default="timing.json")
    ap.add_argument("--only", choices=["tested", "fixed"], help="run one of the two timings")
    ap.add_argument("--collect", nargs="+", metavar="JSON")
    ap.add_argument("--colab", metavar="DIR", help="write the Colab notebook (needs --data)")
    ap.add_argument("--split-mb", type=float, default=None, help="with --colab: also cut the data file into parts")
    a = ap.parse_args()
    if a.pack:
        pack(a.pack)
    elif a.colab:
        if not a.data:
            ap.error("--colab needs --data")
        colab(a.colab, a.data, a.split_mb)
    elif a.data:
        timing(a.data, a.device, a.out, a.only)
    elif a.collect:
        collect(a.collect)
    else:
        ap.error("give --pack, --data or --collect")


if __name__ == "__main__":
    main()
