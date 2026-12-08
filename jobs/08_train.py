"""Step 3b. Train the prediction models, test them, and score the newest releases.

Split by time, never at random:
  train       the labelled cut-offs from 2020-07 on, except the last two
  validation  the second-to-last labelled cut-off (chooses the number of trees)
  test        the last labelled cut-off; its 12 months of outcomes come from releases
              that no training row ever saw

Models compared on the test cut-off:
  logistic regression on the published study's risk factors      Spark MLlib
  gradient-boosted trees, features of the per-variant table only   XGBoost
  gradient-boosted trees, all features incl. the lab submissions   XGBoost and Spark MLlib

Measures: AUROC (chance = 0.5), average precision, and hits among the 100, 1,000, 10,000
and 100,000 variants with the highest scores.

Each boosted-tree model in XGBoost is the average of five fits that differ only in the
random seed. One fit alone moves a lot with the seed (the number of trees it keeps and
its hits among the highest scores), because few variants cross and they cross in batches;
the report keeps the single fits' numbers beside the average.

Then the model is refitted on every cut-off it may learn from, saved, and used to score
the releases that have no label yet: that ranking is the watch list.

Why only the cut-offs from 2020-07 on. The source files switch layout in January 2020
(see jobs/05_events.py). The older files do not give the molecular consequence of a
variant, so that feature is "unknown" for every variant before 2020 and for a few
per cent after, and labels crossed the line five to twenty times as often in the older
years. A model that learns from both periods takes "consequence unknown" as a sign of the
old, high rate and puts today's variants without a consequence at the top of the list.
Pass --train-from all to see it.

Usage: python jobs/08_train.py [--skip-mllib-gbt] [--train-from 2020-07|all]
                               [--exclude-cutoffs 2021-07]
"""
import argparse
import json
import sys
import time
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from clinvar_watch.config import PARQUET_DIR, RESULTS_DIR  # noqa: E402
from clinvar_watch.modeling import (ALL_FEATURES, LAB_NUMERIC, MAX_ROUNDS, PATIENCE, PLAIN,  # noqa: E402
                                    RISK_FACTORS, SEEDS, VARIANT_FEATURES, XGB_PARAMS, load_design,
                                    predict_average, save_fits, score_release, write_design)
from clinvar_watch.spark import get_spark  # noqa: E402


def metrics(y, p, ks=(100, 1000, 10000, 100000)):
    from sklearn.metrics import average_precision_score, roc_auc_score
    order = np.argsort(-p, kind="stable")
    out = {"n": int(len(y)), "positives": int(y.sum()), "base_rate": float(y.mean()),
           "auroc": float(roc_auc_score(y, p)), "average_precision": float(average_precision_score(y, p))}
    for k in ks:
        if k <= len(y):
            out[f"hits_top_{k}"] = int(y[order[:k]].sum())
    return out


def curves(y, p, points=120):
    """ROC and precision-recall curves thinned to a few points, for plotting."""
    from sklearn.metrics import precision_recall_curve, roc_curve
    fpr, tpr, _ = roc_curve(y, p)
    prec, rec, _ = precision_recall_curve(y, p)
    pick = lambda n: np.unique(np.linspace(0, n - 1, points).astype(int))  # noqa: E731
    i, j = pick(len(fpr)), pick(len(prec))
    return {"roc": [[round(float(a), 5), round(float(b), 5)] for a, b in zip(fpr[i], tpr[i])],
            "pr": [[round(float(a), 5), round(float(b), 5)] for a, b in zip(rec[j], prec[j])]}


def fit_xgb(train_seqs, valid_seqs, columns, rounds=None):
    """One fit per seed. With a validation cut-off, a fit keeps the trees up to its best
    validation score (it stops when PATIENCE more trees bring no gain); otherwise it grows
    the number of trees given for its seed. Returns the fits, the trees kept in each, the
    seconds used and the number of training rows."""
    import xgboost as xgb
    Xt, yt, _ = load_design(PARQUET_DIR, train_seqs, columns)
    dtrain = xgb.DMatrix(Xt, label=yt, feature_names=list(columns), nthread=-1)
    dvalid = None
    if rounds is None:
        Xv, yv, _ = load_design(PARQUET_DIR, valid_seqs, columns)
        dvalid = xgb.DMatrix(Xv, label=yv, feature_names=list(columns), nthread=-1)
    t0 = time.time()
    fits, kept = [], []
    for i, seed in enumerate(SEEDS):
        params = dict(XGB_PARAMS, seed=seed)
        if dvalid is not None:
            booster = xgb.train(params, dtrain, MAX_ROUNDS, evals=[(dvalid, "valid")],
                                early_stopping_rounds=PATIENCE, verbose_eval=False)
            n = booster.best_iteration + 1
            booster = booster[:n]
        else:
            n = rounds[i]
            booster = xgb.train(params, dtrain, n)
        fits.append(booster)
        kept.append(n)
    return fits, kept, time.time() - t0, len(yt)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--skip-mllib-gbt", action="store_true")
    ap.add_argument("--exclude-cutoffs", nargs="*", default=[],
                    help="cut-off months to leave out altogether")
    ap.add_argument("--train-from", default="2020-07",
                    help="first cut-off month to learn from (default: the first one after the source "
                         "files switch layout), or 'all'")
    a = ap.parse_args()

    spark = get_spark("clinvar-watch train", shuffle_partitions=64)
    write_design(spark, PARQUET_DIR)
    design = spark.read.parquet(str(PARQUET_DIR / "design"))
    cut = (design.groupBy("cutoff_seq", "cutoff_month").agg({"label": "max", "*": "count"})
           .orderBy("cutoff_seq").collect())
    month_of = {r["cutoff_seq"]: r["cutoff_month"] for r in cut}
    labelled = [r["cutoff_seq"] for r in cut if r["max(label)"] is not None]
    to_score = [r["cutoff_seq"] for r in cut if r["max(label)"] is None][-2:]
    usable = [q for q in labelled if month_of[q] not in a.exclude_cutoffs]
    train_s, valid_s, test_s = usable[:-2], usable[-2:-1], usable[-1:]
    names = lambda seqs: [month_of[q] for q in seqs]  # noqa: E731

    # Learn only from cut-offs whose features mean the same as today's (see the top of this file).
    not_used = []
    if a.train_from != "all":
        not_used = [q for q in train_s if month_of[q] < a.train_from]
        train_s = [q for q in train_s if month_of[q] >= a.train_from]
    print(f"train {names(train_s)}\nvalidation {names(valid_s)}\ntest {names(test_s)}\n"
          f"score {names(to_score)}", flush=True)
    report = {"split": {"train": names(train_s), "validation": names(valid_s), "test": names(test_s),
                        "score": names(to_score),
                        "left_out": sorted(set(names(not_used)) | set(a.exclude_cutoffs)),
                        "why_left_out": "source files in the older layout: no molecular consequence, "
                                        "and labels crossed the line far more often"},
              "horizon_months": 12, "models": {},
              "cutoffs": [{"month": r["cutoff_month"], "variants": r["count(1)"]} for r in cut]}

    # ---- Spark MLlib: logistic regression on the study's risk factors ----------------
    from pyspark.ml.classification import GBTClassifier, LogisticRegression
    from pyspark.ml.feature import StandardScaler, VectorAssembler
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import functions as F

    as_double = lambda df: df.withColumn("label", F.col("label").cast("double"))  # noqa: E731
    fit_df = as_double(design.where(F.col("cutoff_seq").isin(train_s + valid_s)))
    test_df = as_double(design.where(F.col("cutoff_seq").isin(test_s)))
    pred_dir = PARQUET_DIR / "test_predictions"

    def spark_scores(model_df, name):
        (model_df.select("variation_id", "label", vector_to_array("probability")[1].alias("p"))
         .write.mode("overwrite").parquet(str(pred_dir / name)))
        import pyarrow.parquet as pq
        t = pq.read_table(str(pred_dir / name))
        return t["label"].to_numpy().astype(np.int8), t["p"].to_numpy().astype(np.float64)

    t0 = time.time()
    asm = VectorAssembler(inputCols=RISK_FACTORS, outputCol="raw")
    scaler = StandardScaler(inputCol="raw", outputCol="x", withMean=False, withStd=True)
    train_vec = asm.transform(fit_df)
    scaler_model = scaler.fit(train_vec)
    lr_model = LogisticRegression(featuresCol="x", labelCol="label", maxIter=100, regParam=1e-5) \
        .fit(scaler_model.transform(train_vec))
    lr_seconds = time.time() - t0
    y_lr, p_lr = spark_scores(lr_model.transform(scaler_model.transform(asm.transform(test_df))), "logistic")
    report["models"]["logistic_risk_factors"] = {
        "name": "Logistic regression on the study's risk factors", "engine": "Spark MLlib",
        "features": len(RISK_FACTORS), "train_rows": fit_df.count(), "fit_seconds": round(lr_seconds, 1),
        "test": metrics(y_lr, p_lr), "curves": curves(y_lr, p_lr)}
    print("logistic:", report["models"]["logistic_risk_factors"]["test"], flush=True)

    # ---- Spark MLlib: gradient-boosted trees on all features ---------------------------
    if not a.skip_mllib_gbt:
        t0 = time.time()
        # Keep every positive and one negative in ten; weights restore the balance.
        sampled = (fit_df.withColumn("u", F.rand(seed=7))
                   .where((F.col("label") == 1) | (F.col("u") < 0.1))
                   .withColumn("w", F.when(F.col("label") == 1, 1.0).otherwise(10.0)))
        asm_all = VectorAssembler(inputCols=ALL_FEATURES, outputCol="x")
        gbt = GBTClassifier(featuresCol="x", labelCol="label", weightCol="w", maxIter=60, maxDepth=6,
                            stepSize=0.1, subsamplingRate=0.8, maxBins=64, seed=7)
        train_gbt = asm_all.transform(sampled).select("x", "label", "w").cache()
        n_gbt = train_gbt.count()
        gbt_model = gbt.fit(train_gbt)
        gbt_seconds = time.time() - t0
        y_g, p_g = spark_scores(gbt_model.transform(asm_all.transform(test_df)), "mllib_gbt")
        report["models"]["mllib_gbt_all"] = {
            "name": "Gradient-boosted trees, all features", "engine": "Spark MLlib",
            "features": len(ALL_FEATURES), "trees": 60, "train_rows": n_gbt,
            "fit_seconds": round(gbt_seconds, 1), "test": metrics(y_g, p_g), "curves": curves(y_g, p_g),
            "note": "trained on every positive and a tenth of the negatives, with weights"}
        print("mllib gbt:", report["models"]["mllib_gbt_all"]["test"], flush=True)
        train_gbt.unpersist()
    spark.stop()

    # ---- XGBoost on the same design table ------------------------------------------------
    Xte_all, yte, vid_te = load_design(PARQUET_DIR, test_s, ALL_FEATURES)
    for key, name, cols in (
            ("xgb_variant_table", "Gradient-boosted trees, per-variant features only", VARIANT_FEATURES),
            ("xgb_all", "Gradient-boosted trees, all features", ALL_FEATURES)):
        fits, rounds, seconds, n_train = fit_xgb(train_s, valid_s, cols)
        Xte = Xte_all if cols is ALL_FEATURES else load_design(PARQUET_DIR, test_s, cols)[0]
        p = predict_average(fits, Xte, cols)
        single = []
        for seed, n, fit in zip(SEEDS, rounds, fits):
            m = metrics(yte, predict_average([fit], Xte, cols))
            single.append({"seed": seed, "trees": n, "auroc": round(m["auroc"], 4),
                           **{k: m[k] for k in ("hits_top_1000", "hits_top_10000", "hits_top_100000")}})
        report["models"][key] = {"name": name, "engine": "XGBoost (histogram method, CPU)",
                                 "features": len(cols), "fits_averaged": len(fits), "trees": sum(rounds),
                                 "trees_each": rounds, "train_rows": n_train,
                                 "fit_seconds": round(seconds, 1),
                                 "test": metrics(yte, p), "curves": curves(yte, p),
                                 "single_fits_test": single}
        print(key, report["models"][key]["test"], f"{rounds} trees, {seconds:.0f}s", flush=True)
        print("   single fits, hits in the top 10,000:", [s["hits_top_10000"] for s in single], flush=True)
        if key == "xgb_all":
            best_rounds, p_test, test_fits = rounds, p, fits

    # Importance of each feature in the tested model (share of total gain, over its fits).
    gain = {}
    for fit in test_fits:
        for f, g in fit.get_score(importance_type="total_gain").items():
            gain[f] = gain.get(f, 0.0) + g
    total = sum(gain.values()) or 1.0
    report["feature_importance"] = [
        {"feature": f, "plain": PLAIN.get(f, f), "share_of_gain": round(g / total, 4),
         "group": "lab submissions" if f in LAB_NUMERIC else "per-variant table"}
        for f, g in sorted(gain.items(), key=lambda kv: -kv[1])]
    report["gain_share_lab_submissions"] = round(
        sum(g for f, g in gain.items() if f in LAB_NUMERIC) / total, 4)

    # What happened to the variants ranked highest on the test cut-off.
    import pyarrow as pa
    import pyarrow.parquet as pq
    order = np.argsort(-p_test, kind="stable")
    rank = np.empty(len(order), dtype=np.int32)
    rank[order] = np.arange(1, len(order) + 1, dtype=np.int32)
    pred_dir.mkdir(exist_ok=True)
    pq.write_table(pa.table({"variation_id": vid_te, "label": yte.astype(np.int8),
                             "score": p_test.astype(np.float32), "rank": rank}),
                   str(pred_dir / "xgb_all.parquet"))
    report["test_ranking"] = [
        {"top": k, "crossed": int(yte[order[:k]].sum()), "precision": round(float(yte[order[:k]].mean()), 4),
         "share_of_all_crossings": round(float(yte[order[:k]].sum() / max(1, yte.sum())), 4)}
        for k in (100, 1000, 10000, 100000) if k <= len(yte)]
    bands = np.quantile(p_test, [0, .5, .9, .99, .999, 1.0])
    report["calibration"] = []
    for lo, hi in zip(bands[:-1], bands[1:]):
        m = (p_test >= lo) & (p_test <= hi)
        report["calibration"].append({"from": float(lo), "to": float(hi), "n": int(m.sum()),
                                      "mean_predicted": float(p_test[m].mean()),
                                      "observed": float(yte[m].mean())})

    # ---- Final model: refit on every labelled cut-off, then score the unlabelled releases ----
    final_rounds = [int(n * 1.1) + 1 for n in best_rounds]
    final_s = train_s + valid_s + test_s
    final, _, seconds, n_final = fit_xgb(final_s, None, ALL_FEATURES, rounds=final_rounds)
    save_fits(PARQUET_DIR, final)
    report["final_model"] = {"trained_on": names(final_s), "train_rows": n_final,
                             "fits_averaged": len(final), "trees": sum(final_rounds),
                             "fit_seconds": round(seconds, 1),
                             "scored": [dict(score_release(PARQUET_DIR, q), month=month_of[q])
                                        for q in to_score]}
    print("final model:", report["final_model"], flush=True)

    (RESULTS_DIR / "model_report.json").write_text(json.dumps(report, indent=1))
    print("wrote", RESULTS_DIR / "model_report.json")


if __name__ == "__main__":
    main()
