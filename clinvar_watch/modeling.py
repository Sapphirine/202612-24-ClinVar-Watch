"""Feature lists shared by the training and scoring code.

The raw feature table (jobs/07_features.py) has text columns such as the category.
design_sql() turns them into 0/1 columns, so that Spark MLlib and XGBoost are trained
on exactly the same numbers.
"""

# Columns that the published study's per-variant table could already provide.
VARIANT_NUMERIC = [
    "n_submissions", "n_genes", "age_months", "past_changes", "past_crossings",
    "past_conflict_changes", "changes_24m", "months_since_change",
    "gene_variants", "gene_cross_rate_36m",
]

# Columns that need the history of each lab's own report: new in this project.
LAB_NUMERIC = [
    "n_scv", "n_labs", "n_sub_path", "n_sub_vus", "n_sub_benign", "n_sub_other",
    "n_sub_categories", "n_sub_opposite", "share_sub_opposite", "n_sub_criteria",
    "n_sub_expert", "n_sub_clinical_testing", "n_sub_literature_only", "n_sub_comment",
    "mean_comment_len", "n_citations", "max_scv_version", "years_since_newest_eval",
    "years_since_oldest_eval", "max_lab_cross_rate", "mean_lab_cross_rate",
    "max_lab_change_rate", "max_lab_size", "sub_new_12m", "sub_changed_12m",
    "sub_removed_12m", "sub_changed_ever", "sub_crossings_ever",
]

ONE_HOT = {
    "category": ["P", "LP", "P/LP", "VUS", "LB", "B", "B/LB"],
    "review_tier": ["expert", "multiple_labs_agree", "single_lab_with_criteria", "no_criteria",
                    "conflicting"],
    "consequence_class": ["missense", "nonsense", "frameshift", "splice", "synonymous",
                          "inframe", "noncoding", "other", "unknown"],
    "vtype": ["snv", "deletion", "duplication", "insertion", "indel", "microsatellite",
              "copy_number", "other"],
}

VTYPE_SQL = """CASE
    WHEN lower(variant_type) LIKE '%single nucleotide%' THEN 'snv'
    WHEN lower(variant_type) LIKE '%copy number%' THEN 'copy_number'
    WHEN lower(variant_type) = 'deletion' THEN 'deletion'
    WHEN lower(variant_type) = 'duplication' THEN 'duplication'
    WHEN lower(variant_type) = 'insertion' THEN 'insertion'
    WHEN lower(variant_type) = 'indel' THEN 'indel'
    WHEN lower(variant_type) LIKE '%microsatellite%' THEN 'microsatellite'
    ELSE 'other' END"""


def _slug(value):
    return value.lower().replace("/", "_").replace(" ", "_")


def one_hot_names(column):
    return [f"{column}__{_slug(v)}" for v in ONE_HOT[column]]


ONE_HOT_COLUMNS = [n for c in ONE_HOT for n in one_hot_names(c)]

# The three feature sets that are compared.
RISK_FACTORS = (one_hot_names("category") + one_hot_names("review_tier")
                + one_hot_names("consequence_class") + ["log_n_submissions", "age_months"])
VARIANT_FEATURES = ONE_HOT_COLUMNS + VARIANT_NUMERIC
ALL_FEATURES = ONE_HOT_COLUMNS + VARIANT_NUMERIC + LAB_NUMERIC

# Settings of the boosted trees in XGBoost, shared by training (jobs/08_train.py) and by the
# timing on a CPU and a GPU (jobs/19_gpu_timing.py), so both fit the same model.
XGB_PARAMS = {"objective": "binary:logistic", "eval_metric": "aucpr", "tree_method": "hist",
              "max_depth": 6, "eta": 0.08, "subsample": 0.8, "colsample_bytree": 0.8,
              "min_child_weight": 5, "lambda": 1.0, "max_bin": 256}
MAX_ROUNDS, PATIENCE = 2000, 60  # a fit stops when PATIENCE more trees bring no gain on the validation cut-off
SEEDS = (7, 1, 2, 3, 4)          # one fit per seed; a model is the average of the fits

KEYS = ["cutoff_seq", "cutoff_month", "variation_id", "label", "gene", "category", "side"]


def design_sql(table="features"):
    """SELECT that yields the keys, every numeric feature and every 0/1 column."""
    parts = list(KEYS)
    parts += [f"CAST({c} AS DOUBLE) AS {c}" for c in VARIANT_NUMERIC + LAB_NUMERIC]
    parts.append("ln(1 + n_submissions) AS log_n_submissions")
    for column, values in ONE_HOT.items():
        source = f"({VTYPE_SQL})" if column == "vtype" else column
        for v in values:
            parts.append(f"CASE WHEN {source} = '{v}' THEN 1.0 ELSE 0.0 END AS {column}__{_slug(v)}")
    return "SELECT " + ",\n       ".join(parts) + f"\nFROM {table}"


# Plain-language names, used on the dashboard and the slides.
PLAIN = {
    "n_submissions": "number of submissions on the record",
    "n_genes": "number of genes the variant overlaps",
    "age_months": "months since the variant first appeared",
    "past_changes": "earlier changes of the combined label",
    "past_crossings": "earlier crossings of the care-changing line",
    "past_conflict_changes": "earlier moves into or out of 'conflicting'",
    "changes_24m": "label changes in the last 24 months",
    "months_since_change": "months since the last label change",
    "gene_variants": "number of variants in the same gene",
    "gene_cross_rate_36m": "share of the gene's variants that crossed in the last 36 months",
    "n_scv": "number of lab submissions",
    "n_labs": "number of labs",
    "n_sub_path": "submissions that say disease-causing",
    "n_sub_vus": "submissions that say uncertain",
    "n_sub_benign": "submissions that say harmless",
    "n_sub_other": "submissions with another kind of label",
    "n_sub_categories": "number of different labels among the labs",
    "n_sub_opposite": "submissions on the other side of the line",
    "share_sub_opposite": "share of submissions on the other side of the line",
    "n_sub_criteria": "submissions that state their criteria",
    "n_sub_expert": "submissions from an expert panel",
    "n_sub_clinical_testing": "submissions from clinical testing",
    "n_sub_literature_only": "submissions based on literature only",
    "n_sub_comment": "submissions with a written comment",
    "mean_comment_len": "average length of the written comments",
    "n_citations": "papers cited by the labs",
    "max_scv_version": "highest revision number of a submission",
    "years_since_newest_eval": "years since the newest lab evaluation",
    "years_since_oldest_eval": "years since the oldest lab evaluation",
    "max_lab_cross_rate": "past rate of side changes of the most changeable lab",
    "mean_lab_cross_rate": "average past rate of side changes of the labs",
    "max_lab_change_rate": "past rate of label changes of the most changeable lab",
    "max_lab_size": "size of the largest lab that reported it",
    "sub_new_12m": "submissions added in the last 12 months",
    "sub_changed_12m": "lab labels changed in the last 12 months",
    "sub_removed_12m": "submissions withdrawn in the last 12 months",
    "sub_changed_ever": "lab label changes so far",
    "sub_crossings_ever": "lab labels that changed side so far",
    "log_n_submissions": "number of submissions (log)",
}
for _col, _vals in ONE_HOT.items():
    for _v in _vals:
        _label = {"category": "current label is", "review_tier": "review status is",
                  "consequence_class": "consequence is", "vtype": "variant type is"}[_col]
        PLAIN[f"{_col}__{_slug(_v)}"] = f"{_label} {_v.replace('_', ' ')}"


# ---------------------------------------------------------------------------
# Reading the design table and scoring one release
# ---------------------------------------------------------------------------

def write_design(spark, parquet_dir, seqs=None):
    """Turn the feature table into the numeric design table (all cut-offs, or some)."""
    feats = spark.read.parquet(str(parquet_dir / "features"))
    if seqs is not None:
        feats = feats.where(feats.cutoff_seq.isin([int(q) for q in seqs]))
    feats.createOrReplaceTempView("features_in")
    (spark.sql(design_sql("features_in")).repartition("cutoff_seq").write.mode("overwrite")
     .option("partitionOverwriteMode", "static" if seqs is None else "dynamic")
     .partitionBy("cutoff_seq").parquet(str(parquet_dir / "design")))


def load_design(parquet_dir, seqs, columns):
    """Read some cut-offs of the design table into numpy arrays: X, y (-1 = no label), ids."""
    import numpy as np
    import pyarrow.dataset as ds
    dataset = ds.dataset(str(parquet_dir / "design"), partitioning="hive")
    table = dataset.to_table(columns=["variation_id", "label"] + list(columns),
                             filter=ds.field("cutoff_seq").isin([int(q) for q in seqs]))
    X = np.column_stack([table[c].to_numpy(zero_copy_only=False).astype(np.float32) for c in columns])
    label = table["label"].to_numpy(zero_copy_only=False)
    y = np.nan_to_num(label.astype(np.float32), nan=-1).astype(np.int8)
    return X, y, table["variation_id"].to_numpy()


MODEL_DIR = "watch_model"


def save_fits(parquet_dir, boosters):
    """Save the fits that make up the watch-list model (one file each)."""
    folder = parquet_dir / MODEL_DIR
    folder.mkdir(exist_ok=True)
    for old in folder.glob("fit_*.json"):
        old.unlink()
    for i, booster in enumerate(boosters):
        booster.save_model(str(folder / f"fit_{i}.json"))


def load_fits(parquet_dir):
    import xgboost as xgb
    fits = []
    for path in sorted((parquet_dir / MODEL_DIR).glob("fit_*.json")):
        booster = xgb.Booster()
        booster.load_model(str(path))
        fits.append(booster)
    if not fits:
        raise FileNotFoundError(f"no saved model in {parquet_dir / MODEL_DIR}: run jobs/08_train.py")
    return fits


def predict_average(boosters, X, columns, contributions=False):
    """The answer of several fits together: the average of their log-odds, turned into a
    probability. With contributions=True, also how much each feature pushed that
    log-odds up or down (the fits' contributions, averaged)."""
    import numpy as np
    import xgboost as xgb
    d = xgb.DMatrix(X, feature_names=list(columns), nthread=-1)
    margin = np.mean([b.predict(d, output_margin=True) for b in boosters], axis=0)
    p = 1.0 / (1.0 + np.exp(-margin.astype(np.float64)))
    if not contributions:
        return p
    return p, np.mean([b.predict(d, pred_contribs=True)[:, :-1] for b in boosters], axis=0)


def score_release(parquet_dir, seq, top=5000):
    """Score every variant of one release with the saved model; keep reasons for the top ones.

    Writes scores/seq=NNN/scores.parquet (variation_id, score, rank) and
    watch_reasons/seq=NNN/reasons.parquet. Returns a few counts.
    """
    import json

    import numpy as np
    import pyarrow as pa
    import pyarrow.parquet as pq

    boosters = load_fits(parquet_dir)
    X, _, vid = load_design(parquet_dir, [seq], ALL_FEATURES)
    score = predict_average(boosters, X, ALL_FEATURES)
    order = np.argsort(-score, kind="stable")
    rank = np.empty(len(score), dtype=np.int32)
    rank[order] = np.arange(1, len(score) + 1, dtype=np.int32)
    head = order[:top]
    contrib = predict_average(boosters, X[head], ALL_FEATURES, contributions=True)[1]
    reasons = []
    for row, x in zip(contrib, X[head]):
        best = np.argsort(-row)[:3]
        reasons.append(json.dumps([{"feature": ALL_FEATURES[i], "plain": PLAIN.get(ALL_FEATURES[i]),
                                    "value": round(float(x[i]), 4), "push": round(float(row[i]), 3)}
                                   for i in best if row[i] > 0]))
    out = parquet_dir / "scores" / f"seq={int(seq):03d}"
    out.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"variation_id": vid, "score": score.astype(np.float32), "rank": rank}),
                   str(out / "scores.parquet"))
    out = parquet_dir / "watch_reasons" / f"seq={int(seq):03d}"
    out.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"variation_id": vid[head], "score": score[head].astype(np.float32),
                             "rank": rank[head], "reasons": reasons}), str(out / "reasons.parquet"))
    return {"seq": int(seq), "variants_scored": int(len(score)),
            "expected_crossings_12m": round(float(score.sum()), 1),
            "score_at_rank_1000": float(score[order[min(999, len(order) - 1)]])}
