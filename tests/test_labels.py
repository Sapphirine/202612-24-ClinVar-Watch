"""The label rules exist twice: in Python (clinvar_watch/labels.py, used by the parser
checks and the notes step) and as Spark SQL (used by the big tables). This test runs
both on every distinct label string in the store and fails if they ever disagree.

Usage: bin/run tests/test_labels.py        (or: pytest tests/test_labels.py)
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from clinvar_watch import labels  # noqa: E402
from clinvar_watch.config import PARQUET_DIR  # noqa: E402
from clinvar_watch.spark import get_spark  # noqa: E402

FIXED = {  # label -> (study's rule, project rule)
    "Pathogenic": ("P", "P"),
    "Likely pathogenic": ("LP", "LP"),
    "Pathogenic/Likely pathogenic": ("P/LP", "P/LP"),
    "Uncertain significance": ("VUS", "VUS"),
    "Likely benign": ("LB", "LB"),
    "Benign": ("B", "B"),
    "Benign/Likely benign": ("B/LB", "B/LB"),
    "Conflicting interpretations of pathogenicity": ("Conflicting", "Conflicting"),
    "Conflicting classifications of pathogenicity": ("Conflicting", "Conflicting"),
    "drug response": ("Other", "Other"),
    None: ("Other", "Other"),
    "": ("Other", "Other"),
}
OLD_WORDING = {  # wording ClinVar used before December 2013 -> project rule
    "no known pathogenicity": "B",
    "probably not pathogenic": "LB",
    "probably pathogenic": "LP",
    "variant of unknown significance": "VUS",
}


def test_fixed_examples():
    for text, (paper, project) in FIXED.items():
        assert labels.paper_categorize(text) == paper, (text, labels.paper_categorize(text), paper)
        assert labels.categorize(text) == project, (text, labels.categorize(text), project)
    for text, project in OLD_WORDING.items():
        assert labels.categorize(text) == project, (text, labels.categorize(text), project)


def test_python_and_sql_agree():
    spark = get_spark("test_labels", cores=4, driver_memory="6g")
    found = None
    for table, col in (("variant_month", "classification"), ("variant_month", "paper_classification"),
                       ("submission_month", "classification")):
        path = PARQUET_DIR / table
        if not path.exists():
            continue
        part = spark.read.parquet(str(path)).select(col).distinct().toDF("label")
        found = part if found is None else found.union(part)
    assert found is not None, "no history tables yet: run jobs/04_history.py first"
    found.distinct().createOrReplaceTempView("l")
    rows = spark.sql(f"SELECT label, {labels.paper_category_sql('label')} AS paper, "
                     f"{labels.category_sql('label')} AS project FROM l").collect()
    spark.stop()
    wrong = [(r["label"], r["paper"], labels.paper_categorize(r["label"]), r["project"], labels.categorize(r["label"]))
             for r in rows
             if r["paper"] != labels.paper_categorize(r["label"]) or r["project"] != labels.categorize(r["label"])]
    assert not wrong, f"{len(wrong)} of {len(rows)} label strings disagree, for example {wrong[:5]}"
    return len(rows)


if __name__ == "__main__":
    test_fixed_examples()
    n = test_python_and_sql_agree()
    print(f"label rules: {len(FIXED) + len(OLD_WORDING)} fixed examples pass; Python and Spark SQL agree on all {n:,} distinct label strings")
