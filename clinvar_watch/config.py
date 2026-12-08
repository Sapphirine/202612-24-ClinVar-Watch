"""Paths and constants shared by every job.

Code and small result tables live in the project folder. Raw release files and
Parquet tables are large, so they live in DATA_ROOT: by default the folder
clinvar_watch_data next to the project folder (set CLINVAR_WATCH_DATA to move it).
Spark's scratch files go to the system's temporary folder (set CLINVAR_WATCH_TMP to move it).
"""
import os
import tempfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATA_ROOT = Path(os.environ.get("CLINVAR_WATCH_DATA", PROJECT_ROOT.parent / "clinvar_watch_data"))

RAW_DIR = DATA_ROOT / "raw"            # release files as downloaded (.xml.gz)
PARQUET_DIR = DATA_ROOT / "parquet"    # tables written by the Spark jobs
LOG_DIR = DATA_ROOT / "logs"
TMP_DIR = Path(os.environ.get("CLINVAR_WATCH_TMP", Path(tempfile.gettempdir()) / "clinvar_watch_tmp"))

MANIFEST_DIR = PROJECT_ROOT / "manifest"
RESULTS_DIR = PROJECT_ROOT / "results"
DASHBOARD_DATA_DIR = PROJECT_ROOT / "dashboard" / "data"

NCBI_XML_BASE = "https://ftp.ncbi.nlm.nih.gov/pub/clinvar/xml/"

# The published study (Liang et al., Genome Medicine, 2026) ends with this monthly copy.
PAPER_LAST_MONTH = "2025-07"

# The first build loads every monthly copy up to this month in one go. Later copies,
# monthly or weekly, come in one at a time through the scheduled pipeline (airflow/dags)
# and are listed in manifest/added_releases.csv.
BACKFILL_LAST_MONTH = os.environ.get("CLINVAR_WATCH_BACKFILL_LAST", "2026-11")

for _d in (RAW_DIR, PARQUET_DIR, LOG_DIR, TMP_DIR, RESULTS_DIR):
    _d.mkdir(parents=True, exist_ok=True)

# Files of the published study, used only to check that this pipeline reproduces it.
PAPER_DIR = Path(os.environ.get(
    "CLINVAR_PAPER_DIR", Path.home() / "Library/CloudStorage/Dropbox/ClinVar_GenomMedicine"))
PAPER_HISTORY_CSV = PAPER_DIR / "classification_history_20260219_024805.csv"
PAPER_EVENTS_CSV = (PAPER_DIR / "revision_analyses/external_dependencies/ClinVar Research Project"
                    / "data/reclassification_events_detail.csv")
PAPER_MONTHLY_CSV = PAPER_DIR / "revision_analyses/outputs/monthly_timeseries.csv"


def gene_sql(alias):
    """SQL for the gene shown for a variant: the symbol in the variant's own name, as in
    "NM_000059.4(BRCA2):c.632-1G>C", and only if the name has none, the first gene listed in
    the record (which can be a nearby regulatory element such as LOC102724058)."""
    return (f"coalesce(nullif(regexp_extract({alias}.name, '[(]([A-Za-z0-9.-]+)[)]:', 1), ''), "
            f"{alias}.gene)")
