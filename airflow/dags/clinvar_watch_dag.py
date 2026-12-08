"""ClinVar Watch: load a newly published ClinVar copy and update every result.

Runs every morning. The first task asks NCBI whether a copy exists that the store does
not hold yet (a monthly copy, or the weekly copy in between). If not, the run stops
there and the remaining tasks are skipped. If yes:

  check_ncbi -> download -> parse -> history -> events -+-> features -> score ----------------+-> serving -> export -> report
                                                        +-> evidence_candidates -> evidence_tag -+

Each task starts one job of the project with the project's own Python environment
(bin/run), so Airflow itself needs nothing but the standard operators. Every job can be
run again safely: finished work is skipped or overwritten with the same result.
"""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT = os.environ.get("CLINVAR_WATCH_PROJECT",
                         os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
RUN = f"cd '{PROJECT}' && bin/run"
DATA = os.environ.get("CLINVAR_WATCH_DATA", os.path.join(os.path.dirname(PROJECT), "clinvar_watch_data"))
SEQ = f"$(python3 -c \"import json;print(json.load(open('{DATA}/pending_release.json'))['seq'])\")"

default_args = {"owner": "ly2680", "retries": 1, "retry_delay": timedelta(minutes=5)}

with DAG(
    dag_id="clinvar_watch",
    description="Load each new ClinVar copy; update changes, watch list, evidence tags and dashboard",
    start_date=datetime(2026, 12, 1),
    schedule="0 6 * * *",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["clinvar", "e6893"],
) as dag:

    check_ncbi = BashOperator(
        task_id="check_ncbi",
        bash_command=f"{RUN} -m clinvar_watch.ingest check",
        skip_on_exit_code=99, retries=0,
        doc_md="Ask NCBI for a copy that is not in the store yet. Exit code 99 = nothing new.")

    download = BashOperator(
        task_id="download",
        bash_command=f"{RUN} -m clinvar_watch.ingest download",
        execution_timeout=timedelta(hours=3),
        doc_md="Fetch the release file (about 6 GB) with resume.")

    parse = BashOperator(
        task_id="parse",
        bash_command=f"{RUN} jobs/02_parse.py --cores 4",
        execution_timeout=timedelta(hours=2),
        doc_md="Step 1: stream the XML into Parquet (one row per lab submission).")

    history = BashOperator(
        task_id="history",
        bash_command=f"{RUN} jobs/04_history.py --seq {SEQ}",
        doc_md="Step 2a: add the new release to the two history tables.")

    events = BashOperator(
        task_id="events",
        bash_command=f"{RUN} jobs/05_events.py",
        doc_md="Step 2b: Spark SQL window functions find new, changed and withdrawn submissions.")

    features = BashOperator(
        task_id="features",
        bash_command=f"{RUN} jobs/07_features.py --latest",
        doc_md="Step 3a: feature rows for the new release.")

    score = BashOperator(
        task_id="score",
        bash_command=f"{RUN} jobs/09_score.py --seq {SEQ}",
        doc_md="Step 3c: the saved model ranks every variant: the new watch list.")

    evidence_candidates = BashOperator(
        task_id="evidence_candidates",
        bash_command=f"{RUN} jobs/10_evidence_candidates.py",
        doc_md="Step 4a: labs that moved a variant across the line, with their notes.")

    evidence_tag = BashOperator(
        task_id="evidence_tag",
        bash_command=(f"cd '{PROJECT}' && bin/llm_server start && "
                      f"bin/run jobs/11_evidence_tag.py --only-seq {SEQ}; status=$?; "
                      "bin/llm_server stop-if-started; exit $status"),
        execution_timeout=timedelta(hours=3),
        doc_md="Step 4b: the open language model on this machine's GPU names the evidence.")

    serving = BashOperator(
        task_id="serving",
        bash_command=f"{RUN} jobs/14_serving.py",
        doc_md="Compress the histories into runs sorted by variant, for millisecond lookups.")

    export = BashOperator(
        task_id="export",
        bash_command=f"{RUN} jobs/15_export.py",
        doc_md="Write the small files the dashboard reads.")

    report = BashOperator(
        task_id="report",
        bash_command=f"{RUN} jobs/16_run_report.py --seq {SEQ}",
        doc_md="One short summary of what the new copy changed.")

    check_ncbi >> download >> parse >> history >> events
    events >> features >> score >> serving
    events >> evidence_candidates >> evidence_tag >> serving
    serving >> export >> report
