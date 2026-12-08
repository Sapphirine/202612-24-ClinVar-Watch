"""Local Airflow settings (loaded by every Airflow process started through bin/airflow).

macOS: forking an already-initialised Airflow process is unreliable (tasks hang or are
killed right after the fork), so the StandardTaskRunner is told it cannot fork and
starts every task as a fresh process instead.
"""
import sys

if sys.platform == "darwin":
    from airflow.task.task_runner import standard_task_runner

    standard_task_runner.CAN_FORK = False
