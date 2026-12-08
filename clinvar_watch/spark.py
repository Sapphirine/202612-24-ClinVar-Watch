"""One place that starts Spark, so every job uses the same settings.

On a laptop the jobs run in Spark's local mode (all cores of one machine). The same
jobs run on a cluster by setting SPARK_MASTER, for example to yarn on Dataproc, and
CLINVAR_WATCH_DATA to a bucket path.
"""
import os
import sys

from .config import TMP_DIR

_JAVA_CANDIDATES = (
    os.environ.get("JAVA_HOME"),
    "/opt/anaconda3/envs/bigdata_hw2/lib/jvm",
)


def get_spark(app, cores=None, driver_memory="28g", shuffle_partitions=None):
    for cand in _JAVA_CANDIDATES:
        if cand and os.path.exists(os.path.join(cand, "bin", "java")):
            os.environ["JAVA_HOME"] = cand
            break
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    from pyspark.sql import SparkSession

    cores = cores or int(os.environ.get("CLINVAR_WATCH_CORES", max(2, (os.cpu_count() or 4) - 2)))
    master = os.environ.get("SPARK_MASTER", f"local[{cores}]")
    builder = (SparkSession.builder.appName(app).master(master)
               .config("spark.driver.memory", driver_memory)
               .config("spark.driver.maxResultSize", "4g")
               .config("spark.local.dir", str(TMP_DIR))
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", str(shuffle_partitions or cores * 4))
               .config("spark.sql.adaptive.enabled", "true")
               .config("spark.sql.parquet.compression.codec", "zstd")
               .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
               .config("spark.ui.showConsoleProgress", "false")
               .config("spark.python.worker.reuse", "false"))
    if master.startswith("local"):
        # On one machine Spark talks only to itself. Without this it binds to whatever address the
        # machine's name resolves to, and fails to start when the network has changed (another Wi-Fi,
        # a new address from the router) and that name still points at the old address.
        builder = (builder.config("spark.driver.bindAddress", "127.0.0.1")
                   .config("spark.driver.host", "127.0.0.1"))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
