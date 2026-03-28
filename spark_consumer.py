#!/usr/bin/env python3
# spark-submit --master spark://master:7077 --deploy-mode client \
#   --packages \
#     org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,\
#     org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1 \
#   --name kafka_spark_iceberg_ingestion spark_consumer.py store_sales [config_path]
#
# tmux new -s ingestion_run
# spark-submit --master spark://master:7077 --deploy-mode client --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1 --name kafka_spark_iceberg_ingestion spark_consumer.py store_sales 2>&1 | tee  logs/ingestion_$(date +%Y%m%d_%H%M%S).log
#
# tmux ls
# tmux attach -t ingestion_run
# 
# spark-submit --master spark://master:7077 --deploy-mode client --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1 --name kafka_spark_iceberg_ingestion spark_consumer.py store_sales
#
# alles neu starten / beenden:
# $SPARK_HOME/sbin/stop-all.sh
# $SPARK_HOME/sbin/start-all.sh
#
#
# worker befehle:
# $SPARK_HOME/sbin/stop-workers.sh
# $SPARK_HOME/sbin/start-workers.sh
#
# HINWEIS:
# - Falls dein Cluster keinen Internet-Zugriff hat oder --packages nicht sauber auf Executors landet,
#   versucht das Script zusätzlich automatisch Iceberg Runtime JARs auf dem Driver zu finden und via sc.addJar()
#   an die Executors zu verteilen.

import json
import os
import sys
import time
import subprocess
import glob
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional, List, Union

from pyspark.sql.types import (
    StringType, IntegerType, LongType, ShortType, ByteType,
    FloatType, DoubleType, DecimalType, BooleanType, DateType, TimestampType
)

# Pfade für Module setzen
sys.path.append("/home/ubuntu/work/spark")

import tpcds_schema_config as tpcds
from lakehouse_metrics_collector import StreamingMetricsCollector
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, split
from pyspark.sql import functions as F


# ----------------------------
# Config helpers
# ----------------------------
DEFAULT_CONFIG_PATH = Path.home() / "work" / "spark" / "lakehouse_pipeline_config.json"


def load_config(path: Path) -> dict:
    if not path.exists():
        raise FileNotFoundError(f"Config not found: {path}")
    return json.loads(path.read_text(encoding="utf-8"))


def apply_pattern(
    pattern: str,
    dataset: str = "",
    scale_factor: Optional[int] = None,
    table: str = "",
    *,
    # run_id / experiment tokens (optional)
    scenario: Optional[str] = None,
    rep: Optional[str] = None,
    table_name: Optional[str] = None,
    max_offsets_per_trigger: Optional[int] = None,
    now_utc: Optional[str] = None
) -> str:
    if not pattern:
        return ""

    ds = dataset or ""
    tbl = table_name or table or ""
    sf = "" if scale_factor is None else str(int(scale_factor))

    out = pattern

    # existing tokens (consumer-friendly)
    out = out.replace("{dataset}", ds)
    out = out.replace("{dataset_upper}", ds.upper())
    out = out.replace("{scale_factor}", sf)
    out = out.replace("{table}", tbl)

    # extended tokens (run_id-friendly)
    out = out.replace("{scenario}", (str(scenario or "").strip() or "NA"))
    out = out.replace("{rep}", (str(rep or "").strip() or "00"))
    out = out.replace("{table_name}", tbl)
    out = out.replace("{maxOffsetsPerTrigger}",
                      "" if max_offsets_per_trigger is None else str(int(max_offsets_per_trigger)))

    # time token
    if "{nowUtc}" in out:
        out = out.replace(
            "{nowUtc}",
            now_utc or datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%SZ")
        )

    return out


def find_workload(cfg: dict, table_name: str) -> dict:
    for w in cfg.get("workloads", []):
        if w.get("table_name") == table_name:
            return w
    raise KeyError(f"Workload for table_name='{table_name}' not found in config")


def hdfs_uri_to_path(uri: str, namenode_uri: str) -> str:
    """
    Convert 'hdfs://master:9000/tmp/x' -> '/tmp/x' for hdfs dfs commands.
    If it doesn't match, return uri (hdfs cli can usually still handle it).
    """
    if uri.startswith(namenode_uri):
        return uri[len(namenode_uri):] or "/"
    return uri


def _as_list(v: Union[str, List[str], None]) -> List[str]:
    if v is None:
        return []
    if isinstance(v, list):
        return [str(x).strip() for x in v if str(x).strip()]
    s = str(v).strip()
    if not s:
        return []
    # allow comma-separated
    return [p.strip() for p in s.split(",") if p.strip()]


def build_spark_packages(env: dict) -> str:
    """
    Build a safe spark.jars.packages string.
    - You can set env.spark.packages (list or comma-string)
    - You can set env.spark.kafka_package
    - You can set env.iceberg.runtime_package OR (env.iceberg.spark_runtime + env.iceberg.version)
    """
    spark_env = (env.get("spark", {}) or {})
    iceberg_env = (env.get("iceberg", {}) or {})

    # Default: keep your current kafka package pinned, but allow override in config
    kafka_pkg = spark_env.get("kafka_package", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0")

    # Iceberg runtime package:
    # Prefer explicit runtime_package. Else build from iceberg version + runtime selector.
    runtime_pkg = iceberg_env.get("runtime_package")
    if not runtime_pkg:
        iceberg_version = iceberg_env.get("version")  # recommend to set in config
        spark_runtime = iceberg_env.get("spark_runtime", "3.5_2.12")  # e.g. "3.5_2.12"
        if iceberg_version:
            runtime_pkg = f"org.apache.iceberg:iceberg-spark-runtime-{spark_runtime}:{iceberg_version}"

    extra_pkgs = _as_list(spark_env.get("packages"))

    pkgs = []
    if kafka_pkg:
        pkgs.append(kafka_pkg)
    if runtime_pkg:
        pkgs.append(runtime_pkg)
    pkgs.extend([p for p in extra_pkgs if p not in pkgs])

    return ",".join(pkgs)


def create_sink_table_sql(table_name: str, sink_table: str) -> str:
    # hardcoded CREATE statements per table (extend as needed)
    if table_name == "store_sales":
        return f"""
CREATE TABLE {sink_table} (
    ss_sold_date_sk         INT,
    ss_sold_time_sk         INT,
    ss_item_sk              INT,
    ss_customer_sk          INT,
    ss_cdemo_sk             INT,
    ss_hdemo_sk             INT,
    ss_addr_sk              INT,
    ss_store_sk             INT,
    ss_promo_sk             INT,
    ss_ticket_number        BIGINT,
    ss_quantity             INT,
    ss_wholesale_cost       DECIMAL(7,2),
    ss_list_price           DECIMAL(7,2),
    ss_sales_price          DECIMAL(7,2),
    ss_ext_discount_amt     DECIMAL(7,2),
    ss_ext_sales_price      DECIMAL(7,2),
    ss_ext_wholesale_cost   DECIMAL(7,2),
    ss_ext_list_price       DECIMAL(7,2),
    ss_ext_tax              DECIMAL(7,2),
    ss_coupon_amt           DECIMAL(7,2),
    ss_net_paid             DECIMAL(7,2),
    ss_net_paid_inc_tax     DECIMAL(7,2),
    ss_net_profit           DECIMAL(7,2)
)
USING iceberg
TBLPROPERTIES (
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd'
)
""".strip()

    raise ValueError(f"No hardcoded CREATE TABLE SQL defined for table_name='{table_name}'")


def is_fatal_classpath_error(e: Exception) -> bool:
    msg = str(e)
    # Typical fatal signatures we saw in your logs
    return (
        "ClassNotFoundException" in msg
        or "SparkWrite$WriterFactory" in msg
        or "DataSourceRDDPartition" in msg
        or "List$SerializationProxy" in msg
        or "ClassCastException" in msg
    )


def join_hdfs_uri(base: str, *parts: str) -> str:
    b = (base or "").rstrip("/")
    p = "/".join([str(x).strip("/").strip() for x in parts if str(x).strip()])
    return f"{b}/{p}" if p else b


def parse_iceberg_identifier(ident: str):
    # expected: <catalog>.<db>.<table>
    parts = (ident or "").split(".")
    if len(parts) != 3:
        raise ValueError(f"Expected '<catalog>.<db>.<table>', got: {ident}")
    return parts[0], parts[1], parts[2]


def preflight_iceberg_read(spark: SparkSession, sink_table: str) -> None:
    """
    Executes a tiny Iceberg read that must run on executors.
    If Iceberg classes are missing on executors, this fails EARLY with a clear message.
    """
    try:
        # This triggers executor-side scan planning/execution for Iceberg.
        spark.sql(f"SELECT * FROM {sink_table} LIMIT 1").collect()
        # Also try metadata table access (often used by your metrics collector).
        spark.sql(f"SELECT * FROM {sink_table}.snapshots LIMIT 1").collect()
        print("[PREFLIGHT] Iceberg read OK on executors.")
    except Exception as e:
        print("\n[PREFLIGHT] ERROR: Iceberg read failed on executors.")
        print("This typically means: Iceberg runtime JAR is on the DRIVER but NOT on EXECUTORS,")
        print("or Spark versions/JARs are mismatched between driver and workers.\n")
        print(f"Sink table: {sink_table}")
        print(f"Exception: {e}\n")
        print("Fix options:")
        print("  1) Ensure spark-submit includes the Iceberg runtime package (and correct version).")
        print("  2) Ensure all workers run the same Spark version as the driver.")
        print("  3) Ensure jars are distributed (no offline/permission issues).")
        raise


def recreate_sink_table(
    spark: SparkSession,
    *,
    sink_table: str,
    iceberg_warehouse: str,
    namenode_uri: str,
    table_name: str
) -> None:
    catalog, db, tbl = parse_iceberg_identifier(sink_table)

    # 1) DROP
    spark.sql(f"DROP TABLE IF EXISTS {sink_table}")

    # 2) delete physical path: <warehouse>/<db>/<table>
    table_hdfs_uri = join_hdfs_uri(iceberg_warehouse, db, tbl)
    table_hdfs_path = hdfs_uri_to_path(table_hdfs_uri, namenode_uri)
    print(f"[CLEANUP] Deleting physical data under: {table_hdfs_uri}")
    subprocess.run(["hdfs", "dfs", "-rm", "-r", "-f", table_hdfs_path], check=False)

    # 3) CREATE DB + CREATE TABLE
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {catalog}.{db}")
    spark.sql(create_sink_table_sql(table_name, sink_table))


def ship_local_jars_if_present(spark: SparkSession, patterns: List[str], search_dirs: List[Path]) -> List[str]:
    """
    Try to find local JARs on the driver and ship them to executors with sc.addJar().
    This helps when:
      - driver has Iceberg runtime in SPARK_HOME/jars or ~/.ivy2/jars
      - executors do NOT get the jar (ClassNotFoundException on executors)

    Returns list of jar paths shipped.
    """
    sc = spark.sparkContext
    shipped = []

    def add_jar(jar_path: str):
        try:
            sc.addJar(jar_path)
            shipped.append(jar_path)
            print(f"[JAR-SHIP] addJar: {jar_path}")
        except Exception as e:
            print(f"[JAR-SHIP] WARNING: Could not addJar({jar_path}): {e}")

    # Collect candidate jar files
    candidates = set()
    for d in search_dirs:
        if not d.exists():
            continue
        for pat in patterns:
            for p in glob.glob(str(d / pat)):
                candidates.add(p)

    for jar in sorted(candidates):
        add_jar(jar)

    if not shipped:
        print("[JAR-SHIP] No matching local JARs found to ship.")
    return shipped


# ----------------------------
# Main
# ----------------------------
def main():
    if len(sys.argv) < 2:
        print("Usage: spark_consumer.py <table_name> [pipeline_config_path]", file=sys.stderr)
        sys.exit(2)

    table_name = sys.argv[1]

    cfg_path = (
        Path(sys.argv[2]) if len(sys.argv) >= 3
        else Path(os.getenv("PIPELINE_CONFIG")) if os.getenv("PIPELINE_CONFIG")
        else DEFAULT_CONFIG_PATH
    )
    cfg = load_config(cfg_path)

    env = cfg.get("env", {})
    patterns = cfg.get("patterns", {})
    run = cfg.get("run", {})
    defaults = cfg.get("defaults", {})
    consumer_defaults = defaults.get("consumer", {})

    workload = find_workload(cfg, table_name)
    overrides = workload.get("overrides", {}) or {}
    _topic_overrides = (overrides.get("topic") or {})  # reserved; currently not used

    dataset = run.get("dataset", "tpcds")
    rep = run.get("rep", "01")
    run_id_template = patterns.get("run_id", "")
    scale_factor = int(run.get("scale_factor", 1))
    scenario = run.get("scenario", "B1")

    # Consumer settings
    starting_offsets = consumer_defaults.get("startingOffsets", "earliest")
    include_headers = bool(consumer_defaults.get("includeHeaders", True))
    trigger_interval = consumer_defaults.get("triggerInterval", "0 seconds")
    kafka_max_offsets_per_trigger = int(consumer_defaults.get("maxOffsetsPerTrigger", 20000))
    metrics_table = consumer_defaults.get("metrics_table", "iceberg.LAKEHOUSE_TPCDS.metrics_ingestion")

    # If true: fail fast on fatal classpath / version mismatch errors
    fail_fast_on_fatal_errors = bool(run.get("fail_fast_on_fatal_errors", True))

    # Build topic / sink table / checkpoint URI from patterns
    topic_pattern = patterns.get("topic", "dev.{dataset}.sf{scale_factor}.{table}.v1")
    sink_table_pattern = patterns.get(
        "sink_table",
        "iceberg.LAKEHOUSE_{dataset_upper}_SF{scale_factor}.{table}_bronze"
    )
    checkpoint_pattern = patterns.get(
        "checkpoint_path",
        "hdfs://master:9000/tmp/kafka_ckpt/{dataset}/sf{scale_factor}/{table}"
    )

    checkpoint_uri = apply_pattern(checkpoint_pattern, dataset=dataset, scale_factor=scale_factor, table=table_name)
    sink_table = apply_pattern(sink_table_pattern, dataset=dataset, scale_factor=scale_factor, table=table_name)
    topic = apply_pattern(topic_pattern, dataset=dataset, scale_factor=scale_factor, table=table_name)

    run_id = apply_pattern(
        run_id_template,
        scale_factor=scale_factor,
        table_name=table_name,
        scenario=scenario,
        rep=rep,
        max_offsets_per_trigger=kafka_max_offsets_per_trigger
    )

    # HDFS namenode URI for cleanup
    namenode_uri = (env.get("hdfs", {}) or {}).get("namenode_uri", "hdfs://master:9000")
    checkpoint_hdfs_path = hdfs_uri_to_path(checkpoint_uri, namenode_uri)

    # Kafka bootstrap servers
    kafka_bootstrap_servers = ((env.get("kafka", {}) or {}).get("bootstrap_servers")) or "172.16.31.94:9092"

    # Spark/Iceberg env
    spark_master = ((env.get("spark", {}) or {}).get("master")) or "spark://master:7077"
    spark_tz = ((env.get("spark", {}) or {}).get("timezone")) or "UTC"
    iceberg_env = env.get("iceberg", {}) or {}
    iceberg_catalog = iceberg_env.get("catalog", "iceberg")
    iceberg_warehouse = iceberg_env.get("warehouse", "hdfs://master:9000/iceberg_warehouse")

    # cleanup behavior
    cleanup_checkpoint = bool(run.get("cleanup_checkpoint", True))
    cleanup_metrics_for_run = bool(run.get("cleanup_metrics_for_run", False))  # kept but not used
    cleanup_sink_table = bool(run.get("cleanup_sink_table", True))

    # Spark dependency distribution options
    spark_packages = build_spark_packages(env)
    spark_extra_jars = _as_list(((env.get("spark", {}) or {}).get("jars")))  # optional: list of jar URIs/paths

    # ----------------------------
    # Spark Session
    # ----------------------------
    builder = (
        SparkSession.builder
            .appName("kafka_spark_iceberg_ingestion")
            .config(f"spark.sql.catalog.{iceberg_catalog}", "org.apache.iceberg.spark.SparkCatalog")
            .config(f"spark.sql.catalog.{iceberg_catalog}.type", "hadoop")
            .config(f"spark.sql.catalog.{iceberg_catalog}.warehouse", iceberg_warehouse)
            .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.streaming.stopGracefullyOnShutdown", "true")
            .config("spark.sql.session.timeZone", spark_tz)
            .master(spark_master)
    )

    # Prefer packages distribution (driver resolves, Spark distributes to executors)
    if spark_packages:
        builder = builder.config("spark.jars.packages", spark_packages)

    # Optional: explicit jar paths/URIs (useful offline)
    if spark_extra_jars:
        builder = builder.config("spark.jars", ",".join(spark_extra_jars))

    spark = builder.getOrCreate()

    # Print Spark version early (helps detect driver/worker mismatch)
    try:
        print(f"[ENV] Spark version (driver): {spark.version}")
    except Exception:
        pass

    # ----------------------------
    # metrics table
    # ----------------------------
    metrics_cols = set()
    try:
        metrics_cols = set(spark.table(metrics_table).columns)
    except Exception:
        metrics_cols = set()

    # ----------------------------
    # Ensure Iceberg runtime JAR is shipped to executors (best-effort)
    # ----------------------------
    # 1) Search in SPARK_HOME/jars (common when Iceberg jar is manually installed)
    spark_home = Path(os.getenv("SPARK_HOME", "/usr/local/spark"))
    # 2) Search in ivy cache (common when --packages was used)
    ivy_dir = Path(os.getenv("SPARK_IVY_DIR", str(Path.home() / ".ivy2" / "jars")))
    # 3) Extra common locations
    extra_dirs = [
        spark_home / "jars",
        Path("/usr/local/spark/jars"),
        Path("/opt/spark/jars"),
        ivy_dir,
        Path.home() / ".ivy2" / "jars",
    ]

    # Patterns: try to catch the fat runtime jar (preferred)
    jar_patterns = [
        "iceberg-spark-runtime-*.jar",
        "iceberg-spark-*.jar",
        "iceberg-core-*.jar",
    ]

    ship_local_jars_if_present(spark, jar_patterns, extra_dirs)

    # ----------------------------
    # Harden casting to Iceberg sink schema
    # ----------------------------
    def _cast_expr(col_name: str, target_type):
        c = F.col(col_name)

        # keep strings as strings
        if isinstance(target_type, StringType):
            return c.cast("string").alias(col_name)

        # normalize to trimmed string; empty -> NULL
        s = F.trim(c.cast("string"))
        s = F.when((s == "") | s.isNull(), F.lit(None)).otherwise(s)

        if isinstance(target_type, DateType):
            return F.to_date(s).alias(col_name)

        if isinstance(target_type, TimestampType):
            return F.to_timestamp(s).alias(col_name)

        return s.cast(target_type).alias(col_name)

    def cast_to_iceberg_schema(df: DataFrame, schema) -> DataFrame:
        exprs = []
        for f in schema.fields:
            if f.name in df.columns:
                exprs.append(_cast_expr(f.name, f.dataType))
        return df.select(*exprs)

    # ----------------------------
    # Print resolved config
    # ----------------------------
    print("=== Consumer Config (resolved) ===")
    print(f"Config path:            {cfg_path}")
    print(f"Run ID:                 {run_id}")
    print(f"Dataset/SF:             {dataset} / sf{scale_factor}")
    print(f"Table:                  {table_name}")
    print(f"Topic:                  {topic}")
    print(f"Kafka bootstrap:        {kafka_bootstrap_servers}")
    print(f"startingOffsets:        {starting_offsets}")
    print(f"maxOffsetsPerTrigger:   {kafka_max_offsets_per_trigger}")
    print(f"triggerInterval:        {trigger_interval}")
    print(f"includeHeaders:         {include_headers}")
    print(f"Sink table:             {sink_table}")
    print(f"Metrics table:          {metrics_table}")
    print(f"Checkpoint URI:         {checkpoint_uri}")
    print(f"Checkpoint HDFS path:   {checkpoint_hdfs_path}")
    print(f"Cleanup checkpoint:     {cleanup_checkpoint}")
    print(f"Cleanup sink table:     {cleanup_sink_table}")
    print(f"Fail fast on fatal:     {fail_fast_on_fatal_errors}")
    print(f"spark.jars.packages:    {spark_packages if spark_packages else '<not set>'}")
    print(f"spark.jars:             {','.join(spark_extra_jars) if spark_extra_jars else '<not set>'}")
    print("=================================")

    # ----------------------------
    # Cleanup
    # ----------------------------
    if cleanup_checkpoint:
        print("Cleanup: removing checkpoint...")
        subprocess.run(["hdfs", "dfs", "-rm", "-r", "-f", checkpoint_hdfs_path], check=False)

    if cleanup_sink_table:
        print("Cleanup: recreating sink table (DROP + purge HDFS path + CREATE)...")
        recreate_sink_table(
            spark,
            sink_table=sink_table,
            iceberg_warehouse=iceberg_warehouse,
            namenode_uri=namenode_uri,
            table_name=table_name
        )

    if cleanup_metrics_for_run:
        print("NOTE: cleanup_metrics_for_run=true, but mode keeps metrics history (skipping).")

    # ----------------------------
    # Preflight: make sure Iceberg works on executors BEFORE starting streaming
    # ----------------------------
    preflight_iceberg_read(spark, sink_table)

    # ----------------------------
    # Load sink table schema ONCE (driver)
    # ----------------------------
    sink_schema = spark.table(sink_table).schema

    # ----------------------------
    # Kafka Source & Parsing
    # ----------------------------
    df = (
        spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
            .option("subscribe", topic)
            .option("startingOffsets", starting_offsets)
            .option("maxOffsetsPerTrigger", kafka_max_offsets_per_trigger)
            .option("includeHeaders", str(include_headers).lower())
            .load()
    )

    raw = col("value").cast("string")
    cols = split(raw, "\\|", -1)

    meta_cols = [
        col("key").cast("string").alias("k"),
        col("value").alias("value_raw"),
        raw.alias("line"),
        col("timestamp").alias("kafka_timestamp"),
        col("headers"),
    ]
    payload_cols = tpcds.get_parsed_columns(cols, table_name)
    parsed = df.select(*(meta_cols + payload_cols))

    write_cols = tpcds.get_write_columns(table_name)

    # ----------------------------
    # Collector
    # ----------------------------
    metrics_collector = StreamingMetricsCollector(
        spark=spark,
        source_topic=topic,
        sink_table=sink_table,
        metrics_table=metrics_table,
        kafka_max_offsets_per_trigger=kafka_max_offsets_per_trigger
    )

    # ----------------------------
    # foreachBatch
    # ----------------------------
    def process_and_record_metrics(batch_df: DataFrame, micro_batch_id: int):
        t_trigger_start_perf = time.perf_counter()
        print(f"\n--- Processing Batch ID: {micro_batch_id} ---")

        data_to_write = batch_df.select(*write_cols)

        # Cast to Iceberg sink schema BEFORE append
        data_to_write = cast_to_iceberg_schema(data_to_write, sink_schema)

        sc = batch_df.sparkSession.sparkContext
        tracker = sc.statusTracker()

        # input bytes (raw kafka payload)
        raw_bytes_row = batch_df.select(F.sum(F.length(F.col("value_raw"))).alias("b")).first()
        batch_raw_total_input_bytes = int(raw_bytes_row["b"]) if raw_bytes_row and raw_bytes_row["b"] else 0

        batch_start_ts = datetime.now(timezone.utc)
        commit_success = False
        iceberg_append_wall_time_ms = 0
        job_group_id = f"iceberg_batch_{micro_batch_id}_{int(time.time() * 1000)}"
        my_jobs = []

        t_append_start_ms: Optional[int] = None
        t_append_end_ms: Optional[int] = None
        t_start: Optional[float] = None
        jobs_before = set()
        write_error: Optional[str] = None

        try:
            sc.setJobGroup(job_group_id, f"Iceberg Write {micro_batch_id}", interruptOnCancel=False)
            jobs_before = set(tracker.getJobIdsForGroup(job_group_id))

            t_start = time.perf_counter()
            t_append_start_ms = int(time.time() * 1000)

            data_to_write.writeTo(sink_table).append()
            commit_success = True

        except Exception as e:
            write_error = str(e)
            print(f"!!! WRITE FAILED: {e}")
            commit_success = False

            # If it's the known fatal classpath/version mismatch, optionally fail fast
            if fail_fast_on_fatal_errors and is_fatal_classpath_error(e):
                print("\n[FATAL] Detected classpath/version mismatch error during Iceberg write.")
                print("Stopping streaming to avoid repeated failures.")
                # Stop all active streams from this SparkSession
                try:
                    for s in spark.streams.active:
                        s.stop()
                except Exception:
                    pass
                raise

        finally:
            t_append_end_ms = int(time.time() * 1000)
            iceberg_append_wall_time_ms = int((time.perf_counter() - t_start) * 1000) if t_start else 0

            try:
                jobs_after = set(tracker.getJobIdsForGroup(job_group_id))
                my_jobs = sorted(list(jobs_after - jobs_before))
            except Exception:
                my_jobs = []

            sc.setJobGroup(None, None)

            if t_append_start_ms is None:
                t_append_start_ms = t_append_end_ms

        # ----------------------------
        # Metrics: NEVER crash the stream because metrics collection failed
        # ----------------------------
        metrics_row = None
        try:
            # record_metrics_for_batch may query Iceberg metadata (snapshots, etc.).
            # If the write failed or jars are wrong, this can also fail.
            metrics_row = metrics_collector.record_metrics_for_batch(
                batch_df=batch_df,
                micro_batch_id=micro_batch_id,
                commit_success=commit_success,
                batch_start_ts=batch_start_ts,
                iceberg_append_wall_time_ms=iceberg_append_wall_time_ms,
                file_format="parquet",
                ingestion_type="streaming",
                batch_raw_total_input_bytes=batch_raw_total_input_bytes,
                scale_factor=scale_factor,
                job_ids=my_jobs,
                t_append_start_ms=t_append_start_ms,
                t_append_end_ms=t_append_end_ms,
                trigger_start_perf=t_trigger_start_perf
            )
        except Exception as e:
            print(f"[METRICS] WARNING: record_metrics_for_batch failed (skipping metrics write): {e}")
            metrics_row = None

        if metrics_row is not None:
            if run_id and "run_id" in metrics_cols:
                metrics_row = metrics_row.withColumn("run_id", F.lit(run_id))

            # Optional: if metrics table has error column(s), attach write_error
            if write_error:
                if "error_message" in metrics_cols:
                    metrics_row = metrics_row.withColumn("error_message", F.lit(write_error))
                if "error_stage" in metrics_cols:
                    metrics_row = metrics_row.withColumn("error_stage", F.lit("iceberg_append"))

            try:
                metrics_row.writeTo(metrics_table).append()
                print(f"SUCCESS: Metrics for batch {micro_batch_id} recorded.")
            except Exception as e:
                print(f"[METRICS] ERROR: Failed to write metrics (skipping): {e}")

    # Stop any existing streams in this session (safety)
    for s in spark.streams.active:
        s.stop()

    query = (
        parsed.writeStream
            .option("checkpointLocation", checkpoint_uri)
            .trigger(processingTime=trigger_interval)
            .foreachBatch(process_and_record_metrics)
            .start()
    )

    print(f"Stream started. Waiting for data on topic: {topic}...")

    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        print("\nUser interrupted. Stopping stream...")
        query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
