# lakehouse_metrics.py

import json
import os
import psutil
import requests
import threading
import time
import urllib.request
import urllib.error

from datetime import datetime, timezone
from prometheus_client import Gauge, start_http_server
from pyspark.sql import functions as F, types as T, DataFrame
from pyspark.sql import SparkSession
from typing import Dict, Optional

# In-memory store: batchId -> durations dict
_BATCH_DURATIONS: Dict[int, Dict[str, int]] = {}
_LISTENER_ATTACHED = False

_PROC = psutil.Process(os.getpid())
DRIVER_MEM_GB_G = Gauge("driver_memory_gb", "Driver resident memory in GB")


def avg_file_size_mib_v0(spark, sink_table: str, snapshot_id: Optional[int] = None) -> float:
    """
    Average size of the output DATA files written by the sink (MiB).

    Definition:
      "Average size of the output files written by the sink (in MiB) in the Iceberg snapshot
       produced by the micro-batch. Only DATA files are considered; delete files are excluded."

    Args:
      spark: Active SparkSession.
      sink_table: Fully qualified Iceberg table name, e.g. lakehouse.`LAKEHOUSE_TPCDS_SF1`.your_sink.
      snapshot_id: Optional explicit Iceberg snapshot_id to evaluate. If None, the latest snapshot is used.

    Returns:
      float: Average file size in MiB for DATA files created in the selected snapshot.
             Returns 0.0 if the table has no snapshots or the snapshot produced no DATA files.
    """
    # Sicherstellen, dass wir den neuesten Stand der Tabelle sehen
    _refresh_table(spark, sink_table)

    # 1. Snapshot ID ermitteln (falls nicht übergeben)
    sid = snapshot_id
    if sid is None:
        sid = latest_snapshot_id(spark, sink_table)

    # Wenn es immer noch keinen Snapshot gibt (z.B. erster Batch fehlgeschlagen), 0 zurückgeben
    if sid is None:
        return 0.0

    # 2. SQL Abfrage gegen die '.entries' Metadaten-Tabelle
    # - Wir nutzen die übergebene 'sid'
    # - status = 1 bedeutet 'ADDED' (Dateien, die in diesem Snapshot neu hinzugekommen sind)
    # - In '.entries' sind die Datei-Infos im Struct 'data_file' verpackt
    query = f"""
      SELECT COALESCE(AVG(data_file.file_size_in_bytes)/1024.0/1024.0, 0.0) AS avg_mb
      FROM {sink_table}.entries
      WHERE snapshot_id = {int(sid)}
        AND status = 1
        AND data_file.content = 0
    """

    try:
        row = spark.sql(query).first()
        return float(row.avg_mb) if row and row.avg_mb is not None else 0.0
    except Exception as e:
        print(f"[MetricsLib] Warning computing file size: {e}")
        return 0.0


def avg_file_size_mib(spark, sink_table: str, snapshot_id: Optional[int] = None) -> Optional[float]:
    _refresh_table(spark, sink_table)

    sid = snapshot_id if snapshot_id is not None else latest_snapshot_id(spark, sink_table)
    if sid is None:
        return None

    query = f"""
      SELECT AVG(data_file.file_size_in_bytes)/1024.0/1024.0 AS avg_mb
      FROM {sink_table}.entries
      WHERE snapshot_id = {int(sid)}
        AND status = 1
        AND data_file.content = 0
    """
    try:
        row = spark.sql(query).first()
        # Wenn Snapshot existiert, aber keine DATA-Files: AVG -> NULL => dann 0.0 ist “echter” Wert
        return 0.0 if (row is None or row.avg_mb is None) else float(row.avg_mb)
    except Exception as e:
        print(f"[MetricsLib] Warning computing file size: {e}")
        return None

def avg_record_size_mib_v0(total_volume_bytes: int, total_count: int) -> float:
    """
    Calculates the average record size in MiB.
    Conversion: Bytes / 1024^2
    """
    if not total_count or total_count == 0:
        return 0.0

    # Calculation in Bytes, then convert to MiB
    avg_bytes = total_volume_bytes / total_count
    return float(avg_bytes / (1024 * 1024))


def avg_record_size_mib(total_volume_bytes: int, total_count: int) -> Optional[float]:
    """
    Calculates the average record size in MiB.
    Conversion: Bytes / 1024^2
    """
    if not total_count or total_count <= 0:
        return None
    avg_bytes = total_volume_bytes / total_count
    return float(avg_bytes / (1024 * 1024))


def batch_scheduling_delay_ms(durations: Optional[Dict[str, int]]) -> Optional[int]:
    """
    Berechnet die Scheduling-Verzögerung aus einem gegebenen Dictionary von Dauern.

    Args:
        durations: Ein Dictionary, das die "durationMs" eines Streaming-Batches enthält.

    Returns:
        int milliseconds oder None, wenn keine Dauern verfügbar sind.
    """
    # Die Funktion ist jetzt viel einfacher. Sie kümmert sich nicht mehr darum, wie die Daten herkommen.
    if not durations:
        return None

    trigger = int(durations.get("triggerExecution", 0))
    parts = int(durations.get("addBatch", 0)) + int(durations.get("getBatch", 0)) + int(durations.get("latestOffset", 0)) + int(durations.get("walCommit", 0))
    delay = trigger - parts
    return max(delay, 0)


def commit_overhead_ratio_v0(data_write_duration_ms: int, metadata_commit_duration_ms: int) -> float:
    """
    Berechnet die Iceberg-Penalty basierend auf der reinen Verarbeitungszeit.
    Formel: commit_ms / (write_ms + commit_ms)
    """
    if data_write_duration_ms is None or metadata_commit_duration_ms is None:
        return 0.0

    total_active_ms = data_write_duration_ms + metadata_commit_duration_ms

    if total_active_ms == 0:
        return 0.0

    return round(metadata_commit_duration_ms / total_active_ms, 4)


def commit_overhead_ratio(data_write_duration_ms: Optional[int], metadata_commit_duration_ms: Optional[int]) -> Optional[float]:
    """
    Berechnet die Iceberg-Penalty basierend auf der reinen Verarbeitungszeit.
    Formel: commit_ms / (write_ms + commit_ms)
    """
    if data_write_duration_ms is None or metadata_commit_duration_ms is None:
        return None
    total = data_write_duration_ms + metadata_commit_duration_ms
    if total <= 0:
        return None
    return round(metadata_commit_duration_ms / total, 4)

def compression_codec_v0(spark: SparkSession, target_table_name: str) -> str:
    """
    Goal: Identify the storage compression codec from Iceberg properties.
    Returns: The codec string if defined, otherwise an empty string.
    """
    try:
        # Abfrage der Iceberg Table Properties
        df_props = spark.sql(f"SHOW TBLPROPERTIES {target_table_name}")

        # Wir filtern nach dem Iceberg-spezifischen Key für Parquet
        row = df_props.filter("key = 'write.parquet.compression-codec'").select("value").first()

        return str(row[0]) if row else ""
    except Exception:
        # Bei Fehlern (z.B. Tabelle nicht gefunden) liefern wir einen leeren String
        return ""

def compression_codec(spark: SparkSession, target_table_name: str) -> Optional[str]:
    """
    Goal: Identify the storage compression codec from Iceberg properties.
    Returns: The codec string if defined, otherwise an empty string.
    """
    try:
        df_props = spark.sql(f"SHOW TBLPROPERTIES {target_table_name}")
        row = df_props.filter("key = 'write.parquet.compression-codec'").select("value").first()
        return None if (row is None or row[0] is None or str(row[0]).strip() == "") else str(row[0])
    except Exception:
        return None

def compression_ratio_v0(spark: SparkSession, sink_table: str, batch_raw_total_input_bytes: int, snapshot_id: int) -> float:
    """
    Goal: Calculate exact compression ratio using measured input and reported sink size.
    """
    try:
        raw_input_bytes = float(batch_raw_total_input_bytes or 0)
        if raw_input_bytes <= 0 or snapshot_id is None:
            return 1.0

        output_bytes = float(_iceberg_added_files_size_bytes(spark, sink_table, snapshot_id))
        if output_bytes <= 0:
            return 1.0

        return round(raw_input_bytes / output_bytes, 2)
    except Exception:
        return 1.0


def compression_ratio(spark: SparkSession, sink_table: str, batch_raw_total_input_bytes: int, snapshot_id: Optional[int]) -> Optional[float]:
    """
    Goal: Calculate exact compression ratio using measured input and reported sink size.
    """
    try:
        raw_input_bytes = float(batch_raw_total_input_bytes) if batch_raw_total_input_bytes is not None else 0.0
        if raw_input_bytes <= 0 or snapshot_id is None:
            return None

        output_bytes = float(_iceberg_added_files_size_bytes(spark, sink_table, snapshot_id))
        if output_bytes <= 0:
            return None

        return round(raw_input_bytes / output_bytes, 2)
    except Exception:
        return None


def cpu_usage_avg(
    spark,
    *,
    # Task-metrics backend (preferred if you collect per-batch task metrics):
    total_executor_cpu_ms: Optional[float] = None,   # sum of TaskMetrics.executorCpuTime (ms) across all tasks in the batch
    execution_time_sec: Optional[float] = None,      # wall time of the micro-batch
    total_executor_cores: Optional[int] = None,      # sum of cores across all active executors during the batch

    # Prometheus backend (alternative when you expose executor metrics via JMX Exporter):
    prometheus_base_url: Optional[str] = None,       # e.g. "http://prometheus:9090"
    promql_selector: Optional[str] = None,           # label selector for executors, e.g. '{job="spark",role="executor",app_id="..."}'
    window_start_ms: Optional[int] = None,           # batch start time (epoch ms)
    window_end_ms: Optional[int] = None,             # batch end time   (epoch ms)
    prom_step_seconds: int = 15                      # resolution for query_range
) -> float:
    """
    Compute average executor CPU utilization (percent, 0–100) for a micro-batch.

    You can use ONE of the two backends:

    1) Task-metrics backend (most precise per batch):
       Provide total_executor_cpu_ms, execution_time_sec, total_executor_cores.
       Formula:
         cpu_% = 100 * total_executor_cpu_ms / (execution_time_sec * 1000 * total_executor_cores)

    2) Prometheus backend (infra-grade, smooth over wall time):
       Provide prometheus_base_url, promql_selector, window_start_ms, window_end_ms, total_executor_cores.
       We query:
         sum(rate(process_cpu_seconds_total{<selector>}[1m]))
       over the window and average it; then:
         cpu_% = 100 * avg_cpu_seconds_per_sec / total_executor_cores

       Note:
         process_cpu_seconds_total increases by *CPU seconds* (already summed over cores).
         If all executors are captured by the selector, dividing by total cores gives utilization fraction.

    Returns:
      float in [0, 100]. Returns 0.0 if inputs are insufficient or denominators are zero.
    """
    # --- Backend 1: Task-metrics ------------------------------------------------
    if total_executor_cpu_ms is not None:
        if not execution_time_sec or not total_executor_cores:
            raise ValueError("For task-metrics backend, pass execution_time_sec and total_executor_cores.")
        denom = execution_time_sec * 1000.0 * float(total_executor_cores)
        if denom <= 0:
            return 0.0
        return max(0.0, min(100.0, 100.0 * float(total_executor_cpu_ms) / denom))

    # --- Backend 2: Prometheus --------------------------------------------------
    if all(v is not None for v in [prometheus_base_url, promql_selector, window_start_ms, window_end_ms, total_executor_cores]):
        if total_executor_cores <= 0 or window_end_ms <= window_start_ms:
            return 0.0

        # Build PromQL: average CPU seconds per second across executors in the window
        promql = f"sum(rate(process_cpu_seconds_total{promql_selector}[1m]))"
        params = {
            "query": promql,
            "start": window_start_ms / 1000.0,
            "end":   window_end_ms / 1000.0,
            "step":  prom_step_seconds
        }
        url = f"{prometheus_base_url.rstrip('/')}/api/v1/query_range"
        r = requests.get(url, params=params, timeout=10)
        r.raise_for_status()
        payload = r.json()
        if payload.get("status") != "success":
            return 0.0

        # Average over the time window
        series = payload.get("data", {}).get("result", [])
        if not series:
            return 0.0
        # result is a list of series; each has 'values': [[ts, value_str], ...]
        # Since we used sum(...), there should typically be one series; but sum again to be safe.
        total = 0.0
        count = 0
        for s in series:
            for ts, val in s.get("values", []):
                try:
                    total += float(val)
                    count += 1
                except Exception:
                    pass
        if count == 0:
            return 0.0
        avg_cpu_seconds_per_sec = total / count

        # Normalize by cores and convert to percent
        return max(0.0, min(100.0, 100.0 * avg_cpu_seconds_per_sec / float(total_executor_cores)))

    # If neither backend is fully specified:
    raise ValueError(
        "Provide either task-metrics inputs (total_executor_cpu_ms, execution_time_sec, total_executor_cores) "
        "OR Prometheus inputs (prometheus_base_url, promql_selector, window_start_ms, window_end_ms, total_executor_cores)."
    )


def disk_spill_mb(
    spark,
    *,
    # Preferred backend: pass exact batch sum from a TaskMetrics collector (bytes)
    total_disk_spill_bytes: Optional[int] = None,

    # Prometheus backend (if you expose executor counters via JMX Exporter):
    prometheus_base_url: Optional[str] = None,         # e.g. "http://prometheus:9090"
    promql_selector: Optional[str] = None,             # e.g. '{job="spark",role="executor",app_id="..."}'
    window_start_ms: Optional[int] = None,             # batch start (epoch ms)
    window_end_ms: Optional[int] = None,               # batch end   (epoch ms)
    metric_name: str = "spark_executor_disk_bytes_spilled_total",
    step_seconds: int = 15
) -> float:
    """
    Total disk spill for the micro-batch in MiB.

    Priority:
      1) Task-metrics backend (exact per batch): use total_disk_spill_bytes (sum of TaskMetrics.diskBytesSpilled).
      2) Prometheus backend: compute increase of the executor counter over the batch window.

    Returns:
      float MiB
    """
    # --- Backend 1: exact from TaskMetrics (per-batch) ---
    if total_disk_spill_bytes is not None:
        return float(total_disk_spill_bytes) / (1024.0 * 1024.0)

    # --- Backend 2: Prometheus counter delta over the window ---
    have_prom = all(v is not None for v in [
        prometheus_base_url, promql_selector, window_start_ms, window_end_ms
    ])
    if not have_prom:
        raise ValueError(
            "Provide total_disk_spill_bytes OR Prometheus params "
            "(prometheus_base_url, promql_selector, window_start_ms, window_end_ms)."
        )
    if window_end_ms <= window_start_ms:
        return 0.0

    # Query the summed counter series across all executors over the window
    url = f"{prometheus_base_url.rstrip('/')}/api/v1/query_range"
    promql = f"sum({metric_name}{promql_selector})"
    params = {
        "query": promql,
        "start": window_start_ms / 1000.0,
        "end":   window_end_ms / 1000.0,
        "step":  step_seconds
    }
    r = requests.get(url, params=params, timeout=10)
    r.raise_for_status()
    payload = r.json()
    if payload.get("status") != "success":
        return 0.0

    # Compute delta = (sum at end) - (sum at start), handling multiple series if any
    series = payload.get("data", {}).get("result", [])
    if not series:
        return 0.0

    def _first_last(vals):
        # vals: list[[ts, "value"]]; return (first_float, last_float)
        if not vals:
            return (0.0, 0.0)
        first = float(vals[0][1])
        last = float(vals[-1][1])
        return (first, last)

    start_sum = 0.0
    end_sum = 0.0
    for s in series:
        first, last = _first_last(s.get("values", []))
        start_sum += first
        end_sum += last

    delta_bytes = max(end_sum - start_sum, 0.0)
    return delta_bytes / (1024.0 * 1024.0)


def driver_memory_gib(
    spark,
    *,
    include_overhead: bool = True,
    prefer_cgroup: bool = True,
    # Optional Prometheus fallback (if you expose limits via exporters)
    prometheus_base_url: Optional[str] = None,
    promql_selector: Optional[str] = None,   # e.g. '{job="spark",role="driver",app_id="..."}'
) -> Optional[float]:
    """
    Driver memory limit in GiB (base 1024).

    Priority:
      1) cgroup memory limit (container limit) if prefer_cgroup=True and detectable.
      2) Spark configuration:
          - heap: spark.driver.memory  (default 1g if unset)
          - overhead: spark.driver.memoryOverhead OR spark.kubernetes.driver.memoryOverhead
                      OR spark.yarn.driver.memoryOverhead (MiB) OR default max(10% of heap, 384MiB).
          - If include_overhead=False, return heap only.
      3) Prometheus fallback (if prometheus_base_url & promql_selector provided):
          - Try max(container_spec_memory_limit_bytes{selector}) OR
                max(kube_pod_container_resource_limits_memory_bytes{selector})

    Returns:
      float: Driver memory limit in GiB. Returns 0.0 if detection fails.
    """
    # (1) cgroup limit
    if prefer_cgroup:
        cg = _cgroup_memory_limit_bytes()
        if cg is not None and cg > 0:
            return cg / (1024.0**3)

    # (2) Spark conf (heap ± overhead)
    conf = spark.conf

    # Heap: Standard 1g, falls nicht gesetzt
    heap_b = _parse_size_to_bytes(conf.get("spark.driver.memory", "1g"))

    overhead_b = None
    # Check common overhead keys (order by generality)
    for k in (
        "spark.driver.memoryOverhead",
        "spark.kubernetes.driver.memoryOverhead",
        "spark.yarn.driver.memoryOverhead",
    ):
        # === FIX: Use .get() instead of .contains() for PySpark RuntimeConfig ===
        val = conf.get(k, None)
        if val is not None:
            overhead_b = _parse_size_to_bytes(val)
            break

    if overhead_b is None:
        # Default: max(10% of heap, 384 MiB)
        overhead_b = max(int(0.10 * heap_b), 384 * 1024**2)

    total_b = heap_b + overhead_b if include_overhead else heap_b
    if total_b > 0:
        return total_b / (1024.0**3)

    return None

def event_lag_ms_percentile(
    spark,
    batch_df: DataFrame,
    *,
    quantile: float = 0.95,  # NEU: Standard ist P95, kann überschrieben werden
    event_time_col: Optional[str] = None,
    parse_json: bool = False,
    json_schema: Optional[T.StructType] = None,
    json_event_time_field: Optional[str] = None,
    processing_time_ms: Optional[int] = None
) -> Optional[int]:
    """
    Compute a specific percentile of (processing_time_ms - event_time_ms).

    Args:

      spark: Active SparkSession.
      batch_df: The per-batch DataFrame inside foreachBatch.
      quantile: The percentile to compute (e.g., 0.95 for P95, 0.99 for P99).
      event_time_col: Name of a TimestampType column with event time (preferred if available).
      parse_json: If True, parse the Kafka value as JSON using `json_schema`.
      json_schema: StructType with a TimestampType field that holds the event time.
      json_event_time_field: Field name inside the parsed struct that carries event time.
      processing_time_ms: Epoch milliseconds for processing-time anchor (typically the batch from      StreamingQueryProgress.timestamp). If None, uses current_timestamp().
    """
    if event_time_col is None and not parse_json:
        raise ValueError("Provide event_time_col OR set parse_json=True.")

    df = batch_df

    # 1. Materialize Event Time
    if event_time_col is not None:
        df_evt = df.withColumn("evt_ts", F.col(event_time_col).cast(T.TimestampType()))
    else:
        if not (parse_json and json_schema is not None and json_event_time_field):
            raise ValueError("When parse_json=True, provide json_schema and json_event_time_field.")
        parsed = F.from_json(F.col("value").cast("string"), json_schema)
        df_evt = df.withColumn("parsed", parsed) \
                   .withColumn("evt_ts", F.col(f"parsed.`{json_event_time_field}`").cast(T.TimestampType()))

    df_evt = df_evt.filter(F.col("evt_ts").isNotNull())

    # 2. Materialize Processing Time
    if processing_time_ms is None:
        df_evt = df_evt.withColumn("proc_ts_ms", (F.current_timestamp().cast("long") * 1000))
    else:
        df_evt = df_evt.withColumn("proc_ts_ms", F.lit(int(processing_time_ms)))

    # 3. Calculate Lag
    df_evt = df_evt.withColumn("evt_ms", (F.col("evt_ts").cast("long") * 1000))
    df_evt = df_evt.withColumn("lag_ms", (F.col("proc_ts_ms") - F.col("evt_ms")).cast("long"))
    df_evt = df_evt.filter(F.col("lag_ms") >= 0)

    # 4. Aggregation (Dynamisch mit f-string)
    try:
        # Wir setzen das 'quantile' dynamisch in den SQL-String ein
        expr_str = f"percentile_approx(lag_ms, {quantile}, 10000) as val"
        row = df_evt.selectExpr(expr_str).first()
        return int(row.val) if (row is not None and row.val is not None) else None
    except Exception:
        return None


def executor_memory_gib(
    spark,
    *,
    include_overhead: bool = True,
    # Optional Prometheus fallback
    prometheus_base_url: Optional[str] = None,
    promql_selector: Optional[str] = None,
) -> Optional[float]:
    """
    Calculates the total memory limit allocated for a single Spark executor in GiB (Gibibytes).

    This metric represents the full "container size" requested from the cluster manager (e.g., Kubernetes or YARN).
    Unlike `spark.executor.memory` (which only sets the Java Heap), this metric captures the *actual* resource cost.

    It is calculated as the sum of:
      1. **Executor Heap:** The JVM Heap size available for Spark tasks.
         (Config: `spark.executor.memory`, default 1g).
      2. **Memory Overhead:** Additional memory reserved for off-heap buffers, Python worker processes, and OS overhead.
         (Config: `spark.executor.memoryOverhead`, or defaults to max(384MiB, 10% of heap)).

    Returns:
        float: Total memory per executor in GiB (Base 1024). Returns 0.0 if configuration is missing.
    """
    conf = spark.conf

    # 1. Heap (Standard 1g)
    heap_b = _parse_size_to_bytes(conf.get("spark.executor.memory", "1g"))

    # 2. Overhead
    overhead_b = None
    for k in (
        "spark.executor.memoryOverhead",
        "spark.kubernetes.executor.memoryOverhead",
        "spark.yarn.executor.memoryOverhead",
    ):
        val = conf.get(k, None)
        if val is not None:
            overhead_b = _parse_size_to_bytes(val)
            break

    if overhead_b is None:
        # Default: max(10% of heap, 384 MiB)
        overhead_b = max(int(0.10 * heap_b), 384 * 1024**2)

    total_b = heap_b + overhead_b if include_overhead else heap_b
    if total_b > 0:
        return total_b / (1024.0**3)

    return None


def file_count(spark, sink_table: str, snapshot_id: int) -> int:
    """
    Returns the number of DATA files added in a snapshot using the Snapshot Summary.

    This is an O(1) metadata lookup directly from the 'snapshots' table,
    which is much faster and often more consistent than scanning '.entries'.
    """
    if snapshot_id is None:
        return 0

    # Wir lesen die 'snapshots' Metadaten-Tabelle
    query = f"""
      SELECT summary
      FROM {sink_table}.snapshots
      WHERE snapshot_id = {int(snapshot_id)}
    """

    try:
        row = spark.sql(query).first()
        if row and row.summary:
            # Iceberg speichert diese Metrik standardmäßig in der Map unter 'added-data-files'
            return int(row.summary.get('added-data-files', 0))
        return 0
    except Exception as e:
        print(f"[MetricsLib] Error reading snapshot summary: {e}")
        return 0


def hdfs_block_size_mib(spark) -> int:
    """
    Returns the HDFS default block size in MiB (Mebibytes).

    Retrieves 'dfs.blocksize' from the Spark Hadoop configuration (in bytes)
    and converts it to MiB (bytes / 1024^2).
    Default is typically 128 MiB.
    """
    try:
        # Zugriff auf die Hadoop-Konfiguration via Spark Context
        hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

        # dfs.blocksize ist in Bytes
        block_size_bytes = int(hadoop_conf.get("dfs.blocksize", "134217728"))

        return int(block_size_bytes / (1024 * 1024))
    except Exception:
        # Fallback, falls kein HDFS Kontext existiert
        return 128


def hdfs_replication_factor(spark) -> int:
    """
    Returns the HDFS replication factor in effect for the sink path.

    Retrieves 'dfs.replication' from the Spark Hadoop configuration.
    Default is typically 3.
    """
    try:
        # Zugriff auf die Hadoop-Konfiguration via Spark Context
        hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

        # dfs.replication ist ein Integer (z.B. 3)
        return int(hadoop_conf.get("dfs.replication", "3"))
    except Exception:
        # Fallback
        return 3


def http_get_json(url: str, timeout_s: int = 4) -> Optional[dict]:
    """
    Minimaler JSON-GET via urllib (ohne requests).
    Gibt dict/list zurück oder None bei Fehler.
    """
    try:
        req = urllib.request.Request(url, headers={"Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            data = resp.read().decode("utf-8")
        return json.loads(data)
    except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, ValueError) as e:
        # Für Debug:
        # print(f"[MetricsCollector] WARN: GET {url} failed: {e}")
        return None
    except Exception:
        return None


def input_records_per_sec(progress_dict: dict) -> Optional[float]:
    """
    Goal: Monitor the data arrival rate from the source.
    Utility: Reflects the input pressure on the pipeline.
    Formula: inputRowsPerSecond from StreamingQueryProgress.
    """

    v = progress_dict.get("inputRowsPerSecond", None)
    return float(v) if v is not None else None


def io_throughput_mib_s_v0(volume_mib: float, duration_ms: int) -> float:
    """
    Goal: Calculate the data transfer speed during the batch execution.
    Utility: Identifies performance bottlenecks in the network or storage layer.
    Formula: volume_mib / (duration_ms / 1000)

    Args:
        volume_mib: Total data volume processed in MiB.
        duration_ms: The duration of the operation in milliseconds.

    Returns:
        float: Throughput in MiB/s.
    """
    if not duration_ms or duration_ms <= 0:
        return 0.0

    return float(volume_mib / (duration_ms / 1000.0))

def io_throughput_mib_s(volume_mib: float, duration_ms: Optional[int]) -> Optional[float]:
    """
    Goal: Calculate the data transfer speed during the batch execution.
    Utility: Identifies performance bottlenecks in the network or storage layer.
    Formula: volume_mib / (duration_ms / 1000)

    Args:
        volume_mib: Total data volume processed in MiB.
        duration_ms: The duration of the operation in milliseconds.

    Returns:
        float: Throughput in MiB/s.
    """
    if duration_ms is None or duration_ms <= 0:
        return None
    return float(volume_mib / (duration_ms / 1000.0))


def job_ids_metrics(
    spark: SparkSession,
    job_ids: list[int],
    t_append_start_ms: Optional[int] = None,
    t_append_end_ms: Optional[int] = None,
    retries: int = 5,
    sleep_s: float = 0.2,
    timeout_s: int = 4,
    debug: bool = False,
    debug_max_stages: int = 30
) -> Dict[str, Optional[int]]:
    """
    Returns dict with:
      spark_shuffle_read_bytes
      spark_shuffle_write_bytes
      spark_spill_disk_bytes
      spark_spill_memory_bytes
      spark_executor_cpu_time_ms
      spark_jvm_gc_time_ms
      write_end_ms
      write_ms
      commit_ms
      total_ms
    """
    out: Dict[str, Optional[int]] = {
        "spark_shuffle_read_bytes": None,
        "spark_shuffle_write_bytes": None,
        "spark_spill_disk_bytes": None,
        "spark_spill_memory_bytes": None,
        "spark_executor_cpu_time_ms": None,
        "spark_jvm_gc_time_ms": None,
        "write_end_ms": None,
        "write_ms": None,
        "commit_ms": None,
        "total_ms": None,
    }

    sc = spark.sparkContext
    ui = getattr(sc, "uiWebUrl", None)
    app_id = getattr(sc, "applicationId", None)

    if not ui or not app_id or not job_ids:
        if debug:
            print("[job_ids_metrics] Missing ui/app_id/job_ids -> return defaults")
        return out

    base = ui.rstrip("/")

    # total_ms kann man sofort setzen, wenn beide Timestamps existieren
    if t_append_start_ms is not None and t_append_end_ms is not None:
        out["total_ms"] = int(t_append_end_ms - t_append_start_ms)

    for attempt_no in range(1, max(1, retries) + 1):
        sr_total = sw_total = dspill_total = mspill_total = 0
        cpu_ns_total = 0
        gc_ms_total = 0

        any_stage = False
        max_completion_ms: Optional[int] = None

        # stage_id -> metrics cache (so we don't double count across multiple jobs)
        stage_cache: dict[int, Dict[str, Optional[int]]] = {}

        if debug:
            print(f"[job_ids_metrics] --- retry {attempt_no}/{retries} --- job_ids={job_ids}")

        stages_seen = 0

        for job_id in job_ids:
            job_url = f"{base}/api/v1/applications/{app_id}/jobs/{int(job_id)}"
            job_json = http_get_json(job_url, timeout_s=timeout_s)

            if debug:
                print(f"[job_ids_metrics] job_id={job_id} ok={bool(job_json)} url={job_url}")

            if not job_json:
                continue

            stage_ids = job_json.get("stageIds", []) or []
            if debug:
                print(f"[job_ids_metrics] job_id={job_id} stageIds={stage_ids}")

            for stage_id in stage_ids:
                stages_seen += 1
                if debug and stages_seen > debug_max_stages:
                    debug = False  # stop spam, keep computing

                if stage_id in stage_cache:
                    m = stage_cache[stage_id]
                else:
                    stage_url = f"{base}/api/v1/applications/{app_id}/stages/{int(stage_id)}"
                    attempts = http_get_json(stage_url, timeout_s=timeout_s)

                    if not attempts or not isinstance(attempts, list):
                        m = {
                            "sr": 0, "sw": 0, "dspill": 0, "mspill": 0,
                            "cpu_ns": 0, "gc_ms": 0,
                            "completion_ms": None,
                        }
                        stage_cache[stage_id] = m
                        continue

                    st = attempts[-1]  # letzter Attempt

                    completion_ms = _spark_time_to_ms(st.get("completionTime"))

                    # NOTE:
                    # These keys exist on some Spark builds in stage summary.
                    # If they're missing, they'll stay 0; then you'd need /taskSummary as fallback.
                    cpu_ns = int(st.get("executorCpuTime", 0) or 0)  # ns
                    gc_ms = int(st.get("jvmGcTime", st.get("jvmGCTime", 0)) or 0)  # ms

                    m = {
                        "sr": int(st.get("shuffleReadBytes", 0) or 0),
                        "sw": int(st.get("shuffleWriteBytes", 0) or 0),
                        "dspill": int(st.get("diskBytesSpilled", 0) or 0),
                        "mspill": int(st.get("memoryBytesSpilled", 0) or 0),
                        "cpu_ns": cpu_ns,
                        "gc_ms": gc_ms,
                        "completion_ms": completion_ms,
                    }
                    stage_cache[stage_id] = m

                    if debug:
                        print(
                            f"[job_ids_metrics] stage_id={stage_id} "
                            f"sr={m['sr']} sw={m['sw']} dspill={m['dspill']} mspill={m['mspill']} "
                            f"cpu_ns={m['cpu_ns']} gc_ms={m['gc_ms']} "
                            f"completion_ms={m['completion_ms']}"
                        )

                sr_total += int(m.get("sr") or 0)
                sw_total += int(m.get("sw") or 0)
                dspill_total += int(m.get("dspill") or 0)
                mspill_total += int(m.get("mspill") or 0)
                cpu_ns_total += int(m.get("cpu_ns") or 0)
                gc_ms_total += int(m.get("gc_ms") or 0)

                c = m.get("completion_ms")
                if c is not None:
                    max_completion_ms = c if max_completion_ms is None else max(max_completion_ms, c)

                any_stage = True

        if any_stage:
            out["spark_shuffle_read_bytes"] = sr_total
            out["spark_shuffle_write_bytes"] = sw_total
            out["spark_spill_disk_bytes"] = dspill_total
            out["spark_spill_memory_bytes"] = mspill_total

            # ns -> ms
            out["spark_executor_cpu_time_ms"] = int(cpu_ns_total / 1_000_000)
            out["spark_jvm_gc_time_ms"] = int(gc_ms_total)

            out["write_end_ms"] = max_completion_ms

            # Split nur wenn alles da ist
            if (
                t_append_start_ms is not None
                and t_append_end_ms is not None
                and max_completion_ms is not None
            ):
                out["write_ms"] = int(max_completion_ms - t_append_start_ms)
                out["commit_ms"] = int(t_append_end_ms - max_completion_ms)

            return out

        time.sleep(sleep_s)

    return out


def latest_snapshot_id(spark, table: str) -> Optional[int]:
    """
    Return the latest (maximum) Iceberg snapshot_id of the given table, or None if no snapshot exists yet.
    """
    _refresh_table(spark, table)
    row = spark.sql(f"""
        SELECT snapshot_id
        FROM {table}.snapshots
        ORDER BY committed_at DESC
        LIMIT 1
    """).first()

    return None if row is None or row.snapshot_id is None else int(row.snapshot_id)


def manifest_metrics_v0(spark: SparkSession, sink_table: str):
    """
    Goal: Determine the number of manifest files and their total size.
    Source: Iceberg metadata table <table>.manifests
    """
    try:
        # Query the metadata table for manifests
        # 'length' in the manifests table refers to the file size of the manifest itself
        stats = spark.sql(f"SELECT count(*) as cnt, sum(length) as total_size FROM {sink_table}.manifests").first()

        manifest_file_count = int(stats["cnt"] or 0)

        # Convert total manifest size from Bytes to MiB
        manifest_total_size_mib = round(float((stats["total_size"] or 0) / (1024 * 1024)), 3)

        return manifest_file_count, manifest_total_size_mib
    except Exception:
        return 0, 0.0


def manifest_metrics(spark: SparkSession, sink_table: str) -> tuple[Optional[int], Optional[float]]:
    """
    Goal: Determine the number of manifest files and their total size.
    Source: Iceberg metadata table <table>.manifests
    """
    try:
        stats = spark.sql(f"SELECT count(*) as cnt, sum(length) as total_size FROM {sink_table}.manifests").first()
        if stats is None:
            return None, None
        cnt = int(stats["cnt"]) if stats["cnt"] is not None else 0
        total = stats["total_size"]
        total_mib = 0.0 if total is None else round(float(total) / (1024 * 1024), 3)
        return cnt, total_mib
    except Exception:
        return None, None


def network_read_mib_v0(total_raw_bytes: int) -> float:
    """
    Goal: Convert the aggregate binary byte size from Kafka into MiB.

    Calculation:
    Uses the actual binary length of the Kafka message value.
    Formula: total_raw_bytes / (1024 * 1024)
    """
    if not total_raw_bytes or total_raw_bytes <= 0:
        return 0.0

    return round(float(total_raw_bytes / (1024 * 1024)), 2)

def network_read_mib(total_raw_bytes: Optional[int]) -> Optional[float]:
    """
    Goal: Convert the aggregate binary byte size from Kafka into MiB.

    Calculation:
    Uses the actual binary length of the Kafka message value.
    Formula: total_raw_bytes / (1024 * 1024)
    """
    if total_raw_bytes is None:
        return None
    if total_raw_bytes < 0:
        return None
    if total_raw_bytes == 0:
        return 0.0
    return round(float(total_raw_bytes) / (1024 * 1024), 2)

    
def network_write_mib_v0(spark: SparkSession, sink_table: str, snapshot_id: int) -> float:
    """
    Goal: Convert the physical bytes added to Iceberg into MiB.
    Source: Iceberg summary 'added-files-size'.
    """
    if snapshot_id is None:
        return 0.0

    try:
        # Wir nutzen die bereits bekannte Hilfsfunktion _iceberg_added_files_size_bytes
        # oder fragen direkt ab:
        spark.sql(f"REFRESH TABLE {sink_table}")
        row = spark.sql(f"SELECT summary FROM {sink_table}.snapshots WHERE snapshot_id = {snapshot_id}").first()

        if row and row.summary and "added-files-size" in row.summary:
            physical_bytes = int(row.summary["added-files-size"])
            return round(float(physical_bytes / (1024 * 1024)), 2)

        return 0.0
    except Exception:
        return 0.0


def network_write_mib(spark: SparkSession, sink_table: str, snapshot_id: Optional[int]) -> Optional[float]:
    """
    Goal: Convert the physical bytes added to Iceberg into MiB.
    Source: Iceberg summary 'added-files-size'.
    """
    if snapshot_id is None:
        return None
    try:
        spark.sql(f"REFRESH TABLE {sink_table}")
        row = spark.sql(f"SELECT summary FROM {sink_table}.snapshots WHERE snapshot_id = {int(snapshot_id)}").first()
        if not row or not row.summary:
            return None
        v = row.summary.get("added-files-size")
        if v is None:
            return None
        physical_bytes = int(v)
        return round(float(physical_bytes) / (1024 * 1024), 2)
    except Exception:
        return None

def partition_imbalance_cv_v0(batch_df: DataFrame, record_count: int) -> float:
    """
    Berechnet den Variationskoeffizienten (CV) der Partitionsgrößen.
    CV = Standardabweichung / Durchschnitt.
    Ein Wert von 0.0 bedeutet perfekte Balance.
    Hohe Werte (> 1.0) deuten auf Data Skew hin.
    """
    if record_count <= 0:
        return 0.0

    try:
        # Zähle Datensätze pro Spark-Partition
        # Wir nutzen F.spark_partition_id() um physisch zu sehen, wo die Daten liegen
        # partition_id	count (Anzahl Datensätze in dieser Partition)
        stats = (batch_df
                    .groupBy(F.spark_partition_id())
                    .count()
                    .select(
                        F.stddev(F.col("count")).alias("std"),
                        F.avg(F.col("count")).alias("mu")
                    )
                    .collect()[0]
                )

        std_dev = stats["std"]
        mean = stats["mu"]

        # CV berechnen: Standardabweichung / Durchschnitt
        # Wir müssen sicherstellen, dass wir nicht durch Null teilen
        if mean and mean > 0 and std_dev is not None:
            return float(std_dev / mean)

        return 0.0

    except Exception as e:
        print(f"[MetricsLib] ERROR calculating partition imbalance: {e}")
        return 0.0


def partition_imbalance_cv(batch_df: DataFrame, record_count: int) -> Optional[float]:
    """
    Berechnet den Variationskoeffizienten (CV) der Partitionsgrößen.
    CV = Standardabweichung / Durchschnitt.
    Ein Wert von 0.0 bedeutet perfekte Balance.
    Hohe Werte (> 1.0) deuten auf Data Skew hin.
    """
    if record_count <= 0:
        return None
    try:
        stats = (batch_df.groupBy(F.spark_partition_id())
                    .count()
                    .select(F.stddev(F.col("count")).alias("std"),
                            F.avg(F.col("count")).alias("mu"))
                    .collect()[0])
        std_dev = stats["std"]
        mean = stats["mu"]
        if mean and mean > 0 and std_dev is not None:
            return float(std_dev / mean)
        return 0.0  # mean>0 aber stddev fehlt => praktisch keine Streuung
    except Exception as e:
        print(f"[MetricsLib] ERROR calculating partition imbalance: {e}")
        return None


def processed_records_per_sec(record_count: int, trigger_execution_ms: Optional[int]) -> Optional[float]:
    """
    Goal: Calculate the actual processing throughput per trigger.
    Formula: (record_count / trigger_execution_ms) * 1000
    """
    if trigger_execution_ms is None or trigger_execution_ms <= 0:
        return None
    if record_count <= 0:
        return 0.0
    return float((record_count / trigger_execution_ms) * 1000.0)


def records_per_cpu_second_v0(record_count: int, trigger_execution_ms: int, total_cores: int) -> float:
    """
    Goal: Measure engine efficiency normalized by compute resources.
    Formula: ((record_count / trigger_execution_ms) * 1000) / total_cores
    """
    if not total_cores or total_cores <= 0 or not trigger_execution_ms or trigger_execution_ms <= 0:
        return 0.0

    # Erst die Rate pro Sekunde berechnen, dann durch Cores teilen
    processed_rate = (record_count / trigger_execution_ms) * 1000.0
    return float(processed_rate / total_cores)


def records_per_cpu_second(record_count: int, trigger_execution_ms: Optional[int], total_cores: Optional[int]) -> Optional[float]:
    """
    Goal: Calculate the actual processing throughput per trigger.
    Formula: (record_count / trigger_execution_ms) * 1000
    """
    if not total_cores or total_cores <= 0 or trigger_execution_ms is None or trigger_execution_ms <= 0:
        return None
    if record_count <= 0:
        return 0.0
    processed_rate = (record_count / trigger_execution_ms) * 1000.0
    return float(processed_rate / total_cores)


def records_per_memory_gib_v0(record_count: int, trigger_execution_ms: int, executor_memory_gib: float, num_executors: int) -> float:
    """
    Goal: Measure throughput efficiency relative to allocated memory resources.
    Formula: ((record_count / trigger_execution_ms) * 1000) / (executor_memory_gib * num_executors)
    """
    total_memory = executor_memory_gib * num_executors

    if not total_memory or total_memory <= 0 or not trigger_execution_ms or trigger_execution_ms <= 0:
        return 0.0

    processed_rate = (record_count / trigger_execution_ms) * 1000.0
    return float(processed_rate / total_memory)


def records_per_memory_gib(record_count: int, trigger_execution_ms: Optional[int], executor_memory_gib: Optional[float], num_executors: Optional[int]) -> Optional[float]:
    """
    Goal: Measure throughput efficiency relative to allocated memory resources.
    Formula: ((record_count / trigger_execution_ms) * 1000) / (executor_memory_gib * num_executors)
    """
    if not num_executors or num_executors <= 0 or executor_memory_gib is None or executor_memory_gib <= 0:
        return None
    if trigger_execution_ms is None or trigger_execution_ms <= 0:
        return None
    if record_count <= 0:
        return 0.0
    total_memory = executor_memory_gib * num_executors
    processed_rate = (record_count / trigger_execution_ms) * 1000.0
    return float(processed_rate / total_memory)


def source_backlog_age_ms(record_count, source_event_ts, processing_start_time) -> Optional[int]:
        """
        Berechnet die 'Batch-Verarbeitungslatenz' (Metrik B).
        Dies ist die Differenz zwischen dem Verarbeitungsbeginn und dem
        ältesten Kafka-Timestamp in diesem Batch.
        """

        if record_count == 0:
            return None

        try:
            if source_event_ts is None or processing_start_time is None:
                return None

            src = source_event_ts
            proc = processing_start_time

            # --- Normalize both to timezone-aware UTC ---
            # Spark TimestampType kommt in Python oft tz-naive -> als UTC interpretieren
            if isinstance(src, datetime):
                if src.tzinfo is None:
                    src = src.replace(tzinfo=timezone.utc)
                else:
                    src = src.astimezone(timezone.utc)

            if isinstance(proc, datetime):
                if proc.tzinfo is None:
                    proc = proc.replace(tzinfo=timezone.utc)
                else:
                    proc = proc.astimezone(timezone.utc)

            age_in_seconds = (proc - src).total_seconds()
            return int(age_in_seconds * 1000)

        except Exception as e:
            print(f"[MetricsCollector] ERROR calculating batch age: {e}")
            return None


def spark_sql_shuffle_partitions(spark: SparkSession) -> int:
    """
    Goal: Monitor the shuffle parallelism setting.
    Utility: Helps to detect if the shuffle partitions are tuned for the current workload.
    Formula: spark.conf.get("spark.sql.shuffle.partitions")
    """
    try:
        return int(spark.conf.get("spark.sql.shuffle.partitions"))
    except:
        return 200 # Spark Default


def start_metrics_server(port: int = 9101):
    """Start a tiny HTTP server exposing custom metrics at /metrics."""
    start_http_server(port)
    def _loop():
        while True:
            try:
                DRIVER_MEM_GB_G.set(_PROC.memory_info().rss / (1024**3))
            except Exception:
                pass
            time.sleep(2)
    threading.Thread(target=_loop, daemon=True).start()


def state_memory_mib(progress_dict: dict) -> float:
    """
    Goal: Monitor RAM consumption of stateful operations (e.g., aggregation/dedup).
    Utility: Essential to detect state-growth that could lead to OOM (Out of Memory).
    Formula: Sum(stateOperators.memoryUsedBytes) / (1024 * 1024)
    """
    operators = progress_dict.get("stateOperators", [])
    if not operators:
        return 0.0

    total_bytes = sum(op.get("memoryUsedBytes", 0) for op in operators)
    return float(total_bytes) / (1024.0 * 1024.0)


def trigger_interval_sec_v0(progress_dict: dict) -> float:
    """
    Goal: Identify the configured or observed trigger interval.
    Formula: Extraction from batch metadata / 1000.
    """
    # Spark liefert oft Informationen über das Batch-Intervall in der 'metadata' Sektion
    try:
        # Wir versuchen die 'batchWatermarkMs' oder spezifische Interval-Konfigurationen zu finden
        # Falls Spark keine explizite Sekundenzahl liefert, nutzen wir die Trigger-Dauer
        interval_ms = progress_dict.get("durationMs", {}).get("triggerExecution", 0)

        # Falls du einen festen Trigger (ProcessingTime) nutzt, 
        # kann man diesen auch aus der Query-Konfiguration auslesen.
        return float(interval_ms) / 1000.0
    except Exception:
        return 0.0


def trigger_interval_sec(progress_dict: dict) -> Optional[float]:
    """
    Goal: Identify the configured or observed trigger interval.
    Formula: Extraction from batch metadata / 1000.
    """
    try:
        interval_ms = progress_dict.get("durationMs", {}).get("triggerExecution", None)
        if interval_ms is None:
            return None
        return float(interval_ms) / 1000.0
    except Exception:
        return None

def variety_level_v0(batch_df: DataFrame) -> float:
    """
    Goal: Use the pre-calculated variety_level from Kafka headers.
    Benefit: Eliminates expensive Shannon Entropy calculation in Spark.
    """
    try:
        # Extrahiere den variety_level aus den Kafka-Headern (Spalte 'header')
        # Wir gehen davon aus, dass 'header.variety_level' bereits als String/Double extrahiert wurde
        avg_variety = batch_df.select(F.avg("variety_level")).collect()[0][0]
        return min(float(avg_variety or 1.0), 1.0)
    except Exception:
        return 1.0


def variety_level(batch_df: DataFrame) -> Optional[float]:
    """
    Goal: Use the pre-calculated variety_level from Kafka headers.
    Benefit: Eliminates expensive Shannon Entropy calculation in Spark.
    """
    try:
        avg_variety = batch_df.select(F.avg("variety_level")).collect()[0][0]
        if avg_variety is None:
            return None
        return min(float(avg_variety), 1.0)
    except Exception:
        return None


def _cgroup_memory_limit_bytes() -> Optional[int]:
    """
    Probe cgroup (v2 or v1) for the memory limit of the current process.
    Returns None if not constrained or not accessible.
    """
    # cgroup v2
    try:
        p = "/sys/fs/cgroup/memory.max"
        if os.path.exists(p):
            with open(p, "r") as f:
                txt = f.read().strip()
            if txt and txt != "max":
                v = int(txt)
                # ignore unrealistic "infinite" sentinels
                if 0 < v < 1 << 62:
                    return v
    except Exception:
        pass
    # cgroup v1
    try:
        p = "/sys/fs/cgroup/memory/memory.limit_in_bytes"
        if os.path.exists(p):
            with open(p, "r") as f:
                v = int(f.read().strip())
            if 0 < v < 1 << 62:
                return v
    except Exception:
        pass
    return None


def _is_float(x: str) -> bool:
    try:
        float(x)
        return True
    except Exception:
        return False


def _iceberg_added_files_size_bytes(spark, sink_table: str, snapshot_id: int) -> int:
    """
    Bytes on disk of files added by this snapshot.
    Includes data + delete files (depends on Iceberg version/engine); for pure data-only use Variante 2.
    """
    if snapshot_id is None:
        return 0

    spark.sql(f"REFRESH TABLE {sink_table}")

    row = spark.sql(f"""
        SELECT summary
        FROM {sink_table}.snapshots
        WHERE snapshot_id = {int(snapshot_id)}
        LIMIT 1
    """).first()

    if not row or not row.summary:
        return 0

    # Iceberg stores summary values as strings in many engines
    v = row.summary.get("added-files-size", "0")
    try:
        return int(v)
    except Exception:
        return 0


def _parse_size_to_bytes(val: Optional[str], default_bytes: Optional[int] = None) -> Optional[int]:
    """
    Parse Spark-style memory strings to bytes. Supports plain numbers and K/M/G/T suffixes (case-insensitive).
    If `val` is a plain integer (no suffix), interpret it as MiB (common for some *memoryOverhead* settings).
    Returns None if val is None and default_bytes is None.
    """
    if val is None:
        return default_bytes
    s = str(val).strip().lower()
    try:
        # suffix-aware
        if s.endswith(("k", "kb")):
            return int(float(s.rstrip("kbk")) * 1024)
        if s.endswith(("m", "mb")):
            return int(float(s.rstrip("mbm")) * 1024**2)
        if s.endswith(("g", "gb")):
            return int(float(s.rstrip("gbg")) * 1024**3)
        if s.endswith(("t", "tb")):
            return int(float(s.rstrip("tbt")) * 1024**4)
        # plain number → assume MiB (common in some Spark confs)
        if s.isdigit() or _is_float(s):
            return int(float(s) * 1024**2)
    except Exception:
        pass
    return default_bytes


def _refresh_table(spark, table: str) -> None:
    """Run REFRESH TABLE to ensure Spark sees the latest Iceberg metadata for `table`."""
    spark.sql(f"REFRESH TABLE {table}")


def _spark_time_to_ms(ts: str) -> Optional[int]:
    if not ts:
        return None
    try:
        ts = ts.strip().replace("GMT", "").strip()
        if ts.endswith("Z"):
            ts = ts[:-1] + "+00:00"
        dt = datetime.fromisoformat(ts)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000)
    except Exception:
        return None