# lakehouse_metrics_collector.py

from __future__ import annotations

import math
import json
import time

from collections import deque
from datetime import datetime, timezone
from functools import reduce
from threading import Lock
from typing import List, Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.functions import lit
from pyspark.sql.streaming import StreamingQueryListener

import lakehouse_ingestion_metrics as lh_metrics


class BatchMetricsContainer:
    """Datenmodell zur Haltung unvollständiger Batch-Metriken (State)."""

    def __init__(self, batch_id: int, in_batch_data: dict):
        self.batch_id = batch_id
        self.data = in_batch_data


class StreamingMetricsCollector:
    """Orchestriert das Alignment von In-Batch Daten und Engine-Durations."""

    class _KafkaLagListener(StreamingQueryListener):
        """Interner Listener für Kafka-spezifische Metriken."""

        def __init__(self, parent: 'StreamingMetricsCollector'):
            self.parent = parent

        def onQueryIdle(self, event):
            """
            Called when the query is idle and waiting for new data.
            Required for compatibility with Spark 3.5+.
            """
            pass

        def onQueryStarted(self, event): pass

        def onQueryTerminated(self, event): pass

        def onQueryProgress(self, event):

            progress = event.progress
            bid = progress.batchId
            prog = json.loads(event.progress.json)
            thin = {
              "batchId": prog.get("batchId"),
              "durationMs": prog.get("durationMs", {}),
              "inputRowsPerSecond": prog.get("inputRowsPerSecond"),
              "processedRowsPerSecond": prog.get("processedRowsPerSecond"),
              "sources": [{"metrics": (prog.get("sources", [{}])[0].get("metrics", {}))}],
              "stateOperators": prog.get("stateOperators", []),
            }
            metrics = {}

            if progress.sources:
                source = progress.sources[0]
                k_m = source.metrics
                metrics['max_offset_lag'] = int(k_m.get("maxOffsetsBehindLatest", 0))

                # print(f"DEBUG Source Metrics: {k_m}")

                # Partitions & Total Lag
                if source.endOffset:
                    offsets = json.loads(source.endOffset)
                    num_parts = sum(len(tp) for tp in offsets.values())
                    avg_lag = float(k_m.get("avgOffsetsBehindLatest", 0.0))
                    metrics['lag_records_total'] = int(avg_lag * num_parts)
                    metrics['partitions_active'] = num_parts

            if progress.stateOperators:
                mem = sum(op.memoryUsedBytes for op in progress.stateOperators)
                metrics['state_memory_mib'] = float(mem) / (1024 * 1024)

            with self.parent._lock:
                self.parent._async_progress[bid] = metrics
                self.parent._batch_progress_map[bid] = thin

    def __init__(self, spark: SparkSession, source_topic: str, sink_table: str, metrics_table: str, kafka_max_offsets_per_trigger: int):

        self.kafka_max_offsets_per_trigger = kafka_max_offsets_per_trigger
        self.metrics_table = metrics_table
        self.spark = spark
        self.source_topic = source_topic
        self.sink_table = sink_table

        self._lock = Lock()
        self._async_progress = {}
        self._batch_progress_map = {}

        # Registrierung der Listener
        self.spark.streams.addListener(self._KafkaLagListener(self))

        self._pending_queue = deque()   # type: deque[BatchMetricsContainer]

    def record_metrics_for_batch(self,
                                 batch_df: DataFrame,
                                 micro_batch_id: int,
                                 commit_success: bool,
                                 batch_start_ts: datetime,
                                 iceberg_append_wall_time_ms: float = 0,
                                 file_format="parquet",
                                 ingestion_type="streaming",
                                 batch_raw_total_input_bytes: int = 0,
                                 scale_factor: int = 0,
                                 job_ids: Optional[list[int]] = None,
                                 t_append_start_ms: Optional[int] = None,
                                 t_append_end_ms: Optional[int] = None,
                                 trigger_start_perf: Optional[float] = None):
        """
        Phase 1: Collect metrics for the current batch
        Phase 2: Finalize batch n-1, data is now available
        """
        # --- TEIL 1: collect metrics for current batch (batch n)  ---

        now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
        proc_now = datetime.now(timezone.utc)

        t_collect_start = time.perf_counter()
        t_metrics_fn_start = time.perf_counter()

        cluster_stats = self._get_cluster_resources(self.spark.sparkContext)  # sparkContext wird intern in der Methode genutzt
        memory_usage_avg = cluster_stats.get("memory_usage_avg", 0.0)
        num_executors = cluster_stats.get("num_executors", 0)

        dfm = batch_df.select("headers", "kafka_timestamp", "value_raw").cache()

        variety_expr = F.expr(
            "CAST(element_at(filter(headers, h -> h.key = 'variety_level'), 1).value AS STRING)"
        ).cast("double")

        batch_size_expr = F.expr(
            "CAST(element_at(filter(headers, h -> h.key = 'batch_size'), 1).value AS STRING)"
        ).cast("int")

        parallelism_expr = F.expr(
            "CAST(element_at(filter(headers, h -> h.key = 'parallelism'), 1).value AS STRING)"
        ).cast("int")

        try:
            stats = dfm.agg(
            F.count(F.lit(1)).alias("record_count"),
            F.min("kafka_timestamp").alias("source_event_ts"),
            F.sum(F.length("value_raw")).alias("volume_bytes"),
            F.first(variety_expr, ignorenulls=True).alias("variety_level"),
            F.first(batch_size_expr, ignorenulls=True).alias("batch_size"),
            F.first(parallelism_expr, ignorenulls=True).alias("parallelism"),
        ).first()

        finally:
            dfm.unpersist(blocking=False)

        kafka_batch_size = stats["batch_size"]
        kafka_parallelism = stats["parallelism"]
        record_count = int(stats["record_count"])
        source_event_ts = stats["source_event_ts"]
        variety_level = stats["variety_level"]
        volume_bytes = int(stats["volume_bytes"] or 0)

        if variety_level is not None:
            variety_level = float(variety_level)
            variety_level = min(max(variety_level, 0.0), 1.0)

        volume_gib = volume_bytes / (1024.0 ** 3)

        sid = lh_metrics.latest_snapshot_id(self.spark, self.sink_table)
        sink_count = record_count if commit_success else 0

        avg_file_size_mib = lh_metrics.avg_file_size_mib(self.spark, self.sink_table, sid)
        avg_record_size_mib = lh_metrics.avg_record_size_mib(volume_bytes, record_count)
        completeness_rate = (sink_count / record_count) * 100.0 if record_count > 0 else 0.0
        compression_codec = lh_metrics.compression_codec(self.spark, self.sink_table)
        driver_memory_gib = lh_metrics.driver_memory_gib(self.spark)
        event_lag_ms_p95 = lh_metrics.event_lag_ms_percentile(self.spark, batch_df, quantile=0.95, event_time_col="kafka_timestamp", processing_time_ms=now_ms)
        event_lag_ms_p99 = lh_metrics.event_lag_ms_percentile(self.spark, batch_df, quantile=0.99, event_time_col="kafka_timestamp", processing_time_ms=now_ms)
        executor_memory_gib = lh_metrics.executor_memory_gib(self.spark)
        file_count_output = lh_metrics.file_count(self.spark, self.sink_table, snapshot_id=sid)
        hdfs_block_size_mib = lh_metrics.hdfs_block_size_mib(self.spark)
        hdfs_replication_factor = lh_metrics.hdfs_replication_factor(self.spark)
        partition_imbalance_cv = lh_metrics.partition_imbalance_cv(batch_df, record_count)
        source_backlog_age_ms = lh_metrics.source_backlog_age_ms(record_count=record_count, source_event_ts=source_event_ts, processing_start_time=proc_now)
        spark_sql_shuffle_partitions = lh_metrics.spark_sql_shuffle_partitions(self.spark)

        t_collect_end = time.perf_counter()
        metrics_overhead_collect_ms = (t_collect_end - t_collect_start) * 1000.0

        trigger_total_wall_ms = None
        metrics_function_wall_ms = None
        metrics_overhead_in_foreachBatch_ms = None

        # collect in-batch metrics
        current_data = {
            "avg_file_size_mib": avg_file_size_mib,
            "avg_record_size_mib": avg_record_size_mib,
            "batch_end_ts": datetime.now(timezone.utc),
            "batch_raw_total_input_bytes": batch_raw_total_input_bytes,
            "batch_start_ts": batch_start_ts,
            "commit_success": commit_success,
            "completeness_rate": completeness_rate,
            "compression_codec": compression_codec,
            "driver_memory_gib": driver_memory_gib,
            "event_lag_ms_p95": event_lag_ms_p95,
            "event_lag_ms_p99": event_lag_ms_p99,
            "executor_memory_gib": executor_memory_gib,
            "file_count_output": file_count_output,
            "file_format": file_format,
            "hdfs_block_size_mib": hdfs_block_size_mib,
            "hdfs_replication_factor": hdfs_replication_factor,
            "iceberg_snapshot_id": sid,
            "iceberg_append_wall_time_ms": iceberg_append_wall_time_ms,
            "ingestion_type": ingestion_type,
            "job_ids": job_ids or [],
            "kafka_batch_size": kafka_batch_size,
            "kafka_parallelism": kafka_parallelism,
            "memory_usage_avg": memory_usage_avg,
            "metrics_function_wall_ms": metrics_function_wall_ms,
            "metrics_overhead_collect_ms": metrics_overhead_collect_ms,
            "metrics_overhead_in_foreachBatch_ms": metrics_overhead_in_foreachBatch_ms,
            "num_executors": num_executors,
            "partition_imbalance_cv": partition_imbalance_cv,
            "proc_now": proc_now,
            "record_count": record_count,
            "scale_factor": scale_factor,
            "source_backlog_age_ms": source_backlog_age_ms,
            "source_event_ts": source_event_ts,
            "spark_sql_shuffle_partitions": spark_sql_shuffle_partitions,
            "t_append_start_ms": t_append_start_ms,
            "t_append_end_ms": t_append_end_ms,
            "t_collect_end": t_collect_end,
            "trigger_total_wall_ms": trigger_total_wall_ms,
            "variety_level": variety_level,
            "volume_gib": volume_gib
        }

        # --- TEIL 2: Alignment (finalize batch n-1) ---
        container = BatchMetricsContainer(micro_batch_id, current_data)
        self._pending_queue.append(container)

        emitted: List[DataFrame] = []

        while self._pending_queue and self._pending_queue[0].batch_id < micro_batch_id:
            head = self._pending_queue[0]

            # 1) Read snapshots under lock (short lock time)
            with self._lock:
                engine_progress = self._batch_progress_map.get(head.batch_id)
                async_data = self._async_progress.get(head.batch_id, {})

            if not engine_progress:
                break  # noch nicht bereit -> später erneut probieren

            # 2) Finalize OUTSIDE lock (can be slow / can Spark-trigger)
            try:
                row = self._finalize_and_emit(head, engine_progress, async_data)
                if row is not None:
                    emitted.append(row)
            except Exception as e:
                # wichtig: Queue nicht blockieren, aber auch nichts verlieren
                # print(f"[MetricsCollector] ERROR finalizing batch {head.batch_id}: {e}")
                break

            # 3) Cleanup AFTER successful finalize
            with self._lock:
                self._batch_progress_map.pop(head.batch_id, None)
                self._async_progress.pop(head.batch_id, None)

            self._pending_queue.popleft()

        # 3) Trigger-Walltime & Overhead am ENDE berechnen und IN current_data schreiben
        if trigger_start_perf is not None:

            trigger_total_wall_ms = (time.perf_counter() - trigger_start_perf) * 1000.0
            metrics_overhead_in_foreachBatch_ms = max(0.0, trigger_total_wall_ms - float(iceberg_append_wall_time_ms or 0.0))

            container.data["trigger_total_wall_ms"] = trigger_total_wall_ms
            container.data["metrics_overhead_in_foreachBatch_ms"] = metrics_overhead_in_foreachBatch_ms

        metrics_function_wall_ms = (time.perf_counter() - t_metrics_fn_start) * 1000.0
        container.data["metrics_function_wall_ms"] = float(metrics_function_wall_ms)

        if not emitted:
            return None

        # if multiple batches have been calculated
        return reduce(lambda a, b: a.unionByName(b), emitted)

    def _finalize_and_emit(self,
                           container: BatchMetricsContainer,
                           progress: dict,
                           async_data: dict):
        """SRP - Berechnet die finalen, ausgerichteten Metriken."""

        bid = container.batch_id
        d = container.data

        durations = progress.get("durationMs", {})
        job_ids = d.get("job_ids", [])
        metrics_alignment_wait_ms = None
        source_metrics = progress.get("sources", [{}])[0].get("metrics", {})
        t_append_start_ms = d.get("t_append_start_ms")
        t_append_end_ms = d.get("t_append_end_ms")
        t_collect_end = d.get("t_collect_end")
        t_finalize_start = time.perf_counter()
        total_executor_cores = self.spark.sparkContext.defaultParallelism

        if t_collect_end is not None:
            metrics_alignment_wait_ms = (t_finalize_start - t_collect_end) * 1000.0

        # print(f"DEBUG Source Description: {progress['sources'][0]['description']}")

        # Konsistente Zeitberechnung (beide Werte von Batch ID = bid)
        avg_file_size_mib = d.get("avg_file_size_mib")
        avg_record_size_mib = d.get("avg_record_size_mib")
        batch_end_ts = d.get("batch_end_ts")
        batch_raw_total_input_bytes = d.get("batch_raw_total_input_bytes", 0)
        batch_start_ts = d.get("batch_start_ts")
        commit_success = d.get("commit_success")
        completeness_rate = d.get("completeness_rate")
        compression_codec = d.get("compression_codec")
        data_write_duration_ms = d.get("data_write_duration_ms")
        driver_memory_gib = d.get("driver_memory_gib")
        event_lag_ms_p95 = d.get("event_lag_ms_p95")
        event_lag_ms_p99 = d.get("event_lag_ms_p99")
        executor_memory_gib = d.get("executor_memory_gib")
        file_count_output = d.get("file_count_output")
        file_format = d.get("file_format")
        hdfs_block_size_mib = d.get("hdfs_block_size_mib")
        hdfs_replication_factor = d.get("hdfs_replication_factor")
        iceberg_append_wall_time_ms = d.get("iceberg_append_wall_time_ms")
        iceberg_snapshot_id = d.get("iceberg_snapshot_id")
        ingestion_type = d.get("ingestion_type")
        kafka_batch_size = d.get("kafka_batch_size")
        kafka_parallelism = d.get("kafka_parallelism")
        memory_usage_avg = d.get("memory_usage_avg")
        metrics_function_wall_ms = d.get("metrics_function_wall_ms")
        metrics_overhead_collect_ms = d.get("metrics_overhead_collect_ms")
        metrics_overhead_in_foreachBatch_ms = d.get("metrics_overhead_in_foreachBatch_ms")
        num_executors = d.get("num_executors")
        partition_imbalance_cv = d.get("partition_imbalance_cv")
        record_count = d.get("record_count")
        scale_factor = d.get("scale_factor")
        source_backlog_age_ms = d.get("source_backlog_age_ms")
        source_event_ts = d.get("source_event_ts")
        spark_sql_shuffle_partitions = d.get("spark_sql_shuffle_partitions")
        trigger_total_wall_ms = d.get("trigger_total_wall_ms")
        variety_level = d.get("variety_level")
        volume_gib = d.get("volume_gib")
        volume_mib = volume_gib * 1024.0

        spark_duration_addBatch_ms = durations.get("addBatch")
        spark_duration_commitOffsets_ms = durations.get("commitOffsets")
        spark_duration_getBatch_ms = durations.get("getBatch")
        spark_duration_latestOffset_ms = durations.get("latestOffset")
        spark_duration_queryPlanning_ms = durations.get("queryPlanning")
        spark_duration_triggerExecution_ms = durations.get("triggerExecution")
        spark_duration_walCommit_ms = durations.get("walCommit")

        job_ids_metrics = lh_metrics.job_ids_metrics(spark=self.spark,
                                                     job_ids=job_ids,
                                                     t_append_start_ms=t_append_start_ms,
                                                     t_append_end_ms=t_append_end_ms,
                                                     retries=3,
                                                     sleep_s=0.1,
                                                     debug=False)
        data_write_duration_ms = job_ids_metrics["write_ms"]
        metadata_commit_duration_ms = job_ids_metrics["commit_ms"]
        spark_executor_cpu_time_ms = job_ids_metrics["spark_executor_cpu_time_ms"]
        spark_jvm_gc_time_ms = job_ids_metrics["spark_jvm_gc_time_ms"]
        spark_shuffle_read_bytes = job_ids_metrics["spark_shuffle_read_bytes"]
        spark_shuffle_write_bytes = job_ids_metrics["spark_shuffle_write_bytes"]
        spark_spill_disk_bytes = job_ids_metrics["spark_spill_disk_bytes"]
        spark_spill_memory_bytes = job_ids_metrics["spark_spill_memory_bytes"]

        batch_scheduling_delay_ms = lh_metrics.batch_scheduling_delay_ms(durations)
        commit_overhead_ratio = lh_metrics.commit_overhead_ratio(data_write_duration_ms, metadata_commit_duration_ms)
        compression_ratio = lh_metrics.compression_ratio(spark=self.spark, sink_table=self.sink_table,batch_raw_total_input_bytes=batch_raw_total_input_bytes, snapshot_id=iceberg_snapshot_id)
        input_records_per_sec = lh_metrics.input_records_per_sec(progress)
        io_throughput_mib_s = lh_metrics.io_throughput_mib_s(volume_mib, spark_duration_triggerExecution_ms)
        manifest_file_count, manifest_total_size_mib = lh_metrics.manifest_metrics(self.spark, self.sink_table)
        max_partition_lag_records = source_metrics.get("maxOffsetsBehindLatest", 0)
        network_read_mib = lh_metrics.network_read_mib(batch_raw_total_input_bytes)
        network_write_mib = lh_metrics.network_write_mib(self.spark, self.sink_table, iceberg_snapshot_id)
        partitions_active = async_data.get("partitions_active")
        processed_records_per_sec = lh_metrics.processed_records_per_sec(record_count, spark_duration_triggerExecution_ms)
        records_per_cpu_second = lh_metrics.records_per_cpu_second(record_count, spark_duration_triggerExecution_ms, total_executor_cores)
        records_per_memory_gib = lh_metrics.records_per_memory_gib(record_count, spark_duration_triggerExecution_ms, executor_memory_gib, num_executors)
        state_memory_mib = lh_metrics.state_memory_mib(progress)
        trigger_interval_sec = lh_metrics.trigger_interval_sec(progress)

        metrics_overhead_finalize_ms = (time.perf_counter() - t_finalize_start) * 1000.0
        metrics_overhead_ms = metrics_overhead_collect_ms + metrics_overhead_finalize_ms

        spark_net_addBatch_ms = int(max(0.0, float(spark_duration_addBatch_ms or 0.0) - float(metrics_overhead_in_foreachBatch_ms or 0.0)))
        spark_net_triggerExec_ms = int(max(0.0, float(spark_duration_triggerExecution_ms or 0.0) - float(metrics_overhead_in_foreachBatch_ms or 0.0)))
        spark_internal_overhead_ms = int(max(0.0, float(spark_net_addBatch_ms or 0.0) - float(iceberg_append_wall_time_ms  or 0.0)))

        _lit = self._lit

        # DF-Erstellung
        row = (
            self.spark.createDataFrame([(bid,)], "micro_batch_id LONG")
            .withColumn("avg_file_size_mib", _lit(avg_file_size_mib).cast("double"))
            .withColumn("avg_record_size_mib", _lit(avg_record_size_mib).cast("double"))
            .withColumn("batch_end_ts", _lit(batch_end_ts).cast("timestamp"))
            .withColumn("batch_scheduling_delay_ms", _lit(batch_scheduling_delay_ms).cast("long"))
            .withColumn("batch_raw_total_input_bytes", _lit(batch_raw_total_input_bytes).cast("long"))
            .withColumn("batch_start_ts", _lit(batch_start_ts).cast("timestamp"))
            .withColumn("commit_success", _lit(commit_success).cast("boolean"))
            .withColumn("commit_overhead_ratio", _lit(commit_overhead_ratio).cast("double"))
            .withColumn("completeness_rate", _lit(completeness_rate).cast("decimal(5,2)"))
            .withColumn("compression_codec", _lit(compression_codec).cast("string"))
            .withColumn("compression_ratio", _lit(compression_ratio).cast("double"))
            .withColumn("data_write_duration_ms", _lit(data_write_duration_ms).cast("long"))
            .withColumn("driver_memory_gib", _lit(driver_memory_gib).cast("double"))
            .withColumn("error_message", _lit("").cast("string"))
            .withColumn("error_stage", _lit("").cast("string"))
            .withColumn("event_lag_ms_p95", _lit(event_lag_ms_p95).cast("long"))
            .withColumn("event_lag_ms_p99", _lit(event_lag_ms_p99).cast("long"))
            .withColumn("executor_memory_gib", _lit(executor_memory_gib).cast("double"))
            .withColumn("file_count_output", _lit(file_count_output).cast("int"))
            .withColumn("file_format", _lit(file_format).cast("string"))
            .withColumn("hdfs_block_size_mib", _lit(hdfs_block_size_mib).cast("long"))
            .withColumn("hdfs_replication_factor", _lit(hdfs_replication_factor).cast("long"))
            .withColumn("iceberg_append_wall_time_ms", _lit(iceberg_append_wall_time_ms))
            .withColumn("iceberg_snapshot_id", _lit(iceberg_snapshot_id).cast("long"))
            .withColumn("ingestion_type", _lit(ingestion_type).cast("string"))
            .withColumn("input_records_per_sec", _lit(input_records_per_sec).cast("double"))
            .withColumn("io_throughput_mib_s", _lit(io_throughput_mib_s).cast("double"))
            .withColumn("kafka_batch_size", _lit(kafka_batch_size).cast("int"))
            .withColumn("kafka_parallelism", _lit(kafka_parallelism).cast("int"))
            .withColumn("lag_records_total", _lit(async_data.get("lag_records_total")).cast("long"))
            .withColumn("manifest_file_count", _lit(manifest_file_count).cast("long"))
            .withColumn("manifest_total_size_mib", _lit(manifest_total_size_mib).cast("double"))
            .withColumn("max_offsets_per_trigger", _lit(self.kafka_max_offsets_per_trigger).cast("int"))
            .withColumn("max_partition_lag_records", _lit(max_partition_lag_records).cast("long"))
            .withColumn("memory_usage_avg", _lit(memory_usage_avg).cast("double"))
            .withColumn("metadata_commit_duration_ms", _lit(metadata_commit_duration_ms).cast("long"))
            .withColumn("metrics_alignment_wait_ms", _lit(metrics_alignment_wait_ms).cast("long"))
            .withColumn("metrics_function_wall_ms", _lit(metrics_function_wall_ms).cast("double"))
            .withColumn("metrics_overhead_collect_ms", _lit(metrics_overhead_collect_ms).cast("double"))
            .withColumn("metrics_overhead_finalize_ms", _lit(metrics_overhead_finalize_ms).cast("double"))
            .withColumn("metrics_overhead_in_foreachBatch_ms", _lit(metrics_overhead_in_foreachBatch_ms).cast("double"))
            .withColumn("metrics_overhead_ms", _lit(metrics_overhead_ms).cast("double"))
            .withColumn("network_read_mib", _lit(network_read_mib).cast("double"))
            .withColumn("network_write_mib", _lit(network_write_mib).cast("double"))
            .withColumn("num_executors", _lit(num_executors).cast("int"))
            .withColumn("partition_imbalance_cv", _lit(partition_imbalance_cv).cast("double"))
            .withColumn("partitions_active", _lit(partitions_active).cast("int"))
            .withColumn("processed_records_per_sec", _lit(processed_records_per_sec).cast("double"))
            .withColumn("record_count", _lit(record_count).cast("long"))
            .withColumn("records_per_cpu_second", _lit(records_per_cpu_second).cast("double"))
            .withColumn("records_per_memory_gib", _lit(records_per_memory_gib).cast("double"))
            .withColumn("run_id", _lit("").cast("string"))
            .withColumn("scale_factor", _lit(scale_factor).cast("int"))
            .withColumn("sink_table", _lit(self.sink_table).cast("string"))
            .withColumn("source_backlog_age_ms", _lit(source_backlog_age_ms).cast("long"))
            .withColumn("source_event_ts", _lit(source_event_ts).cast("timestamp"))
            .withColumn("spark_duration_addBatch_ms", _lit(spark_duration_addBatch_ms).cast("long"))
            .withColumn("spark_duration_commitOffsets_ms", _lit(spark_duration_commitOffsets_ms).cast("long"))
            .withColumn("spark_duration_getBatch_ms", _lit(spark_duration_getBatch_ms).cast("long"))
            .withColumn("spark_duration_latestOffset_ms", _lit(spark_duration_latestOffset_ms).cast("long"))
            .withColumn("spark_duration_queryPlanning_ms", _lit(spark_duration_queryPlanning_ms).cast("long"))
            .withColumn("spark_duration_triggerExecution_ms", _lit(spark_duration_triggerExecution_ms).cast("long"))
            .withColumn("spark_duration_walCommit_ms", _lit(spark_duration_walCommit_ms).cast("long"))
            .withColumn("spark_executor_cpu_time_ms", _lit(spark_executor_cpu_time_ms).cast("long"))
            .withColumn("spark_internal_overhead_ms", _lit(spark_internal_overhead_ms).cast("long"))
            .withColumn("spark_jvm_gc_time_ms", _lit(spark_jvm_gc_time_ms).cast("long"))
            .withColumn("spark_net_addBatch_ms", _lit(spark_net_addBatch_ms).cast("long"))
            .withColumn("spark_net_triggerExec_ms", _lit(spark_net_triggerExec_ms).cast("long"))
            .withColumn("spark_shuffle_read_bytes", _lit(spark_shuffle_read_bytes).cast("long"))
            .withColumn("spark_shuffle_write_bytes", _lit(spark_shuffle_write_bytes).cast("long"))
            .withColumn("spark_spill_disk_bytes", _lit(spark_spill_disk_bytes).cast("long"))
            .withColumn("spark_spill_memory_bytes", _lit(spark_spill_memory_bytes).cast("long"))
            .withColumn("spark_sql_shuffle_partitions", _lit(spark_sql_shuffle_partitions))
            .withColumn("state_memory_mib", _lit(state_memory_mib).cast("double"))
            .withColumn("topic", _lit(self.source_topic).cast("string"))
            .withColumn("total_executor_cores", _lit(total_executor_cores).cast("int"))
            .withColumn("trigger_interval_sec", _lit(trigger_interval_sec).cast("double"))
            .withColumn("trigger_total_wall_ms", _lit(trigger_total_wall_ms).cast("double"))
            .withColumn("variety_level", _lit(variety_level).cast("double"))
            .withColumn("volume_gib", _lit(volume_gib).cast("double"))
        )

        '''print(f"--- [MetricsCollector] Finalized Metrics for Batch: {bid} ---")
        print(f"[DEBUG] bid={bid} addBatch={spark_duration_addBatch_ms}ms "
              f"triggerExec={spark_duration_triggerExecution_ms}ms "
              f"appendWall={iceberg_append_wall_time_ms}ms "
              f"triggerWall={trigger_total_wall_ms}ms "
              f"metricsOverheadInAddBatch={metrics_overhead_in_foreachBatch_ms}ms")'''

        return row

    def _extract_headers(self, df: DataFrame) -> dict:
        try:
            batch_size_expr = F.expr(
                "CAST(element_at(filter(headers, h -> h.key = 'batch_size'), 1).value AS STRING)"
            )
            parallelism_expr = F.expr(
                "CAST(element_at(filter(headers, h -> h.key = 'parallelism'), 1).value AS STRING)"
            )
            variety_expr = F.expr(
                "CAST(element_at(filter(headers, h -> h.key = 'variety_level'), 1).value AS STRING)"
            ).cast("double")
    
            r = (
                df.agg(
                    F.max(batch_size_expr).alias("batch_size"),
                    F.max(parallelism_expr).alias("parallelism"),
                    F.avg(variety_expr).alias("variety_level"),
                )
                .first()
            )
    
            def to_int(x):
                s = None if x is None else str(x)
                return int(s) if s and s.isdigit() else None
    
            v = r["variety_level"]
            return {
                "batch_size": to_int(r["batch_size"]),
                "parallelism": to_int(r["parallelism"]),
                "variety_level": None if v is None else min(float(v), 1.0),
            }
        except Exception:
            return {"batch_size": None, "parallelism": None, "variety_level": None}

    def _get_cluster_resources(self, sc) -> dict:

        """
        Liest Executor-Anzahl und Memory-Usage direkt via JVM-Bridge aus.
        Gibt ein Dict zurück: {'num_executors': int|None, 'memory_usage_avg': float|None}
        """
        metrics = {
            "num_executors": None,
            "memory_usage_avg": None
        }

        # 1. Prüfen, ob JVM verfügbar ist (PySpark Bridge)
        has_jvm = hasattr(sc, "_jsc") and sc._jsc is not None

        if not has_jvm:
            # Fallback für Local Mode / Mocks
            metrics["num_executors"] = 0
            return metrics

        # 2. Anzahl Executoren (Fail-Safe)
        try:
            java_tracker = sc._jsc.sc().statusTracker()
            java_infos = java_tracker.getExecutorInfos()
            # Driver abziehen
            metrics["num_executors"] = max(0, len(java_infos) - 1)
        except Exception as e:
            print(f"[MetricsCollector] WARN: Cluster-Resource Error (Executors): {e}")

        # 3. Memory Usage (Fail-Safe)
        try:
            status_map_scala = sc._jsc.sc().getExecutorMemoryStatus()
            jvm = sc._jvm
            # Scala Map -> Java Map Converter
            status_map_java = jvm.scala.collection.JavaConverters \
                                 .mapAsJavaMapConverter(status_map_scala).asJava()

            total_max = 0
            total_rem = 0

            for exec_id in status_map_java.keySet():
                val_tuple = status_map_java.get(exec_id)
                total_max += val_tuple._1()
                total_rem += val_tuple._2()

            if total_max > 0:
                metrics["memory_usage_avg"] = ((total_max - total_rem) / total_max) * 100.0
            else:
                metrics["memory_usage_avg"] = 0.0

        except Exception as e:
            print(f"[MetricsCollector] WARN: Cluster-Resource Error (Memory): {e}")

        return metrics

    @staticmethod
    def _lit(v):
        """
        Safe literal:
        - None -> NULL literal (will become proper typed NULL after .cast(...))
        - NaN  -> NULL (optional, helps for ML training)
        - else -> literal value
        """
        if v is None:
            return lit(None)
        if isinstance(v, float) and math.isnan(v):
            return lit(None)
        return lit(v)