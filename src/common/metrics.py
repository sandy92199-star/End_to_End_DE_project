from pyspark.sql.functions import current_timestamp, lit

# =========================================================
# 1. TABLE / BATCH METRICS (PRIMARY METRICS)
# =========================================================
def log_metrics(spark, df, table_name, metrics_path):

    metrics = df.agg({"*": "count"}) \
                .withColumnRenamed("count(1)", "row_count")

    metrics = metrics.withColumn("table_name", lit(table_name)) \
                     .withColumn("processed_at", current_timestamp())

    metrics.write.mode("append").format("delta").save(metrics_path)


# =========================================================
# 2. STREAM METRICS (LOGGING ONLY)
# =========================================================
def log_stream_metrics(query, logger):

    progress = query.lastProgress

    if progress:
        logger.info(f"[STREAM] Batch: {progress.get('batchId')}")
        logger.info(f"[STREAM] Rows: {progress.get('numInputRows')}")
        logger.info(f"[STREAM] Duration: {progress.get('durationMs')}")


# =========================================================
# 3. MONITORING TABLE (OPTIONAL - ADVANCED)
# =========================================================
def log_stream_metrics_to_table(spark, query, stream_name):

    progress = query.lastProgress

    if not progress:
        return

    data = [{
        "stream_name": stream_name,
        "batch_id": progress.get("batchId"),
        "num_input_rows": progress.get("numInputRows"),
        "processed_rows_per_second": progress.get("processedRowsPerSecond"),
        "batch_duration_ms": progress.get("durationMs", {}).get("addBatch"),
        "status": "RUNNING",
    }]

    df = spark.createDataFrame(data) \
              .withColumn("timestamp", current_timestamp())

    df.write.mode("append").saveAsTable("dev_catalog.monitoring.stream_metrics")