import sys
sys.path.append("/Workspace/Users/tejaazde@gmail.com/End_to_End_DE_project/src")

from pyspark.sql.functions import col, lower
from delta.tables import DeltaTable

from common.logging import get_logger
from common.metrics import log_metrics, log_stream_metrics, log_stream_metrics_to_table


def start(spark, env):

    logger = get_logger("customers_silver")

    source_table = f"dev_catalog.bronze.{env}_customers"
    target_table = f"dev_catalog.silver.{env}_customers"

    checkpoint_path = (
        f"/Volumes/dev_catalog/dev_schema/lakehouse_volume/"
        f"{env}/_checkpoints/silver/customers"
    )

    metrics_path = (
        f"/Volumes/dev_catalog/dev_schema/lakehouse_volume/"
        f"{env}/metrics/customers"
    )

    logger.info(f"Reading from {source_table}")

    df = spark.readStream.table(source_table)

    # -----------------------------------------
    # CLEANING + DEDUP (STREAM SAFE)
    # -----------------------------------------
    df = (
        df.withColumn("customer_id", lower(col("customer_id")))
          .dropDuplicates(["customer_id"])
    )

    # -----------------------------------------
    # FOREACH BATCH (UPSERT LOGIC)
    # -----------------------------------------
    def upsert(batch_df, batch_id):

        logger.info(f"Batch {batch_id} started")

        count = batch_df.count()
        logger.info(f"Batch {batch_id} count: {count}")

        # ✅ ALWAYS ensure table exists FIRST (critical fix)
        if not spark.catalog.tableExists(target_table):
            logger.info("Creating silver table (schema only)")
            batch_df.limit(0).write.saveAsTable(target_table)

        # ❗ If empty batch → exit AFTER table creation
        if count == 0:
            logger.info("Empty batch")
            return

        # -----------------------------------------
        # TABLE METRICS (batch level)
        # -----------------------------------------
        log_metrics(
            spark,
            batch_df,
            "customers_silver",
            metrics_path
        )

        # -----------------------------------------
        # MERGE (SCD1 UPSERT)
        # -----------------------------------------
        delta = DeltaTable.forName(spark, target_table)

        logger.info("Merging batch into silver")

        (
            delta.alias("t")
            .merge(batch_df.alias("s"), "t.customer_id = s.customer_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

        logger.info(f"Batch {batch_id} completed")

    # -----------------------------------------
    # START STREAM
    # -----------------------------------------
    query = (
        df.writeStream
        .queryName("customers_silver")
        .foreachBatch(upsert)
        .option("checkpointLocation", checkpoint_path)
        .start()
    )

    # -----------------------------------------
    # STREAM METRICS (LOG + OPTIONAL TABLE)
    # -----------------------------------------
    log_stream_metrics(query, logger)

    # ⚠️ This logs only AFTER batches run
    log_stream_metrics_to_table(spark, query, "customers_silver")

    logger.info("customers_silver stream started")

    return query