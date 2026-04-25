import sys
sys.path.append("/Workspace/Users/tejaazde@gmail.com/End_to_End_DE_project/src")
from common.metrics import log_stream_metrics_to_table
from pyspark.sql.functions import col
from pyspark.sql.functions import col, expr
from common.logging import get_logger
from common.metrics import log_stream_metrics

def start(spark, env):

    logger = get_logger("transactions_silver")

    source_table = f"dev_catalog.bronze.{env}_transactions"
    target_table = f"dev_catalog.silver.{env}_transactions"

    checkpoint_path = (
        f"/Volumes/dev_catalog/dev_schema/lakehouse_volume/"
        f"{env}/_checkpoints/silver/transactions"
    )

    logger.info(f"Reading from {source_table}")

    df = spark.readStream.table(source_table)

    # simple transformation
    #df = df.withColumn("amount", col("amount").cast("double"))
    df = df.withColumn("amount", expr("try_cast(amount as double)"))

    query = (
        df.writeStream
        .queryName("transactions_silver")
        .option("checkpointLocation", checkpoint_path)
        .toTable(target_table)
    )
    log_stream_metrics_to_table(spark, query, "transactions_silver")

    # stream-level metrics
    log_stream_metrics(query, logger)

    logger.info("transactions_silver stream started")

    return query