from pyspark.sql.functions import current_timestamp
from common.logging import get_logger

def ingest_stream(spark, source_path, table_key, schema, env):

    logger = get_logger(table_key)

    target_table = f"dev_catalog.bronze.{env}_{table_key}"

    checkpoint_path = (
        f"/Volumes/dev_catalog/dev_schema/lakehouse_volume/"
        f"{env}/_checkpoints/bronze/{table_key}"
    )

    logger.info(f"Starting ingestion for {table_key}")
    logger.info(f"Source: {source_path}")
    logger.info(f"Target: {target_table}")

    df = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .schema(schema)
        .load(source_path)
    )

    df = df.withColumn("ingestion_ts", current_timestamp())

    query = (
        df.writeStream
        .queryName(f"{table_key}_bronze")
        .option("checkpointLocation", checkpoint_path)
        .toTable(target_table)
    )

    logger.info(f"{table_key} bronze stream started")

    return query