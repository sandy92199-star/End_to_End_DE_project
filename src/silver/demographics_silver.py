import sys
sys.path.append("/Workspace/Users/tejaazde@gmail.com/End_to_End_DE_project/src")

from common.logging import get_logger
from common.metrics import log_stream_metrics

def start(spark, env):

    logger = get_logger("demographics_silver")

    source = f"dev_catalog.bronze.{env}_demographics"
    target = f"dev_catalog.silver.{env}_demographics"

    checkpoint = f"/Volumes/dev_catalog/dev_schema/lakehouse_volume/{env}/_checkpoints/silver/demographics"

    df = spark.readStream.table(source)

    query = (
        df.writeStream
        .queryName("demographics_silver")
        .option("checkpointLocation", checkpoint)
        .toTable(target)
    )

    log_stream_metrics(query, logger)

    logger.info("demographics_silver started")

    return query