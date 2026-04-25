import sys
sys.path.append("/Workspace/Users/tejaazde@gmail.com/End_to_End_DE_project/src")

from common.logging import get_logger

from bronze.customers_ingest import start as start_customers
from bronze.transactions_ingest import start as start_transactions
from bronze.demographics_ingest import start as start_demographics

logger = get_logger("bronze_runner")

env = "dev"

try:
    logger.info("Starting Bronze pipelines")

    q1 = start_customers(spark, env)
    q2 = start_transactions(spark, env)
    q3 = start_demographics(spark, env)

    logger.info("All Bronze streams started")

    spark.streams.awaitAnyTermination()

except Exception as e:
    logger.error("Bronze pipeline failed", exc_info=True)
    raise