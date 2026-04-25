import sys
sys.path.append("/Workspace/Users/tejaazde@gmail.com/End_to_End_DE_project/src")

from common.logging import get_logger
from silver.demographics_silver import start as start_demographics
from silver.customers_silver import start as start_customers
from silver.transactions_silver import start as start_transactions
from pyspark.sql.functions import col, expr
logger = get_logger("silver_runner")

env = "dev"

q1 = None
q2 = None

try:
    logger.info("Starting Silver customer pipelines")
    q1 = start_customers(spark, env)
except Exception as e:
    logger.error("customers failed", exc_info=True)
    raise

try:
    logger.info("Starting Silver transaction pipelines")
    q2 = start_transactions(spark, env)
except Exception as e:
    logger.error("transactions failed", exc_info=True)
    raise
try:
    logger.info("Starting Silver demographic pipelines")
    q3 = start_demographics(spark, env)
except Exception as e:
    logger.error("transactions failed", exc_info=True)
    raise
spark.streams.awaitAnyTermination()