import sys
sys.path.append("/Workspace/Users/tejaazde@gmail.com/End_to_End_DE_project/src")

from pyspark.sql.functions import col, sum as _sum, count as _count
from common.logging import get_logger


def run(spark, env):

    logger = get_logger("customer_gold")

    logger.info("Reading Silver tables (BATCH mode)")

    customers = spark.read.table(f"dev_catalog.silver.{env}_customers")
    transactions = spark.read.table(f"dev_catalog.silver.{env}_transactions")
    demographics = spark.read.table(f"dev_catalog.silver.{env}_demographics")
    customers = customers.select("customer_id", "name", "email" )

    transactions = transactions.select("txn_id", "customer_id", "amount")

    demographics = demographics.select("customer_id", "city", "country")

    # -------------------------------
    # AGGREGATE TRANSACTIONS
    # -------------------------------
    txn_agg = (
        transactions
        .groupBy("customer_id")
        .agg(
            _sum("amount").alias("total_amount"),
            _count("txn_id").alias("txn_count")
        )
    )

    # -------------------------------
    # JOIN ALL
    # -------------------------------
    gold_df = (
        customers.alias("c")
        .join(txn_agg.alias("t"), "customer_id", "left")
        .join(demographics.alias("d"), "customer_id", "left")
    )

    target = f"dev_catalog.gold.{env}_customer_summary"

    logger.info("Writing GOLD table")

    (
        gold_df.write
        .mode("overwrite")   # can change to merge later
        .saveAsTable(target)
    )

    logger.info("GOLD table created successfully")