import sys
sys.path.append("/Workspace/Users/tejaazde@gmail.com/End_to_End_DE_project/src")

from pyspark.sql.functions import col, sum as _sum, count as _count
from delta.tables import DeltaTable
from common.logging import get_logger


def run(spark, env):

    logger = get_logger("customer_gold")

    logger.info("Reading Silver tables (BATCH mode)")

    customers = spark.read.table(f"dev_catalog.silver.{env}_customers") \
        .select("customer_id", "name", "email")

    transactions = spark.read.table(f"dev_catalog.silver.{env}_transactions") \
        .select("txn_id", "customer_id", "amount")

    demographics = spark.read.table(f"dev_catalog.silver.{env}_demographics") \
        .select("customer_id", "city", "country")

    # -----------------------------------------
    # AGGREGATE TRANSACTIONS
    # -----------------------------------------
    txn_agg = (
        transactions
        .groupBy("customer_id")
        .agg(
            _sum("amount").alias("total_amount"),
            _count("txn_id").alias("txn_count")
        )
    )

    # -----------------------------------------
    # JOIN ALL
    # -----------------------------------------
    gold_df = (
        customers.alias("c")
        .join(txn_agg.alias("t"), "customer_id", "left")
        .join(demographics.alias("d"), "customer_id", "left")
    )

    target = f"dev_catalog.gold.{env}_customer_summary"

    logger.info("Writing incremental GOLD table")

    # -----------------------------------------
    # MERGE LOGIC (KEY CHANGE)
    # -----------------------------------------
    if not spark.catalog.tableExists(target):
        logger.info("Creating GOLD table (first run)")
        gold_df.write.saveAsTable(target)
    else:
        logger.info("Merging into existing GOLD table")

        delta = DeltaTable.forName(spark, target)

        (
            delta.alias("t")
            .merge(gold_df.alias("s"), "t.customer_id = s.customer_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

    logger.info("GOLD load completed")