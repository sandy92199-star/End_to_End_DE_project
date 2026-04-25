import sys
sys.path.append("/Workspace/Users/tejaazde@gmail.com/End_to_End_DE_project/src")

from pyspark.sql.types import *
from common.ingestion import ingest_stream

def start(spark, env):

    schema = StructType([
        StructField("txn_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("amount", StringType(), True),
        StructField("currency", StringType(), True),
        StructField("txn_timestamp", StringType(), True),
        StructField("ingestion_time", StringType(), True),
        StructField("status", StringType(), True),
        StructField("op", StringType(), True)
    ])

    return ingest_stream(
        spark,
        f"abfss://end-to-end@azdestorage.dfs.core.windows.net/{env}/input/transactions/",
        "transactions",
        schema,
        env
    )