import sys
sys.path.append("/Workspace/Users/tejaazde@gmail.com/End_to_End_DE_project/src")

from pyspark.sql.types import *
from common.ingestion import ingest_stream

def start(spark, env):

    schema = StructType([
        StructField("customer_id", StringType(), True),
        StructField("age", StringType(), True),
        StructField("gender", StringType(), True),
        StructField("city", StringType(), True),
        StructField("country", StringType(), True)
    ])

    return ingest_stream(
        spark,
        f"abfss://end-to-end@azdestorage.dfs.core.windows.net/{env}/input/demographics/",
        "demographics",
        schema,
        env
    )

