import sys
sys.path.append("/Workspace/Users/tejaazde@gmail.com/End_to_End_DE_project/src")

from pyspark.sql.types import *
from common.ingestion import ingest_stream

def start(spark, env):

    schema = StructType([
        StructField("customer_id", StringType(), True),
        StructField("name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("address", StringType(), True),
        StructField("created_at", StringType(), True),
        StructField("updated_at", StringType(), True),
        StructField("tenant_code", StringType(), True),
        StructField("op", StringType(), True),
        StructField("source_system", StringType(), True)
    ])

    return ingest_stream(
        spark,
        f"abfss://end-to-end@azdestorage.dfs.core.windows.net/{env}/input/customers/",
        "customers",
        schema,
        env
    )