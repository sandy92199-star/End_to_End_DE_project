from pyspark.sql import SparkSession

def get_config(env: str):

    catalog = "catalog"

    return {
        "env": env,
        "catalog": catalog,

        "schemas": {
            "bronze": "bronze",
            "silver": "silver",
            "gold": "gold"
        },

        "paths": {
            "base": f"/Volumes/{env}_{catalog}/dev_schema/lakehouse_volume/{env}",
            "input": f"/Volumes/{env}_{catalog}/dev_schema/lakehouse_volume/{env}/input",
            "checkpoint": f"/Volumes/{env}_{catalog}/dev_schema/lakehouse_volume/{env}/_checkpoints",
            "schema": f"/Volumes/{env}_{catalog}/dev_schema/lakehouse_volume/{env}/_schemas",
            "quarantine": f"/Volumes/{env}_{catalog}/dev_schema/lakehouse_volume/{env}/quarantine"
        },

        "tables": {
            "customers": f"{env}_{catalog}.bronze.{env}_customers",
            "transactions": f"{env}_{catalog}.bronze.{env}_transactions",
            "demographics": f"{env}_{catalog}.bronze.{env}_demographics"
        }
    }