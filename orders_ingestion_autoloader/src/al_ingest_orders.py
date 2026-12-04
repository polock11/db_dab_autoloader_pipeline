import argparse
from pyspark.sql import SparkSession


def ingest_orders(spark, catalog, schema, table, vol):

    # Source and destination
    src = "/Volumes/db_playlist/data/raw_orders/"
    target = f"{catalog}.{schema}.{table}"

    # Auto Loader state paths
    state = f"/Volumes/{catalog}/{schema}/{vol}"
    schema_location = f"{state}/schema_orders"
    checkpoint_location = f"{state}/checkpoint_orders"

    # Log resolved paths for debugging
    print(f"Source: {src}")
    print(f"Target: {target}")
    print(f"Schema location: {schema_location}")
    print(f"Checkpoint location: {checkpoint_location}")

    # Read using Auto Loader
    df = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", schema_location)
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("rescuedDataColumn", "_rescued_data")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "true")
        .option(
            "cloudFiles.schemaHints",
            "order_id string, price double, "
            "product_id string, status string"
        )
        .load(src)
    )

    # Process available files and stop
    query = (
        df.writeStream
        .format("delta")
        .trigger(availableNow=True)
        .option("checkpointLocation", checkpoint_location)
        .toTable(target)
    )

    query.awaitTermination()


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--vol", required=True)
    parser.add_argument("--table", required=True)

    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("orders_ingestion")
        .getOrCreate()
    )

    ingest_orders(
        spark,
        args.catalog,
        args.schema,
        args.table,
        args.vol
    )


if __name__ == "__main__":
    main()