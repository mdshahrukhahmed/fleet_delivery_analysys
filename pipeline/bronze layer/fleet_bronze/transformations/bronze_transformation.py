
# =====================================================
# FLEET & DELIVERY PERFORMANCE ANALYTICS
# BRONZE LAYER - RAW DATA INGESTION
# =====================================================

from pyspark import pipelines as dp

from pyspark.sql.functions import (
    col,
    current_timestamp
)

# -----------------------------------------------------
# 1. SOURCE PATH
# -----------------------------------------------------

SOURCE_PATH = "/Volumes/fleet_delivery/default/data/"


# -----------------------------------------------------
# 2. READ CSV FILES USING AUTO LOADER
# -----------------------------------------------------

def read_csv(file_name):

    df = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("pathGlobFilter", file_name)
        .load(SOURCE_PATH)
    )

    return df


# -----------------------------------------------------
# 3. ADD INGESTION METADATA
# -----------------------------------------------------

def add_bronze_metadata(df):

    df = (
        df
        .withColumn(
            "ingestion_timestamp",
            current_timestamp()
        )
        .withColumn(
            "source_file_name",
            col("_metadata.file_path")
        )
    )

    return df


# -----------------------------------------------------
# 4. BRONZE DRIVERS
# -----------------------------------------------------

@dp.table(name="bronze_drivers")
def bronze_drivers():

    df = read_csv("drivers.csv")

    return add_bronze_metadata(df)


# -----------------------------------------------------
# 5. BRONZE VEHICLES
# -----------------------------------------------------

@dp.table(name="bronze_vehicles")
def bronze_vehicles():

    df = read_csv("vehicles.csv")

    return add_bronze_metadata(df)


# -----------------------------------------------------
# 6. BRONZE ROUTES
# -----------------------------------------------------

@dp.table(name="bronze_routes")
def bronze_routes():

    df = read_csv("routes.csv")

    return add_bronze_metadata(df)


# -----------------------------------------------------
# 7. BRONZE DELIVERIES
# -----------------------------------------------------

@dp.table(name="bronze_deliveries")
def bronze_deliveries():

    df = read_csv("deliveries.csv")

    return add_bronze_metadata(df)
