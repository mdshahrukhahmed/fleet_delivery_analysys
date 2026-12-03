
# ============================================================
# FLEET & DELIVERY PERFORMANCE ANALYTICS
# SILVER LAYER - DATA CLEANING AND VALIDATION
# ============================================================

from pyspark import pipelines as dp

from pyspark.sql import functions as F
from pyspark.sql.window import Window


# ============================================================
# 1. COMMON HELPER FUNCTIONS
# ============================================================

# Remove leading and trailing spaces
def clean_text(df, columns):

    for column_name in columns:

        df = df.withColumn(
            column_name,
            F.trim(F.col(column_name))
        )

    return df


# Safely convert text to date
def to_date_safe(df, column_name, date_format):

    return df.withColumn(
        column_name,
        F.expr(
            f"try_to_timestamp({column_name}, '{date_format}')"
        ).cast("date")
    )


# Safely convert text to timestamp
def to_timestamp_safe(df, column_name, timestamp_format):

    return df.withColumn(
        column_name,
        F.expr(
            f"try_to_timestamp({column_name}, '{timestamp_format}')"
        )
    )


# Safely convert text to numeric type
def to_number_safe(df, column_name, data_type):

    return df.withColumn(
        column_name,
        F.expr(
            f"try_cast({column_name} AS {data_type})"
        )
    )


# Apply validation rules and identify rejected records
def add_validation(df, rules):

    rejection_reasons = [
        F.when(
            ~F.coalesce(condition, F.lit(False)),
            F.lit(reason)
        )
        for condition, reason in rules
    ]

    df = (
        df
        .withColumn(
            "validation_reason",
            F.concat_ws("; ", *rejection_reasons)
        )
        .withColumn(
            "record_status",
            F.when(
                F.col("validation_reason") == "",
                F.lit("VALID")
            ).otherwise(F.lit("REJECTED"))
        )
    )

    return df


# Detect duplicate business keys
def add_duplicate_rule(df, key_column):

    duplicate_window = (
        Window
        .partitionBy(key_column)
    )

    return df.withColumn(
        "duplicate_count",
        F.count("*").over(duplicate_window)
    )


# Add rejection timestamp
def add_rejection_metadata(df):

    return (
        df
        .withColumn(
            "rejected_timestamp",
            F.current_timestamp()
        )
    )


# ============================================================
# 2. DRIVERS SILVER
# ============================================================

@dp.materialized_view(name="silver_drivers_validated")
def silver_drivers_validated():

    df = spark.read.table("bronze_drivers")

    df = clean_text(
        df,
        [
            "driver_id",
            "driver_name",
            "hub_id",
            "hub_name",
            "driver_status"
        ]
    )

    df = (
        df
        .withColumn("driver_name", F.initcap("driver_name"))
        .withColumn("hub_name", F.initcap("hub_name"))
        .withColumn("driver_status", F.upper("driver_status"))
    )

    df = to_date_safe(
        df, "hire_date", "yyyy-MM-dd"
    )

    df = to_number_safe(
        df, "experience_years", "int"
    )

    df = add_duplicate_rule(df, "driver_id")

    rules = [

        (
            F.col("driver_id").isNotNull() &
            (F.col("driver_id") != ""),
            "MISSING_DRIVER_ID"
        ),

        (
            F.col("driver_name").isNotNull() &
            (F.col("driver_name") != ""),
            "MISSING_DRIVER_NAME"
        ),

        (
            F.col("hub_id").isNotNull() &
            (F.col("hub_id") != ""),
            "MISSING_HUB_ID"
        ),

        (
            F.col("experience_years").between(0, 50),
            "INVALID_EXPERIENCE"
        ),

        (
            F.col("hire_date").isNotNull() &
            (F.col("hire_date") <= F.current_date()),
            "INVALID_HIRE_DATE"
        ),

        (
            F.col("driver_status").isin(
                "ACTIVE",
                "ON_LEAVE",
                "INACTIVE"
            ),
            "INVALID_DRIVER_STATUS"
        ),

        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_DRIVER_ID"
        )
    ]

    return add_validation(df, rules)


@dp.materialized_view(name="silver_drivers")
def silver_drivers():

    return (
        spark.read.table("silver_drivers_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )


@dp.materialized_view(name="silver_drivers_rejected")
def silver_drivers_rejected():

    df = (
        spark.read.table("silver_drivers_validated")
        .filter(F.col("record_status") == "REJECTED")
    )

    return add_rejection_metadata(df)


# ============================================================
# 3. VEHICLES SILVER
# ============================================================

@dp.materialized_view(name="silver_vehicles_validated")
def silver_vehicles_validated():

    df = spark.read.table("bronze_vehicles")

    df = clean_text(
        df,
        [
            "vehicle_id",
            "registration_number",
            "vehicle_type",
            "hub_id",
            "hub_name",
            "vehicle_status"
        ]
    )

    df = (
        df
        .withColumn(
            "registration_number",
            F.upper("registration_number")
        )
        .withColumn(
            "vehicle_type",
            F.upper("vehicle_type")
        )
        .withColumn(
            "hub_name",
            F.initcap("hub_name")
        )
        .withColumn(
            "vehicle_status",
            F.upper("vehicle_status")
        )
    )

    df = to_date_safe(
        df, "purchase_date", "yyyy-MM-dd"
    )

    df = to_number_safe(
        df, "capacity_kg", "double"
    )

    df = add_duplicate_rule(df, "vehicle_id")

    rules = [

        (
            F.col("vehicle_id").isNotNull() &
            (F.col("vehicle_id") != ""),
            "MISSING_VEHICLE_ID"
        ),

        (
            F.col("registration_number").isNotNull() &
            (F.col("registration_number") != ""),
            "MISSING_REGISTRATION"
        ),

        (
            F.col("hub_id").isNotNull() &
            (F.col("hub_id") != ""),
            "MISSING_HUB_ID"
        ),

        (
            F.col("vehicle_type").isin(
                "BIKE",
                "VAN",
                "TRUCK"
            ),
            "INVALID_VEHICLE_TYPE"
        ),

        (
            F.col("capacity_kg").isNotNull() &
            (F.col("capacity_kg") > 0),
            "INVALID_CAPACITY"
        ),

        (
            F.col("purchase_date").isNotNull() &
            (F.col("purchase_date") <= F.current_date()),
            "INVALID_PURCHASE_DATE"
        ),

        (
            F.col("vehicle_status").isin(
                "ACTIVE",
                "MAINTENANCE",
                "RETIRED"
            ),
            "INVALID_VEHICLE_STATUS"
        ),

        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_VEHICLE_ID"
        )
    ]

    return add_validation(df, rules)


@dp.materialized_view(name="silver_vehicles")
def silver_vehicles():

    return (
        spark.read.table("silver_vehicles_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )


@dp.materialized_view(name="silver_vehicles_rejected")
def silver_vehicles_rejected():

    df = (
        spark.read.table("silver_vehicles_validated")
        .filter(F.col("record_status") == "REJECTED")
    )

    return add_rejection_metadata(df)


# ============================================================
# 4. ROUTES SILVER
# ============================================================

@dp.materialized_view(name="silver_routes_validated")
def silver_routes_validated():

    df = spark.read.table("bronze_routes")

    df = clean_text(
        df,
        [
            "route_id",
            "origin_hub_id",
            "origin_hub_name",
            "destination_city",
            "route_type"
        ]
    )

    df = (
        df
        .withColumn(
            "origin_hub_name",
            F.initcap("origin_hub_name")
        )
        .withColumn(
            "destination_city",
            F.initcap("destination_city")
        )
        .withColumn(
            "route_type",
            F.upper("route_type")
        )
    )

    for column_name in [
        "distance_km",
        "standard_hours"
    ]:

        df = to_number_safe(
            df, column_name, "double"
        )

    df = add_duplicate_rule(df, "route_id")

    rules = [

        (
            F.col("route_id").isNotNull() &
            (F.col("route_id") != ""),
            "MISSING_ROUTE_ID"
        ),

        (
            F.col("origin_hub_id").isNotNull() &
            (F.col("origin_hub_id") != ""),
            "MISSING_HUB_ID"
        ),

        (
            F.col("destination_city").isNotNull() &
            (F.col("destination_city") != ""),
            "MISSING_DESTINATION"
        ),

        (
            F.col("distance_km").isNotNull() &
            (F.col("distance_km") > 0),
            "INVALID_DISTANCE"
        ),

        (
            F.col("route_type").isin(
                "CITY",
                "INTERCITY"
            ),
            "INVALID_ROUTE_TYPE"
        ),

        (
            F.col("standard_hours").isNotNull() &
            (F.col("standard_hours") > 0),
            "INVALID_STANDARD_HOURS"
        ),

        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_ROUTE_ID"
        )
    ]

    return add_validation(df, rules)


@dp.materialized_view(name="silver_routes")
def silver_routes():

    return (
        spark.read.table("silver_routes_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )


@dp.materialized_view(name="silver_routes_rejected")
def silver_routes_rejected():

    df = (
        spark.read.table("silver_routes_validated")
        .filter(F.col("record_status") == "REJECTED")
    )

    return add_rejection_metadata(df)


# ============================================================
# 5. DELIVERIES SILVER
# ============================================================

@dp.materialized_view(name="silver_deliveries_validated")
def silver_deliveries_validated():

    df = spark.read.table("bronze_deliveries")

    df = clean_text(
        df,
        [
            "delivery_id",
            "route_id",
            "driver_id",
            "vehicle_id",
            "delivery_status",
            "delay_reason"
        ]
    )

    df = (
        df
        .withColumn(
            "delivery_status",
            F.upper("delivery_status")
        )
        .withColumn(
            "delay_reason",
            F.upper("delay_reason")
        )
    )

    for column_name in [
        "dispatch_time",
        "promised_delivery_time",
        "actual_delivery_time"
    ]:

        df = to_timestamp_safe(
            df,
            column_name,
            "yyyy-MM-dd HH:mm:ss"
        )

    df = to_number_safe(
        df, "package_weight_kg", "double"
    )

    df = add_duplicate_rule(df, "delivery_id")

    rules = [

        (
            F.col("delivery_id").isNotNull() &
            (F.col("delivery_id") != ""),
            "MISSING_DELIVERY_ID"
        ),

        (
            F.col("route_id").isNotNull() &
            (F.col("route_id") != ""),
            "MISSING_ROUTE_ID"
        ),

        (
            F.col("driver_id").isNotNull() &
            (F.col("driver_id") != ""),
            "MISSING_DRIVER_ID"
        ),

        (
            F.col("vehicle_id").isNotNull() &
            (F.col("vehicle_id") != ""),
            "MISSING_VEHICLE_ID"
        ),

        (
            F.col("dispatch_time").isNotNull(),
            "INVALID_DISPATCH_TIME"
        ),

        (
            F.col("promised_delivery_time").isNotNull() &
            (
                F.col("promised_delivery_time") >
                F.col("dispatch_time")
            ),
            "INVALID_PROMISED_TIME"
        ),

        (
            F.col("package_weight_kg").isNotNull() &
            (F.col("package_weight_kg") > 0),
            "INVALID_PACKAGE_WEIGHT"
        ),

        (
            F.col("delivery_status").isin(
                "DELIVERED",
                "FAILED",
                "IN_TRANSIT"
            ),
            "INVALID_DELIVERY_STATUS"
        ),

        (
            (
                (F.col("delivery_status") == "DELIVERED") &
                F.col("actual_delivery_time").isNotNull() &
                (
                    F.col("actual_delivery_time") >
                    F.col("dispatch_time")
                )
            )
            |
            (
                F.col("delivery_status").isin(
                    "FAILED",
                    "IN_TRANSIT"
                )
                &
                F.col("actual_delivery_time").isNull()
            ),
            "DELIVERY_STATUS_MISMATCH"
        ),

        (
            F.col("delay_reason").isNull() |
            F.col("delay_reason").isin(
                "TRAFFIC",
                "WEATHER",
                "VEHICLE_BREAKDOWN",
                "CUSTOMER_UNAVAILABLE",
                "ADDRESS_ISSUE"
            ),
            "INVALID_DELAY_REASON"
        ),

        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_DELIVERY_ID"
        )
    ]

    return add_validation(df, rules)


@dp.materialized_view(name="silver_deliveries")
def silver_deliveries():

    return (
        spark.read.table("silver_deliveries_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )


@dp.materialized_view(name="silver_deliveries_rejected")
def silver_deliveries_rejected():

    df = (
        spark.read.table("silver_deliveries_validated")
        .filter(F.col("record_status") == "REJECTED")
    )

    return add_rejection_metadata(df)


# ============================================================
# END OF SILVER LAYER
# ============================================================
