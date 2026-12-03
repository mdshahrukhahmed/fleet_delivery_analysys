
# ============================================================
# FLEET & DELIVERY PERFORMANCE ANALYTICS
# GOLD LAYER - BUSINESS ANALYTICS
# ============================================================

from pyspark import pipelines as dp
from pyspark.sql import functions as F


# ============================================================
# 1. GOLD DELIVERY PERFORMANCE
# ============================================================

@dp.materialized_view(name="gold_delivery_performance")
def gold_delivery_performance():

    deliveries = spark.read.table("silver_deliveries")

    routes = spark.read.table("silver_routes")

    # Join delivery data with route information
    df = deliveries.join(
        routes.select(
            "route_id",
            "origin_hub_id",
            "origin_hub_name",
            "route_type"
        ),
        on="route_id",
        how="left"
    )

    # Identify on-time and late deliveries
    df = (
        df
        .withColumn(
            "is_on_time",
            (F.col("delivery_status") == "DELIVERED") &
            (F.col("actual_delivery_time") <=
             F.col("promised_delivery_time"))
        )
        .withColumn(
            "is_late",
            (F.col("delivery_status") == "DELIVERED") &
            (F.col("actual_delivery_time") >
             F.col("promised_delivery_time"))
        )
        .withColumn(
            "delay_minutes",
            F.when(
                F.col("is_late"),
                (
                    F.unix_timestamp("actual_delivery_time") -
                    F.unix_timestamp("promised_delivery_time")
                ) / 60
            )
        )
    )

    # Create dispatch date and handle unmatched route details
    df = (
        df
        .withColumn(
            "dispatch_date",
            F.to_date("dispatch_time")
        )
        .withColumn(
            "origin_hub_id",
            F.coalesce(F.col("origin_hub_id"), F.lit("UNKNOWN"))
        )
        .withColumn(
            "origin_hub_name",
            F.coalesce(F.col("origin_hub_name"), F.lit("Unknown"))
        )
        .withColumn(
            "route_type",
            F.coalesce(F.col("route_type"), F.lit("UNKNOWN"))
        )
    )

    # Aggregate delivery metrics
    result = (
        df
        .groupBy(
            "dispatch_date",
            "origin_hub_id",
            "origin_hub_name",
            "route_type"
        )
        .agg(
            F.count("delivery_id").alias("total_deliveries"),

            F.sum(
                F.when(F.col("delivery_status") == "DELIVERED", 1)
                .otherwise(0)
            ).alias("delivered_deliveries"),

            F.sum(
                F.when(F.col("is_on_time"), 1).otherwise(0)
            ).alias("on_time_deliveries"),

            F.sum(
                F.when(F.col("is_late"), 1).otherwise(0)
            ).alias("late_deliveries"),

            F.sum(
                F.when(F.col("delivery_status") == "FAILED", 1)
                .otherwise(0)
            ).alias("failed_deliveries"),

            F.sum(
                F.when(F.col("delivery_status") == "IN_TRANSIT", 1)
                .otherwise(0)
            ).alias("in_transit_deliveries"),

            F.round(
                F.sum("delay_minutes"), 2
            ).alias("total_delay_minutes"),

            F.sum(
                F.when(
                    F.col("is_late") &
                    (F.col("delay_reason") == "TRAFFIC"),
                    1
                ).otherwise(0)
            ).alias("delayed_by_traffic"),

            F.sum(
                F.when(
                    F.col("is_late") &
                    (F.col("delay_reason") == "WEATHER"),
                    1
                ).otherwise(0)
            ).alias("delayed_by_weather"),

            F.sum(
                F.when(
                    F.col("is_late") &
                    (F.col("delay_reason") == "VEHICLE_BREAKDOWN"),
                    1
                ).otherwise(0)
            ).alias("delayed_by_breakdown"),

            F.sum(
                F.when(
                    F.col("is_late") &
                    (F.col("delay_reason") == "CUSTOMER_UNAVAILABLE"),
                    1
                ).otherwise(0)
            ).alias("delayed_by_customer"),

            F.sum(
                F.when(
                    F.col("is_late") &
                    (F.col("delay_reason") == "ADDRESS_ISSUE"),
                    1
                ).otherwise(0)
            ).alias("delayed_by_address")
        )
        .withColumn(
            "on_time_rate_percentage",
            F.when(
                F.col("delivered_deliveries") > 0,
                F.round(
                    F.col("on_time_deliveries") /
                    F.col("delivered_deliveries") * 100,
                    2
                )
            ).otherwise(0)
        )
        .withColumn(
            "avg_delay_minutes",
            F.when(
                F.col("late_deliveries") > 0,
                F.round(
                    F.col("total_delay_minutes") /
                    F.col("late_deliveries"),
                    2
                )
            ).otherwise(0)
        )
    )

    return result


# ============================================================
# 2. GOLD ROUTE PERFORMANCE
# ============================================================

@dp.materialized_view(name="gold_route_performance")
def gold_route_performance():

    deliveries = spark.read.table("silver_deliveries")

    routes = spark.read.table("silver_routes")

    df = deliveries.join(
        routes.select(
            "route_id",
            "origin_hub_id",
            "origin_hub_name",
            "destination_city",
            "route_type",
            "distance_km"
        ),
        on="route_id",
        how="left"
    )

    # On-time and late calculations
    df = (
        df
        .withColumn(
            "is_on_time",
            (F.col("delivery_status") == "DELIVERED") &
            (F.col("actual_delivery_time") <=
             F.col("promised_delivery_time"))
        )
        .withColumn(
            "is_late",
            (F.col("delivery_status") == "DELIVERED") &
            (F.col("actual_delivery_time") >
             F.col("promised_delivery_time"))
        )
        .withColumn(
            "delay_minutes",
            F.when(
                F.col("is_late"),
                (
                    F.unix_timestamp("actual_delivery_time") -
                    F.unix_timestamp("promised_delivery_time")
                ) / 60
            )
        )
    )

    # Calculate actual transit time
    df = (
        df
        .withColumn(
            "transit_minutes",
            F.when(
                F.col("delivery_status") == "DELIVERED",
                (
                    F.unix_timestamp("actual_delivery_time") -
                    F.unix_timestamp("dispatch_time")
                ) / 60
            )
        )
        .withColumn(
            "origin_hub_id",
            F.coalesce(F.col("origin_hub_id"), F.lit("UNKNOWN"))
        )
        .withColumn(
            "origin_hub_name",
            F.coalesce(F.col("origin_hub_name"), F.lit("Unknown"))
        )
        .withColumn(
            "destination_city",
            F.coalesce(F.col("destination_city"), F.lit("Unknown"))
        )
        .withColumn(
            "route_type",
            F.coalesce(F.col("route_type"), F.lit("UNKNOWN"))
        )
    )

    result = (
        df
        .groupBy(
            "route_id",
            "origin_hub_id",
            "origin_hub_name",
            "destination_city",
            "route_type",
            "distance_km"
        )
        .agg(
            F.count("delivery_id").alias("total_deliveries"),

            F.sum(
                F.when(F.col("delivery_status") == "DELIVERED", 1)
                .otherwise(0)
            ).alias("delivered_deliveries"),

            F.sum(
                F.when(F.col("is_on_time"), 1).otherwise(0)
            ).alias("on_time_deliveries"),

            F.sum(
                F.when(F.col("is_late"), 1).otherwise(0)
            ).alias("late_deliveries"),

            F.sum(
                F.when(F.col("delivery_status") == "FAILED", 1)
                .otherwise(0)
            ).alias("failed_deliveries"),

            F.round(
                F.sum("delay_minutes"), 2
            ).alias("total_delay_minutes"),

            F.round(
                F.sum("transit_minutes"), 2
            ).alias("total_transit_minutes")
        )
        .withColumn(
            "on_time_rate_percentage",
            F.when(
                F.col("delivered_deliveries") > 0,
                F.round(
                    F.col("on_time_deliveries") /
                    F.col("delivered_deliveries") * 100,
                    2
                )
            ).otherwise(0)
        )
        .withColumn(
            "avg_delay_minutes",
            F.when(
                F.col("late_deliveries") > 0,
                F.round(
                    F.col("total_delay_minutes") /
                    F.col("late_deliveries"),
                    2
                )
            ).otherwise(0)
        )
        .withColumn(
            "failure_rate_percentage",
            F.when(
                (
                    F.col("delivered_deliveries") +
                    F.col("failed_deliveries")
                ) > 0,
                F.round(
                    F.col("failed_deliveries") /
                    (
                        F.col("delivered_deliveries") +
                        F.col("failed_deliveries")
                    ) * 100,
                    2
                )
            ).otherwise(0)
        )
    )

    return result


# ============================================================
# 3. GOLD DRIVER PERFORMANCE
# ============================================================

@dp.materialized_view(name="gold_driver_performance")
def gold_driver_performance():

    deliveries = spark.read.table("silver_deliveries")

    drivers = spark.read.table("silver_drivers")

    routes = spark.read.table("silver_routes")

    # Join delivery, driver and route information
    df = (
        deliveries
        .join(
            drivers.select(
                "driver_id",
                "driver_name",
                "hub_id",
                "hub_name",
                "experience_years"
            ),
            on="driver_id",
            how="left"
        )
        .join(
            routes.select(
                "route_id",
                "distance_km"
            ),
            on="route_id",
            how="left"
        )
    )

    # Identify delivery performance
    df = (
        df
        .withColumn(
            "is_on_time",
            (F.col("delivery_status") == "DELIVERED") &
            (F.col("actual_delivery_time") <=
             F.col("promised_delivery_time"))
        )
        .withColumn(
            "is_late",
            (F.col("delivery_status") == "DELIVERED") &
            (F.col("actual_delivery_time") >
             F.col("promised_delivery_time"))
        )
        .withColumn(
            "delay_minutes",
            F.when(
                F.col("is_late"),
                (
                    F.unix_timestamp("actual_delivery_time") -
                    F.unix_timestamp("promised_delivery_time")
                ) / 60
            )
        )
    )

    # Handle unmatched drivers
    df = (
        df
        .withColumn(
            "driver_name",
            F.coalesce(F.col("driver_name"), F.lit("Unknown"))
        )
        .withColumn(
            "hub_id",
            F.coalesce(F.col("hub_id"), F.lit("UNKNOWN"))
        )
        .withColumn(
            "hub_name",
            F.coalesce(F.col("hub_name"), F.lit("Unknown"))
        )
    )

    result = (
        df
        .groupBy(
            "driver_id",
            "driver_name",
            "hub_id",
            "hub_name",
            "experience_years"
        )
        .agg(
            F.count("delivery_id").alias("total_deliveries"),

            F.sum(
                F.when(F.col("delivery_status") == "DELIVERED", 1)
                .otherwise(0)
            ).alias("delivered_deliveries"),

            F.sum(
                F.when(F.col("is_on_time"), 1).otherwise(0)
            ).alias("on_time_deliveries"),

            F.sum(
                F.when(F.col("is_late"), 1).otherwise(0)
            ).alias("late_deliveries"),

            F.sum(
                F.when(F.col("delivery_status") == "FAILED", 1)
                .otherwise(0)
            ).alias("failed_deliveries"),

            F.round(
                F.sum("delay_minutes"), 2
            ).alias("total_delay_minutes"),

            F.round(
                F.sum("distance_km"), 2
            ).alias("total_distance_km")
        )
        .withColumn(
            "on_time_rate_percentage",
            F.when(
                F.col("delivered_deliveries") > 0,
                F.round(
                    F.col("on_time_deliveries") /
                    F.col("delivered_deliveries") * 100,
                    2
                )
            ).otherwise(0)
        )
        .withColumn(
            "avg_delay_minutes",
            F.when(
                F.col("late_deliveries") > 0,
                F.round(
                    F.col("total_delay_minutes") /
                    F.col("late_deliveries"),
                    2
                )
            ).otherwise(0)
        )
    )

    return result


# ============================================================
# 4. GOLD VEHICLE PERFORMANCE
# ============================================================

@dp.materialized_view(name="gold_vehicle_performance")
def gold_vehicle_performance():

    deliveries = spark.read.table("silver_deliveries")

    vehicles = spark.read.table("silver_vehicles")

    # Join deliveries with vehicle information
    df = deliveries.join(
        vehicles.select(
            "vehicle_id",
            "registration_number",
            "vehicle_type",
            "hub_id",
            "hub_name",
            "capacity_kg"
        ),
        on="vehicle_id",
        how="left"
    )

    # Identify on-time and late deliveries
    df = (
        df
        .withColumn(
            "is_on_time",
            (F.col("delivery_status") == "DELIVERED") &
            (F.col("actual_delivery_time") <=
             F.col("promised_delivery_time"))
        )
        .withColumn(
            "is_late",
            (F.col("delivery_status") == "DELIVERED") &
            (F.col("actual_delivery_time") >
             F.col("promised_delivery_time"))
        )
        .withColumn(
            "delay_minutes",
            F.when(
                F.col("is_late"),
                (
                    F.unix_timestamp("actual_delivery_time") -
                    F.unix_timestamp("promised_delivery_time")
                ) / 60
            )
        )
    )

    # Calculate load utilization
    df = (
        df
        .withColumn(
            "load_utilization",
            F.col("package_weight_kg") /
            F.col("capacity_kg") * 100
        )
        .withColumn(
            "registration_number",
            F.coalesce(
                F.col("registration_number"),
                F.lit("UNKNOWN")
            )
        )
        .withColumn(
            "vehicle_type",
            F.coalesce(F.col("vehicle_type"), F.lit("UNKNOWN"))
        )
        .withColumn(
            "hub_id",
            F.coalesce(F.col("hub_id"), F.lit("UNKNOWN"))
        )
        .withColumn(
            "hub_name",
            F.coalesce(F.col("hub_name"), F.lit("Unknown"))
        )
    )

    result = (
        df
        .groupBy(
            "vehicle_id",
            "registration_number",
            "vehicle_type",
            "hub_id",
            "hub_name",
            "capacity_kg"
        )
        .agg(
            F.count("delivery_id").alias("total_deliveries"),

            F.sum(
                F.when(F.col("delivery_status") == "DELIVERED", 1)
                .otherwise(0)
            ).alias("delivered_deliveries"),

            F.sum(
                F.when(F.col("is_on_time"), 1).otherwise(0)
            ).alias("on_time_deliveries"),

            F.sum(
                F.when(F.col("is_late"), 1).otherwise(0)
            ).alias("late_deliveries"),

            F.sum(
                F.when(F.col("delivery_status") == "FAILED", 1)
                .otherwise(0)
            ).alias("failed_deliveries"),

            F.sum(
                F.when(
                    F.col("is_late") &
                    (F.col("delay_reason") == "VEHICLE_BREAKDOWN"),
                    1
                ).otherwise(0)
            ).alias("breakdown_delays"),

            F.round(
                F.sum("delay_minutes"), 2
            ).alias("total_delay_minutes"),

            F.round(
                F.sum("package_weight_kg"), 2
            ).alias("total_weight_kg"),

            F.round(
                F.avg("load_utilization"), 2
            ).alias("avg_load_utilization_percentage")
        )
        .withColumn(
            "on_time_rate_percentage",
            F.when(
                F.col("delivered_deliveries") > 0,
                F.round(
                    F.col("on_time_deliveries") /
                    F.col("delivered_deliveries") * 100,
                    2
                )
            ).otherwise(0)
        )
        .withColumn(
            "avg_delay_minutes",
            F.when(
                F.col("late_deliveries") > 0,
                F.round(
                    F.col("total_delay_minutes") /
                    F.col("late_deliveries"),
                    2
                )
            ).otherwise(0)
        )
    )

    return result


# ============================================================
# END OF GOLD LAYER
# ============================================================
