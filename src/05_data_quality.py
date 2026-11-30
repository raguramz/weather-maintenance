from pyspark.sql import functions as F

# =========================================================
# 1. Configuration
# =========================================================

CATALOG = "raguram_learning"
SCHEMA = "maintenance_weather"

WEATHER_TABLE = (
    f"{CATALOG}.{SCHEMA}.silver_weather_hourly"
)

WORK_ORDERS_TABLE = (
    f"{CATALOG}.{SCHEMA}.silver_work_orders"
)

WEATHER_QUARANTINE_TABLE = (
    f"{CATALOG}.{SCHEMA}.weather_quarantine"
)

WORK_ORDERS_QUARANTINE_TABLE = (
    f"{CATALOG}.{SCHEMA}.work_orders_quarantine"
)

QUALITY_LOG_TABLE = (
    f"{CATALOG}.{SCHEMA}.data_quality_log"
)

# =========================================================
# 2. Read Silver tables
# =========================================================

weather_df = spark.table(WEATHER_TABLE)
orders_df = spark.table(WORK_ORDERS_TABLE)

weather_received = weather_df.count()
orders_received = orders_df.count()

print(f"Weather records received: {weather_received}")
print(f"Work-order records received: {orders_received}")

# =========================================================
# 3. Weather Data Quality Rules
# =========================================================

weather_checked_df = (
    weather_df

    .withColumn(
        "rejection_reason",

        F.when(
            F.col("forecast_timestamp").isNull(),
            F.lit("Missing forecast timestamp")
        )

        .when(
            F.col("temperature_c").isNull(),
            F.lit("Missing temperature")
        )

        .when(
            F.col("humidity_pct").isNotNull()
            & ~F.col("humidity_pct").between(0, 100),
            F.lit("Humidity outside 0-100 range")
        )

        .when(
            F.col("precipitation_probability_pct").isNotNull()
            & ~F.col(
                "precipitation_probability_pct"
            ).between(0, 100),
            F.lit(
                "Precipitation probability outside 0-100 range"
            )
        )

        .when(
            F.col("precipitation_mm") < 0,
            F.lit("Negative precipitation")
        )

        .when(
            F.col("wind_speed_kmh") < 0,
            F.lit("Negative wind speed")
        )

        .when(
            F.col("wind_gust_kmh") < 0,
            F.lit("Negative wind gust")
        )

        .when(
            F.col("visibility_m") < 0,
            F.lit("Negative visibility")
        )

        .otherwise(F.lit(None))
    )
)

# =========================================================
# 4. Separate valid and invalid weather
# =========================================================

valid_weather_df = (
    weather_checked_df

    .filter(
        F.col("rejection_reason").isNull()
    )

    .drop("rejection_reason")

    .dropDuplicates([
        "latitude",
        "longitude",
        "forecast_timestamp"
    ])
)

invalid_weather_df = (
    weather_checked_df

    .filter(
        F.col("rejection_reason").isNotNull()
    )

    .withColumn(
        "quarantined_at",
        F.current_timestamp()
    )
)

# =========================================================
# 5. Work Order Data Quality Rules
# =========================================================

orders_checked_df = (
    orders_df

    .withColumn(
        "rejection_reason",

        F.when(
            F.col("work_order_id").isNull(),
            F.lit("Missing work order ID")
        )

        .when(
            F.trim(F.col("work_order_id")) == "",
            F.lit("Blank work order ID")
        )

        .when(
            F.col("activity_type").isNull(),
            F.lit("Missing activity type")
        )

        .when(
            F.col("planned_start_ts").isNull(),
            F.lit("Missing planned start")
        )

        .when(
            F.col("planned_end_ts").isNull(),
            F.lit("Missing planned end")
        )

        .when(
            F.col("planned_end_ts")
            <= F.col("planned_start_ts"),
            F.lit(
                "Planned end must be after planned start"
            )
        )

        .when(
            F.col("location").isNull(),
            F.lit("Missing location")
        )

        .when(
            F.col("priority").isNull(),
            F.lit("Missing priority")
        )

        .when(
            ~F.col("priority").isin(
                "Low",
                "Medium",
                "High"
            ),
            F.lit("Invalid priority")
        )

        .otherwise(F.lit(None))
    )
)

# =========================================================
# 6. Separate valid and invalid work orders
# =========================================================

valid_orders_df = (
    orders_checked_df

    .filter(
        F.col("rejection_reason").isNull()
    )

    .drop("rejection_reason")

    .dropDuplicates([
        "work_order_id"
    ])
)

invalid_orders_df = (
    orders_checked_df

    .filter(
        F.col("rejection_reason").isNotNull()
    )

    .withColumn(
        "quarantined_at",
        F.current_timestamp()
    )
)

# =========================================================
# 7. Record counts
# =========================================================

weather_valid = valid_weather_df.count()
weather_invalid = invalid_weather_df.count()

orders_valid = valid_orders_df.count()
orders_invalid = invalid_orders_df.count()

print("")
print("===== DATA QUALITY RESULTS =====")

print(
    f"Weather: "
    f"{weather_received} received | "
    f"{weather_valid} valid | "
    f"{weather_invalid} rejected"
)

print(
    f"Work Orders: "
    f"{orders_received} received | "
    f"{orders_valid} valid | "
    f"{orders_invalid} rejected"
)

# =========================================================
# 8. Write Weather Quarantine
# =========================================================

if weather_invalid > 0:

    (
        invalid_weather_df.write

        .format("delta")

        .mode("overwrite")

        .option(
            "overwriteSchema",
            "true"
        )

        .saveAsTable(
            WEATHER_QUARANTINE_TABLE
        )
    )

    print(
        f"Weather quarantine created: "
        f"{WEATHER_QUARANTINE_TABLE}"
    )

else:
    print(
        "No invalid weather records found."
    )

# =========================================================
# 9. Write Work Order Quarantine
# =========================================================

if orders_invalid > 0:

    (
        invalid_orders_df.write

        .format("delta")

        .mode("overwrite")

        .option(
            "overwriteSchema",
            "true"
        )

        .saveAsTable(
            WORK_ORDERS_QUARANTINE_TABLE
        )
    )

    print(
        f"Work-order quarantine created: "
        f"{WORK_ORDERS_QUARANTINE_TABLE}"
    )

else:
    print(
        "No invalid work-order records found."
    )

# =========================================================
# 10. Create Data Quality Log
# =========================================================

quality_data = [

    (
        "silver_weather_hourly",
        weather_received,
        weather_valid,
        weather_invalid
    ),

    (
        "silver_work_orders",
        orders_received,
        orders_valid,
        orders_invalid
    )

]

quality_log_df = (
    spark.createDataFrame(
        quality_data,
        [
            "table_name",
            "records_received",
            "records_valid",
            "records_rejected"
        ]
    )

    .withColumn(
        "rejection_percentage",

        F.round(
            (
                F.col("records_rejected")
                / F.col("records_received")
            ) * 100,
            2
        )
    )

    .withColumn(
        "quality_status",

        F.when(
            F.col("records_valid") == 0,
            F.lit("Failed")
        )

        .when(
            F.col("records_rejected") > 0,
            F.lit("Warning")
        )

        .otherwise(
            F.lit("Passed")
        )
    )

    .withColumn(
        "check_timestamp",
        F.current_timestamp()
    )
)

# =========================================================
# 11. Append quality results to log
# =========================================================

(
    quality_log_df.write

    .format("delta")

    .mode("append")

    .saveAsTable(
        QUALITY_LOG_TABLE
    )
)

# =========================================================
# 12. Display results
# =========================================================

display(
    quality_log_df
)

# =========================================================
# 13. Fail pipeline only if no usable data remains
# =========================================================

if weather_valid == 0:

    raise ValueError(
        "DATA QUALITY FAILURE: "
        "No valid weather records are available."
    )

if orders_valid == 0:

    raise ValueError(
        "DATA QUALITY FAILURE: "
        "No valid work-order records are available."
    )

print("")
print("Data-quality checks completed successfully.")
print("Pipeline can continue to Gold.")