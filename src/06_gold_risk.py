from pyspark.sql import functions as F
from pyspark.sql.window import Window

# =========================================================
# Configuration
# =========================================================

CATALOG = "raguram_learning"
SCHEMA = "maintenance_weather"

WEATHER_TABLE = (
    f"{CATALOG}.{SCHEMA}.silver_weather_hourly"
)

WORK_ORDERS_TABLE = (
    f"{CATALOG}.{SCHEMA}.silver_work_orders"
)

GOLD_WORK_ORDER_RISK = (
    f"{CATALOG}.{SCHEMA}.gold_work_order_risk"
)

GOLD_DAILY_RISK = (
    f"{CATALOG}.{SCHEMA}.gold_daily_risk"
)

GOLD_SAFE_WINDOWS = (
    f"{CATALOG}.{SCHEMA}.gold_safe_work_windows"
)

# =========================================================
# Read Silver tables
# =========================================================

weather_df = spark.table(WEATHER_TABLE)

work_orders_df = spark.table(WORK_ORDERS_TABLE)

print("Weather rows:", weather_df.count())
print("Work-order rows:", work_orders_df.count())

# =========================================================
# Basic valid-record filters
# =========================================================

valid_weather_df = (
    weather_df
    .filter(
        F.col("forecast_timestamp").isNotNull()
        & (
            F.col("humidity_pct").isNull()
            | F.col("humidity_pct").between(0, 100)
        )
        & (
            F.col("precipitation_mm").isNull()
            | (F.col("precipitation_mm") >= 0)
        )
        & (
            F.col("wind_speed_kmh").isNull()
            | (F.col("wind_speed_kmh") >= 0)
        )
        & (
            F.col("wind_gust_kmh").isNull()
            | (F.col("wind_gust_kmh") >= 0)
        )
        & (
            F.col("visibility_m").isNull()
            | (F.col("visibility_m") >= 0)
        )
    )
    .dropDuplicates([
        "latitude",
        "longitude",
        "forecast_timestamp"
    ])
)

valid_orders_df = (
    work_orders_df
    .filter(
        F.col("work_order_id").isNotNull()
        & F.col("planned_start_ts").isNotNull()
        & F.col("planned_end_ts").isNotNull()
        & (
            F.col("planned_end_ts")
            > F.col("planned_start_ts")
        )
    )
    .dropDuplicates(["work_order_id"])
)

# =========================================================
# Calculate general weather-risk points
# =========================================================

weather_scored_df = (
    valid_weather_df

    .withColumn(
        "wind_gust_points",
        F.when(
            F.col("wind_gust_kmh") >= 60,
            5
        ).otherwise(0)
    )

    .withColumn(
        "wind_speed_points",
        F.when(
            F.col("wind_speed_kmh") >= 40,
            4
        ).otherwise(0)
    )

    .withColumn(
        "rain_points",
        F.when(
            F.col("precipitation_mm") >= 7.5,
            4
        ).otherwise(0)
    )

    .withColumn(
        "rain_probability_points",
        F.when(
            F.col("precipitation_probability_pct") >= 80,
            2
        ).otherwise(0)
    )

    .withColumn(
        "visibility_points",
        F.when(
            F.col("visibility_m") < 1000,
            4
        ).otherwise(0)
    )

    .withColumn(
        "low_temperature_points",
        F.when(
            F.col("temperature_c") <= -15,
            3
        ).otherwise(0)
    )

    .withColumn(
        "high_temperature_points",
        F.when(
            F.col("temperature_c") >= 35,
            2
        ).otherwise(0)
    )

    .withColumn(
        "weather_risk_score",
        F.col("wind_gust_points")
        + F.col("wind_speed_points")
        + F.col("rain_points")
        + F.col("rain_probability_points")
        + F.col("visibility_points")
        + F.col("low_temperature_points")
        + F.col("high_temperature_points")
    )

    .withColumn(
        "weather_risk_level",
        F.when(
            F.col("weather_risk_score") >= 8,
            F.lit("High")
        )
        .when(
            F.col("weather_risk_score") >= 4,
            F.lit("Medium")
        )
        .otherwise(F.lit("Low"))
    )
)

# =========================================================
# Create daily weather-risk Gold table
# =========================================================

daily_source_df = (
    weather_scored_df
    .withColumn(
        "forecast_date",
        F.to_date("forecast_timestamp")
    )
)

gold_daily_risk_df = (
    daily_source_df
    .groupBy(
        "forecast_date",
        "latitude",
        "longitude",
        "timezone"
    )
    .agg(
        F.avg("temperature_c").alias(
            "average_temperature_c"
        ),

        F.min("temperature_c").alias(
            "minimum_temperature_c"
        ),

        F.max("temperature_c").alias(
            "maximum_temperature_c"
        ),

        F.sum("precipitation_mm").alias(
            "total_precipitation_mm"
        ),

        F.max("wind_speed_kmh").alias(
            "maximum_wind_speed_kmh"
        ),

        F.max("wind_gust_kmh").alias(
            "maximum_wind_gust_kmh"
        ),

        F.min("visibility_m").alias(
            "minimum_visibility_m"
        ),

        F.max("weather_risk_score").alias(
            "maximum_risk_score"
        ),

        F.sum(
            F.when(
                F.col("weather_risk_level") == "High",
                1
            ).otherwise(0)
        ).alias("high_risk_hours"),

        F.sum(
            F.when(
                F.col("weather_risk_level") == "Medium",
                1
            ).otherwise(0)
        ).alias("medium_risk_hours"),

        F.sum(
            F.when(
                F.col("weather_risk_level") == "Low",
                1
            ).otherwise(0)
        ).alias("low_risk_hours")
    )

    .withColumn(
        "daily_risk_level",
        F.when(
            F.col("high_risk_hours") > 0,
            F.lit("High")
        )
        .when(
            F.col("medium_risk_hours") > 0,
            F.lit("Medium")
        )
        .otherwise(F.lit("Low"))
    )

    .withColumn(
        "gold_processed_at",
        F.current_timestamp()
    )
)

(
    gold_daily_risk_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(GOLD_DAILY_RISK)
)

# =========================================================
# Join weather with work-order time ranges
# =========================================================

orders = valid_orders_df.alias("orders")
weather = weather_scored_df.alias("weather")

joined_df = (
    orders.join(
        weather,
        (
            F.col("weather.forecast_timestamp")
            >= F.col("orders.planned_start_ts")
        )
        & (
            F.col("weather.forecast_timestamp")
            <= F.col("orders.planned_end_ts")
        ),
        "left"
    )
)

# =========================================================
# Add activity-specific points
# =========================================================

joined_scored_df = (
    joined_df

    .withColumn(
        "activity_risk_points",

        F.when(
            (
                F.lower(F.col("activity_type"))
                == "lifting"
            )
            & (F.col("wind_gust_kmh") >= 50),
            3
        )

        .when(
            (
                F.lower(F.col("activity_type"))
                == "work at height"
            )
            & (F.col("wind_speed_kmh") >= 35),
            3
        )

        .when(
            (
                F.lower(F.col("activity_type"))
                == "electrical maintenance"
            )
            & (F.col("precipitation_mm") > 2.5),
            3
        )

        .when(
            (
                F.lower(F.col("activity_type"))
                == "outdoor inspection"
            )
            & (F.col("visibility_m") < 2000),
            2
        )

        .otherwise(0)
    )

    .withColumn(
        "total_risk_score",
        F.coalesce(
            F.col("weather_risk_score"),
            F.lit(0)
        )
        + F.col("activity_risk_points")
    )

    .withColumn(
        "hourly_risk_level",
        F.when(
            F.col("total_risk_score") >= 8,
            F.lit("High")
        )
        .when(
            F.col("total_risk_score") >= 4,
            F.lit("Medium")
        )
        .otherwise(F.lit("Low"))
    )
)

# =========================================================
# Create work-order risk Gold table
# =========================================================

gold_work_order_risk_df = (
    joined_scored_df
    .groupBy(
        "work_order_id",
        "activity_type",
        "location",
        "priority",
        "planned_start_ts",
        "planned_end_ts"
    )
    .agg(
        F.max("total_risk_score").alias(
            "maximum_risk_score"
        ),

        F.max("wind_speed_kmh").alias(
            "maximum_wind_speed_kmh"
        ),

        F.max("wind_gust_kmh").alias(
            "maximum_wind_gust_kmh"
        ),

        F.sum("precipitation_mm").alias(
            "total_precipitation_mm"
        ),

        F.min("visibility_m").alias(
            "minimum_visibility_m"
        ),

        F.count("forecast_timestamp").alias(
            "forecast_hours_assessed"
        ),

        F.sum(
            F.when(
                F.col("hourly_risk_level") == "High",
                1
            ).otherwise(0)
        ).alias("high_risk_hours"),

        F.sum(
            F.when(
                F.col("hourly_risk_level") == "Medium",
                1
            ).otherwise(0)
        ).alias("medium_risk_hours")
    )

    .withColumn(
        "risk_level",
        F.when(
            F.col("high_risk_hours") > 0,
            F.lit("High")
        )
        .when(
            F.col("medium_risk_hours") > 0,
            F.lit("Medium")
        )
        .otherwise(F.lit("Low"))
    )

    .withColumn(
        "requires_planner_review",
        F.when(
            F.col("risk_level").isin(
                "High",
                "Medium"
            ),
            F.lit(True)
        ).otherwise(F.lit(False))
    )

    .withColumn(
        "weather_data_available",
        F.when(
            F.col("forecast_hours_assessed") > 0,
            F.lit(True)
        ).otherwise(F.lit(False))
    )

    .withColumn(
        "gold_processed_at",
        F.current_timestamp()
    )
)

(
    gold_work_order_risk_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(GOLD_WORK_ORDER_RISK)
)

# =========================================================
# Identify candidate low-risk hours
# =========================================================

safe_hours_df = (
    weather_scored_df

    .filter(
        (F.col("weather_risk_level") == "Low")
        & (
            F.coalesce(
                F.col("wind_gust_kmh"),
                F.lit(0)
            ) < 40
        )
        & (
            F.coalesce(
                F.col("precipitation_mm"),
                F.lit(0)
            ) < 1
        )
        & (
            F.coalesce(
                F.col("visibility_m"),
                F.lit(999999)
            ) >= 5000
        )
    )

    .select(
        "forecast_timestamp",
        "temperature_c",
        "precipitation_mm",
        "visibility_m",
        "wind_speed_kmh",
        "wind_gust_kmh"
    )
)

# =========================================================
# Group continuous safe hours
# =========================================================

timestamp_window = Window.orderBy(
    "forecast_timestamp"
)

safe_hours_df = (
    safe_hours_df

    .withColumn(
        "previous_timestamp",
        F.lag("forecast_timestamp").over(
            timestamp_window
        )
    )

    .withColumn(
        "new_window_flag",
        F.when(
            F.col("previous_timestamp").isNull()
            | (
                (
                    F.col("forecast_timestamp").cast("long")
                    - F.col("previous_timestamp").cast("long")
                ) > 3600
            ),
            1
        ).otherwise(0)
    )
)

running_window = (
    Window
    .orderBy("forecast_timestamp")
    .rowsBetween(
        Window.unboundedPreceding,
        Window.currentRow
    )
)

safe_hours_df = (
    safe_hours_df
    .withColumn(
        "window_group",
        F.sum("new_window_flag").over(
            running_window
        )
    )
)

gold_safe_windows_df = (
    safe_hours_df

    .groupBy("window_group")

    .agg(
        F.min("forecast_timestamp").alias(
            "window_start"
        ),

        F.max("forecast_timestamp").alias(
            "window_end"
        ),

        F.count("*").alias(
            "continuous_hours"
        ),

        F.avg("temperature_c").alias(
            "average_temperature_c"
        ),

        F.max("wind_gust_kmh").alias(
            "maximum_wind_gust_kmh"
        ),

        F.sum("precipitation_mm").alias(
            "total_precipitation_mm"
        ),

        F.min("visibility_m").alias(
            "minimum_visibility_m"
        )
    )

    .filter(
        F.col("continuous_hours") >= 3
    )

    .drop("window_group")

    .withColumn(
        "gold_processed_at",
        F.current_timestamp()
    )
)

(
    gold_safe_windows_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(GOLD_SAFE_WINDOWS)
)

# =========================================================
# Final output
# =========================================================

print("Gold processing completed.")

print(
    "Work-order risk records:",
    gold_work_order_risk_df.count()
)

print(
    "Daily risk records:",
    gold_daily_risk_df.count()
)

print(
    "Safe window records:",
    gold_safe_windows_df.count()
)

display(
    gold_work_order_risk_df
    .orderBy(
        F.desc("maximum_risk_score")
    )
)

display(
    gold_daily_risk_df
    .orderBy("forecast_date")
)

display(
    gold_safe_windows_df
    .orderBy("window_start")
)