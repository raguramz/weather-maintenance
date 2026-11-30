from pyspark.sql import functions as F

# ---------------------------------------------------------
# 1. Configuration
# ---------------------------------------------------------

CATALOG = "raguram_learning"
SCHEMA = "maintenance_weather"

BRONZE_TABLE = (
    f"{CATALOG}.{SCHEMA}.bronze_weather_api"
)

SILVER_TABLE = (
    f"{CATALOG}.{SCHEMA}.silver_weather_hourly"
)

# ---------------------------------------------------------
# 2. Read Bronze table
# ---------------------------------------------------------

bronze_df = spark.table(BRONZE_TABLE)

print(
    "Bronze records:",
    bronze_df.count()
)

# ---------------------------------------------------------
# 3. Combine hourly arrays
# ---------------------------------------------------------

weather_df = (
    bronze_df
    .withColumn(
        "hourly_values",
        F.arrays_zip(
            F.col("hourly.time"),
            F.col("hourly.temperature_2m"),
            F.col("hourly.relative_humidity_2m"),
            F.col("hourly.precipitation_probability"),
            F.col("hourly.precipitation"),
            F.col("hourly.weather_code"),
            F.col("hourly.visibility"),
            F.col("hourly.wind_speed_10m"),
            F.col("hourly.wind_gusts_10m")
        )
    )
)

# ---------------------------------------------------------
# 4. Explode hourly arrays
# ---------------------------------------------------------

weather_df = (
    weather_df
    .withColumn(
        "weather",
        F.explode("hourly_values")
    )
)

# ---------------------------------------------------------
# 5. Select and rename fields
# ---------------------------------------------------------

silver_df = (
    weather_df
    .select(

        # Location
        F.col("latitude").cast("double")
            .alias("latitude"),

        F.col("longitude").cast("double")
            .alias("longitude"),

        F.col("elevation").cast("double")
            .alias("elevation_m"),

        F.col("timezone")
            .alias("timezone"),

        # Forecast time
        F.to_timestamp(
            F.col("weather.time")
        ).alias("forecast_timestamp"),

        # Weather measures
        F.col(
            "weather.temperature_2m"
        ).cast("double")
         .alias("temperature_c"),

        F.col(
            "weather.relative_humidity_2m"
        ).cast("double")
         .alias("humidity_pct"),

        F.col(
            "weather.precipitation_probability"
        ).cast("double")
         .alias("precipitation_probability_pct"),

        F.col(
            "weather.precipitation"
        ).cast("double")
         .alias("precipitation_mm"),

        F.col(
            "weather.weather_code"
        ).cast("integer")
         .alias("weather_code"),

        F.col(
            "weather.visibility"
        ).cast("double")
         .alias("visibility_m"),

        F.col(
            "weather.wind_speed_10m"
        ).cast("double")
         .alias("wind_speed_kmh"),

        F.col(
            "weather.wind_gusts_10m"
        ).cast("double")
         .alias("wind_gust_kmh"),

        # Lineage
        F.col("source_file"),

        F.col("extracted_at_utc"),

        F.col("ingested_at")
            .alias("bronze_ingested_at")
    )
)

# ---------------------------------------------------------
# 6. Add Silver metadata
# ---------------------------------------------------------

silver_df = (
    silver_df

    .withColumn(
        "forecast_date",
        F.to_date("forecast_timestamp")
    )

    .withColumn(
        "forecast_hour",
        F.hour("forecast_timestamp")
    )

    .withColumn(
        "silver_processed_at",
        F.current_timestamp()
    )
)

# ---------------------------------------------------------
# 7. Basic cleanup
# ---------------------------------------------------------

silver_df = (
    silver_df

    # Timestamp is mandatory
    .filter(
        F.col("forecast_timestamp")
        .isNotNull()
    )

    # Remove duplicated forecast records
    .dropDuplicates([
        "latitude",
        "longitude",
        "forecast_timestamp"
    ])
)

# ---------------------------------------------------------
# 8. Write Silver Delta table
# ---------------------------------------------------------

(
    silver_df.write
    .format("delta")
    .mode("overwrite")
    .option(
        "overwriteSchema",
        "true"
    )
    .saveAsTable(SILVER_TABLE)
)

# ---------------------------------------------------------
# 9. Validation
# ---------------------------------------------------------

print(
    "Silver records:",
    silver_df.count()
)

print(
    "Silver table:",
    SILVER_TABLE
)

display(
    silver_df
    .orderBy("forecast_timestamp")
)


bronze_df = spark.table(
    "raguram_learning.maintenance_weather.bronze_weather_api"
)

bronze_df.select("hourly.*").printSchema()