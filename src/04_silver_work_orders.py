from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)

# =========================================================
# Configuration
# =========================================================

CATALOG = "raguram_learning"
SCHEMA = "maintenance_weather"

SOURCE_PATH = (
    f"/Volumes/{CATALOG}/{SCHEMA}/"
    "raw_api/work_orders/sample_work_orders.csv"
)

TARGET_TABLE = (
    f"{CATALOG}.{SCHEMA}.silver_work_orders"
)

# =========================================================
# Define the input schema
# =========================================================

work_order_schema = StructType([
    StructField("work_order_id", StringType(), True),
    StructField("activity_type", StringType(), True),
    StructField("planned_start", StringType(), True),
    StructField("planned_end", StringType(), True),
    StructField("location", StringType(), True),
    StructField("priority", StringType(), True)
])

# =========================================================
# Read the CSV
# =========================================================

raw_orders_df = (
    spark.read
    .format("csv")
    .option("header", "true")
    .schema(work_order_schema)
    .load(SOURCE_PATH)
)

print("Raw work-order count:", raw_orders_df.count())

# =========================================================
# Clean text columns and convert timestamps
# =========================================================

silver_orders_df = (
    raw_orders_df

    .withColumn(
        "work_order_id",
        F.upper(F.trim(F.col("work_order_id")))
    )

    .withColumn(
        "activity_type",
        F.trim(F.col("activity_type"))
    )

    .withColumn(
        "location",
        F.trim(F.col("location"))
    )

    .withColumn(
        "priority",
        F.initcap(F.trim(F.col("priority")))
    )

    .withColumn(
        "planned_start_ts",
        F.to_timestamp(
            F.col("planned_start"),
            "yyyy-MM-dd HH:mm"
        )
    )

    .withColumn(
        "planned_end_ts",
        F.to_timestamp(
            F.col("planned_end"),
            "yyyy-MM-dd HH:mm"
        )
    )

    .withColumn(
        "planned_date",
        F.to_date(F.col("planned_start_ts"))
    )

    .withColumn(
        "planned_duration_hours",
        (
            F.col("planned_end_ts").cast("long")
            - F.col("planned_start_ts").cast("long")
        ) / F.lit(3600.0)
    )

    .withColumn(
        "silver_processed_at",
        F.current_timestamp()
    )
)

# =========================================================
# Remove only fully unusable records
# Detailed rejection handling will be in 05_data_quality.py
# =========================================================

silver_orders_df = (
    silver_orders_df

    .filter(
        F.col("work_order_id").isNotNull()
    )

    .dropDuplicates(["work_order_id"])

    .select(
        "work_order_id",
        "activity_type",
        "planned_start_ts",
        "planned_end_ts",
        "planned_date",
        "planned_duration_hours",
        "location",
        "priority",
        "silver_processed_at"
    )
)

# =========================================================
# Write the Silver Delta table
# =========================================================

(
    silver_orders_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE)
)

# =========================================================
# Validate output
# =========================================================

silver_count = silver_orders_df.count()

print(f"Silver work-order count: {silver_count}")
print(f"Silver table created: {TARGET_TABLE}")

display(
    silver_orders_df
    .orderBy("planned_start_ts")
)