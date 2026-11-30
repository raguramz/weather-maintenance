from pyspark.sql.functions import col, current_timestamp

raw_df = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaLocation", "/Volumes/raguram_learning/maintenance_weather/checkpoints/weather_schema")
    .load("/Volumes/raguram_learning/maintenance_weather/raw_api/weather"))

bronze_df = (raw_df
    .withColumn("source_file", col("_metadata.file_path"))
    .withColumn("ingested_at", current_timestamp()))

query = (bronze_df.writeStream
    .option("checkpointLocation", "/Volumes/raguram_learning/maintenance_weather/checkpoints/weather")
    .trigger(availableNow=True)
    .toTable("raguram_learning.maintenance_weather.bronze_weather_api"))
query.awaitTermination()
