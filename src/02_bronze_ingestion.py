from pyspark.sql.functions import current_timestamp, input_file_name

raw_df = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.inferColumnTypes", "true")
    .load("/Volumes/raguram_learning/maintenance_weather/raw_api/weather"))

bronze_df = (raw_df
    .withColumn("source_file", input_file_name())
    .withColumn("ingested_at", current_timestamp()))

query = (bronze_df.writeStream
    .option("checkpointLocation", "/Volumes/raguram_learning/maintenance_weather/checkpoints/weather")
    .trigger(availableNow=True)
    .toTable("raguram_learning.maintenance_weather.bronze_weather_api"))
query.awaitTermination()
