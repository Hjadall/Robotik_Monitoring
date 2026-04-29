from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, count, current_timestamp, round

# 1. Initialize the Production Spark Session for Gold
spark = SparkSession.builder \
    .appName("Production_Gold_Analytics") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.delta.logStore.class", "org.apache.spark.sql.delta.storage.LocalLogStore") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
print("🚀 Spark Engine Started: Generating Gold Fleet Analytics...")

# 2. Read the clean Silver data (Batch mode)
# We don't need a stream here because we are calculating a static snapshot of the fleet
silver_df = spark.read.format("delta").load("/opt/datalake/silver_telemetry")

# 3. Aggregate the data (The Business Logic)
# We group by robot_id to find the average battery, average temp, and total readings per robot
gold_df = silver_df.groupBy("robot_id").agg(
    round(avg("battery_level"), 2).alias("avg_battery_pct"),
    round(avg("cpu_temp"), 2).alias("avg_cpu_temp_c"),
    count("*").alias("total_sensor_readings")
).withColumn("report_generated_at", current_timestamp())

# 4. Write to Gold (Overwrite mode for daily/hourly snapshots)
gold_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save("/opt/datalake/gold_robot_summary")
