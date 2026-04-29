from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

# 1. Initialize the Production Spark Session
spark = SparkSession.builder \
    .appName("Production_Silver_Processing") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.delta.logStore.class", "org.apache.spark.sql.delta.storage.LocalLogStore") \
    .getOrCreate()

# 2. Define the correct nested schema
json_schema = StructType([
    StructField("message_id", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("robot_id", StringType(), True),
    StructField("diagnostics", StructType([
        StructField("cpu_temp_c", DoubleType(), True),
        StructField("battery_level_pct", DoubleType(), True),
        StructField("motor_status", StringType(), True)
    ]), True),
    StructField("odometry", StructType([
        StructField("velocity_linear_x", DoubleType(), True),
        StructField("velocity_angular_z", DoubleType(), True)
    ]), True),
    StructField("lidar_points_captured", StringType(), True) 
])

# 3. Read from Bronze (Stream)
bronze_stream = spark.readStream.format("delta").load("/opt/datalake/bronze_telemetry")

# 4. Transform: Parse JSON and Flatten
flat_df = bronze_stream.withColumn("parsed_data", from_json(col("raw_json"), json_schema)) \
    .select(
        col("parsed_data.robot_id").alias("robot_id"),
        col("parsed_data.diagnostics.cpu_temp_c").alias("cpu_temp"),
        col("parsed_data.diagnostics.battery_level_pct").alias("battery_level"),
        col("parsed_data.diagnostics.motor_status").alias("status"),
        col("kafka_timestamp")
    )

# 5. DATA QUALITY GATE
# Drop nulls, filter out impossible battery levels (e.g. 999%), and drop extreme temp glitches
clean_silver_df = flat_df \
    .filter(col("robot_id").isNotNull()) \
    .filter(col("battery_level").between(0.0, 100.0)) \
    .filter(col("cpu_temp") > -100.0)

# 6. Write to Silver using trigger(availableNow=True) for batch-streaming
clean_silver_df.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", "/opt/datalake/checkpoints/silver_telemetry") \
    .trigger(availableNow=True) \
    .start("/opt/datalake/silver_telemetry") \
    .awaitTermination()



def main()
