from pyspark.sql import SparkSession


spark = SparkSession.builder \
    .appName("Airflow_Bronze_Ingestion") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.delta.logStore.class", "org.apache.spark.sql.delta.storage.LocalLogStore") \
    .getOrCreate()

# 1. READ: Pull from the Kafka Message Broker
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "robotics_telemetry") \
    .option("startingOffsets", "earliest") \
    .load()



    # 2. WRITE: Save to Bronze Delta Table
df.selectExpr("CAST(value AS STRING) as raw_json", "timestamp as kafka_timestamp") \
    .writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", "/opt/datalake/checkpoints/bronze_telemetry") \
    .trigger(availableNow=True) \
    .start("/opt/datalake/bronze_telemetry") \
    .awaitTermination()
