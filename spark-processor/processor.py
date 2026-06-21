import os
from pymongo import MongoClient
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, concat_ws, from_json, lit, when
from pyspark.sql.types import DoubleType, IntegerType, LongType, StructField, StructType

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka-service:9092")
INPUT_TOPIC = os.getenv("INPUT_TOPIC", "patient-health")
CHECKPOINT_LOCATION = os.getenv("CHECKPOINT_LOCATION", "/tmp/spark-checkpoints/patient-alerts")

MONGODB_URI = os.getenv("MONGODB_URI", "mongodb://mongodb-service:27017/")
MONGODB_DATABASE = os.getenv("MONGODB_DATABASE", "patient_monitoring")
MONGODB_COLLECTION = os.getenv("MONGODB_COLLECTION", "medical_logs")

spark = (
    SparkSession.builder
    .appName("PatientDataProcessor")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("patient_id", IntegerType(), True),
    StructField("heart_rate", IntegerType(), True),
    StructField("systolic_bp", IntegerType(), True),
    StructField("diastolic_bp", IntegerType(), True),
    StructField("oxygen_saturation", IntegerType(), True),
    StructField("temperature_c", DoubleType(), True),
    StructField("timestamp", LongType(), True),
])

raw_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", INPUT_TOPIC)
    .option("startingOffsets", "latest")
    .load()
)

parsed_stream = (
    raw_stream
    .selectExpr("CAST(value AS STRING) AS json_value")
    .select(from_json(col("json_value"), schema).alias("data"))
    .select("data.*")
)

critical_condition = (
    (col("heart_rate") < 50) |
    (col("heart_rate") > 120) |
    (col("systolic_bp") > 180) |
    (col("diastolic_bp") > 120) |
    (col("oxygen_saturation") < 90) |
    (col("temperature_c") >= 39.0)
)

warning_condition = (
    (col("heart_rate") < 60) |
    (col("heart_rate") > 100) |
    (col("systolic_bp") > 140) |
    (col("diastolic_bp") > 90) |
    (col("oxygen_saturation") < 95) |
    (col("temperature_c") >= 38.0)
)

alerts_stream = (
    parsed_stream
    .withColumn(
        "health_status",
        when(critical_condition, lit("CRITICAL"))
        .when(warning_condition, lit("WARNING"))
        .otherwise(lit("NORMAL"))
    )
    .withColumn(
        "alert_reason",
        concat_ws(
            ", ",
            when(col("heart_rate") < 50, lit("very low heart rate")),
            when(col("heart_rate") > 120, lit("very high heart rate")),
            when((col("heart_rate") >= 50) & (col("heart_rate") < 60), lit("low heart rate")),
            when((col("heart_rate") > 100) & (col("heart_rate") <= 120), lit("high heart rate")),
            when(col("systolic_bp") > 180, lit("critical systolic BP")),
            when((col("systolic_bp") > 140) & (col("systolic_bp") <= 180), lit("high systolic BP")),
            when(col("diastolic_bp") > 120, lit("critical diastolic BP")),
            when((col("diastolic_bp") > 90) & (col("diastolic_bp") <= 120), lit("high diastolic BP")),
            when(col("oxygen_saturation") < 90, lit("critical oxygen saturation")),
            when((col("oxygen_saturation") >= 90) & (col("oxygen_saturation") < 95), lit("low oxygen saturation")),
            when(col("temperature_c") >= 39.0, lit("critical temperature")),
            when((col("temperature_c") >= 38.0) & (col("temperature_c") < 39.0), lit("high temperature")),
        )
    )
    .fillna({"alert_reason": "no abnormal reading"})
    .select(
        "patient_id",
        "heart_rate",
        "systolic_bp",
        "diastolic_bp",
        "oxygen_saturation",
        "temperature_c",
        "timestamp",
        "health_status",
        "alert_reason",
    )
)

def write_batch_to_console_and_mongodb(batch_df, batch_id):
    if batch_df.isEmpty():
        print(f"Batch {batch_id}: no records")
        return

    print(f"\nBatch: {batch_id}")
    batch_df.show(truncate=False)

    records = [row.asDict() for row in batch_df.collect()]

    if records:
        client = MongoClient(MONGODB_URI)
        collection = client[MONGODB_DATABASE][MONGODB_COLLECTION]
        collection.insert_many(records)
        client.close()
        print(f"MongoDB: inserted {len(records)} records into {MONGODB_DATABASE}.{MONGODB_COLLECTION}")

query = (
    alerts_stream.writeStream
    .outputMode("append")
    .foreachBatch(write_batch_to_console_and_mongodb)
    .option("checkpointLocation", CHECKPOINT_LOCATION)
    .start()
)

query.awaitTermination()
