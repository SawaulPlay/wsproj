import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, window,
    avg, count
)
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType
)

# -------- схема события --------
event_schema = StructType([
    StructField("event_id",      StringType(), True),
    StructField("device_id",     StringType(), True),
    StructField("device_type",   StringType(), True),
    StructField("event_time",    StringType(), True),   
    StructField("event_date",    StringType(), True),  
    StructField("event_duration",DoubleType(), True),
    StructField("status",        StringType(), True),
    StructField("payload",       StructType([
        StructField("value", DoubleType(), True),
        StructField("unit",  StringType(), True),
    ]), True),
])


def create_spark():
    spark = (
        SparkSession.builder
        .appName("kafka-to-minio-streaming")
        .master("spark://spark-master:7077")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.metrics.conf.*.sink.jmx.class", "org.apache.spark.metrics.sink.JmxSink")
        .config("spark.streaming.metrics.enable", "true")
        .getOrCreate()
    )

    # конфиг для MinIO как S3 (s3a)
    hconf = spark.sparkContext._jsc.hadoopConfiguration()
    hconf.set("fs.s3a.access.key", os.getenv("MINIO_ACCESS_KEY", "minioadmin"))
    hconf.set("fs.s3a.secret.key", os.getenv("MINIO_SECRET_KEY", "minioadmin"))
    hconf.set("fs.s3a.endpoint",   os.getenv("MINIO_ENDPOINT", "http://minio:9000"))
    hconf.set("fs.s3a.path.style.access", "true")
    hconf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")

    return spark


def main():
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")

    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
    topic = os.getenv("KAFKA_TOPIC", "device_events")

    # -------- читаем из Kafka --------
    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", "5000")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = (
        raw_df
        .selectExpr("CAST(value AS STRING) as json_str", "timestamp as kafka_ts")
        .select(from_json(col("json_str"), event_schema).alias("data"), "kafka_ts")
        .select("data.*", "kafka_ts")
    )

    # -------- базовая очистка + нормальный event_ts --------
    cleaned = (
        parsed
        .filter(col("event_id").isNotNull())
        .filter(col("device_id").isNotNull())
        .filter(col("device_type").isNotNull())
        .filter(col("event_duration").isNotNull())
        .filter((col("event_duration") > 0) & (col("event_duration") < 3600))
        .withColumn(
            "event_ts",
            to_timestamp(
                "event_time",
                "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"
            )
        )
        .filter(col("event_ts").isNotNull())
    )

    # -------- оконная агрегация по минутам с watermark --------
    agg = (
        cleaned
        .withWatermark("event_ts", "1 minutes")
        .groupBy(
            "device_id",
            "device_type",
            "event_date",
            window(col("event_ts"), "30 seconds").alias("w")
        )
        .agg(
            avg("event_duration").alias("avg_event_duration"),
            count("*").alias("events_count"),
        )
        .select(
            col("device_id"),
            col("device_type"),
            col("event_date"),
            col("w.start").alias("window_start"),
            col("w.end").alias("window_end"),
            col("avg_event_duration"),
            col("events_count"),
        )
    )

    output_path = os.getenv("S3_OUTPUT_PATH", "s3a://device-events/processed/")
    checkpoint = os.getenv("CHECKPOINT_PATH", "s3a://device-events/checkpoints/kafka_stream/")

    # -------- запись агрегатов в MinIO --------
    query = (
        agg.writeStream
        .outputMode("append")
        .format("parquet")
        .option("path", output_path)
        .option("checkpointLocation", checkpoint)
        .option("failOnDataLoss", "false")
        .partitionBy("device_type", "event_date")
        .start()
)


    # опциональный debug в консоль, можно оставить
    debug_query = (
        parsed.writeStream
        .outputMode("append")
        .format("console")
        .option("truncate", "false")
        .start()
    )
    raw_sink = (
        parsed.writeStream
        .outputMode("append")
        .format("parquet")
        .option("path", "s3a://device-events/raw/")
        .option("checkpointLocation", "s3a://device-events/checkpoints/raw/")
        .start()
    )

    query.awaitTermination()
    debug_query.awaitTermination()


if __name__ == "__main__":
    main()
