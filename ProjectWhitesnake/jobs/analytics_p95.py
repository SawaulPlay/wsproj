from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, avg, stddev, countDistinct, percentile_approx
)

def create_spark():
    spark = (
        SparkSession.builder
        .appName("device_p95")
        .master("spark://spark-master:7077")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    # те же настройки S3A / MinIO, что и в streaming_job.py
    hconf = spark.sparkContext._jsc.hadoopConfiguration()
    hconf.set("fs.s3a.access.key", "minioadmin")
    hconf.set("fs.s3a.secret.key", "minioadmin")
    hconf.set("fs.s3a.endpoint", "http://minio:9000")
    hconf.set("fs.s3a.path.style.access", "true")
    hconf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")

    return spark


def main():
    spark = create_spark()

    # 1. читаем события из MinIO
    # если у тебя processed, поменяй путь
    input_path = "s3a://device-events/raw/"
    df = spark.read.parquet(input_path)

    # ожидаем, что есть эти колонки:
    # device_type (string), event_date (string), event_duration (double), event_id (string)
    # при необходимости подправишь имена под свою схему

    # 2. дневные статистики по каждому device_type + event_date
    stats = (
        df.groupBy("device_type", "event_date")
          .agg(
              avg("event_duration").alias("mean_duration"),
              stddev("event_duration").alias("std_duration"),
              countDistinct("event_id").alias("events_cnt")
          )
    )

    # 3. оставляем только группы с >= 500 уникальных событий
    stats_filtered = stats.filter(col("events_cnt") >= 500)

    # 4. джойним статы обратно, режем выбросы по 3σ
    df_with_stats = (
        df.join(
            stats_filtered.select(
                "device_type", "event_date",
                "mean_duration", "std_duration"
            ),
            on=["device_type", "event_date"],
            how="inner"
        )
    )

    df_no_outliers = df_with_stats.filter(
        (col("event_duration") >= col("mean_duration") - 3 * col("std_duration")) &
        (col("event_duration") <= col("mean_duration") + 3 * col("std_duration"))
    )

    # 5. считаем 95-й перцентиль по device_type + дню
    result = (
        df_no_outliers
        .groupBy("device_type", "event_date")
        .agg(
            percentile_approx(col("event_duration"), 0.95).alias("p95_event_duration"),
            countDistinct("event_id").alias("events_cnt_after_filter")
        )
    )

    # 6. пишем CSV в MinIO
    output_csv_path = "s3a://device-events/analytics_p95/"

    (
        result
        .coalesce(1)  # для стенда удобнее один файл
        .write
        .option("header", "true")
        .mode("overwrite")
        .csv(output_csv_path)
    )

    spark.stop()


if __name__ == "__main__":
    main()
