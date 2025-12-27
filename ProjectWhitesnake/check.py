import pandas as pd

S3_ENDPOINT = "http://localhost:9000"
BUCKET = "device-events"
PREFIX = "processed"

def main():
    # URL формата s3://bucket/prefix
    path = f"s3://device-events/processed/device_type=camera/event_date=2025-12-16/part-00000-4e051311-9b67-4a2f-a821-2a09e2249933.c000.snappy.parquet"

    # Параметры доступа к MinIO
    storage_options = {
        "key": "minioadmin",
        "secret": "minioadmin",
        "client_kwargs": {
            "endpoint_url": S3_ENDPOINT,
        },
    }

    # Читаем все Parquet-файлы под префиксом
    df = pd.read_parquet(path, storage_options=storage_options)
    print(df.head(20))
    print(df.dtypes)

if __name__ == "__main__":
    main()
