from time import sleep
from minio import Minio
from minio.error import S3Error

MINIO_ENDPOINT = "minio:9000"   # ВАЖНО: имя сервиса из compose, НЕ localhost
ACCESS_KEY = "minioadmin"
SECRET_KEY = "minioadmin"
BUCKET_NAME = "device-events"


def main():
    client = Minio(
        MINIO_ENDPOINT,
        access_key=ACCESS_KEY,
        secret_key=SECRET_KEY,
        secure=False,
    )

    # немного подождать, пока MinIO поднимется
    for i in range(30):
        try:
            client.list_buckets()
            break
        except Exception:
            sleep(1)
    else:
        print("MinIO is not ready, giving up")
        return

    try:
        if client.bucket_exists(BUCKET_NAME):
            print(f"Bucket '{BUCKET_NAME}' already exists")
        else:
            client.make_bucket(BUCKET_NAME)
            print(f"Bucket '{BUCKET_NAME}' created")
    except S3Error as exc:
        print("Error creating bucket:", exc)


if __name__ == "__main__":
    main()
