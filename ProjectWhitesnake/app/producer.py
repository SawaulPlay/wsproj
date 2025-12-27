import json
import random
import time
import uuid
from datetime import datetime, timezone

try:
    from kafka import KafkaProducer  
    KAFKA_AVAILABLE = True
except ImportError:
    KAFKA_AVAILABLE = False


DEVICE_TYPES = [
    "sensor_temperature",
    "sensor_humidity",
    "camera",
    "gateway",
    "smart_meter",
]


def generate_event() -> dict:
    """Генерирует одно событие в формате dict."""
    now = datetime.now(timezone.utc)
    event_time = now.isoformat().replace("+00:00", "Z")
    event_date = now.date().isoformat()

    device_type = random.choice(DEVICE_TYPES)
    device_id = f"{device_type}-{random.randint(1, 5000):06d}"

    # duration с редкими выбросами для интересной статистики
    base_duration = random.uniform(10, 300)  # нормальные значения
    if random.random() < 0.01:               # ~1% выбросов
        base_duration *= random.uniform(3, 10)

    status = random.choices(
        population=["ok", "warning", "error"],
        weights=[0.9, 0.08, 0.02],
        k=1,
    )[0]

    value = random.uniform(0, 100)

    return {
        "event_id": str(uuid.uuid4()),
        "device_id": device_id,
        "device_type": device_type,
        "event_time": event_time,
        "event_date": event_date,
        "event_duration": round(base_duration, 3),
        "status": status,
        "payload": {
            "value": round(value, 3),
            "unit": "C",
        },
    }


def json_serializer(value: dict) -> bytes:
    return json.dumps(value).encode("utf-8")


def create_kafka_producer(bootstrap_servers: str) -> KafkaProducer:
    if not KAFKA_AVAILABLE:
        raise RuntimeError(
            
        )
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=json_serializer,
        linger_ms=50,
        batch_size=32 * 1024,
        acks="all",
        retries=3,
    )
    return producer


def run_to_stdout(interval_sec: float = 0.01):
    
    while True:
        event = generate_event()
        print(json.dumps(event, ensure_ascii=False))
        time.sleep(interval_sec)


def run_to_kafka(
    topic: str,
    bootstrap_servers: str = "localhost:29092",
    interval_sec: float = 0.2,
):
   
    producer = create_kafka_producer(bootstrap_servers)
    print(f"Producing to Kafka topic={topic} at {bootstrap_servers} ...")
    try:
        while True:
            event = generate_event()
            producer.send(topic, value=event)
            # можно добавить key=device_id, если нужно
            print("sent:", event["event_id"], event["device_type"], event["event_duration"])
            time.sleep(interval_sec)
    except KeyboardInterrupt:
        print("Stopping producer...")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="JSON event generator for streaming ETL task")
    parser.add_argument("--mode", choices=["stdout", "kafka"], default="stdout")
    parser.add_argument("--topic", default="device_events")
    parser.add_argument("--bootstrap-servers", default="localhost:29092")
    parser.add_argument("--interval", type=float, default=0.2, help="Seconds between events")
    args = parser.parse_args()

    if args.mode == "stdout":
        run_to_stdout(interval_sec=args.interval)
    else:
        run_to_kafka(
            topic=args.topic,
            bootstrap_servers=args.bootstrap_servers,
            interval_sec=args.interval,
        )
