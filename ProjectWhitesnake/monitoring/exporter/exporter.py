import os
import time
import logging
import threading
from prometheus_client import start_http_server, Counter, Gauge
from kafka import KafkaConsumer
from kafka.structs import TopicPartition

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# --- МЕТРИКИ ---
consumer_lag = Gauge(
    'kafka_consumer_lag_messages',
    'Consumer lag in messages',
    ['topic', 'partition', 'consumer_group']
)
messages_per_second = Gauge(
    'kafka_messages_per_second',
    'Messages consumed per second',
    ['topic', 'consumer_group']
)
consumer_group_offset = Gauge(
    'kafka_consumer_group_offset',
    'Current consumer group offset',
    ['topic', 'partition', 'consumer_group']
)
partition_high_water_mark = Gauge(
    'kafka_partition_high_water_mark',
    'Partition high water mark',
    ['topic', 'partition']
)
processing_errors = Counter(
    'kafka_messages_error_total',
    'Processing errors',
    ['topic', 'consumer_group', 'error_type']
)
messages_consumed_total = Counter(
    'kafka_messages_consumed_total',
    'Total messages consumed',
    ['topic', 'consumer_group']
)


class KafkaMetricsCollector:
    def __init__(self, brokers, topic, consumer_group):
        self.brokers = brokers
        self.topic = topic
        self.consumer_group = consumer_group

        # consumer для lag
        self.lag_consumer = None

        # отдельный consumer для подсчёта сообщений
        self.throughput_consumer = None
        self._stop = False

        self.last_scrape_time = time.time()
        self.messages_in_interval = 0

    # ---------- LAG ----------

    def connect_lag_consumer(self):
        try:
            self.lag_consumer = KafkaConsumer(
                bootstrap_servers=self.brokers,
                group_id=self.consumer_group,
                enable_auto_commit=False,
                session_timeout_ms=30000,
                request_timeout_ms=40000,
                connections_max_idle_ms=540000,
            )
            logger.info(f"✓ Connected lag-consumer to Kafka at {self.brokers}")
            return True
        except Exception as e:
            logger.error(f"✗ Lag consumer connection failed: {e}")
            return False

    def update_lag_metrics(self):
        try:
            partitions = self.lag_consumer.partitions_for_topic(self.topic)
            if not partitions:
                logger.warning(f"No partitions found for {self.topic}")
                return

            for p in partitions:
                tp = TopicPartition(self.topic, p)
                self.lag_consumer.assign([tp])
                self.lag_consumer.seek_to_end(tp)
                end_offset = self.lag_consumer.position(tp)

                try:
                    committed = self.lag_consumer.committed(tp)
                    current_offset = committed if committed is not None else 0
                except Exception:
                    current_offset = 0

                lag = max(0, end_offset - current_offset)

                consumer_lag.labels(
                    topic=self.topic,
                    partition=p,
                    consumer_group=self.consumer_group
                ).set(lag)
                consumer_group_offset.labels(
                    topic=self.topic,
                    partition=p,
                    consumer_group=self.consumer_group
                ).set(current_offset)
                partition_high_water_mark.labels(
                    topic=self.topic,
                    partition=p
                ).set(end_offset)

        except Exception as e:
            logger.error(f"Error updating lag: {e}")
            processing_errors.labels(
                topic=self.topic,
                consumer_group=self.consumer_group,
                error_type='lag_update'
            ).inc()

    # ---------- THROUGHPUT ----------

    def connect_throughput_consumer(self):
        """
        Отдельный consumer без group_id, читает с latest,
        чтобы просто считать новые сообщения и не влиять на основную группу.
        """
        try:
            self.throughput_consumer = KafkaConsumer(
                self.topic,
                bootstrap_servers=self.brokers,
                enable_auto_commit=False,
                auto_offset_reset='latest',  # читаем только новые сообщения
                consumer_timeout_ms=1000,
            )
            logger.info(f"✓ Connected throughput-consumer to Kafka at {self.brokers}")
            return True
        except Exception as e:
            logger.error(f"✗ Throughput consumer connection failed: {e}")
            return False

    def throughput_loop(self):
        """
        Фоновый поток: счётчик сообщений + messages_per_second.
        """
        if not self.connect_throughput_consumer():
            return

        while not self._stop:
            batch_count = 0
            try:
                for msg in self.throughput_consumer:
                    batch_count += 1
                    messages_consumed_total.labels(
                        topic=self.topic,
                        consumer_group=self.consumer_group
                    ).inc()

            except Exception as e:
                logger.error(f"Error in throughput consumer: {e}")
                processing_errors.labels(
                    topic=self.topic,
                    consumer_group=self.consumer_group,
                    error_type='throughput_consumer'
                ).inc()
                time.sleep(1)
                continue

            now = time.time()
            interval = now - self.last_scrape_time
            if interval > 0:
                rate = batch_count / interval
                messages_per_second.labels(
                    topic=self.topic,
                    consumer_group=self.consumer_group
                ).set(rate)

            self.last_scrape_time = now

    # ---------- MAIN LOOP ----------

    def run(self):
        if not self.connect_lag_consumer():
            return

        # запускаем поток для throughput
        t = threading.Thread(target=self.throughput_loop, daemon=True)
        t.start()

        while True:
            self.update_lag_metrics()
            time.sleep(15)


if __name__ == "__main__":
    exporter_port = 8000
    brokers = os.getenv("KAFKA_BROKERS", "kafka:9092")
    topic = os.getenv("KAFKA_TOPIC", "device_events")
    group = os.getenv("KAFKA_CONSUMER_GROUP", "monitoring-group")

    logger.info(f"Starting Exporter on :{exporter_port}")
    start_http_server(exporter_port)

    collector = KafkaMetricsCollector(brokers, topic, group)
    collector.run()
