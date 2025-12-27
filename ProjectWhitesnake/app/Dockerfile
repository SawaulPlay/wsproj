FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir kafka-python

COPY producer.py .

CMD ["python", "producer.py", "--mode", "kafka", "--topic", "device_events", "--bootstrap-servers", "kafka:9092", "--interval", "0.01"]
