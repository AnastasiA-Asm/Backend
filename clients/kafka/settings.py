import os

KAFKA_SERVER = os.getenv("KAFKA_SERVER", "localhost:9092")
GROUP_ID = os.getenv("KAFKA_GROUP", "moderation-worker")
TOPIC = os.getenv("KAFKA_TOPIC", "moderation.requests")
DLQ_TOPIC = os.getenv("KAFKA_DLQ", "moderation.requests.dlq")
WORKER_PORT = int(os.getenv("WORKER_PORT", "8001"))
RELAY_PORT = int(os.getenv("RELAY_PORT", "8002"))
