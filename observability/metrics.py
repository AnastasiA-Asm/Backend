from prometheus_client import Counter, Gauge, Histogram

# Миллисекунды для кэша, отдельные границы для SLO, таймаута и максимума модели.
buckets = (
    0.001,
    0.003,
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.2,
    0.3,
    0.4,
    0.5,
    1,
    2,
    3,
    4,
    6,
    10,
)
requests = Counter("http_requests_total", "Requests", ["method", "path", "status"])
duration = Histogram(
    "http_request_duration_seconds", "HTTP latency", ["method", "path"], buckets=buckets
)
active = Gauge("http_in_flight_requests", "Active requests")
predictions = Counter("model_predictions_total", "Model outcomes", ["result"])
model_time = Histogram(
    "model_prediction_duration_seconds", "Model latency", buckets=buckets
)
cache = Counter("cache_requests_total", "Cache reads and errors", ["result"])
messages = Counter("moderation_messages_total", "Worker outcomes", ["status"])
retries = Counter("moderation_retries_total", "Additional attempts")
dlq = Counter("moderation_dlq_total", "Published to DLQ")
e2e = Histogram(
    "moderation_task_e2e_seconds",
    "Queue plus processing",
    buckets=buckets + (30, 60, 300, 1800),
)
pending = Gauge("outbox_unpublished", "Unpublished events")
oldest = Gauge("outbox_oldest_unpublished_age_seconds", "Oldest pending event")
relay_published = Counter("relay_events_published_total", "Outbox events sent to Kafka")
relay_errors = Counter("relay_errors_total", "Relay publishing errors")
busy = Gauge("db_pool_busy", "Checked out connections")
for label in ("violation", "ok", "error", "timeout"):
    predictions.labels(label)
for label in ("hit", "miss", "error"):
    cache.labels(label)
for label in ("completed", "duplicate", "failed"):
    messages.labels(label)

model_in_flight = Gauge("model_in_flight", "Concurrent synchronous model calls")
model_rejected = Counter(
    "model_rejected_total", "Requests rejected before model execution"
)
