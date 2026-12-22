import json
import logging
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
from uuid import uuid4

trace_id = ContextVar("trace_id", default=None)


def request_id(value=None):
    if (
        isinstance(value, str)
        and value.isascii()
        and value.isprintable()
        and value.strip()
        and len(value) <= 256
    ):
        return value
    return uuid4().hex


@contextmanager
def trace(value=None):
    current = request_id(value)
    token = trace_id.set(current)
    try:
        yield current
    finally:
        trace_id.reset(token)


def kafka_headers():
    return [("trace_id", (trace_id.get() or request_id()).encode("ascii"))]


def from_message(message):
    for key, value in getattr(message, "headers", None) or ():
        if key.lower() in ("trace_id", "x-request-id") and isinstance(value, bytes):
            try:
                return request_id(value.decode("ascii"))
            except UnicodeDecodeError:
                continue
    try:
        payload = json.loads(message.value)
        if isinstance(payload, dict):
            return request_id(payload.get("trace_id"))
    except (ValueError, TypeError, AttributeError, RecursionError):
        pass
    return request_id()


class JsonFormatter(logging.Formatter):
    def __init__(self, process):
        super().__init__()
        self.process = process

    def format(self, record):
        data = {
            "time": datetime.fromtimestamp(record.created, timezone.utc).isoformat(),
            "process": self.process,
            "trace_id": trace_id.get() or "-",
            "level": record.levelname,
            "message": record.getMessage(),
        }
        if record.exc_info:
            data["exception"] = self.formatException(record.exc_info)
        return json.dumps(data, ensure_ascii=False)


def configure_logs(process):
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter(process))
    logging.basicConfig(level=logging.INFO, handlers=[handler], force=True)
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        logger = logging.getLogger(name)
        logger.handlers.clear()
        logger.propagate = True
    # Запрос уже записан middleware.
    logging.getLogger("uvicorn.access").setLevel(logging.WARNING)
