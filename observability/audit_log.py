import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from observability.tracing import trace_id

logger = logging.getLogger(__name__)

AUDIT_LOG = Path("logs/predictions.jsonl")


def write_prediction(
    item_id: int,
    is_violation: bool,
    endpoint: str,
) -> None:
    record = {
        "trace_id": trace_id.get() or "-",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "item_id": item_id,
        "is_violation": is_violation,
        "endpoint": endpoint,
    }

    try:
        # создаем папку, если ее еще нет
        AUDIT_LOG.parent.mkdir(parents=True, exist_ok=True)

        # добавляем результат отдельной строкой
        with AUDIT_LOG.open("a", encoding="utf-8") as file:
            file.write(json.dumps(record, ensure_ascii=False) + "\n")

    except OSError:
        logger.exception("Не удалось записать результат в аудит-лог")
