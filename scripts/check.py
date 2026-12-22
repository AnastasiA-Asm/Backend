"""Проверка работающего сервиса без удаления объявлений."""

import json
import time
from pathlib import Path
from uuid import uuid4

import httpx


def main():
    item_id = json.loads(Path("load/ids.json").read_text())[0]
    with httpx.Client(
        base_url="http://127.0.0.1:8000", timeout=10, trust_env=False
    ) as client:
        for url in [
            "/health/live",
            "/health/ready",
            f"/simple_predict?item_id={item_id}",
        ]:
            print(url, client.get(url).raise_for_status().json())
        key = uuid4().hex
        task = client.post(
            "/async_predict", json={"item_id": item_id}, headers={"X-Request-ID": key}
        ).raise_for_status()
        assert task.headers["X-Request-ID"] == key
        print("trace_id", key, task.json())
        url = "/moderation_result/" + str(task.json()["task_id"])
        for _ in range(60):
            data = client.get(url).raise_for_status().json()
            if data["status"] != "pending":
                print(url, data)
                if data["status"] != "completed":
                    raise RuntimeError(data)
                assert client.get(url).raise_for_status().json() == data
                print("OK")
                return
            time.sleep(1)
        raise TimeoutError("Задача осталась pending. Проверьте relay, Kafka и воркер.")


if __name__ == "__main__":
    main()
