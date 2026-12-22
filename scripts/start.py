"""Запуск локального стенда после установки зависимостей."""

import json
import os
import subprocess
import sys
import time
from pathlib import Path
from urllib.request import urlopen

from clients.kafka.settings import DLQ_TOPIC, TOPIC

ROOT = Path(__file__).resolve().parents[1]
PY = sys.executable
COMPOSE = ["docker", "compose"]


def run(*args):
    subprocess.run(args, check=True)


def topics():
    prefix = [*COMPOSE, "exec", "-T", "redpanda", "rpk", "topic"]
    for topic, count in [(TOPIC, 3), (DLQ_TOPIC, 1)]:
        check = subprocess.run([*prefix, "describe", topic], capture_output=True)
        if check.returncode:
            run(*prefix, "create", topic, "-p", str(count))
        run(*prefix, "describe", topic)


def wait_api(children):
    for _ in range(60):
        for child in children:
            if child.poll() is not None:
                raise RuntimeError(f"Процесс завершился: {child.args}")
        try:
            with urlopen("http://127.0.0.1:8000/health/ready", timeout=2) as res:
                if json.load(res)["status"] == "ok":
                    return
        except OSError:
            pass
        time.sleep(1)
    raise RuntimeError("API не готов. Проверьте подключения к PostgreSQL и Redis.")


def main():
    os.chdir(ROOT)
    run(*COMPOSE, "up", "-d", "--wait", "--wait-timeout", "180")
    topics()
    run(PY, "-m", "scripts.migrate")
    if not Path("load/ids.json").exists():
        run(PY, "-m", "scripts.seed")
    children = []
    try:
        for module in ["main", "workers.outbox_relay", "workers.moderation_worker"]:
            children.append(subprocess.Popen([PY, "-m", module]))
        wait_api(children)
        print(
            "API http://localhost:8000/docs | Grafana http://localhost:3000 | Ctrl+C для остановки",
            flush=True,
        )
        while True:
            time.sleep(1)
            for child in children:
                if child.poll() is not None:
                    raise RuntimeError(f"Процесс завершился: {child.args}")
    except KeyboardInterrupt:
        print("Остановка приложения")
    finally:
        for child in children:
            if child.poll() is None:
                try:
                    child.wait(timeout=4)
                except subprocess.TimeoutExpired:
                    child.terminate()
                    child.wait(timeout=10)


if __name__ == "__main__":
    main()
