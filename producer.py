#!/usr/bin/env python3
"""Publish the prepared batch to Kafka one vacancy per message."""
from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaProducer

ROOT = Path(__file__).resolve().parent
BOOTSTRAP = "localhost:9092"
TOPIC = "vacancies"


def iso_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def main() -> None:
    batch = json.loads((ROOT / "data" / "vacancies_150.json").read_text(encoding="utf-8"))
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda obj: json.dumps(obj, ensure_ascii=False).encode("utf-8"),
        acks="all",
        retries=10,
        max_in_flight_requests_per_connection=1,
    )
    start = time.monotonic()
    for index, vacancy in enumerate(batch, start=1):
        message = {key: vacancy[key] for key in ("vacancy_id", "name", "description")}
        message["sent_at"] = iso_now()
        metadata = producer.send(TOPIC, key=str(message["vacancy_id"]).encode(), value=message).get(timeout=30)
        print(json.dumps({"event": "sent", "index": index, "vacancy_id": message["vacancy_id"], "partition": metadata.partition, "offset": metadata.offset, "sent_at": message["sent_at"]}), flush=True)
    producer.flush()
    producer.close()
    print(json.dumps({"event": "producer_complete", "sent": len(batch), "elapsed_seconds": round(time.monotonic() - start, 3)}), flush=True)


if __name__ == "__main__":
    main()
