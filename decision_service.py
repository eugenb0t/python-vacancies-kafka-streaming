#!/usr/bin/env python3
"""Regex decision service with a deliberate 1.2 s per-vacancy delay."""
from __future__ import annotations

import json
import re
import time
import argparse
from datetime import datetime, timezone
from itertools import chain

from kafka import KafkaConsumer, KafkaProducer, TopicPartition

BOOTSTRAP = "localhost:9092"
SOURCE_TOPIC = "vacancies"
ANSWER_TOPIC = "answers"
GROUP_ID = "python-grade-inference-v1"
MODEL_NAME = "python-regex-heuristic-v1"
ARTIFICIAL_DELAY_SECONDS = 1.2

GRADE_PATTERNS = {
    "lead": re.compile(r"\b(?:lead|team\s*lead|tech\s*lead|тимлид\w*|тим-лид\w*|лид\w*|руководител\w*|ведущ\w*)\b", re.I),
    "senior": re.compile(r"\b(?:senior|sr\.?|сеньор\w*|старш\w*)\b", re.I),
    "middle": re.compile(r"\b(?:middle|mid(?:dle)?-level|мидл\w*|средн\w*)\b", re.I),
    "junior": re.compile(r"\b(?:junior|jr\.?|джун\w*|младш\w*|начинающ\w*)\b", re.I),
}
FORMAT_PATTERNS = {
    "гибрид": re.compile(r"\b(?:hybrid|гибрид\w*)\b", re.I),
    "удалённо": re.compile(r"\b(?:remote|удал[её]н\w*|дистанцион\w*|из\s+дома|work\s+from\s+home)\b", re.I),
    "офис": re.compile(r"\b(?:office|офис\w*|on-site|onsite)\b", re.I),
}


def decide(message: dict) -> dict:
    text = f"{message.get('name', '')}\n{message.get('description', '')}".lower()
    grade = next((name for name in ("lead", "senior", "middle", "junior") if GRADE_PATTERNS[name].search(text)), "unknown")
    work_format = next((name for name in ("гибрид", "удалённо", "офис") if FORMAT_PATTERNS[name].search(text)), "не указано")
    return {
        "vacancy_id": int(message["vacancy_id"]),
        "grade": grade,
        "work_format": work_format,
        "model": MODEL_NAME,
        "answered_at": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-messages", type=int, default=None, help="Stop after this many messages (useful for controlled replay checks).")
    args = parser.parse_args()
    consumer = KafkaConsumer(
        SOURCE_TOPIC,
        bootstrap_servers=BOOTSTRAP,
        group_id=GROUP_ID,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        key_deserializer=lambda value: value.decode("utf-8") if value else None,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        max_poll_records=1,
        session_timeout_ms=30000,
        heartbeat_interval_ms=10000,
    )
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda obj: json.dumps(obj, ensure_ascii=False).encode("utf-8"),
        acks="all",
        retries=10,
        max_in_flight_requests_per_connection=1,
    )
    # poll() both joins the group and fetches records. Keep any records returned
    # during assignment; discarding that first poll can silently skip an offset
    # on restart when the committed offset is already available.
    bootstrap_records = []
    while not consumer.assignment():
        polled = consumer.poll(timeout_ms=250)
        bootstrap_records.extend(record for records in polled.values() for record in records)
    assigned = consumer.assignment()
    for tp in assigned:
        committed = consumer.committed(tp)
        print(json.dumps({"event": "service_started", "group": GROUP_ID, "partition": tp.partition, "committed_offset": committed}), flush=True)
    print(json.dumps({"event": "artificial_delay", "seconds_per_vacancy": ARTIFICIAL_DELAY_SECONDS}), flush=True)
    processed = 0
    try:
        for record in chain(bootstrap_records, consumer):
            started = time.monotonic()
            time.sleep(ARTIFICIAL_DELAY_SECONDS)
            answer = decide(record.value)
            producer.send(ANSWER_TOPIC, key=str(answer["vacancy_id"]).encode(), value=answer).get(timeout=30)
            # Commit the source offset only after Kafka confirms the corresponding answer.
            consumer.commit()
            processed += 1
            print(json.dumps({"event": "answered", "process_index": processed, "vacancy_id": answer["vacancy_id"], "source_offset": record.offset, "grade": answer["grade"], "work_format": answer["work_format"], "processing_seconds": round(time.monotonic() - started, 3), "answered_at": answer["answered_at"]}), flush=True)
            if args.max_messages is not None and processed >= args.max_messages:
                print(json.dumps({"event": "service_message_limit", "processed_this_process": processed}), flush=True)
                break
    except KeyboardInterrupt:
        print(json.dumps({"event": "service_interrupted", "processed_this_process": processed}), flush=True)
    finally:
        producer.flush()
        producer.close()
        consumer.close()


if __name__ == "__main__":
    main()
