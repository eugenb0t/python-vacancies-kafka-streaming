#!/usr/bin/env python3
"""Consume answers and persist them in the existing PyIceberg SQLite catalog."""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import pyarrow as pa
from kafka import KafkaConsumer
from pyiceberg.catalog import load_catalog
from pyiceberg.schema import Schema
from pyiceberg.partitioning import PartitionSpec
from pyiceberg.types import IntegerType, NestedField, StringType

ROOT = Path(__file__).resolve().parent
LAKEHOUSE = ROOT.parent / "iceberg_batch_lab" / "output"
CATALOG_DB = LAKEHOUSE / "catalog.sqlite"
WAREHOUSE = LAKEHOUSE / "warehouse"
TABLE_ID = ("lab", "answers_streaming")
GROUP_ID = "python-answers-iceberg-sink-v1"
BOOTSTRAP = "localhost:9092"
ANSWER_SCHEMA = Schema(
    NestedField(1, "vacancy_id", IntegerType(), required=True),
    NestedField(2, "grade", StringType(), required=True),
    NestedField(3, "work_format", StringType(), required=True),
    NestedField(4, "model", StringType(), required=True),
    NestedField(5, "answered_at", StringType(), required=True),
)
ARROW_SCHEMA = pa.schema([
    pa.field("vacancy_id", pa.int32(), nullable=False),
    pa.field("grade", pa.string(), nullable=False),
    pa.field("work_format", pa.string(), nullable=False),
    pa.field("model", pa.string(), nullable=False),
    pa.field("answered_at", pa.string(), nullable=False),
])


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--expected-count", type=int, default=150)
    parser.add_argument("--batch-size", type=int, default=10)
    parser.add_argument("--reset-table", action="store_true")
    args = parser.parse_args()

    catalog = load_catalog("local", type="sql", uri=f"sqlite:///{CATALOG_DB}", warehouse=WAREHOUSE.as_uri())
    if args.reset_table and TABLE_ID in catalog.list_tables("lab"):
        catalog.drop_table(TABLE_ID)
    if TABLE_ID not in catalog.list_tables("lab"):
        table = catalog.create_table(TABLE_ID, schema=ANSWER_SCHEMA, partition_spec=PartitionSpec())
    else:
        table = catalog.load_table(TABLE_ID)
    saved = table.scan(selected_fields=("vacancy_id",)).to_arrow()["vacancy_id"].to_pylist()
    saved_ids = set(saved)

    consumer = KafkaConsumer(
        "answers",
        bootstrap_servers=BOOTSTRAP,
        group_id=GROUP_ID,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        max_poll_records=args.batch_size,
    )
    print(json.dumps({"event": "sink_started", "table": "lab.answers_streaming", "existing_rows": len(saved_ids), "expected": args.expected_count}), flush=True)
    try:
        while len(saved_ids) < args.expected_count:
            polled = consumer.poll(timeout_ms=1000, max_records=args.batch_size)
            records = [record for partition_records in polled.values() for record in partition_records]
            if not records:
                continue
            new_rows = []
            for record in records:
                row = record.value
                if row["vacancy_id"] not in saved_ids:
                    new_rows.append(row)
                    saved_ids.add(row["vacancy_id"])
            if new_rows:
                table.append(pa.Table.from_pylist(new_rows, schema=ARROW_SCHEMA))
                print(json.dumps({"event": "iceberg_append", "new_rows": len(new_rows), "total_unique": len(saved_ids), "offsets": [r.offset for r in records]}), flush=True)
            consumer.commit()
        print(json.dumps({"event": "sink_complete", "unique_rows": len(saved_ids), "snapshot_id": table.metadata.current_snapshot_id}), flush=True)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
