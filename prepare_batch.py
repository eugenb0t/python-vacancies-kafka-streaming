#!/usr/bin/env python3
"""Select the newest 150 unique-description Python vacancies from HW6 Silver."""
from __future__ import annotations

import hashlib
import json
from datetime import date
from pathlib import Path

from pyiceberg.catalog import load_catalog

ROOT = Path(__file__).resolve().parent
LAKEHOUSE = Path(__file__).resolve().parents[1] / "iceberg_batch_lab" / "output"
CATALOG_DB = LAKEHOUSE / "catalog.sqlite"
WAREHOUSE = LAKEHOUSE / "warehouse"
OUTPUT = ROOT / "data" / "vacancies_150.json"


def main() -> None:
    catalog = load_catalog("local", type="sql", uri=f"sqlite:///{CATALOG_DB}", warehouse=WAREHOUSE.as_uri())
    silver = catalog.load_table(("lab", "silver_vacancies"))
    arrow = silver.scan(selected_fields=("vacancy_id", "published_date", "name", "description", "key_skills")).to_arrow()
    rows = arrow.to_pylist()
    rows.sort(key=lambda row: (row["published_date"] or date.min, int(row["vacancy_id"])), reverse=True)

    # Match the Python-segment predicate documented in HW6: title contains
    # Python, or Python is an exact semicolon-delimited key_skills token.
    python_rows = [
        row for row in rows
        if "python" in (row["name"] or "").lower()
        or any(skill.strip().lower() == "python" for skill in (row["key_skills"] or "").split(";"))
    ]

    # Sorting is completed before exact-description deduplication so the newest vacancy wins.
    seen_descriptions: set[str] = set()
    selected = []
    for row in python_rows:
        description = row["description"] or ""
        if description in seen_descriptions:
            continue
        seen_descriptions.add(description)
        selected.append({
            "vacancy_id": int(row["vacancy_id"]),
            "name": row["name"] or "",
            "description": description,
            "published_at": row["published_date"].isoformat() if row["published_date"] else None,
        })
        if len(selected) == 150:
            break

    if len(selected) < 150:
        raise RuntimeError(f"Silver table yielded only {len(selected)} unique descriptions; need >=150")
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(selected, ensure_ascii=False, indent=2) + "\n"
    OUTPUT.write_text(payload, encoding="utf-8")
    manifest = {
        "source_table": "lab.silver_vacancies",
        "variant": "Python",
        "variant_filter": "name contains 'python' (case-insensitive) OR exact key_skills token after splitting on ';'",
        "source_snapshot_id": silver.metadata.current_snapshot_id,
        "source_rows_scanned": arrow.num_rows,
        "python_segment_rows": len(python_rows),
        "selection_order": ["published_date DESC", "CAST(vacancy_id AS BIGINT) DESC"],
        "deduplication": "exact description; retain first row after sorting",
        "selected_rows": len(selected),
        "first_published_date": selected[0]["published_at"],
        "last_published_date": selected[-1]["published_at"],
        "batch_sha256": hashlib.sha256(payload.encode("utf-8")).hexdigest(),
    }
    (ROOT / "results" / "batch_manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(manifest, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
