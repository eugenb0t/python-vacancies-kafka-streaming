# Потоковая обработка вакансий — Python-сегмент

Локальный pipeline: Iceberg Silver (HW6) → Kafka `vacancies` → regex Decision Service → Kafka `answers` → Iceberg `lab.answers_streaming`.

**Автор:** Ковров Евгений Вадимович, ИСУ 466206  
**Сегмент:** Python  
**Результаты запуска:** см. [REPORT.md](REPORT.md), `logs/`, `results/` и `data/answers.csv`.

## Состав проекта

- `prepare_batch.py` выбирает 150 самых новых уникальных по описанию вакансий Python-сегмента из таблицы `lab.silver_vacancies`.
- `schemas/` содержит JSON Schema обоих сообщений.
- `producer.py` отправляет подготовленные вакансии по одной в `vacancies`.
- `decision_service.py` определяет грейд и формат работы регулярными выражениями; имя группы — `python-grade-inference-v1`.
- `sink.py` сохраняет ответы в таблицу Iceberg `lab.answers_streaming` в каталоге HW6.
- `data/answers.csv` — экспорт ответов с теми же колонками, что и сообщение `answers`.
- `artifacts/answers_iceberg_table.tar.gz` — файлы таблицы Iceberg для архивации/передачи.

## Запуск

Нужны Docker Compose, Python 3.11+ и ранее созданные HW6 таблица `lab.silver_vacancies`, SQLite каталог и Iceberg warehouse в `../iceberg_batch_lab/output/`.

```bash
python -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
sudo docker compose up -d
./init_topics.sh
python prepare_batch.py
```

Откройте отдельные терминалы в каталоге проекта и запустите в таком порядке:

```bash
python sink.py --expected-count 150 --batch-size 10 --reset-table
python decision_service.py
python producer.py
```

Для повторного запуска очистите Kafka топики и сбросьте consumer groups либо используйте новые имена топиков/групп; `--reset-table` очищает только таблицу ответов. Для проверки offset не запускайте Producer повторно.

## Проверка результата

```bash
python - <<'PY'
from pathlib import Path
from pyiceberg.catalog import load_catalog
base = (Path('..') / 'iceberg_batch_lab' / 'output').resolve()
catalog = load_catalog('local', type='sql', uri=f'sqlite:///{base / "catalog.sqlite"}', warehouse=(base / 'warehouse').as_uri())
table = catalog.load_table(('lab', 'answers_streaming'))
print(table.scan().to_arrow().to_pandas().head())
print('snapshot:', table.metadata.current_snapshot_id)
PY
```

## Примечание о надёжности

Сервис подтверждает offset исходного сообщения только после подтверждения публикации ответа Kafka. Приёмник подтверждает offset после Iceberg append и пропускает уже сохранённые `vacancy_id`, что делает повторную доставку идемпотентной для таблицы. Для каждого вакансийного сообщения добавлена задержка 1,2 секунды, чтобы лаг был наблюдаемым.
