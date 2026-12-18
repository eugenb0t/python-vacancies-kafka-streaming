# Restart test transcript

- 2026-12-19 00:32:41 +03:00 — Decision Service принудительно завершён сигналом SIGKILL после ответа на source offset 96 (последняя строка `decision_part1.log`).
- После завершения committed offset группы `python-grade-inference-v1` равнялся 97, log-end — 150, lag — 53 (`lag_after_pause.txt`).
- Сервис не запускался с 00:33:07 до 00:35:19 +03:00: пауза 132 секунды. После паузы committed offset и lag не изменились.
- Первый restart сообщил committed offset 97, но стал обрабатывать с offset 98. Аудит обнаружил пропуск offset 97; причина — потеря результата bootstrap poll при назначении partition.
- После фикса bootstrap poll запись offset 97 была повторно прочитана той же группой и отправлена в `answers`; подтверждение в `decision_recovery.log`.
- Sink завершил запись: 150 уникальных строк; итоговые группы имеют offsets 150/150 и lag 0 (`lag_final.txt`, `answer_group_final.txt`).
