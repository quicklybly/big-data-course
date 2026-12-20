# ДЗ 7. Потоковая обработка данных(Kafka, Spark Streaming)

Цель: освоить практические навыки потоковой обработки данных на связке Kafka и Spark Structured Streaming, научиться
работать с временными окнами и механизмом watermark для обработки опоздавших событий, а также исследовать гарантии
доставки и отказоустойчивость системы при сбоях.


Задание:
- Поднять Kafka и написать продюсер, который непрерывно генерирует события с полем времени события — например, клики или платежи;
- В Spark Structured Streaming читать топик, считать агрегаты по окнам с watermark и писать результат в приёмник;
- Смоделировать опоздавшие события и перезапуск задачи. Показать, что происходит с окнами и состоянием при разных значениях watermark.

Форма отчётности: объяснить, какие гарантии доставки даёт ваша схема и что произойдёт при падении потребителя на
середине обработки.
Критерии (max 6 б.): развёрнута Kafka и реализован продюсер, непрерывно генерирующий события с полем event_time (клики,
платежи и т.п.), в Spark Structured Streaming настроено чтение топика и агрегация по event-time окнам с использованием
watermark, результат корректно пишется в выбранный приёмник (console, файл, БД), смоделированы опоздавшие события и
продемонстрировано, как различные значения watermark влияют на закрытие окон и обработку late events, выполнен
перезапуск задачи и показано восстановление состояния из checkpoint без потери данных, в отчёте дано обоснованное
пояснение гарантий доставки (at-least-once / exactly-once) и описано, что происходит с обработкой и состоянием при
падении потребителя на середине выполнения батча.


## Инфраструктура

Kafka и Postgres в [docker compose](compose.yaml), Spark 4.3.0 в локальном режиме.

```
producer.py -> Kafka -> stream.py (Spark) -> Postgres (payment_windows)
```

| файл                         |
|------------------------------|
| [producer.py](producer.py)   |
| [stream.py](stream.py)       |
| [expected.py](expected.py)   |
| [payments.py](payments.py)   |
| [init.sql](sql/init.sql)     |

```shell
cd lab7
docker compose up -d --wait
uv run python producer.py
uv run python stream.py --run demo --watermark "5 minutes"
```

## Данные

```json
{"event_id": "365c8bb2-...", "event_time": "2026-12-20T15:26:32.820+00:00", "user_id": "user-050", "category": "groceries", "amount": 1488.17}
```

- Ключ сообщения - `user_id`: платежи одного пользователя попадают в одну партицию.
- У опоздавшего события `event_time` сдвинут на 30-180 секунд в прошлое относительно отправки.

## Агрегация

Число и сумма платежей по категориям в минутных tumbling-окнах:

```python
events.withWatermark("event_time", watermark)
    .groupBy(F.window("event_time", "1 minute"), "category")
    .agg(F.count("*"), F.sum("amount"))
```

Режим вывода - `update`. Каждый микробатч пишется через `foreachBatch` одной транзакцией:

```sql
INSERT INTO payment_windows (run, window_start, category, payments, amount, batch_id)
VALUES (...)
ON CONFLICT (run, window_start, category) DO UPDATE
SET payments = EXCLUDED.payments, amount = EXCLUDED.amount, batch_id = EXCLUDED.batch_id;
```

## Опоздавшие события и watermark

Один и тот же топик (9600 событий, 1956 опоздали на 30-180 секунд) обработан с двумя значениями watermark.

```shell
uv run python producer.py --rate 20 --count 9600 --late-share 0.2 --seed 7
uv run python stream.py --run wm-10s --watermark "10 seconds" --trigger "2 seconds"
uv run python stream.py --run wm-5m --watermark "5 minutes" --trigger "2 seconds"
uv run python expected.py --run expected
```

```sql
SELECT run, sum(payments) AS payments, sum(amount) AS amount
FROM payment_windows
WHERE run IN ('expected', 'wm-10s', 'wm-5m')
GROUP BY run;
```

| run        | payments |        amount | потеряно     |
|------------|---------:|--------------:|-------------:|
| `expected` |     9600 | 26 100 990.65 |              |
| `wm-10s`   |     8394 | 23 209 116.90 | 1206 (12.6%) |
| `wm-5m`    |     9600 | 26 100 990.65 |            0 |

- **10 секунд**: события отбрасываются
- **5 минут**: окна открыты дольше, учтены опоздавшие

| watermark 10 секунд                     | watermark 5 минут                     |
|-----------------------------------------|---------------------------------------|
| ![wm-10s](attachments/spark-wm-10s.png) | ![wm-5m](attachments/spark-wm-5m.png) |

Логи: [wm-10s.log](attachments/wm-10s.log), [wm-5m.log](attachments/wm-5m.log)

## Падение и перезапуск

Задача убита через посреди батча 6
Продюсер продолжал писать. Затем `stream.py` запущен снова.

```shell
uv run python producer.py --topic payments-restart --rate 20 --count 2400 --late-share 0.2 --seed 8
uv run python stream.py --run restart --topic payments-restart
uv run python expected.py --run restart-expected --topic payments-restart
```

```
batch=5 events=100 watermark=2026-12-20T15:29:04.935Z state_rows=18 dropped_rows=0
kill -9
started query f13c306e-7f63-4054-a9f2-3834b9a20d48
batch=6 events=100 watermark=2026-12-20T15:29:09.988Z state_rows=18 dropped_rows=0
batch=7 events=499 watermark=2026-12-20T15:29:14.988Z state_rows=18 dropped_rows=0
```

Состояние и watermark восстановились из checkpoint, батч 6 выполнен повторно с теми же оффсетами, следующие батчи
догнали накопившиеся события. 

![Spark UI после перезапуска](attachments/spark-restart.png)

```sql
SELECT run, sum(payments) AS payments, sum(amount) AS amount
FROM payment_windows
WHERE run IN ('restart', 'restart-expected')
GROUP BY run;
```

| run                | payments |       amount |
|--------------------|---------:|-------------:|
| `restart-expected` |     2400 | 6 433 533.64 |
| `restart`          |     2400 | 6 433 533.64 |

Потерь и дублей нет.

## Гарантии доставки

Обработка **at-least-once**
Гарантия не распространяется на события, отброшенные по watermark.
