# Загрузка данных: S3 и Kafka → stg

Как данные попадают в стейджинг ClickHouse и почему именно так. Всё время в UTC.

## Загрузка из S3 в стейджинг

Данные качает **сам ClickHouse** табличной функцией `url()` из публичного бакета (`LAB8_S3_BASE_URL` в `.env`).
Airflow только решает, какие файлы нужны, проверяет их наличие HEAD-запросом и отправляет `INSERT ... SELECT`.
Через воркер Airflow данные не проходят.

| DAG | Расписание | Что делает |
|---|---|---|
| `s3_reference` | один раз при старте | `reference/users`, `test_users`, `promo_codes` → `stg.users`, `stg.test_users`, `stg.promo_codes` |
| `s3_daily` | 00:30 UTC, catchup с 2026-11-11 | за вчерашний UTC-день: все 144 файла транзакций, отмены, курсы. После первого `up` сам догружает всю историю (по запуску на день, ~5 сек на день) |
| `s3_transactions_10min` | каждые 10 минут | закрытые слоты текущего дня, которых ещё нет в `meta.load_log` со статусом `success` |

Перезагрузить конкретный день: Trigger DAG `s3_daily` с параметром `day=YYYY-MM-DD` (или Clear нужного запуска).

**Стейджинг** (`clickhouse/init/020_stage.sql`): по таблице на сущность. Строка файла хранится как есть в `payload`,
типизированные поля считаются из неё `DEFAULT`-выражениями при вставке. Технические поля: `record_source` (`s3`/`kafka`),
`object_key` (S3-ключ или `топик/партиция`), `row_num` (номер строки или offset), `load_dts`, `dag_run_id`.

**Журнал** `meta.load_log`: по строке на файл, статус `success` / `missing` / `failed`, число строк. Удобно смотреть пропуски:

```sql
SELECT entity, status, count(), sum(rows_loaded) FROM meta.load_log FINAL GROUP BY ALL ORDER BY ALL;
```

### Решения по загрузке

| Проблема | Решение |
|---|---|
| Повторный запуск не должен дублировать | Ключ строки `(record_source, object_key, row_num)` + `ReplacingMergeTree`. Перезагрузка файла даёт те же ключи. Читать стейджинг с `FINAL` |
| Файла нет (дни без курсов, пропавший слот) | HEAD перед загрузкой, 403/404 = `missing` в журнале, DAG не падает. Пропавший слот сегодняшнего дня 10-минутный DAG перепроверяет каждый тик, `s3_daily` перечитывает весь день |
| Грязные строки (не JSON, строка вместо числа, пустой `user_id`) | Читаем формат `LineAsString`, поля парсятся `...OrNull`-функциями: плохое значение = `NULL`, `is_valid_json = 0` для не-JSON. Пустые строки пропускаются |
| `created_at` unix, `cancelled_at` = `'2026 Nov 16 14:30'` | Оба приводятся к `DateTime('UTC')`; `cancelled_at_raw` хранится как есть |
| `transaction_id` не уникален (~5%) | Хеш-ключ транзакции `transaction_hk = MD5(id, created_at, user_uuid, amount, currency, type)`. Те же события из Kafka дадут тот же ключ, батч и стрим не сложатся |
| Схемы курсов и справочников в задании не описаны | Поля взяты по реальным файлам: курсы `update_id`, `timestamp`, `rate_tgrk_punk`, `rate_tgrk_rub`; `users.is_test_user`; `test_users.test_user_uuid`; промокоды `code`, `max_uses`, `expiry_date`. Ключи достаются ещё и по запасным именам на случай смены формата, `json_keys` показывает, какие поля пришли |
| Новые таблицы на уже существующем volume | Каждый DAG первым шагом прогоняет `clickhouse/init/*.sql` (всё `IF NOT EXISTS`), `down -v` не нужен |

## Стрим из Kafka в стейджинг

Kafka читает **сам ClickHouse** через `Kafka` engine, Airflow в стрим-слое не участвует
(`clickhouse/init/030_kafka.sql`, подключение в `clickhouse/config/kafka.xml`, адрес/топик/группа в `.env`).

```
lab08_transactions ─→ stg.kafka_queue (Kafka engine)
                        └─ MV ─→ stg.kafka_events   все сообщения как есть + topic/partition/offset/время Kafka
                                   ├─ MV (_source = transaction)   ─→ stg.transactions
                                   ├─ MV (_source = cancellation)  ─→ stg.cancellations
                                   └─ MV (_source = exchange_rate) ─→ stg.exchange_rates
```

В `stg.*` стрим пишет так же, как S3-загрузчик: `record_source = 'kafka'`, `object_key = 'топик/партиция'`,
`row_num = offset`, `payload` = сообщение. Типизированные поля и хеш-ключи считают те же `DEFAULT`-выражения,
поэтому одно событие из S3 и из Kafka получает **одинаковый `transaction_hk`** (поле `_source` в ключ не входит)
и в хабе будет одной транзакцией. Задержка от брокера до таблиц около 5 секунд.

Проверить, что поток идёт:

```sql
-- подключение, назначенные партиции, ошибки (например, недоступный брокер)
SELECT num_messages_read, num_commits, assignments.partition_id, exceptions.text
FROM system.kafka_consumers FORMAT Vertical;

-- что пришло за последние 10 минут по типам
SELECT source_type, count(), max(kafka_ts) FROM stg.kafka_events
WHERE kafka_ts > now() - INTERVAL 10 MINUTE GROUP BY ALL;
```

### Решения по стриму

| Проблема | Решение |
|---|---|
| Батч и стрим содержат одни и те же события | Не дедуплицируем в стейджинге (там видно, откуда пришла строка), склеиваем по `transaction_hk` в Data Vault |
| Kafka engine доставляет at-least-once, после сбоя пачка может повториться | Ключ `(record_source, 'топик/партиция', offset)` + `ReplacingMergeTree`, повтор схлопывается так же, как перезагрузка S3-файла |
| Retention топика 10 минут, стек может быть выключен | Новая группа читает с `earliest` (всё, что ещё лежит в топике), дальше с закоммиченного offset. Всё, что ушло из Kafka, пока стек лежал, доберут S3-DAG-и |
| Не-JSON или незнакомый `_source` | Формат `RawBLOB`: сообщение целиком одной строкой, поток не падает. Такие сообщения остаются только в `stg.kafka_events` (`is_valid_json = 0` / свой `source_type`) |
| Формат события может оказаться обёрнутым (`{"_source": ..., "data": {...}}`) | `payload` берёт вложенный `data`/`payload`, если он есть, иначе сообщение целиком |
| Брокер недоступен при старте | Таблица всё равно создаётся, ClickHouse переподключается в фоне, ошибка видна в `system.kafka_consumers` |
| Consumer group | `LAB8_KAFKA_GROUP` в `.env`. У каждого запущенного стека должна быть своя группа, иначе потребители поделят партиции и каждый увидит часть событий |
| Real-time счётчик | `stg.kafka_events.kafka_ts` (время записи в Kafka) |

