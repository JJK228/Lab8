# Lab 8: транзакционная аналитика

Аналитический пайплайн по транзакциям финтех-продукта: данные из S3 (батч) и Kafka (стрим)
складываются в ClickHouse по модели Data Vault 2.0, оркестрация в Airflow, сверху дашборд в Superset.

> Статус: инфраструктура, загрузка из S3, стрим из Kafka, Data Vault, витрины и дашборд Superset готовы.

## Стек

| Компонент | Зачем |
|---|---|
| **ClickHouse 26.8 (LTS)** | DWH. Колоночная СУБД под аналитику, сама умеет читать S3 (`s3()`) и Kafka (`Kafka` engine), поэтому отдельные коннекторы не нужны |
| **Airflow 3.4** (LocalExecutor) | Оркестрация: расписание загрузок из S3, построение хабов/линков/сателлитов и витрин |
| **Superset 6.1** | Дашборд. Поднимается и настраивается сам: подключение, датасеты и дашборд описаны кодом (`superset/dashboard/charts.py`) |
| Postgres 17 | Только метаданные Airflow и Superset (две базы в одном сервере), данные проекта там не хранятся |

## Быстрый старт

Нужно: Docker Desktop (на Windows с WSL2 backend), ~6 ГБ свободной памяти для Docker, ~6 ГБ диска.

```bash
git clone https://github.com/JJK228/Lab8.git
cd Lab8
cp .env.example .env          # Windows PowerShell: Copy-Item .env.example .env
docker compose up -d --build
```

Первый запуск занимает несколько минут (скачиваются образы и собираются образы Airflow и Superset).
Дальше всё стартует само:

* ClickHouse при первом старте выполняет `clickhouse/init/*.sql` и создаёт базы и таблицы;
* `airflow-init` мигрирует метабазу Airflow и создаёт админа из `.env`;
* все DAG-и из `dags/` подхватываются **сразу активными** (не на паузе) и идут по своему расписанию;
* подключение `clickhouse_default` задано через переменную окружения, в UI ничего настраивать не нужно;
* Superset создаёт свою метабазу, админа из `.env`, подключение к ClickHouse, датасеты и дашборд (около минуты после старта).

Проверить, что всё живо:

```bash
docker compose ps        # все сервисы healthy, airflow-init в статусе Exited (0)
```

| Что | Адрес | Логин |
|---|---|---|
| **Дашборд (Superset)** | http://localhost:8088/superset/dashboard/lab8/ | `SUPERSET_ADMIN_USER` / `SUPERSET_ADMIN_PASSWORD` из `.env` |
| Airflow UI | http://localhost:8080 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` из `.env` |
| ClickHouse HTTP / Play UI | http://localhost:8123/play | `CLICKHOUSE_USER` / `CLICKHOUSE_PASSWORD` из `.env` |
| ClickHouse native (DBeaver, DataGrip) | `localhost:9000` | то же |

DAG `smoke_clickhouse` отрабатывает один раз сразу после старта: пингует ClickHouse и проверяет, что созданы все слои хранилища.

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

## Data Vault

DAG `vault_build` (каждые 10 минут, в :05, :15, ...) строит хранилище из стейджинга:

* **raw_vault**: 4 хаба (пользователь, транзакция, промокод, отмена), линки транзакция-пользователь и транзакция-промокод,
  сателлиты и reference-таблица курсов. Без бизнес-правил, только INSERT, инкрементально по окну `stg.load_dts`
  с анти-джойном, поэтому повторный запуск ничего не дублирует. Одно событие из S3 и Kafka = одна строка хаба.
* **business_vault**: правила по грязным данным. Главная таблица `business_vault.transaction`: одна строка на
  уникальную транзакцию со всеми флагами (тестовый пользователь, дубль id, просроченный промокод, отрицательная сумма,
  отмена, курс на момент транзакции, сумма в TGRK, `quality_flags`). Пересчитывается целиком после каждой загрузки
  и атомарно подменяется (`EXCHANGE TABLES`), поэтому поздние отмены и смена правил сразу применяются ко всей истории.

Подробно, с обоснованием каждого решения: [docs/data_vault.md](docs/data_vault.md).
Полная перезагрузка raw vault: Trigger DAG `vault_build` с `full_reload = true`.

```sql
-- профиль качества данных
SELECT arrayJoin(quality_flags) AS flag, count() FROM business_vault.transaction GROUP BY flag ORDER BY 2 DESC;
```

## Витрины и дашборд

DAG `marts_build` запускается сам после каждого `vault_build` (Airflow Asset `business_vault`, без расписания «на глаз»)
и целиком пересчитывает витрины `marts.*` из business vault за секунды. Superset читает только витрины.

Дашборд «Лаба 8: транзакционная аналитика», 6 вкладок, фильтры по периоду, сегменту пользователей (по умолчанию только реальные),
валюте и типу транзакции, автообновление раз в минуту:

| Вкладка | Что там |
|---|---|
| Обзор | транзакции по часам, покупки по часам, выручка в TGRK по дням, разбивка выручки по валютам, тепловая карта день × час |
| Промокоды | использовано vs лимит, просроченные использования, выручка по промокодам |
| Тестовые vs реальные | доля трафика, будни vs выходные, новые vs вернувшиеся пользователи |
| Отмены | %, причины, время до отмены, поздние отмены |
| Качество данных | флаги качества, кто доставил транзакцию (S3 / Kafka / оба), отброшенные строки |
| Real-time (Kafka) | события за последние 5 / 60 минут прямо из журнала Kafka |

Покупка = `purchase` + `completed`; выручка = положительные покупки в TGRK минус отменённые.
Все определения и почему они такие: [docs/marts.md](docs/marts.md).

Дашборд описан кодом в `superset/dashboard/charts.py` и импортируется при каждом старте контейнера с перезаписью.
Поменять график: правка `charts.py`, затем `docker compose up -d --build superset`.

## Остановка и полный снос

```bash
docker compose stop                    # остановить, данные сохраняются
docker compose down                    # удалить контейнеры, данные (volumes) сохраняются
docker compose down -v --rmi local     # снести всё: контейнеры, данные ClickHouse/Postgres, логи и собранные образы Airflow и Superset
```

Всё живёт только в Docker (контейнеры, именованные volumes `lab8_*`), на хост ничего не ставится.
После `down -v --rmi local` остаются только скачанные базовые образы, их можно удалить через `docker image prune -a`.

## Структура репозитория

```
docker-compose.yml        весь стек
.env.example              шаблон настроек и паролей (.env в git не попадает)
airflow/                  образ Airflow: Dockerfile + requirements.txt (clickhouse-connect)
dags/                     DAG-и Airflow (монтируются в контейнеры, правки подхватываются за ~30 сек)
  common/clickhouse.py    клиент ClickHouse из connection clickhouse_default
  common/s3_stage.py      загрузка файлов S3 -> stg (пути, проверка наличия, INSERT через url(), журнал)
  common/vault.py         построение Data Vault (окно загрузки, пересчёт business vault)
  s3_*.py                 DAG-и загрузки из S3
  common/marts.py         пересчёт витрин
  common/assets.py        Airflow Assets, по ним vault_build запускает marts_build
  vault_build.py          DAG stg -> raw_vault -> business_vault
  marts_build.py          DAG business_vault -> marts
clickhouse/init/          DDL, выполняется при первом старте ClickHouse и перед каждой загрузкой
clickhouse/migrations/    одноразовые изменения существующих таблиц (журнал meta.schema_migrations)
clickhouse/vault/         SQL загрузки raw_vault и пересчёта business_vault
clickhouse/marts/         SQL витрин (один SELECT на витрину)
superset/                 образ Superset: Dockerfile, конфиг, bootstrap.sh
  dashboard/charts.py     дашборд как код: датасеты, метрики, графики, вкладки, фильтры
docs/data_vault.md        модель Data Vault и решения по грязным данным
docs/marts.md             витрины, определения метрик, устройство дашборда
clickhouse/config/        настройки ClickHouse: лимит памяти, логи (local.xml), подключение к Kafka (kafka.xml)
```

## Слои хранилища (ClickHouse, Data Vault 2.0)

| База | Что лежит |
|---|---|
| `stg` | Стейджинг: сырые записи из S3 и Kafka как есть + технические поля загрузки |
| `raw_vault` | Хабы, линки, сателлиты без бизнес-правил (`clickhouse/init/040_raw_vault.sql`) |
| `business_vault` | Бизнес-правила: флаги качества, тестовые пользователи, курс на момент транзакции, связь отмен (`clickhouse/init/050_business_vault.sql`) |
| `marts` | Витрины под дашборд (`clickhouse/init/060_marts.sql`, пересчёт `clickhouse/marts/`) |
| `meta` | Журнал загрузок (`meta.load_log`), запуски vault (`meta.vault_runs`), миграции |

## Заметки по разработке

* **Схема ClickHouse.** `clickhouse/init/*.sql` содержит актуальный DDL: его выполняет ClickHouse при первом старте,
  а DAG-и загрузки прогоняют его перед каждой загрузкой, поэтому всё пишется с `IF NOT EXISTS`.
  Изменения уже существующих таблиц (`ALTER`) кладутся в `clickhouse/migrations/NNN_*.sql`: каждая миграция
  выполняется один раз и записывается в `meta.schema_migrations`. Пересоздавать volume (`down -v`) не нужно.
* **Переводы строк.** `.gitattributes` форсирует LF, чтобы файлы, которые читаются внутри Linux-контейнеров, не ломались на Windows.
* **Пароли** только в `.env`. В `docker-compose.yml` их нет, обязательные переменные помечены `:?` и compose не стартует без них.
* **Порты заняты?** Поменяйте `AIRFLOW_WEB_PORT`, `SUPERSET_PORT`, `CLICKHOUSE_HTTP_PORT`, `CLICKHOUSE_NATIVE_PORT` в `.env`.

## Решения

| Решение | Почему |
|---|---|
| ClickHouse как DWH | Аналитические агрегаты по времени, встроенное чтение S3 и Kafka, без отдельного Spark/коннекторов |
| Airflow 3, LocalExecutor | Для одной машины хватает, не нужны Redis и Celery-воркеры: меньше сервисов и памяти |
| Отдельный образ Airflow с зависимостями | Быстрый и воспроизводимый старт вместо установки пакетов при каждом запуске контейнера |
| DAG-и не на паузе при создании | Требование «склонировал, поднял, всё поехало» |
| Сырые JSON-строки в стейджинге | Грязная запись не может уронить загрузку, разбор и чистка на следующем слое |
| Superset для дашборда | Третья (и последняя) технология стека: из коробки ходит в ClickHouse, нативные фильтры, автообновление, дашборд описывается кодом и импортируется при старте |
| Метабаза Superset в том же Postgres | Отдельная база `superset` рядом с `airflow`: на сервис меньше, Superset без Redis/Celery (кэш данных не нужен, отчёты по расписанию не нужны) |
| Витрины пересчитываются целиком | Маленькие агрегаты, секунды на пересчёт; поздние отмены и смена правил автоматически применяются ко всей истории |
| `marts_build` по Asset, а не по cron | Витрины обновляются ровно тогда, когда обновился business vault, без гонок и пустых запусков |
