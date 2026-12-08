# Lab 8: транзакционная аналитика

Аналитический пайплайн по транзакциям финтех-продукта. Данные приходят из двух источников одновременно:
батч-файлы в S3 (каждые 10 минут) и стрим событий в Kafka. Пайплайн забирает оба, складывает в
хранилище **ClickHouse, построенное по модели Data Vault 2.0**, считает витрины и показывает дашборд в Superset.
Всё поднимается одной командой в Docker и дальше работает само.

## Стек

| Компонент | Роль | Почему он |
|---|---|---|
| **ClickHouse 26.8** | хранилище (DWH) | колоночная СУБД под аналитику; сама читает S3 (`url()`) и Kafka (`Kafka` engine), поэтому отдельные коннекторы и Spark не нужны |
| **Airflow 3.4** (LocalExecutor) | оркестрация | расписание загрузок из S3, построение Data Vault и витрин, всё видно в UI; LocalExecutor хватает на одну машину, без Redis и Celery |
| **Superset 6.1** | дашборд (BI) | из коробки ходит в ClickHouse, нативные фильтры и автообновление; дашборд описан кодом и создаётся сам при старте |
| Postgres 17 | служебная | только метаданные Airflow и Superset, данные проекта там не хранятся |

Три технологии плюс служебный Postgres, как и советует задание.

## Как это работает

```
S3 (батч, файл раз в 10 мин) ──Airflow: INSERT … SELECT FROM url()──┐
                                                                    ▼
Kafka (стрим) ──ClickHouse Kafka engine → MV ──────────────→  stg  (сырые строки из обоих источников)
                                                                    │  DAG vault_build, каждые 10 мин
                                                                    ▼
                                                     raw_vault  (хабы, линки, сателлиты: история как пришла)
                                                                    │
                                                                    ▼
                                                     business_vault (бизнес-правила, флаги грязи, курс, TGRK)
                                                                    │  DAG marts_build, сразу после vault_build
                                                                    ▼
                                                     marts (витрины) ──→ Superset, дашборд «Лаба 8»
```

* **S3**: Airflow решает, какие файлы нужны, и отдаёт ClickHouse команду их загрузить. Через Airflow данные не проходят.
* **Kafka**: читает сам ClickHouse, без Airflow; материализованные представления раскладывают события по типам за секунды.
* Одно и то же событие из S3 и Kafka получает **одинаковый хеш-ключ** и в хранилище оказывается одной строкой.
* **Data Vault**: raw vault хранит всё как пришло, правила обработки грязных данных живут только в business vault
  и пересчитываются на всю историю (поэтому поздние отмены подхватываются сами).
* **Ничего не выкидываем, всё помечаем**: тестовые пользователи, дубли id, отрицательные суммы остаются с флагами,
  а что считать в метриках, решает витрина и фильтр дашборда.
* Все времена в **UTC**.

| DAG | Когда | Что делает |
|---|---|---|
| `s3_reference` | один раз при старте | справочники: пользователи, тестовые пользователи, промокоды |
| `s3_daily` | 00:30 UTC, догоняет историю с 11.11 | все файлы закрытого дня: 144 слота транзакций, отмены, курсы |
| `s3_transactions_10min` | каждые 10 минут | закрытые слоты сегодняшнего дня, которых ещё нет |
| `vault_build` | каждые 10 минут (:05, :15, …) | stg → raw_vault → business_vault |
| `marts_build` | сразу после `vault_build` | business_vault → marts |

## Запуск (Windows + Docker Desktop)

Нужно: Docker Desktop с WSL2, около 6 ГБ памяти для Docker и 6 ГБ диска.

```powershell
git clone https://github.com/JJK228/Lab8.git
cd Lab8
Copy-Item .env.example .env        # Linux/macOS: cp .env.example .env
docker compose up -d --build
```

Первый запуск занимает несколько минут: скачиваются и собираются образы. Дальше без ручных шагов:

* ClickHouse при первом старте создаёт все базы и таблицы всех слоёв, включая Kafka-таблицы и материализованные представления (`clickhouse/init/*.sql`);
* Airflow создаёт админа, все DAG-и сразу **активны** (не на паузе) и начинают грузить историю;
* Superset создаёт подключение к ClickHouse, датасеты и дашборд (около минуты после старта);
* через 10–20 минут на дашборде появляются данные.

`docker compose ps`: все сервисы `healthy`, `airflow-init` завершён с кодом 0.

| Что | Адрес | Логин / пароль |
|---|---|---|
| **Дашборд Superset** | http://localhost:8088/superset/dashboard/lab8/ | `admin` / `admin` |
| Airflow | http://localhost:8080 | `admin` / `admin` |
| ClickHouse (веб-консоль) | http://localhost:8123/play | `admin` / `admin` |
| ClickHouse для DBeaver/DataGrip | `localhost:9000` | `admin` / `admin` |
| Postgres (метабазы, порт наружу не открыт) | `postgres:5432` внутри сети | `admin` / `admin` |

Логины и пароли берутся из `.env` (в `docker-compose.yml` паролей нет). Порт занят: поменяйте `*_PORT` в `.env`.

Остановка: `docker compose stop` (данные остаются). Полный снос вместе с данными: `docker compose down -v --rmi local`.

## Документация

| Документ | Что внутри |
|---|---|
| [docs/defense.md](docs/defense.md) | сценарий защиты: рассказ о системе от источников до дашборда и ответы на вопросы |
| [docs/ingestion.md](docs/ingestion.md) | загрузка из S3 и Kafka в stg, идемпотентность, решения по загрузке |
| [docs/data_vault.md](docs/data_vault.md) | модель Data Vault, ключи, правила по грязным данным, курсы, отмены, цифры на реальных данных |
| [docs/marts.md](docs/marts.md) | витрины, определения метрик (покупка, выручка, …), устройство дашборда |

## Структура репозитория

```
docker-compose.yml      весь стек
.env.example            настройки и пароли (копируется в .env, .env в git не попадает)
airflow/                образ Airflow (+ clickhouse-connect)
dags/                   DAG-и: s3_*, vault_build, marts_build
  common/               общий код: клиент ClickHouse, загрузка S3, Data Vault, витрины, Airflow Assets
clickhouse/
  init/                 DDL всех слоёв: stg, Kafka, raw_vault, business_vault, marts, meta
  migrations/           разовые изменения существующих таблиц (журнал meta.schema_migrations)
  vault/                SQL загрузки raw_vault и пересчёта business_vault
  marts/                SQL витрин, по одному SELECT на витрину
  config/               настройки ClickHouse и подключение к Kafka
superset/               образ Superset и автонастройка
  dashboard/charts.py   дашборд как код: датасеты, графики, вкладки, фильтры
docs/                   документация
```

Схема: DDL в `clickhouse/init` написан с `IF NOT EXISTS` и прогоняется ещё и каждым DAG-ом перед загрузкой,
поэтому новая таблица появляется и на уже существующих данных. Изменения существующих таблиц лежат в
`clickhouse/migrations` и применяются один раз. Поменять дашборд: правка `superset/dashboard/charts.py`,
затем `docker compose up -d --build superset`.
