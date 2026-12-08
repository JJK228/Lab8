"""Загрузка файлов из публичного S3-бакета в стейджинг ClickHouse.

Данные качает сам ClickHouse табличной функцией url(): Airflow только собирает список
нужных файлов и отправляет один INSERT ... SELECT на пачку файлов. Через воркер Airflow
данные не идут.

Как обеспечены требования:
* Идемпотентность. Ключ строки в stg = (record_source, object_key, row_num), таблицы на
  ReplacingMergeTree. Повторная загрузка файла не создаёт дублей (читать с FINAL).
* Отсутствующие файлы. Перед загрузкой каждый файл проверяется HEAD-запросом. 404/403 =
  файла нет: пишем в meta.load_log статус 'missing' и не падаем. Остальные ошибки = падение и retry.
* Грязные строки. Читаем формат LineAsString: каждая непустая строка файла сохраняется как есть,
  разбор полей делают DEFAULT-выражения таблицы (см. clickhouse/init/020_stage.sql).
"""
from __future__ import annotations

import logging
import os
import re
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path
from urllib.parse import urlparse

from clickhouse_connect.driver.client import Client

log = logging.getLogger(__name__)

S3_BASE_URL = os.environ.get(
    "LAB8_S3_BASE_URL", "https://npl-de-lab08-2026.hb.ru-msk.vkcloud-storage.ru"
).rstrip("/")
# Папка clickhouse/ репозитория: init/ (идемпотентный DDL) и migrations/ (одноразовые изменения схемы).
SQL_DIR = Path(os.environ.get("LAB8_CLICKHOUSE_SQL_DIR", "/opt/airflow/clickhouse"))

# Границы датасета из задания (UTC): транзакции 11.11-15.12, поздние отмены до 16.12.
DATA_START = date(2026, 11, 11)
DATA_END = date(2026, 12, 16)

# Сколько файлов отправлять в один INSERT (один INSERT = одна новая part в ClickHouse).
FILES_PER_INSERT = 150
HEAD_TIMEOUT_SEC = 30

# entity -> таблица стейджинга
STG_TABLES = {
    "transactions": "stg.transactions",
    "cancellations": "stg.cancellations",
    "exchange_rates": "stg.exchange_rates",
    "users": "stg.users",
    "test_users": "stg.test_users",
    "promo_codes": "stg.promo_codes",
}


# ---------------------------------------------------------------- пути в бакете

def slot_names() -> list[str]:
    """Все 144 десятиминутных слота суток: 00-00, 00-10, ..., 23-50."""
    return [f"{h:02d}-{m:02d}" for h in range(24) for m in range(0, 60, 10)]


def transactions_key(day: date, slot: str) -> str:
    return f"batch/day={day.isoformat()}/slot={slot}/transactions.jsonl"


def cancellations_key(day: date) -> str:
    return f"cancellations/day={day.isoformat()}/cancellations.jsonl"


def exchange_rates_key(day: date) -> str:
    return f"exchange_rates/day={day.isoformat()}/rates.jsonl"


REFERENCE_KEYS = {
    "users": "reference/users.jsonl",
    "test_users": "reference/test_users.jsonl",
    "promo_codes": "reference/promo_codes.jsonl",
}


def closed_slots(day: date, until: datetime) -> list[str]:
    """Слоты дня `day`, чей 10-минутный интервал полностью закончился к моменту `until` (UTC)."""
    result = []
    for slot in slot_names():
        h, m = map(int, slot.split("-"))
        slot_end = datetime(day.year, day.month, day.day, h, m, tzinfo=until.tzinfo) + timedelta(minutes=10)
        if slot_end <= until:
            result.append(slot)
    return result


# ---------------------------------------------------------------- схема

def _split_sql(text: str) -> list[str]:
    no_comments = re.sub(r"--[^\n]*", "", text)
    return [s.strip() for s in no_comments.split(";") if s.strip()]


def _run_file(client: Client, path: Path) -> None:
    for stmt in _split_sql(path.read_text(encoding="utf-8")):
        client.command(stmt)


def ensure_schema(client: Client) -> None:
    """Приводит схему ClickHouse к версии из репозитория. Вызывается первым шагом каждого DAG-а загрузки.

    1. clickhouse/init/*.sql: идемпотентный DDL (IF NOT EXISTS), прогоняется каждый раз,
       поэтому новые таблицы появляются и на уже существующем volume, без `docker compose down -v`.
    2. clickhouse/migrations/*.sql: изменения существующих таблиц (ALTER, пересчёт колонок),
       каждая выполняется один раз и записывается в meta.schema_migrations.
    """
    init_files = sorted((SQL_DIR / "init").glob("*.sql"))
    if not init_files:
        raise RuntimeError(f"Не найдены DDL в {SQL_DIR / 'init'}")
    for f in init_files:
        _run_file(client, f)

    applied = {r[0] for r in client.query("SELECT name FROM meta.schema_migrations").result_rows}
    for f in sorted((SQL_DIR / "migrations").glob("*.sql")):
        if f.name in applied:
            continue
        log.info("Применяю миграцию %s", f.name)
        _run_file(client, f)
        client.insert("meta.schema_migrations", [(f.name,)], column_names=["name"])
    log.info("Схема ClickHouse актуальна (init: %d файлов, миграций применено ранее: %d)", len(init_files), len(applied))


# ---------------------------------------------------------------- проверка наличия файлов

def object_exists(key: str) -> bool:
    req = urllib.request.Request(f"{S3_BASE_URL}/{key}", method="HEAD")
    try:
        with urllib.request.urlopen(req, timeout=HEAD_TIMEOUT_SEC) as resp:
            return 200 <= resp.status < 300
    except urllib.error.HTTPError as e:
        # Публичный бакет без права листинга отвечает 403 на несуществующий ключ.
        if e.code in (403, 404):
            return False
        raise


def split_existing(keys: list[str]) -> tuple[list[str], list[str]]:
    if not keys:
        return [], []
    with ThreadPoolExecutor(max_workers=16) as pool:
        flags = list(pool.map(object_exists, keys))
    existing = [k for k, ok in zip(keys, flags) if ok]
    missing = [k for k, ok in zip(keys, flags) if not ok]
    return existing, missing


# ---------------------------------------------------------------- загрузка

@dataclass
class LoadResult:
    entity: str
    loaded: dict[str, int] = field(default_factory=dict)   # key -> строк
    missing: list[str] = field(default_factory=list)

    @property
    def rows(self) -> int:
        return sum(self.loaded.values())

    def summary(self) -> dict:
        return {"entity": self.entity, "files_loaded": len(self.loaded),
                "files_missing": len(self.missing), "rows": self.rows}


def _url_glob(keys: list[str]) -> str:
    # url() раскрывает {a,b,c} в несколько HTTP-запросов, файлы читаются параллельно.
    if len(keys) == 1:
        return f"{S3_BASE_URL}/{keys[0]}"
    return f"{S3_BASE_URL}/{{{','.join(keys)}}}"


def _insert_files(client: Client, table: str, keys: list[str], run_id: str) -> None:
    # _path у url() = путь из URL ('/batch/day=.../transactions.jsonl'); отрезаем префикс базового URL.
    base_path_len = len(urlparse(S3_BASE_URL).path.rstrip("/")) + 1
    client.command(
        f"""
        INSERT INTO {table} (record_source, object_key, row_num, payload, dag_run_id)
        SELECT 's3', substring(_path, {base_path_len + 1}), _row_number, line, {{run_id:String}}
        FROM url({{url:String}}, 'LineAsString', 'line String')
        WHERE notEmpty(trimBoth(line))
        SETTINGS http_skip_not_found_url_for_globs = 0
        """,
        parameters={"url": _url_glob(keys), "run_id": run_id},
    )


def _rows_per_key(client: Client, table: str, keys: list[str]) -> dict[str, int]:
    rows = client.query(
        f"""
        SELECT object_key, uniqExact(row_num)
        FROM {table}
        WHERE record_source = 's3' AND object_key IN {{keys:Array(String)}}
        GROUP BY object_key
        """,
        parameters={"keys": keys},
    ).result_rows
    counts = {k: int(c) for k, c in rows}
    return {k: counts.get(k, 0) for k in keys}  # пустой файл = 0 строк, но загружен


def write_load_log(client: Client, entity: str, rows: list[tuple[str, int, str, str]], run_id: str) -> None:
    """rows: (object_key, rows_loaded, status, message)."""
    if not rows:
        return
    client.insert(
        "meta.load_log",
        [("s3", entity, key, n, status, msg, run_id) for key, n, status, msg in rows],
        column_names=["source", "entity", "object_key", "rows_loaded", "status", "message", "dag_run_id"],
    )


def load_files(client: Client, entity: str, keys: list[str], run_id: str) -> LoadResult:
    """Загрузить файлы `keys` сущности `entity` в стейджинг. Отсутствующие помечаются missing."""
    table = STG_TABLES[entity]
    result = LoadResult(entity)
    existing, missing = split_existing(keys)
    result.missing = missing

    for i in range(0, len(existing), FILES_PER_INSERT):
        chunk = existing[i:i + FILES_PER_INSERT]
        try:
            _insert_files(client, table, chunk, run_id)
        except Exception as e:
            write_load_log(client, entity, [(k, 0, "failed", str(e)[:1000]) for k in chunk], run_id)
            raise
        result.loaded.update(_rows_per_key(client, table, chunk))

    write_load_log(
        client, entity,
        [(k, n, "success", "") for k, n in result.loaded.items()]
        + [(k, 0, "missing", "file not found in bucket (HEAD 403/404)") for k in missing],
        run_id,
    )
    log.info("%s: %s", entity, result.summary())
    if missing:
        log.warning("%s: нет файлов (%d): %s", entity, len(missing), missing[:20])
    return result


def successfully_loaded(client: Client, entity: str, keys: list[str]) -> set[str]:
    """Какие из `keys` уже успешно загружены (по журналу meta.load_log)."""
    if not keys:
        return set()
    rows = client.query(
        """
        SELECT object_key FROM meta.load_log FINAL
        WHERE source = 's3' AND entity = {entity:String}
          AND object_key IN {keys:Array(String)} AND status = 'success'
        """,
        parameters={"entity": entity, "keys": keys},
    ).result_rows
    return {r[0] for r in rows}
