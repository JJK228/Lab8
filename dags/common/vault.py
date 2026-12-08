"""Построение Data Vault в ClickHouse: stg -> raw_vault -> business_vault.

Вся работа - SQL внутри ClickHouse (clickhouse/vault/), Python только выбирает окно загрузки
и порядок запросов.

raw_vault (инкрементально, только INSERT):
* окно = строки стейджинга с load_dts в (последняя загрузка - LOOKBACK, now - SAFETY_LAG];
* каждая вставка с анти-джойном к целевой таблице, поэтому перекрытие окон и повторный запуск
  не создают дублей (идемпотентность);
* транзакции грузятся по одному дню created_at, чтобы анти-джойн и память ограничивались днём;
* граница окна пишется в meta.vault_runs только после успешной загрузки всех сущностей.

business_vault (полный пересчёт):
* для каждой таблицы: SELECT -> <таблица>__new -> EXCHANGE TABLES -> DROP старой.
  Читатели всё время видят полную старую или полную новую версию.
"""
from __future__ import annotations

import json
import logging
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

from clickhouse_connect.driver.client import Client

from common.s3_stage import SQL_DIR, _split_sql

log = logging.getLogger(__name__)

VAULT_SQL_DIR = SQL_DIR / "vault"
RAW_DIR = VAULT_SQL_DIR / "raw_vault"
BUSINESS_DIR = VAULT_SQL_DIR / "business_vault"

# Перекрытие окон: строка могла получить load_dts раньше, чем стала видна (долгий INSERT из S3).
LOOKBACK = timedelta(minutes=30)
# Не брать самые свежие секунды: Kafka engine сбрасывает пачки раз в 5 секунд.
SAFETY_LAG = timedelta(seconds=10)
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

RAW_TABLES = [
    "hub_user", "hub_transaction", "hub_promo_code", "hub_cancellation",
    "link_transaction_user", "link_transaction_promo_code",
    "sat_transaction", "sat_transaction_source", "sat_user", "sat_user_test_list",
    "sat_promo_code", "sat_cancellation", "ref_exchange_rate",
]

# Настройки для тяжёлых запросов: при нехватке памяти ClickHouse сбрасывает GROUP BY / сортировку на диск.
HEAVY_SETTINGS = {
    "max_bytes_before_external_group_by": 1_000_000_000,
    "max_bytes_before_external_sort": 1_000_000_000,
}


def _fmt(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def _statements(path: Path) -> list[str]:
    return _split_sql(path.read_text(encoding="utf-8"))


def _table_counts(client: Client, tables: list[str], db: str) -> dict[str, int]:
    # count() у MergeTree без WHERE читается из метаданных, это быстро
    return {t: int(client.query(f"SELECT count() FROM {db}.{t}").result_rows[0][0]) for t in tables}


# ---------------------------------------------------------------- raw vault

def raw_window(client: Client, full: bool = False) -> tuple[datetime, datetime]:
    now = client.query("SELECT now64(3, 'UTC')").result_rows[0][0]
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    to_dts = now - SAFETY_LAG
    if full:
        return EPOCH, to_dts
    last = client.query(
        "SELECT max(loaded_until) FROM meta.vault_runs WHERE layer = 'raw_vault'"
    ).result_rows[0][0]
    if last is None or last.year <= 1970:
        return EPOCH, to_dts
    if last.tzinfo is None:
        last = last.replace(tzinfo=timezone.utc)
    return max(EPOCH, last - LOOKBACK), to_dts


def truncate_raw_vault(client: Client) -> None:
    """Для полной перезагрузки raw vault (параметр DAG full_reload). Стейджинг не трогается."""
    for t in RAW_TABLES:
        client.command(f"TRUNCATE TABLE IF EXISTS raw_vault.{t}")
    log.warning("raw_vault очищен, будет загружен заново из stg")


def load_raw_vault(client: Client, from_dts: datetime, to_dts: datetime, run_id: str) -> dict:
    params = {"from_dts": _fmt(from_dts), "to_dts": _fmt(to_dts)}
    before = _table_counts(client, RAW_TABLES, "raw_vault")

    # Транзакции: по дню created_at среди строк, пришедших в окно.
    days = [r[0] for r in client.query(
        """
        SELECT DISTINCT event_date FROM stg.transactions
        WHERE load_dts > {from_dts:DateTime64(3)} AND load_dts <= {to_dts:DateTime64(3)}
          AND is_valid_json = 1 AND created_at IS NOT NULL
        ORDER BY event_date
        """,
        parameters=params,
    ).result_rows]
    tx_statements = _statements(RAW_DIR / "10_transactions.sql")
    for day in days:
        for stmt in tx_statements:
            client.command(stmt, parameters={**params, "day": day.isoformat()}, settings=HEAVY_SETTINGS)
    log.info("raw_vault: транзакции загружены за %d дн. (%s .. %s)", len(days),
             days[0] if days else "-", days[-1] if days else "-")

    for f in sorted(RAW_DIR.glob("*.sql")):
        if f.name == "10_transactions.sql":
            continue
        for stmt in _statements(f):
            client.command(stmt, parameters=params, settings=HEAVY_SETTINGS)
        log.info("raw_vault: %s выполнен", f.name)

    after = _table_counts(client, RAW_TABLES, "raw_vault")
    added = {t: after.get(t, 0) - before.get(t, 0) for t in RAW_TABLES}
    stats = {"days": len(days), "added": added, "total": after}
    client.insert(
        "meta.vault_runs",
        [("raw_vault", run_id, from_dts, to_dts, json.dumps(stats))],
        column_names=["layer", "dag_run_id", "loaded_from", "loaded_until", "stats"],
    )
    log.info("raw_vault окно %s .. %s, добавлено: %s", params["from_dts"], params["to_dts"], added)
    return stats


# ---------------------------------------------------------------- business vault

def business_tables() -> list[tuple[str, Path]]:
    """[(таблица, файл)] в порядке выполнения: 10_user.sql -> business_vault.user и т.д."""
    result = []
    for f in sorted(BUSINESS_DIR.glob("*.sql")):
        m = re.fullmatch(r"\d+_(\w+)\.sql", f.name)
        if not m:
            raise RuntimeError(f"Неожиданное имя файла {f}: нужно NN_<таблица>.sql")
        result.append((m.group(1), f))
    return result


def rebuild_table(client: Client, table: str, path: Path, db: str = "business_vault") -> int:
    """Пересчитать таблицу db.table (business_vault или marts) целиком и атомарно подменить её.

    Если запрос содержит параметр {day:Date}, он выполняется по одному разу на каждый день транзакций
    (так большие таблицы строятся с ограниченной памятью).
    """
    stmts = _statements(path)
    if len(stmts) != 1:
        raise RuntimeError(f"{path}: ожидается ровно один SELECT, найдено {len(stmts)}")
    select = stmts[0]
    target, tmp = f"{db}.`{table}`", f"{db}.`{table}__new`"
    client.command(f"DROP TABLE IF EXISTS {tmp}")
    client.command(f"CREATE TABLE {tmp} AS {target}")
    try:
        if "{day:Date}" in select:
            days = [r[0] for r in client.query(
                "SELECT DISTINCT event_date FROM raw_vault.hub_transaction ORDER BY event_date").result_rows]
            for day in days:
                client.command(f"INSERT INTO {tmp} {select}", parameters={"day": day.isoformat()},
                               settings=HEAVY_SETTINGS)
        else:
            client.command(f"INSERT INTO {tmp} {select}", settings=HEAVY_SETTINGS)
        client.command(f"EXCHANGE TABLES {target} AND {tmp}")
    finally:
        client.command(f"DROP TABLE IF EXISTS {tmp}")
    rows = int(client.query(f"SELECT count() FROM {target}").result_rows[0][0])
    log.info("%s.%s пересчитан: %d строк", db, table, rows)
    return rows


def rebuild_business_vault(client: Client, run_id: str) -> dict:
    started = datetime.now(timezone.utc)
    counts = {table: rebuild_table(client, table, path) for table, path in business_tables()}
    client.insert(
        "meta.vault_runs",
        [("business_vault", run_id, started, datetime.now(timezone.utc), json.dumps({"rows": counts}))],
        column_names=["layer", "dag_run_id", "loaded_from", "loaded_until", "stats"],
    )
    return counts
