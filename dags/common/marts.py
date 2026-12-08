"""Витрины: полный пересчёт таблиц marts.* из business_vault.

Запрос на витрину: clickhouse/marts/NN_<таблица>.sql (один SELECT), DDL: clickhouse/init/060_marts.sql.
Пересчёт как в business vault: SELECT -> <таблица>__new -> EXCHANGE TABLES, дашборд всегда видит
полную версию витрины. Всё считается заново, поэтому повторный запуск идемпотентен.
"""
from __future__ import annotations

import json
import logging
import re
from datetime import datetime, timezone
from pathlib import Path

from clickhouse_connect.driver.client import Client

from common.s3_stage import SQL_DIR
from common.vault import rebuild_table

log = logging.getLogger(__name__)

MARTS_SQL_DIR = SQL_DIR / "marts"


def mart_tables() -> list[tuple[str, Path]]:
    result = []
    for f in sorted(MARTS_SQL_DIR.glob("*.sql")):
        m = re.fullmatch(r"\d+_(\w+)\.sql", f.name)
        if not m:
            raise RuntimeError(f"Неожиданное имя файла {f}: нужно NN_<таблица>.sql")
        result.append((m.group(1), f))
    return result


def rebuild_marts(client: Client, run_id: str) -> dict:
    started = datetime.now(timezone.utc)
    counts = {table: rebuild_table(client, table, path, db="marts") for table, path in mart_tables()}
    client.insert(
        "meta.vault_runs",
        [("marts", run_id, started, datetime.now(timezone.utc), json.dumps({"rows": counts}))],
        column_names=["layer", "dag_run_id", "loaded_from", "loaded_until", "stats"],
    )
    log.info("Витрины пересчитаны за %.1f с: %s", (datetime.now(timezone.utc) - started).total_seconds(), counts)
    return counts
