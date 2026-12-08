"""Smoke-тест связки Airflow -> ClickHouse.

Запускается один раз сам после `docker compose up` (schedule="@once", DAG не на паузе).
Повторно можно запустить кнопкой Trigger в UI.
"""
from __future__ import annotations

import logging

import pendulum
from airflow.sdk import dag, task

from common.clickhouse import get_client

log = logging.getLogger(__name__)

EXPECTED_DATABASES = {"stg", "raw_vault", "business_vault", "marts", "meta"}


@dag(
    dag_id="smoke_clickhouse",
    schedule="@once",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    tags=["smoke", "clickhouse"],
)
def smoke_clickhouse():
    @task
    def ping() -> str:
        version = get_client().query("SELECT version()").result_rows[0][0]
        log.info("ClickHouse version: %s", version)
        return version

    @task
    def check_layers(_version: str) -> dict[str, int]:
        rows = get_client().query(
            """
            SELECT d.name, countIf(t.name != '') AS tables
            FROM system.databases AS d
            LEFT JOIN system.tables AS t ON t.database = d.name
            WHERE d.name IN {dbs:Array(String)}
            GROUP BY d.name
            ORDER BY d.name
            """,
            parameters={"dbs": sorted(EXPECTED_DATABASES)},
        ).result_rows
        found = {name: tables for name, tables in rows}
        missing = EXPECTED_DATABASES - found.keys()
        if missing:
            raise RuntimeError(f"В ClickHouse нет баз: {sorted(missing)}. Проверь clickhouse/init/*.sql")
        log.info("Слои DWH и число таблиц: %s", found)
        return found

    check_layers(ping())


smoke_clickhouse()
