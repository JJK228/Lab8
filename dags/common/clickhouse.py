"""Подключение к ClickHouse из задач Airflow.

Параметры берутся из Airflow connection `clickhouse_default`, который задаётся
переменной окружения AIRFLOW_CONN_CLICKHOUSE_DEFAULT в docker-compose.yml (пароль - из .env).
"""
from __future__ import annotations

import clickhouse_connect
from clickhouse_connect.driver.client import Client
from airflow.sdk import BaseHook

CLICKHOUSE_CONN_ID = "clickhouse_default"


def get_client(conn_id: str = CLICKHOUSE_CONN_ID, **kwargs) -> Client:
    conn = BaseHook.get_connection(conn_id)
    return clickhouse_connect.get_client(
        host=conn.host,
        port=conn.port or 8123,
        username=conn.login,
        password=conn.password or "",
        database=conn.schema or "default",
        **kwargs,
    )
