"""Витрины для дашборда: business_vault -> marts (полный пересчёт).

Расписание: не по времени, а по данным. DAG запускается каждый раз, когда vault_build
обновил business vault (Airflow Asset BUSINESS_VAULT), то есть примерно раз в 10 минут.
Если нужно пересчитать витрины вручную (поменяли SQL в clickhouse/marts/), достаточно Trigger DAG.
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import dag, task

from common import assets, marts, s3_stage
from common.clickhouse import get_client


@dag(
    dag_id="marts_build",
    schedule=[assets.BUSINESS_VAULT],
    start_date=pendulum.datetime(2026, 11, 11, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=30),
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["marts", "dashboard"],
)
def marts_build():
    @task
    def ensure_schema():
        s3_stage.ensure_schema(get_client())

    @task(outlets=[assets.MARTS])
    def rebuild_marts(**context) -> dict:
        return marts.rebuild_marts(get_client(), context["run_id"])

    ensure_schema() >> rebuild_marts()


marts_build()
