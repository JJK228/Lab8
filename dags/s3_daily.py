"""Ежедневная загрузка закрытого UTC-дня из S3 в стейджинг.

Раз в сутки в 00:30 UTC за вчерашний день грузятся:
* все 144 файла транзакций batch/day=D/slot=HH-MM/ (досыпает то, что 10-минутный DAG пропустил);
* отмены cancellations/day=D/;
* курсы exchange_rates/day=D/ (в некоторые дни файла нет - это нормально, пишем missing).

catchup=True с 2026-11-11: после первого `docker compose up` DAG сам догружает всю историю,
по одному запуску на день. Перезапуск любого дня (Clear в UI) безопасен - дублей не будет.
Ручной запуск с параметром day=YYYY-MM-DD грузит конкретный день.
"""
from __future__ import annotations

from datetime import date, timedelta

import pendulum
from airflow.sdk import CronTriggerTimetable, Param, dag, task

from common import s3_stage
from common.clickhouse import get_client


def _target_day(context) -> date:
    manual = (context["params"] or {}).get("day")
    if manual:
        return date.fromisoformat(manual)
    run_at = context.get("logical_date") or context["dag_run"].run_after
    return (run_at - timedelta(days=1)).date()


@dag(
    dag_id="s3_daily",
    schedule=CronTriggerTimetable("30 0 * * *", timezone="UTC"),
    start_date=pendulum.datetime(2026, 11, 12, tz="UTC"),   # первый запуск грузит 2026-11-11
    end_date=pendulum.datetime(2026, 12, 17, 1, 0, tz="UTC"),  # последний - 2026-12-16 (поздние отмены)
    catchup=True,
    max_active_runs=4,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=5)},
    params={"day": Param(None, type=["null", "string"], format="date",
                         description="Загрузить конкретный день (YYYY-MM-DD) вместо вчерашнего")},
    tags=["s3", "stg", "daily"],
)
def s3_daily():
    @task
    def ensure_schema():
        s3_stage.ensure_schema(get_client())

    @task
    def load_transactions(**context) -> dict:
        day = _target_day(context)
        keys = [s3_stage.transactions_key(day, slot) for slot in s3_stage.slot_names()]
        return s3_stage.load_files(get_client(), "transactions", keys, context["run_id"]).summary()

    @task
    def load_cancellations(**context) -> dict:
        day = _target_day(context)
        keys = [s3_stage.cancellations_key(day)]
        return s3_stage.load_files(get_client(), "cancellations", keys, context["run_id"]).summary()

    @task
    def load_exchange_rates(**context) -> dict:
        day = _target_day(context)
        keys = [s3_stage.exchange_rates_key(day)]
        return s3_stage.load_files(get_client(), "exchange_rates", keys, context["run_id"]).summary()

    ensure_schema() >> [load_transactions(), load_cancellations(), load_exchange_rates()]


s3_daily()
