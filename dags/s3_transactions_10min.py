"""Транзакции из S3 каждые 10 минут (батч-слой «почти в реальном времени»).

Каждый запуск берёт текущий UTC-день и догружает все уже закрытые 10-минутные слоты,
которых ещё нет в meta.load_log со статусом success. Поэтому:
* пропущенный запуск (Airflow был выключен) догоняется следующим запуском;
* файл, который выложили с задержкой, подхватится на следующем тике;
* историю прошлых дней грузит s3_daily (catchup), здесь catchup не нужен.
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import CronTriggerTimetable, dag, task

from common import s3_stage
from common.clickhouse import get_client


@dag(
    dag_id="s3_transactions_10min",
    schedule=CronTriggerTimetable("*/10 * * * *", timezone="UTC"),
    start_date=pendulum.datetime(2026, 11, 11, tz="UTC"),
    end_date=pendulum.datetime(2026, 12, 16, 1, 0, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=30),
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["s3", "stg", "10min"],
)
def s3_transactions_10min():
    @task
    def ensure_schema():
        s3_stage.ensure_schema(get_client())

    @task
    def load_closed_slots(**context) -> dict:
        now = context.get("logical_date") or context["dag_run"].run_after
        day = (now - timedelta(minutes=10)).date()
        if not (s3_stage.DATA_START <= day <= s3_stage.DATA_END):
            return {"skipped": f"{day} вне диапазона данных"}

        client = get_client()
        keys = [s3_stage.transactions_key(day, s) for s in s3_stage.closed_slots(day, now)]
        done = s3_stage.successfully_loaded(client, "transactions", keys)
        pending = [k for k in keys if k not in done]
        result = s3_stage.load_files(client, "transactions", pending, context["run_id"]).summary()
        result.update(day=day.isoformat(), slots_closed=len(keys), already_loaded=len(done))
        return result

    ensure_schema() >> load_closed_slots()


s3_transactions_10min()
