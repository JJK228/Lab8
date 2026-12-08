"""Статические справочники из S3: users, test_users, promo_codes.

schedule="@once": грузятся один раз сразу после `docker compose up`.
Если справочники обновились, достаточно нажать Trigger: перезагрузка идемпотентна.
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import dag, task

from common import s3_stage
from common.clickhouse import get_client


@dag(
    dag_id="s3_reference",
    schedule="@once",
    start_date=pendulum.datetime(2026, 11, 11, tz="UTC"),
    catchup=False,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=2)},
    tags=["s3", "stg", "reference"],
)
def s3_reference():
    @task
    def ensure_schema():
        s3_stage.ensure_schema(get_client())

    @task
    def load_reference(entity: str, **context) -> dict:
        key = s3_stage.REFERENCE_KEYS[entity]
        return s3_stage.load_files(get_client(), entity, [key], context["run_id"]).summary()

    schema = ensure_schema()
    for entity in s3_stage.REFERENCE_KEYS:
        schema >> load_reference.override(task_id=f"load_{entity}")(entity)


s3_reference()
