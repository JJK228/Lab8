"""Data Vault: stg -> raw_vault (инкрементально) -> business_vault (полный пересчёт).

Расписание: каждые 10 минут со сдвигом на 5 минут (00:05, 00:15, ...), то есть между тиками
s3_transactions_10min. Окно загрузки считается по stg.load_dts, поэтому DAG подбирает всё,
что появилось в стейджинге с прошлого запуска: файлы S3 (10-минутные, дневной catchup, справочники)
и поток Kafka. Пропущенный запуск догоняется следующим, catchup не нужен.

Параметры ручного запуска:
* full_reload=true - очистить raw_vault и загрузить его заново из всего стейджинга
  (например, после изменения правил загрузки). business_vault пересчитывается всегда целиком.
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import CronTriggerTimetable, Param, dag, task

from common import assets, s3_stage, vault
from common.clickhouse import get_client


@dag(
    dag_id="vault_build",
    schedule=CronTriggerTimetable("5-59/10 * * * *", timezone="UTC"),
    start_date=pendulum.datetime(2026, 11, 11, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    params={"full_reload": Param(False, type="boolean",
                                 description="Очистить raw_vault и загрузить заново из всего stg")},
    tags=["vault", "raw_vault", "business_vault"],
)
def vault_build():
    @task
    def ensure_schema():
        s3_stage.ensure_schema(get_client())

    @task
    def load_raw_vault(**context) -> dict:
        client = get_client()
        full = bool((context["params"] or {}).get("full_reload"))
        if full:
            vault.truncate_raw_vault(client)
        from_dts, to_dts = vault.raw_window(client, full=full)
        return vault.load_raw_vault(client, from_dts, to_dts, context["run_id"])

    # outlets: после успешного пересчёта Airflow отмечает Asset обновлённым, это запускает marts_build
    @task(outlets=[assets.BUSINESS_VAULT])
    def rebuild_business_vault(**context) -> dict:
        return vault.rebuild_business_vault(get_client(), context["run_id"])

    ensure_schema() >> load_raw_vault() >> rebuild_business_vault()


vault_build()
