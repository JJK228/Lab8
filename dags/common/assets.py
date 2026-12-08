"""Airflow Assets: по ним DAG-и запускают друг друга (data-aware scheduling) вместо расписания «на глаз»."""
from __future__ import annotations

from airflow.sdk import Asset

# Обновляется задачей vault_build.rebuild_business_vault, слушает marts_build.
BUSINESS_VAULT = Asset("clickhouse://clickhouse:8123/business_vault", group="clickhouse")
# Обновляется marts_build, дашборд Superset читает эти таблицы.
MARTS = Asset("clickhouse://clickhouse:8123/marts", group="clickhouse")
