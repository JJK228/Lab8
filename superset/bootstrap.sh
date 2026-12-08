#!/usr/bin/env bash
# Старт Superset без ручных действий: метабаза, админ, подключение к ClickHouse, датасеты и дашборд.
# Выполняется при каждом старте контейнера, все шаги идемпотентны.
set -euo pipefail

echo "[lab8] 1/5 метабаза Superset в Postgres"
python /app/lab8/dashboard/create_metadata_db.py

echo "[lab8] 2/5 миграции метабазы"
superset db upgrade

echo "[lab8] 3/5 админ из .env (пароль синхронизируется с .env при каждом старте)"
if ! superset fab list-users 2>/dev/null | grep -q "username:${SUPERSET_ADMIN_USER}\b"; then
  superset fab create-admin \
    --username "${SUPERSET_ADMIN_USER}" --password "${SUPERSET_ADMIN_PASSWORD}" \
    --firstname Admin --lastname Lab8 --email "${SUPERSET_ADMIN_USER}@lab8.local"
else
  superset fab reset-password --username "${SUPERSET_ADMIN_USER}" --password "${SUPERSET_ADMIN_PASSWORD}"
fi
superset init

echo "[lab8] 4/5 подключение к ClickHouse, датасеты, графики и дашборд из superset/dashboard/"
python /app/lab8/dashboard/import_bundle.py

echo "[lab8] 5/5 веб-сервер"
exec /usr/bin/run-server.sh
