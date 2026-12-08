"""Создаёт базу метаданных Superset в общем Postgres, если её ещё нет.

Init-скрипты Postgres выполняются только на пустом volume, а у уже работающего стека
volume есть. Поэтому базу создаём сами при каждом старте Superset (идемпотентно).
"""
import os
import time

import psycopg2
from psycopg2 import sql

DB_NAME = os.environ.get("SUPERSET_DB_NAME", "superset")
HOST = os.environ.get("SUPERSET_DB_HOST", "postgres")
USER = os.environ["SUPERSET_DB_USER"]
PASSWORD = os.environ["SUPERSET_DB_PASSWORD"]
# Подключаемся к служебной базе postgres тем же пользователем (он владелец кластера в docker-образе).
MAINTENANCE_DB = os.environ.get("SUPERSET_DB_MAINTENANCE", "postgres")

for attempt in range(30):
    try:
        conn = psycopg2.connect(host=HOST, dbname=MAINTENANCE_DB, user=USER, password=PASSWORD, connect_timeout=5)
        break
    except psycopg2.OperationalError as exc:
        print(f"Postgres ещё не готов ({exc}), жду...")
        time.sleep(2)
else:
    raise SystemExit("Postgres недоступен")

conn.autocommit = True
with conn.cursor() as cur:
    cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (DB_NAME,))
    if cur.fetchone():
        print(f"База {DB_NAME} уже есть")
    else:
        cur.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(DB_NAME)))
        print(f"База {DB_NAME} создана")
conn.close()
