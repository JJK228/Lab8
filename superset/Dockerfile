ARG SUPERSET_IMAGE=apache/superset:6.1.0
FROM ${SUPERSET_IMAGE}

USER root
# Драйвер ClickHouse (SQLAlchemy-диалект clickhousedb://) и драйвер Postgres для метабазы Superset.
# Ставим в образ, а не при старте: контейнер стартует быстро и одинаково на любой машине.
COPY requirements.txt /tmp/requirements.txt
RUN uv pip install --no-cache --python /app/.venv/bin/python -r /tmp/requirements.txt

COPY superset_config.py /app/pythonpath/superset_config.py
COPY bootstrap.sh /app/lab8/bootstrap.sh
COPY dashboard /app/lab8/dashboard
RUN chmod +x /app/lab8/bootstrap.sh

USER superset
ENV SUPERSET_CONFIG_PATH=/app/pythonpath/superset_config.py
CMD ["/app/lab8/bootstrap.sh"]
