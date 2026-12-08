ARG AIRFLOW_IMAGE=apache/airflow:3.4.0-python3.12
FROM ${AIRFLOW_IMAGE}

# Зависимости ставим в образ, а не через _PIP_ADDITIONAL_REQUIREMENTS:
# так контейнеры стартуют быстро и одинаково на любой машине.
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt
