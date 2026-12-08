"""Конфиг Superset для лабы 8. Все секреты и адреса приходят из переменных окружения (.env)."""
import os
from urllib.parse import quote


def _env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Переменная окружения {name} не задана (см. .env.example)")
    return value


SECRET_KEY = _env("SUPERSET_SECRET_KEY")

# Метабаза Superset (дашборды, графики, пользователи) - отдельная БД в том же Postgres, что и у Airflow.
SQLALCHEMY_DATABASE_URI = (
    f"postgresql+psycopg2://{quote(_env('SUPERSET_DB_USER'), safe='')}:{quote(_env('SUPERSET_DB_PASSWORD'), safe='')}"
    f"@{os.environ.get('SUPERSET_DB_HOST', 'postgres')}:5432/{os.environ.get('SUPERSET_DB_NAME', 'superset')}"
)

# Кэш данных графиков выключен: витрины маленькие, ClickHouse отвечает за миллисекунды,
# а real-time вкладка должна показывать свежие цифры при каждом обновлении.
DATA_CACHE_CONFIG = {"CACHE_TYPE": "NullCache"}
CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 300}
FILTER_STATE_CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 86400}
EXPLORE_FORM_DATA_CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 86400}

BABEL_DEFAULT_LOCALE = "ru"
LANGUAGES = {
    "ru": {"flag": "ru", "name": "Русский"},
    "en": {"flag": "us", "name": "English"},
}

# Всё время в данных и на дашборде - UTC (решение проекта).
DEFAULT_TIMEZONE = "UTC"

FEATURE_FLAGS = {
    "DASHBOARD_RBAC": False,
    "ENABLE_TEMPLATE_PROCESSING": True,
}

# Локальный стенд без HTTPS: иначе браузер теряет cookie сессии на http://localhost.
TALISMAN_ENABLED = False
SESSION_COOKIE_SECURE = False
WTF_CSRF_ENABLED = True

ROW_LIMIT = 50000
SUPERSET_WEBSERVER_TIMEOUT = 120
