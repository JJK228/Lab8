-- Журнал загрузок: какой файл/батч из какого источника когда загружен и сколько строк.
-- Нужен для идемпотентности DAG-ов (не грузить один и тот же S3-файл дважды) и для мониторинга.
CREATE TABLE IF NOT EXISTS meta.load_log
(
    source        LowCardinality(String),   -- 's3' | 'kafka'
    entity        LowCardinality(String),   -- 'transactions' | 'cancellations' | 'exchange_rates' | 'users' | ...
    object_key    String,                   -- путь файла в S3 или описание батча
    rows_loaded   UInt64,
    status        LowCardinality(String),   -- 'success' | 'failed'
    dag_run_id    String,
    loaded_at     DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(loaded_at)
ORDER BY (source, entity, object_key);

-- Текст ошибки / пояснение (например, почему файл помечен missing). Добавлено позже, поэтому ALTER.
ALTER TABLE meta.load_log ADD COLUMN IF NOT EXISTS message String DEFAULT '' AFTER status;

-- Применённые миграции из clickhouse/migrations/ (каждая выполняется один раз, см. dags/common/s3_stage.py).
CREATE TABLE IF NOT EXISTS meta.schema_migrations
(
    name        String,
    applied_at  DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(applied_at)
ORDER BY name;
