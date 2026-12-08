-- Заготовка стейджинга: каждая строка JSONL сохраняется целиком в payload.
-- Парсинг полей и обработка грязных данных - на следующем шаге (stg -> raw_vault),
-- поэтому кривая запись никогда не роняет загрузку.
CREATE TABLE IF NOT EXISTS stg.raw_events
(
    record_source LowCardinality(String),   -- 's3' | 'kafka'
    entity        LowCardinality(String),   -- 'transaction' | 'cancellation' | 'exchange_rate' | 'user' | 'test_user' | 'promo_code'
    object_key    String,                   -- S3-путь файла или 'topic/partition/offset' для Kafka
    payload       String,                   -- исходная JSON-строка без изменений
    load_dts      DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(load_dts)
ORDER BY (entity, record_source, load_dts);
