-- Стрим-слой: Kafka -> ClickHouse без Airflow.
--
-- Схема:
--   Kafka топик lab08_transactions
--     -> stg.kafka_queue          (ENGINE = Kafka, потребитель, сам ничего не хранит)
--     -> mv_kafka_queue_to_events -> stg.kafka_events  (журнал ВСЕХ сообщений как есть + topic/partition/offset)
--          -> mv_kafka_transactions  -> stg.transactions   (_source = 'transaction')
--          -> mv_kafka_cancellations -> stg.cancellations  (_source = 'cancellation')
--          -> mv_kafka_exchange_rates -> stg.exchange_rates (_source = 'exchange_rate')
--
-- В stg.* Kafka пишет ровно так же, как S3-загрузчик: только технические поля + payload,
-- всё остальное (типизированные поля, хеш-ключи Data Vault) считают те же DEFAULT-выражения.
-- Поэтому одно и то же событие из S3 и из Kafka получает одинаковый transaction_hk
-- и склеивается в хабе, а не считается дважды.
--
-- Технический ключ строки: record_source = 'kafka', object_key = 'топик/партиция', row_num = offset.
-- Kafka engine даёт at-least-once: после сбоя пачка может прийти повторно, но с теми же offset,
-- поэтому ReplacingMergeTree её схлопнет (читать с FINAL), как и перезагрузку S3-файла.
--
-- Параметры подключения: макросы из clickhouse/config/kafka.xml (значения берутся из .env).
-- Брокер недоступен = таблица всё равно создаётся, ClickHouse просто переподключается в фоне.
-- Диагностика: SELECT * FROM system.kafka_consumers FORMAT Vertical

-- ---------------------------------------------------------------- потребитель
CREATE TABLE IF NOT EXISTS stg.kafka_queue
(
    message String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = '{lab8_kafka_brokers}',
    kafka_topic_list = '{lab8_kafka_topic}',
    kafka_group_name = '{lab8_kafka_group}',
    kafka_client_id = '{lab8_kafka_group}',
    -- сообщение целиком одной строкой: не-JSON не ломает поток, разбор дальше в SQL
    kafka_format = 'RawBLOB',
    kafka_num_consumers = 1,
    -- сбрасывать пачку в таблицы не реже раза в 5 секунд
    kafka_flush_interval_ms = 5000,
    kafka_max_block_size = 10000;

-- ---------------------------------------------------------------- журнал сообщений
-- Нужен для: отладки формата, событий с неизвестным _source, real-time счётчика (kafka_ts),
-- сверки "сколько пришло из Kafka" против S3.
CREATE TABLE IF NOT EXISTS stg.kafka_events
(
    topic            LowCardinality(String),
    partition        UInt32,
    offset           UInt64,
    kafka_ts         Nullable(DateTime64(3, 'UTC')),   -- время записи сообщения в Kafka
    message          String,                           -- сообщение без изменений
    load_dts         DateTime64(3, 'UTC') DEFAULT now64(3),

    is_valid_json    UInt8 DEFAULT isValidJSON(message),
    source_type      LowCardinality(String) DEFAULT lower(trim(JSONExtractString(message, '_source'))),
    -- Если событие окажется обёрнуто ({"_source": ..., "data": {...}}), достаём вложенный объект,
    -- иначе берём сообщение целиком. В stg.* уходит именно payload.
    payload          String DEFAULT multiIf(
                         JSONType(message, 'data') = 'Object', JSONExtractRaw(message, 'data'),
                         JSONType(message, 'payload') = 'Object', JSONExtractRaw(message, 'payload'),
                         message),
    event_date       Date DEFAULT toDate(ifNull(kafka_ts, load_dts))
)
ENGINE = ReplacingMergeTree(load_dts)
PARTITION BY toYYYYMM(event_date)
ORDER BY (topic, partition, offset);

CREATE MATERIALIZED VIEW IF NOT EXISTS stg.mv_kafka_queue_to_events
TO stg.kafka_events (topic String, partition UInt32, offset UInt64, kafka_ts Nullable(DateTime64(3, 'UTC')), message String)
AS SELECT
    _topic        AS topic,
    _partition    AS partition,
    _offset       AS offset,
    _timestamp_ms AS kafka_ts,
    message
FROM stg.kafka_queue;

-- ---------------------------------------------------------------- разводка по сущностям
CREATE MATERIALIZED VIEW IF NOT EXISTS stg.mv_kafka_transactions
TO stg.transactions (record_source String, object_key String, row_num UInt64, payload String, dag_run_id String)
AS SELECT
    'kafka'                                   AS record_source,
    concat(topic, '/', toString(partition))   AS object_key,
    offset                                    AS row_num,
    payload,
    'kafka_stream'                            AS dag_run_id
FROM stg.kafka_events
WHERE source_type = 'transaction';

CREATE MATERIALIZED VIEW IF NOT EXISTS stg.mv_kafka_cancellations
TO stg.cancellations (record_source String, object_key String, row_num UInt64, payload String, dag_run_id String)
AS SELECT
    'kafka'                                   AS record_source,
    concat(topic, '/', toString(partition))   AS object_key,
    offset                                    AS row_num,
    payload,
    'kafka_stream'                            AS dag_run_id
FROM stg.kafka_events
WHERE source_type = 'cancellation';

CREATE MATERIALIZED VIEW IF NOT EXISTS stg.mv_kafka_exchange_rates
TO stg.exchange_rates (record_source String, object_key String, row_num UInt64, payload String, dag_run_id String)
AS SELECT
    'kafka'                                   AS record_source,
    concat(topic, '/', toString(partition))   AS object_key,
    offset                                    AS row_num,
    payload,
    'kafka_stream'                            AS dag_run_id
FROM stg.kafka_events
WHERE source_type IN ('exchange_rate', 'exchange_rates');
