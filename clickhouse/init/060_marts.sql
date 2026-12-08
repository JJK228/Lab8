-- Витрины (marts): агрегаты под дашборд Superset. Читаются только отсюда, дашборд не ходит в vault.
--
-- Как обновляются: DAG marts_build запускается сразу после каждого успешного vault_build
-- (Airflow Asset business_vault) и ПОЛНОСТЬЮ пересчитывает каждую таблицу ниже:
-- SELECT -> <таблица>__new -> EXCHANGE TABLES (как business vault). Повторный запуск даёт тот же результат.
-- Запросы пересчёта: clickhouse/marts/NN_<таблица>.sql. Решения (что такое покупка, выручка и т.д.): docs/marts.md.
--
-- Общие измерения для фильтров дашборда, одинаково названы во всех витринах:
--   event_date    - день события в UTC
--   currency      - валюта транзакции (TGRK, PUNK, RUB)
--   user_segment  - 'real' | 'test' (тестовый пользователь по business_vault) | 'unknown' (только у отмен без транзакции)

-- ---------------------------------------------------------------- куб транзакций по часам
-- Основа графиков «транзакции по часам», «покупки по часам», доли отмен, тестовые vs реальные.
CREATE TABLE IF NOT EXISTS marts.tx_hourly
(
    event_hour        DateTime('UTC'),
    event_date        Date,
    hour_of_day       UInt8,
    weekday           UInt8,                    -- 1 = понедельник ... 7 = воскресенье
    day_type          LowCardinality(String),   -- 'будни' | 'выходные'
    currency          LowCardinality(String),
    transaction_type  LowCardinality(String),
    status            LowCardinality(String),
    user_segment      LowCardinality(String),
    is_purchase       UInt8,                    -- покупка: purchase + completed (см. docs/marts.md)
    is_cancelled      UInt8,
    amount_sign       LowCardinality(String),
    is_clean          UInt8,                    -- нет флагов качества (флаг test_user не считается проблемой)
    tx_count          UInt64,
    amount_tgrk       Decimal(38, 6),           -- сумма amount_tgrk как есть (со знаком)
)
ENGINE = MergeTree
ORDER BY (event_hour, currency, transaction_type, status, user_segment);

-- ---------------------------------------------------------------- выручка по дням
CREATE TABLE IF NOT EXISTS marts.revenue_daily
(
    event_date            Date,
    currency              LowCardinality(String),
    user_segment          LowCardinality(String),
    purchases             UInt64,           -- все покупки (purchase + completed)
    revenue_purchases     UInt64,           -- покупки, которые идут в выручку: amount > 0 и не отменены
    gross_amount          Decimal(38, 4),   -- сумма положительных покупок в исходной валюте
    gross_tgrk            Decimal(38, 6),   -- то же в TGRK
    cancelled_purchases   UInt64,
    cancelled_tgrk        Decimal(38, 6),   -- положительные покупки, которые потом отменили
    revenue_tgrk          Decimal(38, 6),   -- ВЫРУЧКА = gross_tgrk - cancelled_tgrk
    negative_purchases    UInt64,           -- покупки с amount < 0: в выручку не идут, показываются отдельно
    negative_tgrk         Decimal(38, 6),
    zero_purchases        UInt64,
    refunds               UInt64,           -- транзакции refund + completed (отдельный денежный поток)
    refunds_tgrk          Decimal(38, 6),   -- сумма |amount_tgrk| возвратов
    fallback_rate_purchases UInt64          -- покупки, сконвертированные по первому известному курсу (до первого обновления)
)
ENGINE = MergeTree
ORDER BY (event_date, currency, user_segment);

-- ---------------------------------------------------------------- промокоды по дням
CREATE TABLE IF NOT EXISTS marts.promo_usage_daily
(
    event_date        Date,
    promo_code_id     Int64,
    promo_code        String,                   -- 'CODE (#id)', для подписей на графиках
    max_uses          Nullable(Int64),
    expiry_date       Nullable(Date),
    currency          LowCardinality(String),
    user_segment      LowCardinality(String),
    uses              UInt64,                   -- использование = любая транзакция с этим промокодом
    completed_uses    UInt64,
    purchases         UInt64,
    expired_uses      UInt64,                   -- применён после expiry_date
    over_limit_uses   UInt64,                   -- номер использования больше max_uses
    revenue_tgrk      Decimal(38, 6)            -- выручка по правилу revenue_daily
)
ENGINE = MergeTree
ORDER BY (event_date, promo_code_id, currency, user_segment);

-- Сводка по промокоду за весь период (без фильтра по датам): использование против лимита, статус.
CREATE TABLE IF NOT EXISTS marts.promo_code_summary
(
    promo_code_id     Int64,
    promo_code        String,
    in_reference      UInt8,
    max_uses          Nullable(Int64),
    expiry_date       Nullable(Date),
    uses              UInt64,
    real_uses         UInt64,
    usage_pct         Nullable(Float64),        -- uses / max_uses * 100
    expired_uses      UInt64,
    expired_uses_pct  Float64,
    over_limit_uses   UInt64,
    purchases         UInt64,
    revenue_tgrk      Decimal(38, 6),
    first_use         Nullable(DateTime('UTC')),
    last_use          Nullable(DateTime('UTC')),
    promo_state       LowCardinality(String)    -- 'истёк' | 'лимит исчерпан' | 'действует' | 'нет в справочнике', на конец данных
)
ENGINE = MergeTree
ORDER BY promo_code_id;

-- ---------------------------------------------------------------- отмены по дням
CREATE TABLE IF NOT EXISTS marts.cancellations_daily
(
    event_date            Date,                    -- день ОТМЕНЫ (UTC)
    tx_date               Nullable(Date),          -- день отменённой транзакции
    reason                LowCardinality(String),
    currency              LowCardinality(String),
    user_segment          LowCardinality(String),  -- 'unknown' = транзакцию не нашли
    transaction_type      LowCardinality(String),
    match_rule            LowCardinality(String),
    is_matched            UInt8,
    is_late_arrival       UInt8,                   -- отмена пришла в следующий (или более поздний) день
    arrival               LowCardinality(String),  -- то же текстом, для подписей
    time_to_cancel        LowCardinality(String),  -- корзина времени до отмены ('1. до 10 мин' ...), номер для сортировки
    cancellations         UInt64,
    refund_amount         Decimal(38, 4),
    cancelled_tgrk        Decimal(38, 6),          -- сумма отменённых транзакций в TGRK
    minutes_to_cancel_sum Int64,
    minutes_to_cancel_cnt UInt64
)
ENGINE = MergeTree
ORDER BY (event_date, reason, currency, user_segment);

-- ---------------------------------------------------------------- качество данных
-- Длинный формат: строка = (день, флаг). Одна транзакция с тремя флагами попадёт в три строки.
-- 'clean' = транзакция без единого флага.
CREATE TABLE IF NOT EXISTS marts.data_quality_daily
(
    event_date    Date,
    currency      LowCardinality(String),
    user_segment  LowCardinality(String),
    quality_flag  LowCardinality(String),
    tx_count      UInt64
)
ENGINE = MergeTree
ORDER BY (event_date, quality_flag, currency, user_segment);

-- Сверка лямбда-архитектуры: кто доставил транзакцию, S3, Kafka или оба, и на сколько Kafka быстрее.
CREATE TABLE IF NOT EXISTS marts.source_reconciliation_daily
(
    event_date      Date,
    currency        LowCardinality(String),
    user_segment    LowCardinality(String),
    delivered_by    LowCardinality(String),  -- 's3 + kafka' | 'только s3' | 'только kafka'
    tx_count        UInt64,
    lag_sec_sum     Int64,                   -- сумма kafka_to_s3_lag_sec (для среднего)
    lag_sec_cnt     UInt64
)
ENGINE = MergeTree
ORDER BY (event_date, delivered_by, currency, user_segment);

-- Строки, отброшенные в стейджинге (не JSON, нет ключевых полей).
CREATE TABLE IF NOT EXISTS marts.stage_rejects
(
    entity         LowCardinality(String),
    record_source  LowCardinality(String),
    reject_reason  LowCardinality(String),
    rows           UInt64
)
ENGINE = MergeTree
ORDER BY (entity, record_source, reject_reason);

-- ---------------------------------------------------------------- пользователи: новые vs вернувшиеся
-- Новый = первая транзакция пользователя за всю историю пришлась на этот день.
CREATE TABLE IF NOT EXISTS marts.user_activity_daily
(
    event_date       Date,
    user_segment     LowCardinality(String),
    active_users     UInt64,
    new_users        UInt64,
    returning_users  UInt64,
    tx_count         UInt64,
    new_users_tx     UInt64
)
ENGINE = MergeTree
ORDER BY (event_date, user_segment);

-- ---------------------------------------------------------------- real-time из Kafka
-- Обычный VIEW поверх журнала Kafka: считает на лету при каждом обновлении дашборда,
-- поэтому не ждёт ни Airflow, ни 10-минутных файлов. Время = момент записи сообщения в Kafka (kafka_ts).
CREATE VIEW IF NOT EXISTS marts.v_kafka_minutely AS
SELECT
    toStartOfMinute(ifNull(kafka_ts, load_dts)) AS minute,
    if(source_type = '', 'unknown', source_type) AS source_type,
    count() AS events,
    countIf(is_valid_json = 0) AS invalid_events,
    max(load_dts) AS last_load_dts
FROM stg.kafka_events
WHERE ifNull(kafka_ts, load_dts) >= now() - INTERVAL 24 HOUR
GROUP BY minute, source_type;

-- Транзакции из Kafka за последние 24 часа. Время = момент загрузки в ClickHouse (отстаёт от Kafka на секунды).
CREATE VIEW IF NOT EXISTS marts.v_kafka_transactions_recent AS
SELECT
    toStartOfMinute(load_dts) AS minute,
    currency,
    transaction_type,
    status,
    count() AS transactions,
    sum(amount) AS amount
FROM stg.transactions
WHERE record_source = 'kafka' AND load_dts >= now() - INTERVAL 24 HOUR
GROUP BY minute, currency, transaction_type, status;
