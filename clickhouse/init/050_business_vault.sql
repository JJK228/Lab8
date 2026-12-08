-- Business vault: бизнес-правила поверх raw vault. Здесь решается, что делать с грязью в данных,
-- витрины и дашборд читают только этот слой.
--
-- Все таблицы ниже ПОЛНОСТЬЮ пересчитываются DAG-ом vault_build после каждой загрузки raw vault
-- (новая таблица -> EXCHANGE TABLES, читатели не видят полупустых данных). Запросы пересчёта:
-- clickhouse/vault/business_vault/NN_<таблица>.sql. Полный пересчёт выбран сознательно:
--   * поздние отмены и курсы меняют флаги уже загруженных транзакций, частичный пересчёт сложнее и хрупче;
--   * правило можно поменять в одном SQL-файле, и на следующем запуске оно применится ко всей истории;
--   * весь месяц (~6M транзакций) пересчитывается за десятки секунд.
-- Решения по каждому правилу: docs/data_vault.md.

-- ---------------------------------------------------------------- пользователи
CREATE TABLE IF NOT EXISTS business_vault.user
(
    user_hk         String,
    user_uuid       String,
    user_id         Nullable(Int64),         -- из справочника users
    in_reference    UInt8,                   -- есть в reference/users.jsonl
    in_test_list    UInt8,                   -- есть в reference/test_users.jsonl
    is_test_flag    Nullable(UInt8),         -- поле is_test_user из users.jsonl
    is_test_user    UInt8                    -- итог: флаг в users ИЛИ есть в списке test_users
)
ENGINE = MergeTree
ORDER BY user_hk;

-- ---------------------------------------------------------------- промокоды
CREATE TABLE IF NOT EXISTS business_vault.promo_code
(
    promo_code_hk   String,
    promo_code_id   Int64,
    code            String,
    max_uses        Nullable(Int64),
    expiry_date     Nullable(Date),          -- промокод действует ПО этот день включительно (UTC)
    in_reference    UInt8                    -- 0 = код встречается только в транзакциях
)
ENGINE = MergeTree
ORDER BY promo_code_id;

-- ---------------------------------------------------------------- курсы
-- Длинный формат: одна строка = одна валюта в одном обновлении курса.
-- units_per_tgrk = сколько единиц валюты стоит 1 TGRK (rate_tgrk_punk / rate_tgrk_rub из файла).
-- Перевод в базовую валюту: amount_tgrk = amount / units_per_tgrk. TGRK сюда не входит, его курс = 1.
CREATE TABLE IF NOT EXISTS business_vault.exchange_rate
(
    currency        LowCardinality(String),
    rate_ts         DateTime('UTC'),
    valid_to        Nullable(DateTime('UTC')),   -- время следующего обновления этой валюты (NULL = действует сейчас)
    units_per_tgrk  Decimal(18, 8),
    update_id       Nullable(Int64),
    rate_update_hk  String
)
ENGINE = MergeTree
ORDER BY (currency, rate_ts);

-- ---------------------------------------------------------------- отмена -> транзакция
-- Business-линк: какую транзакцию отменяет отмена. original_transaction_id не уникален,
-- поэтому выбирается одна транзакция по правилу (см. match_rule и docs/data_vault.md).
CREATE TABLE IF NOT EXISTS business_vault.link_cancellation_transaction
(
    cancellation_hk   String,
    transaction_hk    String,                -- '' = не нашли подходящую транзакцию
    match_rule        LowCardinality(String),
    candidates        UInt32,                -- сколько транзакций с таким transaction_id есть вообще
    valid_candidates  UInt32                 -- из них созданы не позже отмены
)
ENGINE = MergeTree
ORDER BY cancellation_hk;

-- ---------------------------------------------------------------- отмены (широкая таблица)
CREATE TABLE IF NOT EXISTS business_vault.cancellation
(
    cancellation_hk          String,
    cancellation_id          Nullable(Int64),
    original_transaction_id  Nullable(Int64),
    reason                   LowCardinality(String),
    cancelled_at             Nullable(DateTime('UTC')),
    cancel_date              Nullable(Date),
    refund_amount            Nullable(Decimal(18, 4)),
    transaction_hk           String,
    match_rule               LowCardinality(String),
    is_matched               UInt8,
    tx_created_at            Nullable(DateTime('UTC')),
    tx_amount                Nullable(Decimal(18, 4)),
    tx_currency              LowCardinality(String),
    minutes_to_cancel        Nullable(Int64),
    is_late_arrival          UInt8,          -- отмена в другой (более поздний) UTC-день, чем транзакция
    refund_matches_amount    UInt8,
    record_source            LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY cancellation_hk;

-- ---------------------------------------------------------------- вспомогательные для транзакций
-- Глобальные подсчёты, которые нельзя сделать внутри одного дня: таблица транзакций строится по дням.
-- transaction_id, которые встречаются у нескольких РАЗНЫХ транзакций (разный transaction_hk).
CREATE TABLE IF NOT EXISTS business_vault.transaction_id_dup
(
    transaction_id  Int64,
    tx_count        UInt32
)
ENGINE = MergeTree
ORDER BY transaction_id;

-- Использования промокода по дням (все транзакции с promo_code_id, в любом статусе) и сколько было до этого дня.
-- Нужна для номера использования (promo_use_seq) и пригодится витрине «использование vs лимит».
CREATE TABLE IF NOT EXISTS business_vault.promo_code_daily_usage
(
    promo_code_id   Int64,
    event_date      Date,
    uses            UInt64,
    uses_before     UInt64                   -- накопленно до начала дня
)
ENGINE = MergeTree
ORDER BY (promo_code_id, event_date);

-- ---------------------------------------------------------------- транзакции (широкая таблица)
-- Одна строка = одна уникальная транзакция (S3 и Kafka уже склеены), со всеми флагами качества,
-- пользователем, промокодом, курсом на момент транзакции и отменой. Основа для витрин.
-- Строится по одному дню за запрос (память ограничена днём), глобальные счётчики берутся из таблиц выше.
CREATE TABLE IF NOT EXISTS business_vault.transaction
(
    transaction_hk      String,
    transaction_id      Nullable(Int64),
    created_at          DateTime('UTC'),
    event_date          Date,
    event_hour          DateTime('UTC'),

    transaction_type    LowCardinality(String),
    status              LowCardinality(String),
    is_purchase         UInt8,               -- transaction_type = 'purchase' AND status = 'completed'

    -- деньги
    amount              Nullable(Decimal(18, 4)),
    currency            LowCardinality(String),
    amount_sign         LowCardinality(String),  -- 'positive' | 'negative' | 'zero' | 'unknown'
    units_per_tgrk      Nullable(Decimal(18, 8)),
    rate_ts             Nullable(DateTime('UTC')),
    rate_rule           LowCardinality(String),  -- 'base' | 'last_known' | 'first_known' | 'no_rate'
    rate_age_hours      Nullable(Float64),
    amount_tgrk         Nullable(Decimal(38, 6)),

    -- пользователь
    user_hk             String,              -- '' = пользователя не определить
    user_id             Nullable(Int64),     -- как в транзакции
    user_uuid           String,
    user_status         LowCardinality(String),  -- 'known' | 'unknown' | 'missing'
    user_resolved_by    LowCardinality(String),  -- 'uuid' | 'user_id' | ''
    is_test_user        UInt8,

    -- промокод
    promo_code_id       Nullable(Int64),
    promo_code          String,
    promo_status        LowCardinality(String),  -- 'none' | 'valid' | 'expired' | 'unknown'
    promo_use_seq       UInt64,              -- номер использования промокода по времени (0 = без промокода)
    promo_max_uses      Nullable(Int64),
    promo_over_limit    UInt8,

    -- дубли transaction_id
    dup_id_count        UInt32,              -- сколько разных транзакций с этим transaction_id
    is_duplicate_id     UInt8,

    -- отмена
    is_cancelled        UInt8,
    cancellation_hk     String,
    cancelled_at        Nullable(DateTime('UTC')),
    cancel_reason       LowCardinality(String),
    refund_amount       Nullable(Decimal(18, 4)),
    cancellations_count UInt32,

    -- источники (лямбда: батч + стрим)
    in_s3               UInt8,
    in_kafka            UInt8,
    first_source        LowCardinality(String),
    kafka_to_s3_lag_sec Nullable(Int64),     -- на сколько S3 отстал от Kafka для этого события

    quality_flags       Array(LowCardinality(String))  -- все найденные проблемы строки, для дашборда качества
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, transaction_hk);

-- ---------------------------------------------------------------- отбракованное в стейджинге
-- Строки, которые не попали в raw vault: не JSON или без разбираемого времени (нет бизнес-ключа).
-- Обычный VIEW: считает на лету, хранить нечего.
CREATE VIEW IF NOT EXISTS business_vault.v_stage_rejects AS
SELECT 'transactions' AS entity, record_source, object_key, row_num, payload,
       multiIf(is_valid_json = 0, 'not_json', 'no_created_at') AS reject_reason, load_dts
FROM stg.transactions FINAL
WHERE is_valid_json = 0 OR created_at IS NULL
UNION ALL
SELECT 'cancellations', record_source, object_key, row_num, payload,
       multiIf(is_valid_json = 0, 'not_json', 'no_keys'), load_dts
FROM stg.cancellations FINAL
WHERE is_valid_json = 0 OR (cancellation_id IS NULL AND original_transaction_id IS NULL)
UNION ALL
SELECT 'exchange_rates', record_source, object_key, row_num, payload,
       multiIf(is_valid_json = 0, 'not_json', 'no_timestamp'), load_dts
FROM stg.exchange_rates FINAL
WHERE is_valid_json = 0 OR rate_ts IS NULL;
