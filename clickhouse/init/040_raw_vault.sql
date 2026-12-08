-- Raw vault (Data Vault 2.0, "лёгкий" вариант): хабы, линки, сателлиты БЕЗ бизнес-правил.
--
--   hub_user          user_uuid            <- stg.users, stg.test_users, stg.transactions
--   hub_transaction   составной ключ       <- stg.transactions (S3 + Kafka склеиваются по transaction_hk)
--   hub_promo_code    promo_code_id        <- stg.promo_codes, stg.transactions
--   hub_cancellation  cancellation_bk      <- stg.cancellations
--   link_transaction_user, link_transaction_promo_code
--   sat_transaction, sat_transaction_source (record tracking: из каких источников пришла транзакция)
--   sat_user, sat_user_test_list, sat_promo_code, sat_cancellation
--   ref_exchange_rate (reference-таблица курсов: у курса нет бизнес-сущности, только история)
--
-- Связь «отмена -> транзакция» здесь НЕ строится: original_transaction_id не уникален,
-- выбор транзакции это бизнес-правило, оно в business_vault.link_cancellation_transaction.
--
-- Загрузка (clickhouse/vault/raw_vault/*.sql, DAG vault_build): только INSERT, инкрементально
-- по окну stg.load_dts, каждая вставка с анти-джойном к целевой таблице, поэтому повтор не создаёт дублей.
-- ReplacingMergeTree по ключу таблицы - страховка на случай двух параллельных загрузок.
-- load_dts в vault = время, когда запись впервые появилась в стейджинге (min по источникам).
-- event_date в таблицах транзакций - день created_at; нужен только чтобы анти-джойн шёл по одному дню.

-- ---------------------------------------------------------------- хабы
CREATE TABLE IF NOT EXISTS raw_vault.hub_user
(
    user_hk         String,
    user_uuid       String,
    load_dts        DateTime64(3, 'UTC'),
    record_source   LowCardinality(String)
)
ENGINE = ReplacingMergeTree
ORDER BY user_hk;

CREATE TABLE IF NOT EXISTS raw_vault.hub_transaction
(
    transaction_hk  String,
    transaction_bk  String,                 -- id|created_at|user_uuid|amount|currency|type
    transaction_id  Nullable(Int64),        -- НЕ уникален, поэтому не ключ
    created_at      DateTime('UTC'),
    event_date      Date,
    load_dts        DateTime64(3, 'UTC'),
    record_source   LowCardinality(String)
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, transaction_hk);

CREATE TABLE IF NOT EXISTS raw_vault.hub_promo_code
(
    promo_code_hk   String,
    promo_code_id   Int64,
    load_dts        DateTime64(3, 'UTC'),
    record_source   LowCardinality(String)
)
ENGINE = ReplacingMergeTree
ORDER BY promo_code_hk;

CREATE TABLE IF NOT EXISTS raw_vault.hub_cancellation
(
    cancellation_hk String,
    cancellation_bk String,                 -- cancellation_id|original_transaction_id|cancelled_at
    cancellation_id Nullable(Int64),
    load_dts        DateTime64(3, 'UTC'),
    record_source   LowCardinality(String)
)
ENGINE = ReplacingMergeTree
ORDER BY cancellation_hk;

-- ---------------------------------------------------------------- линки
CREATE TABLE IF NOT EXISTS raw_vault.link_transaction_user
(
    link_hk         String,                 -- MD5(transaction_hk|user_hk)
    transaction_hk  String,
    user_hk         String,
    event_date      Date,
    load_dts        DateTime64(3, 'UTC'),
    record_source   LowCardinality(String)
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, link_hk);

CREATE TABLE IF NOT EXISTS raw_vault.link_transaction_promo_code
(
    link_hk         String,                 -- MD5(transaction_hk|promo_code_hk)
    transaction_hk  String,
    promo_code_hk   String,
    event_date      Date,
    load_dts        DateTime64(3, 'UTC'),
    record_source   LowCardinality(String)
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, link_hk);

-- ---------------------------------------------------------------- сателлиты
-- Новая строка сателлита пишется, только если такой пары (hk, hash_diff) ещё нет.
CREATE TABLE IF NOT EXISTS raw_vault.sat_transaction
(
    transaction_hk   String,
    hash_diff        String,
    event_date       Date,
    load_dts         DateTime64(3, 'UTC'),
    record_source    LowCardinality(String),
    user_id          Nullable(Int64),       -- как пришло: может быть пустым или не из справочника
    user_uuid        String,
    amount           Nullable(Decimal(18, 4)),
    currency         LowCardinality(String),
    transaction_type LowCardinality(String),
    promo_code_id    Nullable(Int64),
    status           LowCardinality(String),
    created_at       DateTime('UTC')
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, transaction_hk, hash_diff);

-- Record tracking satellite: по строке на (транзакция, источник). Показывает, что одно событие
-- пришло и из S3, и из Kafka, и с какой задержкой (first_load_dts по каждому источнику).
CREATE TABLE IF NOT EXISTS raw_vault.sat_transaction_source
(
    transaction_hk   String,
    record_source    LowCardinality(String),  -- 's3' | 'kafka'
    event_date       Date,
    first_load_dts   DateTime64(3, 'UTC'),
    object_key       String                   -- S3-файл или топик/партиция, где событие встретилось первым
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, transaction_hk, record_source);

CREATE TABLE IF NOT EXISTS raw_vault.sat_user
(
    user_hk          String,
    hash_diff        String,
    load_dts         DateTime64(3, 'UTC'),
    record_source    LowCardinality(String),
    user_id          Nullable(Int64),
    is_test_user     Nullable(UInt8)
)
ENGINE = ReplacingMergeTree
ORDER BY (user_hk, hash_diff);

-- Членство в списке reference/test_users.jsonl (отдельный источник, поэтому отдельный сателлит).
CREATE TABLE IF NOT EXISTS raw_vault.sat_user_test_list
(
    user_hk          String,
    load_dts         DateTime64(3, 'UTC'),
    record_source    LowCardinality(String)
)
ENGINE = ReplacingMergeTree
ORDER BY user_hk;

CREATE TABLE IF NOT EXISTS raw_vault.sat_promo_code
(
    promo_code_hk    String,
    hash_diff        String,
    load_dts         DateTime64(3, 'UTC'),
    record_source    LowCardinality(String),
    code             String,
    max_uses         Nullable(Int64),
    expiry_date      Nullable(Date),
    expiry_date_raw  String
)
ENGINE = ReplacingMergeTree
ORDER BY (promo_code_hk, hash_diff);

CREATE TABLE IF NOT EXISTS raw_vault.sat_cancellation
(
    cancellation_hk          String,
    hash_diff                String,
    load_dts                 DateTime64(3, 'UTC'),
    record_source            LowCardinality(String),
    original_transaction_id  Nullable(Int64),
    reason                   LowCardinality(String),
    cancelled_at             Nullable(DateTime('UTC')),
    cancelled_at_raw         String,
    refund_amount            Nullable(Decimal(18, 4))
)
ENGINE = ReplacingMergeTree
ORDER BY (cancellation_hk, hash_diff);

-- ---------------------------------------------------------------- reference: курсы
CREATE TABLE IF NOT EXISTS raw_vault.ref_exchange_rate
(
    rate_update_hk   String,                -- MD5(update_id|timestamp)
    update_id        Nullable(Int64),
    rate_ts          DateTime('UTC'),
    rate_tgrk_punk   Nullable(Decimal(18, 8)),
    rate_tgrk_rub    Nullable(Decimal(18, 8)),
    file_date        Nullable(Date),
    load_dts         DateTime64(3, 'UTC'),
    record_source    LowCardinality(String)
)
ENGINE = ReplacingMergeTree
ORDER BY rate_update_hk;

-- ---------------------------------------------------------------- служебное
-- До какого stg.load_dts raw vault уже загружен. Следующий запуск берёт окно
-- (loaded_until - перекрытие, now]; перекрытие безопасно благодаря анти-джойнам.
CREATE TABLE IF NOT EXISTS meta.vault_runs
(
    layer         LowCardinality(String),   -- 'raw_vault' | 'business_vault' | 'marts'
    dag_run_id    String,
    loaded_from   DateTime64(3, 'UTC'),
    loaded_until  DateTime64(3, 'UTC'),
    stats         String,                   -- JSON: сколько строк добавлено по таблицам
    finished_at   DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (layer, finished_at);
