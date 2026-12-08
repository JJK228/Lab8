-- Стейджинг (stg): по таблице на сущность источника.
--
-- Принцип: строка файла (или сообщение Kafka) сохраняется КАК ЕСТЬ в payload,
-- а типизированные поля вычисляются из payload выражениями DEFAULT при вставке.
-- Поэтому:
--   * загрузчик вставляет только технические поля + payload, ему не нужно знать схему;
--   * кривая строка (не JSON, строка вместо числа, пустой user_id) не роняет загрузку:
--     поле просто станет NULL / '' и is_valid_json покажет проблему;
--   * будущий Kafka-поток (Kafka engine + MV) пишет в те же таблицы тем же способом,
--     отличаясь только record_source = 'kafka' и object_key = 'топик/партиция', row_num = offset.
--
-- Идемпотентность: ReplacingMergeTree по ключу (record_source, object_key, row_num).
-- Повторная загрузка того же файла даёт те же ключи и схлопывается (читать с FINAL).
-- Ключ партиции считается из содержимого строки, поэтому дубли всегда в одной партиции.
--
-- Хеш-ключи Data Vault 2.0 (*_hk) = hex(MD5(нормализованный бизнес-ключ)).
-- transaction_id НЕ уникален (~5% дублей у разных транзакций), поэтому бизнес-ключ
-- транзакции составной. Один и тот же event из S3 и из Kafka даёт один и тот же transaction_hk,
-- так батч и стрим склеиваются в хабе, а не суммируются.

-- ---------------------------------------------------------------- транзакции
CREATE TABLE IF NOT EXISTS stg.transactions
(
    record_source    LowCardinality(String),        -- 's3' | 'kafka'
    object_key       String,                        -- S3-ключ файла | 'topic/partition'
    row_num          UInt64,                        -- номер строки в файле | offset
    payload          String,                        -- исходная строка без изменений
    dag_run_id       String DEFAULT '',
    load_dts         DateTime64(3, 'UTC') DEFAULT now64(3),

    is_valid_json    UInt8 DEFAULT isValidJSON(payload),
    transaction_id   Nullable(Int64) DEFAULT toInt64OrNull(trim(BOTH '"' FROM JSONExtractRaw(payload, 'transaction_id'))),
    user_id          Nullable(Int64) DEFAULT toInt64OrNull(trim(BOTH '"' FROM JSONExtractRaw(payload, 'user_id'))),
    user_uuid        String DEFAULT lower(trim(JSONExtractString(payload, 'user_uuid'))),
    amount           Nullable(Decimal(18, 4)) DEFAULT toDecimal64OrNull(trim(BOTH '"' FROM JSONExtractRaw(payload, 'amount')), 4),
    currency         LowCardinality(String) DEFAULT upper(trim(JSONExtractString(payload, 'currency'))),
    transaction_type LowCardinality(String) DEFAULT lower(trim(JSONExtractString(payload, 'transaction_type'))),
    promo_code_id    Nullable(Int64) DEFAULT toInt64OrNull(trim(BOTH '"' FROM JSONExtractRaw(payload, 'promo_code_id'))),
    status           LowCardinality(String) DEFAULT lower(trim(JSONExtractString(payload, 'status'))),
    created_at_unix  Nullable(Int64) DEFAULT toInt64OrNull(trim(BOTH '"' FROM JSONExtractRaw(payload, 'created_at'))),
    -- на случай миллисекунд вместо секунд
    created_at       Nullable(DateTime('UTC')) DEFAULT if(created_at_unix IS NULL, NULL,
                         toDateTime(if(created_at_unix > 100000000000, intDiv(created_at_unix, 1000), created_at_unix), 'UTC')),
    event_date       Date DEFAULT ifNull(toDate(created_at), toDate(0)),

    transaction_bk   String DEFAULT concat_ws('|',
                         ifNull(toString(transaction_id), ''), ifNull(toString(created_at_unix), ''),
                         user_uuid, ifNull(toString(amount), ''), currency, transaction_type),
    transaction_hk   String DEFAULT hex(MD5(transaction_bk)),
    user_hk          String DEFAULT if(user_uuid = '', '', hex(MD5(user_uuid))),
    promo_code_hk    String DEFAULT if(promo_code_id IS NULL, '', hex(MD5(toString(promo_code_id)))),
    code             String DEFAULT trim(JSONExtractString(payload, 'code')),
    max_uses         Nullable(Int64) DEFAULT toInt64OrNull(trim(BOTH '"' FROM JSONExtractRaw(payload, 'max_uses'))),
    expiry_date_raw  String DEFAULT trim(BOTH '"' FROM JSONExtractRaw(payload, 'expiry_date')),
    expiry_date      Nullable(Date) DEFAULT toDate(parseDateTimeBestEffortOrNull(expiry_date_raw, 'UTC'))
)
ENGINE = ReplacingMergeTree(load_dts)
PARTITION BY toYYYYMM(event_date)
ORDER BY (record_source, object_key, row_num);

-- ---------------------------------------------------------------- отмены
CREATE TABLE IF NOT EXISTS stg.cancellations
(
    record_source    LowCardinality(String),
    object_key       String,
    row_num          UInt64,
    payload          String,
    dag_run_id       String DEFAULT '',
    load_dts         DateTime64(3, 'UTC') DEFAULT now64(3),

    is_valid_json    UInt8 DEFAULT isValidJSON(payload),
    cancellation_id  Nullable(Int64) DEFAULT toInt64OrNull(trim(BOTH '"' FROM JSONExtractRaw(payload, 'cancellation_id'))),
    original_transaction_id Nullable(Int64) DEFAULT toInt64OrNull(trim(BOTH '"' FROM JSONExtractRaw(payload, 'original_transaction_id'))),
    reason           LowCardinality(String) DEFAULT lower(trim(JSONExtractString(payload, 'reason'))),
    refund_amount    Nullable(Decimal(18, 4)) DEFAULT toDecimal64OrNull(trim(BOTH '"' FROM JSONExtractRaw(payload, 'refund_amount')), 4),
    -- '2026 Nov 16 14:30' без таймзоны, по заданию это UTC. Запасной вариант - best effort (ISO, unix и т.п.)
    cancelled_at_raw String DEFAULT trim(BOTH '"' FROM JSONExtractRaw(payload, 'cancelled_at')),
    cancelled_at     Nullable(DateTime('UTC')) DEFAULT coalesce(
                         parseDateTimeOrNull(cancelled_at_raw, '%Y %b %e %H:%i', 'UTC'),
                         parseDateTimeBestEffortOrNull(cancelled_at_raw, 'UTC')),
    event_date       Date DEFAULT ifNull(toDate(cancelled_at), toDate(0)),

    cancellation_bk  String DEFAULT concat_ws('|',
                         ifNull(toString(cancellation_id), ''), ifNull(toString(original_transaction_id), ''), cancelled_at_raw),
    cancellation_hk  String DEFAULT hex(MD5(cancellation_bk))
)
ENGINE = ReplacingMergeTree(load_dts)
PARTITION BY toYYYYMM(event_date)
ORDER BY (record_source, object_key, row_num);

-- ---------------------------------------------------------------- курсы валют
-- Строка: {"update_id":1,"timestamp":1794811052,"rate_tgrk_punk":1.874,"rate_tgrk_rub":0.309}
-- Курсы даны от базовой TGRK к PUNK и RUB. Направление пересчёта фиксируем в business_vault.
CREATE TABLE IF NOT EXISTS stg.exchange_rates
(
    record_source    LowCardinality(String),
    object_key       String,
    row_num          UInt64,
    payload          String,
    dag_run_id       String DEFAULT '',
    load_dts         DateTime64(3, 'UTC') DEFAULT now64(3),

    is_valid_json    UInt8 DEFAULT isValidJSON(payload),
    json_keys        Array(String) DEFAULT JSONExtractKeys(payload),
    -- день из пути файла .../day=YYYY-MM-DD/... (для Kafka NULL)
    file_date        Nullable(Date) DEFAULT toDateOrNull(extract(object_key, 'day=(\\d{4}-\\d{2}-\\d{2})')),
    update_id        Nullable(Int64) DEFAULT toInt64OrNull(trim(BOTH '"' FROM JSONExtractRaw(payload, 'update_id'))),
    rate_ts_unix     Nullable(Int64) DEFAULT toInt64OrNull(trim(BOTH '"' FROM JSONExtractRaw(payload, 'timestamp'))),
    rate_ts          Nullable(DateTime('UTC')) DEFAULT if(rate_ts_unix IS NULL, NULL,
                         toDateTime(if(rate_ts_unix > 100000000000, intDiv(rate_ts_unix, 1000), rate_ts_unix), 'UTC')),
    rate_tgrk_punk   Nullable(Decimal(18, 8)) DEFAULT toDecimal64OrNull(trim(BOTH '"' FROM JSONExtractRaw(payload, 'rate_tgrk_punk')), 8),
    rate_tgrk_rub    Nullable(Decimal(18, 8)) DEFAULT toDecimal64OrNull(trim(BOTH '"' FROM JSONExtractRaw(payload, 'rate_tgrk_rub')), 8),
    rate_update_bk   String DEFAULT concat_ws('|', ifNull(toString(update_id), ''), ifNull(toString(rate_ts_unix), '')),
    rate_update_hk   String DEFAULT hex(MD5(rate_update_bk))
)
ENGINE = ReplacingMergeTree(load_dts)
ORDER BY (record_source, object_key, row_num);

-- ---------------------------------------------------------------- справочники
-- users:       {"user_id":1,"user_uuid":"...","is_test_user":false}
-- test_users:  {"test_user_uuid":"..."}
-- promo_codes: {"promo_code_id":1,"code":"116A0102","max_uses":75227,"expiry_date":"2026-11-22"}
-- Ключи достаются с запасными именами полей на случай, если формат поменяется.
CREATE TABLE IF NOT EXISTS stg.users
(
    record_source    LowCardinality(String),
    object_key       String,
    row_num          UInt64,
    payload          String,
    dag_run_id       String DEFAULT '',
    load_dts         DateTime64(3, 'UTC') DEFAULT now64(3),

    is_valid_json    UInt8 DEFAULT isValidJSON(payload),
    json_keys        Array(String) DEFAULT JSONExtractKeys(payload),
    user_id          Nullable(Int64) DEFAULT coalesce(
                         toInt64OrNull(trim(BOTH '"' FROM JSONExtractRaw(payload, 'user_id'))),
                         toInt64OrNull(trim(BOTH '"' FROM JSONExtractRaw(payload, 'id')))),
    user_uuid        String DEFAULT lower(trim(if(JSONHas(payload, 'user_uuid'),
                         JSONExtractString(payload, 'user_uuid'), JSONExtractString(payload, 'uuid')))),
    user_hk          String DEFAULT if(user_uuid = '', '', hex(MD5(user_uuid))),
    -- true/false, 1/0, "true"; всё остальное NULL
    is_test_user     Nullable(UInt8) DEFAULT multiIf(
                         lower(trim(BOTH '"' FROM JSONExtractRaw(payload, 'is_test_user'))) IN ('true', '1'), 1,
                         lower(trim(BOTH '"' FROM JSONExtractRaw(payload, 'is_test_user'))) IN ('false', '0'), 0, NULL)
)
ENGINE = ReplacingMergeTree(load_dts)
ORDER BY (record_source, object_key, row_num);

CREATE TABLE IF NOT EXISTS stg.test_users
(
    record_source    LowCardinality(String),
    object_key       String,
    row_num          UInt64,
    payload          String,
    dag_run_id       String DEFAULT '',
    load_dts         DateTime64(3, 'UTC') DEFAULT now64(3),

    is_valid_json    UInt8 DEFAULT isValidJSON(payload),
    json_keys        Array(String) DEFAULT JSONExtractKeys(payload),
    -- основной формат {"test_user_uuid": ...}; запасные: {"user_uuid"/"uuid": ...} или просто JSON-строка "uuid"
    user_uuid        String DEFAULT lower(trim(multiIf(
                         JSONHas(payload, 'test_user_uuid'), JSONExtractString(payload, 'test_user_uuid'),
                         JSONHas(payload, 'user_uuid'), JSONExtractString(payload, 'user_uuid'),
                         JSONHas(payload, 'uuid'), JSONExtractString(payload, 'uuid'),
                         trim(BOTH '"' FROM trim(payload))))),
    user_hk          String DEFAULT if(user_uuid = '', '', hex(MD5(user_uuid)))
)
ENGINE = ReplacingMergeTree(load_dts)
ORDER BY (record_source, object_key, row_num);

CREATE TABLE IF NOT EXISTS stg.promo_codes
(
    record_source    LowCardinality(String),
    object_key       String,
    row_num          UInt64,
    payload          String,
    dag_run_id       String DEFAULT '',
    load_dts         DateTime64(3, 'UTC') DEFAULT now64(3),

    is_valid_json    UInt8 DEFAULT isValidJSON(payload),
    json_keys        Array(String) DEFAULT JSONExtractKeys(payload),
    promo_code_id    Nullable(Int64) DEFAULT coalesce(
                         toInt64OrNull(trim(BOTH '"' FROM JSONExtractRaw(payload, 'promo_code_id'))),
                         toInt64OrNull(trim(BOTH '"' FROM JSONExtractRaw(payload, 'id')))),
    promo_code_hk    String DEFAULT if(promo_code_id IS NULL, '', hex(MD5(toString(promo_code_id)))),
    code             String DEFAULT trim(JSONExtractString(payload, 'code')),
    max_uses         Nullable(Int64) DEFAULT toInt64OrNull(trim(BOTH '"' FROM JSONExtractRaw(payload, 'max_uses'))),
    expiry_date_raw  String DEFAULT trim(BOTH '"' FROM JSONExtractRaw(payload, 'expiry_date')),
    expiry_date      Nullable(Date) DEFAULT toDate(parseDateTimeBestEffortOrNull(expiry_date_raw, 'UTC'))
)
ENGINE = ReplacingMergeTree(load_dts)
ORDER BY (record_source, object_key, row_num);
