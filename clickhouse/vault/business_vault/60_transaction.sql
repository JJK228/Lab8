-- Широкая таблица транзакций: одна строка на transaction_hk (S3 и Kafka уже склеены в хабе).
-- Ничего не выбрасываем, только помечаем: решения «считать или нет» принимают витрины по флагам.
-- Выполняется отдельно для каждого дня {day}: так весь месяц строится без гигабайтов памяти.
-- Глобальное (дубли id, номер использования промокода) берётся из transaction_id_dup и promo_code_daily_usage.
WITH
s AS
(
    SELECT transaction_hk,
           argMax(user_id, load_dts) AS user_id,
           argMax(user_uuid, load_dts) AS user_uuid,
           argMax(amount, load_dts) AS amount,
           argMax(currency, load_dts) AS currency,
           argMax(transaction_type, load_dts) AS transaction_type,
           argMax(promo_code_id, load_dts) AS promo_code_id,
           argMax(status, load_dts) AS status,
           argMax(created_at, load_dts) AS created_at
    FROM raw_vault.sat_transaction
    WHERE event_date = {day:Date}
    GROUP BY transaction_hk
),
src AS
(
    SELECT transaction_hk,
           max(record_source = 's3') AS in_s3,
           max(record_source = 'kafka') AS in_kafka,
           argMin(record_source, first_load_dts) AS first_source,
           if(in_s3 AND in_kafka,
              dateDiff('second', minIf(first_load_dts, record_source = 'kafka'), minIf(first_load_dts, record_source = 's3')),
              NULL) AS kafka_to_s3_lag_sec
    FROM raw_vault.sat_transaction_source
    WHERE event_date = {day:Date}
    GROUP BY transaction_hk
),
users_by_id AS
(
    -- запасной путь, если в транзакции нет user_uuid, но есть user_id
    SELECT user_id, any(user_hk) AS user_hk, max(is_test_user) AS is_test_user
    FROM business_vault.user
    WHERE in_reference AND user_id IS NOT NULL
    GROUP BY user_id
),
canc AS
(
    -- первая по времени отмена транзакции
    SELECT transaction_hk,
           argMin(cancellation_hk, ifNull(cancelled_at, toDateTime('2100-01-01', 'UTC'))) AS first_cancellation_hk,
           min(cancelled_at) AS first_cancelled_at,
           argMin(reason, ifNull(cancelled_at, toDateTime('2100-01-01', 'UTC'))) AS first_reason,
           argMin(refund_amount, ifNull(cancelled_at, toDateTime('2100-01-01', 'UTC'))) AS first_refund_amount,
           count() AS cancellations_count
    FROM business_vault.cancellation
    WHERE is_matched
    GROUP BY transaction_hk
),
first_rate AS
(
    SELECT currency, argMin(units_per_tgrk, rate_ts) AS first_units_per_tgrk, min(rate_ts) AS first_rate_ts
    FROM business_vault.exchange_rate
    GROUP BY currency
),
j AS
(
    SELECT
        h.transaction_hk AS transaction_hk,
        h.transaction_id AS transaction_id,
        h.created_at AS created_at,
        h.event_date AS event_date,
        s.transaction_type AS transaction_type,
        s.status AS status,
        s.amount AS amount,
        s.currency AS currency,
        s.user_id AS user_id,
        s.user_uuid AS user_uuid,
        s.promo_code_id AS promo_code_id,

        -- курс: последний известный на момент транзакции; до первого обновления - первый известный
        r.rate_ts AS asof_rate_ts,
        r.units_per_tgrk AS asof_rate,
        fr.first_rate_ts AS first_rate_ts,
        fr.first_units_per_tgrk AS first_rate,

        u.user_hk AS uuid_user_hk,
        u.in_reference AS uuid_in_reference,
        u.user_id AS ref_user_id,
        u.is_test_user AS uuid_is_test,
        ui.user_hk AS id_user_hk,
        ui.is_test_user AS id_is_test,

        p.promo_code_hk AS promo_code_hk,
        p.code AS promo_code,
        p.in_reference AS promo_in_reference,
        p.expiry_date AS promo_expiry_date,
        p.max_uses AS promo_max_uses,

        c.first_cancellation_hk AS c_cancellation_hk,
        c.first_cancelled_at AS cancelled_at,
        c.first_reason AS cancel_reason,
        c.first_refund_amount AS refund_amount,
        c.cancellations_count AS cancellations_count,

        src.in_s3 AS in_s3,
        src.in_kafka AS in_kafka,
        src.first_source AS first_source,
        src.kafka_to_s3_lag_sec AS kafka_to_s3_lag_sec,

        d.tx_count AS dup_tx_count,
        pu.uses_before AS promo_uses_before
    FROM raw_vault.hub_transaction AS h
    INNER JOIN s ON s.transaction_hk = h.transaction_hk
    ASOF LEFT JOIN business_vault.exchange_rate AS r ON r.currency = s.currency AND r.rate_ts <= h.created_at
    LEFT JOIN first_rate AS fr ON fr.currency = s.currency
    LEFT JOIN business_vault.user AS u ON u.user_hk = if(s.user_uuid = '', '', hex(MD5(s.user_uuid)))
    LEFT JOIN users_by_id AS ui ON ui.user_id = s.user_id
    LEFT JOIN business_vault.promo_code AS p ON p.promo_code_id = s.promo_code_id
    LEFT JOIN canc AS c ON c.transaction_hk = h.transaction_hk
    LEFT JOIN src ON src.transaction_hk = h.transaction_hk
    LEFT JOIN business_vault.transaction_id_dup AS d ON d.transaction_id = h.transaction_id
    LEFT JOIN (SELECT * FROM business_vault.promo_code_daily_usage WHERE event_date = {day:Date}) AS pu
        ON pu.promo_code_id = s.promo_code_id
    WHERE h.event_date = {day:Date}
),
f AS
(
    SELECT
        *,
        multiIf(currency = 'TGRK', 'base',
                asof_rate_ts IS NOT NULL, 'last_known',
                first_rate_ts IS NOT NULL, 'first_known',
                'no_rate') AS rate_rule,
        multiIf(rate_rule = 'base', toDecimal64(1, 8),
                rate_rule = 'last_known', asof_rate,
                rate_rule = 'first_known', first_rate,
                NULL) AS units_per_tgrk,
        multiIf(rate_rule = 'last_known', asof_rate_ts, rate_rule = 'first_known', first_rate_ts, NULL) AS rate_ts,

        multiIf(uuid_in_reference = 1, 'known',
                user_uuid = '' AND id_user_hk IS NOT NULL, 'known',
                user_uuid = '' AND user_id IS NULL, 'missing',
                'unknown') AS user_status,
        multiIf(uuid_user_hk IS NOT NULL, 'uuid', id_user_hk IS NOT NULL AND user_uuid = '', 'user_id', '') AS user_resolved_by,
        multiIf(user_resolved_by = 'uuid', assumeNotNull(uuid_user_hk),
                user_resolved_by = 'user_id', assumeNotNull(id_user_hk), '') AS user_hk,
        toUInt8(ifNull(uuid_is_test, 0) OR (user_resolved_by = 'user_id' AND ifNull(id_is_test, 0))) AS is_test_user,

        multiIf(promo_code_id IS NULL, 'none',
                ifNull(promo_in_reference, 0) = 0, 'unknown',
                promo_expiry_date IS NOT NULL AND event_date > promo_expiry_date, 'expired',
                'valid') AS promo_status
    FROM j
)
SELECT
    transaction_hk,
    transaction_id,
    created_at,
    event_date,
    toStartOfHour(created_at) AS event_hour,
    transaction_type,
    status,
    toUInt8(transaction_type = 'purchase' AND status = 'completed') AS is_purchase,

    amount,
    currency,
    multiIf(amount IS NULL, 'unknown', amount > 0, 'positive', amount < 0, 'negative', 'zero') AS amount_sign,
    units_per_tgrk,
    rate_ts,
    rate_rule,
    if(rate_ts IS NULL, NULL, round(dateDiff('second', rate_ts, created_at) / 3600, 2)) AS rate_age_hours,
    divideDecimal(toDecimal128(amount, 6), toDecimal128(units_per_tgrk, 8), 6) AS amount_tgrk,

    user_hk,
    user_id,
    user_uuid,
    user_status,
    user_resolved_by,
    is_test_user,

    promo_code_id,
    ifNull(promo_code, '') AS promo_code,
    promo_status,
    if(promo_code_id IS NULL, 0,
       ifNull(promo_uses_before, 0) + row_number() OVER (PARTITION BY promo_code_id ORDER BY created_at, transaction_hk)) AS promo_use_seq,
    promo_max_uses,
    toUInt8(promo_code_id IS NOT NULL AND promo_max_uses IS NOT NULL AND promo_use_seq > promo_max_uses) AS promo_over_limit,

    toUInt32(ifNull(dup_tx_count, 1)) AS dup_id_count,
    toUInt8(dup_id_count > 1) AS is_duplicate_id,

    toUInt8(c_cancellation_hk IS NOT NULL) AS is_cancelled,
    ifNull(c_cancellation_hk, '') AS cancellation_hk,
    cancelled_at,
    ifNull(cancel_reason, '') AS cancel_reason,
    refund_amount,
    toUInt32(ifNull(cancellations_count, 0)) AS cancellations_count,

    ifNull(in_s3, 0) AS in_s3,
    ifNull(in_kafka, 0) AS in_kafka,
    ifNull(first_source, '') AS first_source,
    kafka_to_s3_lag_sec,

    arrayFilter(x -> x != '', [
        if(user_id IS NULL, 'missing_user_id', ''),
        if(user_status = 'unknown', 'unknown_user', ''),
        if(user_status = 'missing', 'no_user', ''),
        if(is_test_user, 'test_user', ''),
        if(is_duplicate_id, 'duplicate_transaction_id', ''),
        if(amount_sign = 'negative', 'negative_amount', ''),
        if(amount_sign = 'zero', 'zero_amount', ''),
        if(amount_sign = 'unknown', 'unparsed_amount', ''),
        if(promo_status = 'expired', 'expired_promo', ''),
        if(promo_status = 'unknown', 'unknown_promo', ''),
        if(promo_over_limit, 'promo_over_limit', ''),
        if(rate_rule IN ('first_known', 'no_rate'), concat('rate_', rate_rule), '')
    ]) AS quality_flags
FROM f
SETTINGS join_use_nulls = 1
