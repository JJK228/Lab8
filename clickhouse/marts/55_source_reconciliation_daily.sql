-- Лямбда-сверка: одна транзакция может прийти из S3, из Kafka или из обоих (тогда она одна, склеена по хешу).
SELECT
    event_date,
    currency,
    if(is_test_user, 'test', 'real') AS user_segment,
    multiIf(in_s3 AND in_kafka, 's3 + kafka', in_s3, 'только s3', in_kafka, 'только kafka', 'неизвестно') AS delivered_by,
    count() AS tx_count,
    sum(ifNull(kafka_to_s3_lag_sec, 0)) AS lag_sec_sum,
    count(kafka_to_s3_lag_sec) AS lag_sec_cnt
FROM business_vault.transaction
GROUP BY event_date, currency, user_segment, delivered_by
