-- Куб транзакций по часам: все транзакции, ничего не отфильтровано, решают фильтры дашборда.
SELECT
    event_hour,
    event_date,
    toHour(event_hour) AS hour_of_day,
    toDayOfWeek(event_date) AS weekday,
    if(weekday >= 6, 'выходные', 'будни') AS day_type,
    currency,
    transaction_type,
    status,
    if(is_test_user, 'test', 'real') AS user_segment,
    is_purchase,
    is_cancelled,
    amount_sign,
    toUInt8(empty(arrayFilter(x -> x != 'test_user', quality_flags))) AS is_clean,
    count() AS tx_count,
    sum(ifNull(amount_tgrk, 0)) AS amount_tgrk
FROM business_vault.transaction
GROUP BY event_hour, event_date, hour_of_day, weekday, day_type, currency, transaction_type, status,
         user_segment, is_purchase, is_cancelled, amount_sign, is_clean
