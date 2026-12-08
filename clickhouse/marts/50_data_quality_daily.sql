-- Флаги качества из business_vault.transaction.quality_flags, развёрнутые в строки.
SELECT
    event_date,
    currency,
    if(is_test_user, 'test', 'real') AS user_segment,
    arrayJoin(if(empty(quality_flags), ['clean'], quality_flags)) AS quality_flag,
    count() AS tx_count
FROM business_vault.transaction
GROUP BY event_date, currency, user_segment, quality_flag
