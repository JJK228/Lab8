-- Отмены по дню отмены. Сегмент и тип берутся у отменённой транзакции, отмены без транзакции = 'unknown'.
SELECT
    ifNull(c.cancel_date, toDate(0)) AS event_date,
    toDate(c.tx_created_at) AS tx_date,
    if(c.reason = '', 'unknown', c.reason) AS reason,
    if(c.tx_currency = '', 'unknown', c.tx_currency) AS currency,
    multiIf(NOT c.is_matched, 'unknown', t.is_test_user = 1, 'test', 'real') AS user_segment,
    if(c.is_matched, ifNull(t.transaction_type, 'unknown'), 'unknown') AS transaction_type,
    c.match_rule AS match_rule,
    c.is_matched AS is_matched,
    c.is_late_arrival AS is_late_arrival,
    if(c.is_late_arrival, 'поздняя (следующий день и позже)', 'в тот же день') AS arrival,
    multiIf(c.minutes_to_cancel IS NULL, '9. неизвестно',
            c.minutes_to_cancel < 0, '0. раньше транзакции',
            c.minutes_to_cancel < 10, '1. до 10 мин',
            c.minutes_to_cancel < 60, '2. 10-60 мин',
            c.minutes_to_cancel < 360, '3. 1-6 ч',
            c.minutes_to_cancel < 1440, '4. 6-24 ч',
            '5. больше суток') AS time_to_cancel,
    count() AS cancellations,
    sum(ifNull(c.refund_amount, 0)) AS refund_amount,
    sum(ifNull(t.amount_tgrk, 0)) AS cancelled_tgrk,
    sum(ifNull(c.minutes_to_cancel, 0)) AS minutes_to_cancel_sum,
    count(c.minutes_to_cancel) AS minutes_to_cancel_cnt
FROM business_vault.cancellation AS c
LEFT JOIN
(
    SELECT transaction_hk, is_test_user, transaction_type, amount_tgrk
    FROM business_vault.transaction
    WHERE transaction_hk IN (SELECT transaction_hk FROM business_vault.cancellation WHERE is_matched)
) AS t ON t.transaction_hk = c.transaction_hk
GROUP BY event_date, tx_date, reason, currency, user_segment, transaction_type, match_rule, is_matched,
         is_late_arrival, arrival, time_to_cancel
SETTINGS join_use_nulls = 1
