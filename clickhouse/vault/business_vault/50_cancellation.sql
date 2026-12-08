-- Отмены с привязанной транзакцией и метриками для витрин (время до отмены, поздние отмены).
SELECT
    h.cancellation_hk,
    h.cancellation_id,
    s.original_transaction_id,
    s.reason,
    s.cancelled_at,
    toDate(s.cancelled_at) AS cancel_date,
    s.refund_amount,
    l.transaction_hk,
    l.match_rule,
    l.transaction_hk != '' AS is_matched,
    if(is_matched, t.created_at, NULL) AS tx_created_at,
    if(is_matched, t.amount, NULL) AS tx_amount,
    t.currency AS tx_currency,
    if(is_matched AND s.cancelled_at IS NOT NULL, dateDiff('minute', t.created_at, s.cancelled_at), NULL) AS minutes_to_cancel,
    ifNull(is_matched AND toDate(s.cancelled_at) > toDate(t.created_at), 0) AS is_late_arrival,
    ifNull(is_matched AND abs(t.amount) = abs(s.refund_amount), 0) AS refund_matches_amount,
    h.record_source
FROM raw_vault.hub_cancellation AS h
LEFT JOIN
(
    SELECT cancellation_hk,
           argMax(original_transaction_id, load_dts) AS original_transaction_id,
           argMax(reason, load_dts) AS reason,
           argMax(cancelled_at, load_dts) AS cancelled_at,
           argMax(refund_amount, load_dts) AS refund_amount
    FROM raw_vault.sat_cancellation
    GROUP BY cancellation_hk
) AS s ON s.cancellation_hk = h.cancellation_hk
LEFT JOIN business_vault.link_cancellation_transaction AS l ON l.cancellation_hk = h.cancellation_hk
LEFT JOIN
(
    SELECT transaction_hk, argMax(created_at, load_dts) AS created_at, argMax(amount, load_dts) AS amount,
           argMax(currency, load_dts) AS currency
    FROM raw_vault.sat_transaction
    WHERE transaction_hk IN (SELECT transaction_hk FROM business_vault.link_cancellation_transaction WHERE transaction_hk != '')
    GROUP BY transaction_hk
) AS t ON t.transaction_hk = l.transaction_hk
SETTINGS join_use_nulls = 0
