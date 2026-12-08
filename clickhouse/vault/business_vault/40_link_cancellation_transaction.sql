-- Какую транзакцию отменяет отмена. transaction_id не уникален (~5%), поэтому среди транзакций
-- с transaction_id = original_transaction_id выбираем одну:
--   1. только созданные не позже cancelled_at (отменить ещё не случившуюся транзакцию нельзя);
--   2. из них в приоритете те, у которых |amount| = |refund_amount|;
--   3. из оставшихся - самая поздняя до момента отмены.
-- Если cancelled_at не разобрался, условие 1 не применяется.
-- Отмены без подходящей транзакции остаются с transaction_hk = '' и пересвязываются на следующем
-- пересчёте, когда транзакция догрузится (поздние данные с обеих сторон).
WITH
c AS
(
    SELECT cancellation_hk,
           argMax(original_transaction_id, load_dts) AS original_transaction_id,
           argMax(cancelled_at, load_dts) AS cancelled_at,
           argMax(refund_amount, load_dts) AS refund_amount
    FROM raw_vault.sat_cancellation
    GROUP BY cancellation_hk
),
t AS
(
    SELECT s.transaction_hk AS transaction_hk, h.transaction_id AS transaction_id, h.created_at AS created_at, s.amount AS amount
    FROM raw_vault.hub_transaction AS h
    INNER JOIN
    (
        SELECT transaction_hk, argMax(amount, load_dts) AS amount
        FROM raw_vault.sat_transaction
        WHERE transaction_hk IN
              (SELECT transaction_hk FROM raw_vault.hub_transaction
               WHERE transaction_id IN (SELECT original_transaction_id FROM c WHERE original_transaction_id IS NOT NULL))
        GROUP BY transaction_hk
    ) AS s ON s.transaction_hk = h.transaction_hk
    WHERE h.transaction_id IN (SELECT original_transaction_id FROM c WHERE original_transaction_id IS NOT NULL)
),
pairs AS
(
    SELECT
        c.cancellation_hk AS cancellation_hk,
        t.transaction_hk AS transaction_hk,
        t.created_at AS created_at,
        t.transaction_hk IS NOT NULL AS has_tx,
        has_tx AND ifNull(t.created_at <= c.cancelled_at, 1) AS is_valid,
        is_valid AND ifNull(abs(t.amount) = abs(c.refund_amount), 0) AS amount_match
    FROM c
    LEFT JOIN t ON t.transaction_id = c.original_transaction_id
),
ranked AS
(
    SELECT *,
        countIf(has_tx) OVER w AS candidates,
        countIf(is_valid) OVER w AS valid_candidates,
        countIf(amount_match) OVER w AS amount_matches
    FROM pairs
    WINDOW w AS (PARTITION BY cancellation_hk)
)
SELECT
    cancellation_hk,
    if(is_valid, assumeNotNull(transaction_hk), '') AS transaction_hk,
    multiIf(candidates = 0, 'no_transaction',
            valid_candidates = 0, 'only_later_transactions',
            valid_candidates = 1, 'unique',
            amount_match, 'amount_match',
            'latest_before_cancel') AS match_rule,
    toUInt32(candidates) AS candidates,
    toUInt32(valid_candidates) AS valid_candidates
FROM ranked
ORDER BY cancellation_hk, is_valid DESC, amount_match DESC, created_at DESC
LIMIT 1 BY cancellation_hk
SETTINGS join_use_nulls = 1
