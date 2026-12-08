-- Считается по линку транзакция-промокод: одна строка линка = одно использование.
SELECT
    promo_code_id,
    event_date,
    uses,
    toUInt64(sum(uses) OVER (PARTITION BY promo_code_id ORDER BY event_date
                             ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)) AS uses_before
FROM
(
    SELECT p.promo_code_id AS promo_code_id, l.event_date AS event_date, count() AS uses
    FROM raw_vault.link_transaction_promo_code AS l
    INNER JOIN raw_vault.hub_promo_code AS p ON p.promo_code_hk = l.promo_code_hk
    GROUP BY promo_code_id, event_date
)
