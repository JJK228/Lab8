-- Использования промокодов по дням. Использование = любая транзакция с promo_code_id (любой тип и статус),
-- так же считается номер использования promo_use_seq в business vault.
SELECT
    t.event_date AS event_date,
    assumeNotNull(t.promo_code_id) AS promo_code_id,
    concat(if(any(t.promo_code) = '', '?', any(t.promo_code)), ' (#', toString(promo_code_id), ')') AS promo_code,
    any(p.max_uses) AS max_uses,
    any(p.expiry_date) AS expiry_date,
    t.currency AS currency,
    if(t.is_test_user, 'test', 'real') AS user_segment,
    count() AS uses,
    countIf(t.status = 'completed') AS completed_uses,
    countIf(t.is_purchase) AS purchases,
    countIf(t.promo_status = 'expired') AS expired_uses,
    countIf(t.promo_over_limit) AS over_limit_uses,
    sumIf(ifNull(t.amount_tgrk, 0), t.is_purchase AND t.amount > 0 AND NOT t.is_cancelled) AS revenue_tgrk
FROM business_vault.transaction AS t
LEFT JOIN business_vault.promo_code AS p ON p.promo_code_id = t.promo_code_id
WHERE t.promo_code_id IS NOT NULL
GROUP BY event_date, promo_code_id, currency, user_segment
SETTINGS join_use_nulls = 1
