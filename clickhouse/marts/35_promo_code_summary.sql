-- Сводка по промокоду за всю историю. Статус считается на последний день данных (а не на сегодня):
-- данные исторические, «сегодня» для них ничего не значит.
WITH
    (SELECT max(event_date) FROM business_vault.transaction) AS data_end,
u AS
(
    SELECT promo_code_id AS u_promo_code_id,
           count() AS u_uses,
           countIf(NOT is_test_user) AS u_real_uses,
           countIf(promo_status = 'expired') AS u_expired_uses,
           countIf(promo_over_limit) AS u_over_limit_uses,
           countIf(is_purchase) AS u_purchases,
           sumIf(ifNull(amount_tgrk, 0), is_purchase AND amount > 0 AND NOT is_cancelled) AS u_revenue_tgrk,
           min(created_at) AS u_first_use,
           max(created_at) AS u_last_use,
           any(promo_code) AS u_code
    FROM business_vault.transaction
    WHERE promo_code_id IS NOT NULL
    GROUP BY promo_code_id
),
codes AS
(
    SELECT promo_code_id AS c_id FROM business_vault.promo_code
    UNION DISTINCT
    SELECT u_promo_code_id FROM u
)
SELECT
    c.c_id AS promo_code_id,
    concat(if(ifNull(p.code, ifNull(u.u_code, '')) = '', '?', ifNull(p.code, ifNull(u.u_code, ''))), ' (#', toString(c.c_id), ')') AS promo_code,
    toUInt8(p.promo_code_id IS NOT NULL) AS in_reference,
    p.max_uses AS max_uses,
    p.expiry_date AS expiry_date,
    ifNull(u.u_uses, 0) AS uses,
    ifNull(u.u_real_uses, 0) AS real_uses,
    if(ifNull(p.max_uses, 0) > 0, round(ifNull(u.u_uses, 0) / p.max_uses * 100, 2), NULL) AS usage_pct,
    ifNull(u.u_expired_uses, 0) AS expired_uses,
    if(ifNull(u.u_uses, 0) > 0, round(ifNull(u.u_expired_uses, 0) / u.u_uses * 100, 2), 0) AS expired_uses_pct,
    ifNull(u.u_over_limit_uses, 0) AS over_limit_uses,
    ifNull(u.u_purchases, 0) AS purchases,
    ifNull(u.u_revenue_tgrk, 0) AS revenue_tgrk,
    u.u_first_use AS first_use,
    u.u_last_use AS last_use,
    multiIf(p.promo_code_id IS NULL, 'нет в справочнике',
            p.expiry_date IS NOT NULL AND p.expiry_date < data_end, 'истёк',
            p.max_uses IS NOT NULL AND ifNull(u.u_uses, 0) >= p.max_uses, 'лимит исчерпан',
            'действует') AS promo_state
FROM codes AS c
LEFT JOIN business_vault.promo_code AS p ON p.promo_code_id = c.c_id
LEFT JOIN u ON u.u_promo_code_id = c.c_id
SETTINGS join_use_nulls = 1
