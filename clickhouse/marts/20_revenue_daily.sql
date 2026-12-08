-- Выручка в TGRK по дням. Правило (docs/marts.md):
--   покупка = purchase + completed (business_vault.transaction.is_purchase)
--   выручка = положительные покупки минус те из них, что потом отменили
--   покупки с amount < 0 и возвраты (refund) считаются отдельными колонками и в выручку не входят.
SELECT
    event_date,
    currency,
    if(is_test_user, 'test', 'real') AS user_segment,
    countIf(is_purchase) AS purchases,
    countIf(is_purchase AND amount > 0 AND NOT is_cancelled) AS revenue_purchases,
    sumIf(ifNull(amount, 0), is_purchase AND amount > 0) AS gross_amount,
    sumIf(ifNull(amount_tgrk, 0), is_purchase AND amount > 0) AS gross_tgrk,
    countIf(is_purchase AND amount > 0 AND is_cancelled) AS cancelled_purchases,
    sumIf(ifNull(amount_tgrk, 0), is_purchase AND amount > 0 AND is_cancelled) AS cancelled_tgrk,
    gross_tgrk - cancelled_tgrk AS revenue_tgrk,
    countIf(is_purchase AND amount < 0) AS negative_purchases,
    sumIf(ifNull(amount_tgrk, 0), is_purchase AND amount < 0) AS negative_tgrk,
    countIf(is_purchase AND amount = 0) AS zero_purchases,
    countIf(transaction_type = 'refund' AND status = 'completed') AS refunds,
    sumIf(abs(ifNull(amount_tgrk, 0)), transaction_type = 'refund' AND status = 'completed') AS refunds_tgrk,
    countIf(is_purchase AND rate_rule IN ('first_known', 'no_rate')) AS fallback_rate_purchases
FROM business_vault.transaction
GROUP BY event_date, currency, user_segment
