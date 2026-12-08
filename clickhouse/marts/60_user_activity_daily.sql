-- Новые vs вернувшиеся: новый = первая транзакция пользователя за всю историю в этот день.
-- Транзакции без определённого пользователя (user_hk = '') сюда не входят.
-- История начинается 11.11, поэтому первые дни почти все пользователи «новые» (см. docs/marts.md).
WITH first_seen AS
(
    SELECT user_hk AS f_user_hk, min(event_date) AS first_date
    FROM business_vault.transaction
    WHERE user_hk != ''
    GROUP BY user_hk
)
SELECT
    t.event_date AS event_date,
    if(t.is_test_user, 'test', 'real') AS user_segment,
    uniqExact(t.user_hk) AS active_users,
    uniqExactIf(t.user_hk, t.event_date = f.first_date) AS new_users,
    active_users - new_users AS returning_users,
    count() AS tx_count,
    countIf(t.event_date = f.first_date) AS new_users_tx
FROM business_vault.transaction AS t
INNER JOIN first_seen AS f ON f.f_user_hk = t.user_hk
WHERE t.user_hk != ''
GROUP BY event_date, user_segment
