-- Пользователь = хаб + последняя версия sat_user + членство в списке тестовых.
-- Тестовый, если is_test_user = true в users.jsonl ИЛИ uuid есть в test_users.jsonl (берём объединение,
-- чтобы не пропустить тестовый трафик, если справочники расходятся).
SELECT
    h.user_hk,
    h.user_uuid,
    s.user_id,
    s.user_hk != '' AS in_reference,
    t.user_hk != '' AS in_test_list,
    s.is_test_user AS is_test_flag,
    (ifNull(s.is_test_user, 0) = 1 OR t.user_hk != '') AS is_test_user
FROM raw_vault.hub_user AS h
LEFT JOIN
(
    SELECT user_hk, argMax(user_id, load_dts) AS user_id, argMax(is_test_user, load_dts) AS is_test_user
    FROM raw_vault.sat_user
    GROUP BY user_hk
) AS s ON s.user_hk = h.user_hk
LEFT JOIN (SELECT DISTINCT user_hk FROM raw_vault.sat_user_test_list) AS t ON t.user_hk = h.user_hk
SETTINGS join_use_nulls = 0
