-- Промокод = хаб + последняя версия sat_promo_code. Коды, которые есть только в транзакциях, тоже здесь (in_reference = 0).
SELECT
    h.promo_code_hk,
    h.promo_code_id,
    s.code,
    s.max_uses,
    s.expiry_date,
    s.promo_code_hk != '' AS in_reference
FROM raw_vault.hub_promo_code AS h
LEFT JOIN
(
    SELECT promo_code_hk, argMax(code, load_dts) AS code, argMax(max_uses, load_dts) AS max_uses,
           argMax(expiry_date, load_dts) AS expiry_date
    FROM raw_vault.sat_promo_code
    GROUP BY promo_code_hk
) AS s ON s.promo_code_hk = h.promo_code_hk
SETTINGS join_use_nulls = 0
