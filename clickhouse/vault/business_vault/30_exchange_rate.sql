-- Курсы в длинном формате. Пустой, нулевой или отрицательный курс по валюте пропускается:
-- для этой валюты продолжает действовать предыдущее обновление.
SELECT
    currency,
    rate_ts,
    leadInFrame(toNullable(rate_ts)) OVER (PARTITION BY currency ORDER BY rate_ts, rate_update_hk
                                         ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) AS valid_to,
    units_per_tgrk,
    update_id,
    rate_update_hk
FROM
(
    SELECT c.1 AS currency, rate_ts, assumeNotNull(c.2) AS units_per_tgrk, update_id, rate_update_hk
    FROM raw_vault.ref_exchange_rate
    ARRAY JOIN [('PUNK', rate_tgrk_punk), ('RUB', rate_tgrk_rub)] AS c
    WHERE c.2 IS NOT NULL AND c.2 > 0
)
