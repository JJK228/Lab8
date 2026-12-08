-- Справочники users / test_users / promo_codes -> хабы и сателлиты.

INSERT INTO raw_vault.hub_user (user_hk, user_uuid, load_dts, record_source)
SELECT user_hk, any(user_uuid), min(load_dts), argMin(record_source, load_dts)
FROM (
    SELECT user_hk, user_uuid, load_dts, record_source FROM stg.users
    WHERE load_dts > {from_dts:DateTime64(3)} AND load_dts <= {to_dts:DateTime64(3)} AND user_hk != ''
    UNION ALL
    SELECT user_hk, user_uuid, load_dts, record_source FROM stg.test_users
    WHERE load_dts > {from_dts:DateTime64(3)} AND load_dts <= {to_dts:DateTime64(3)} AND user_hk != ''
)
WHERE user_hk NOT IN (SELECT user_hk FROM raw_vault.hub_user)
GROUP BY user_hk;

INSERT INTO raw_vault.sat_user (user_hk, hash_diff, load_dts, record_source, user_id, is_test_user)
WITH batch AS (
    SELECT *, hex(MD5(concat_ws('|', ifNull(toString(user_id), ''), ifNull(toString(is_test_user), '')))) AS hash_diff
    FROM stg.users
    WHERE load_dts > {from_dts:DateTime64(3)} AND load_dts <= {to_dts:DateTime64(3)} AND user_hk != ''
)
SELECT user_hk, hash_diff, min(load_dts), argMin(record_source, load_dts),
       argMin(user_id, load_dts), argMin(is_test_user, load_dts)
FROM batch
WHERE (user_hk, hash_diff) NOT IN (SELECT user_hk, hash_diff FROM raw_vault.sat_user)
GROUP BY user_hk, hash_diff;

INSERT INTO raw_vault.sat_user_test_list (user_hk, load_dts, record_source)
SELECT user_hk, min(load_dts), argMin(record_source, load_dts)
FROM stg.test_users
WHERE load_dts > {from_dts:DateTime64(3)} AND load_dts <= {to_dts:DateTime64(3)} AND user_hk != ''
  AND user_hk NOT IN (SELECT user_hk FROM raw_vault.sat_user_test_list)
GROUP BY user_hk;

INSERT INTO raw_vault.hub_promo_code (promo_code_hk, promo_code_id, load_dts, record_source)
SELECT promo_code_hk, assumeNotNull(any(promo_code_id)), min(load_dts), argMin(record_source, load_dts)
FROM stg.promo_codes
WHERE load_dts > {from_dts:DateTime64(3)} AND load_dts <= {to_dts:DateTime64(3)} AND promo_code_hk != ''
  AND promo_code_hk NOT IN (SELECT promo_code_hk FROM raw_vault.hub_promo_code)
GROUP BY promo_code_hk;

INSERT INTO raw_vault.sat_promo_code
    (promo_code_hk, hash_diff, load_dts, record_source, code, max_uses, expiry_date, expiry_date_raw)
WITH batch AS (
    SELECT *, hex(MD5(concat_ws('|', code, ifNull(toString(max_uses), ''), expiry_date_raw))) AS hash_diff
    FROM stg.promo_codes
    WHERE load_dts > {from_dts:DateTime64(3)} AND load_dts <= {to_dts:DateTime64(3)} AND promo_code_hk != ''
)
SELECT promo_code_hk, hash_diff, min(load_dts), argMin(record_source, load_dts),
       argMin(code, load_dts), argMin(max_uses, load_dts), argMin(expiry_date, load_dts), argMin(expiry_date_raw, load_dts)
FROM batch
WHERE (promo_code_hk, hash_diff) NOT IN (SELECT promo_code_hk, hash_diff FROM raw_vault.sat_promo_code)
GROUP BY promo_code_hk, hash_diff;
