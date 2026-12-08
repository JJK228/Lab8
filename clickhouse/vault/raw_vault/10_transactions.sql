-- Транзакции -> hub_transaction, hub_user, hub_promo_code, линки, sat_transaction, sat_transaction_source.
-- Выполняется по одному дню created_at ({day}) за раз: так анти-джойн и память ограничены одним днём.
-- batch = строки стейджинга, пришедшие в окно загрузки (S3 и Kafka вместе).
-- В vault не попадают строки, которые не JSON или без created_at: из них нельзя собрать бизнес-ключ,
-- они остаются в stg и считаются в business_vault.v_stage_rejects.

INSERT INTO raw_vault.hub_transaction
    (transaction_hk, transaction_bk, transaction_id, created_at, event_date, load_dts, record_source)
WITH batch AS (
    SELECT * FROM stg.transactions
    WHERE load_dts > {from_dts:DateTime64(3)} AND load_dts <= {to_dts:DateTime64(3)}
      AND event_date = {day:Date} AND is_valid_json = 1 AND created_at IS NOT NULL
)
SELECT transaction_hk, any(transaction_bk), any(transaction_id), assumeNotNull(any(created_at)), {day:Date},
       min(load_dts), argMin(record_source, load_dts)
FROM batch
WHERE transaction_hk NOT IN (SELECT transaction_hk FROM raw_vault.hub_transaction WHERE event_date = {day:Date})
GROUP BY transaction_hk;

INSERT INTO raw_vault.hub_user (user_hk, user_uuid, load_dts, record_source)
WITH batch AS (
    SELECT * FROM stg.transactions
    WHERE load_dts > {from_dts:DateTime64(3)} AND load_dts <= {to_dts:DateTime64(3)}
      AND event_date = {day:Date} AND is_valid_json = 1 AND created_at IS NOT NULL
)
SELECT user_hk, any(user_uuid), min(load_dts), argMin(record_source, load_dts)
FROM batch
WHERE user_hk != ''
  AND user_hk NOT IN (SELECT user_hk FROM raw_vault.hub_user)
GROUP BY user_hk;

INSERT INTO raw_vault.hub_promo_code (promo_code_hk, promo_code_id, load_dts, record_source)
WITH batch AS (
    SELECT * FROM stg.transactions
    WHERE load_dts > {from_dts:DateTime64(3)} AND load_dts <= {to_dts:DateTime64(3)}
      AND event_date = {day:Date} AND is_valid_json = 1 AND created_at IS NOT NULL
)
SELECT promo_code_hk, assumeNotNull(any(promo_code_id)), min(load_dts), argMin(record_source, load_dts)
FROM batch
WHERE promo_code_hk != ''
  AND promo_code_hk NOT IN (SELECT promo_code_hk FROM raw_vault.hub_promo_code)
GROUP BY promo_code_hk;

INSERT INTO raw_vault.link_transaction_user (link_hk, transaction_hk, user_hk, event_date, load_dts, record_source)
WITH batch AS (
    SELECT *, hex(MD5(concat(transaction_hk, '|', user_hk))) AS link_hk FROM stg.transactions
    WHERE load_dts > {from_dts:DateTime64(3)} AND load_dts <= {to_dts:DateTime64(3)}
      AND event_date = {day:Date} AND is_valid_json = 1 AND created_at IS NOT NULL
      AND user_hk != ''
)
SELECT link_hk, any(transaction_hk), any(user_hk), {day:Date}, min(load_dts), argMin(record_source, load_dts)
FROM batch
WHERE link_hk NOT IN (SELECT link_hk FROM raw_vault.link_transaction_user WHERE event_date = {day:Date})
GROUP BY link_hk;

INSERT INTO raw_vault.link_transaction_promo_code (link_hk, transaction_hk, promo_code_hk, event_date, load_dts, record_source)
WITH batch AS (
    SELECT *, hex(MD5(concat(transaction_hk, '|', promo_code_hk))) AS link_hk FROM stg.transactions
    WHERE load_dts > {from_dts:DateTime64(3)} AND load_dts <= {to_dts:DateTime64(3)}
      AND event_date = {day:Date} AND is_valid_json = 1 AND created_at IS NOT NULL
      AND promo_code_hk != ''
)
SELECT link_hk, any(transaction_hk), any(promo_code_hk), {day:Date}, min(load_dts), argMin(record_source, load_dts)
FROM batch
WHERE link_hk NOT IN (SELECT link_hk FROM raw_vault.link_transaction_promo_code WHERE event_date = {day:Date})
GROUP BY link_hk;

-- hash_diff по описательным полям. Сумма, валюта, тип и время входят в бизнес-ключ и не меняются,
-- но лежат и здесь, чтобы сателлит был самодостаточным.
INSERT INTO raw_vault.sat_transaction
    (transaction_hk, hash_diff, event_date, load_dts, record_source,
     user_id, user_uuid, amount, currency, transaction_type, promo_code_id, status, created_at)
WITH batch AS (
    SELECT *,
        hex(MD5(concat_ws('|', ifNull(toString(user_id), ''), user_uuid, ifNull(toString(amount), ''), currency,
                          transaction_type, ifNull(toString(promo_code_id), ''), status,
                          ifNull(toString(created_at_unix), '')))) AS hash_diff
    FROM stg.transactions
    WHERE load_dts > {from_dts:DateTime64(3)} AND load_dts <= {to_dts:DateTime64(3)}
      AND event_date = {day:Date} AND is_valid_json = 1 AND created_at IS NOT NULL
)
SELECT transaction_hk, hash_diff, {day:Date}, min(load_dts), argMin(record_source, load_dts),
       argMin(user_id, load_dts), argMin(user_uuid, load_dts), argMin(amount, load_dts), argMin(currency, load_dts),
       argMin(transaction_type, load_dts), argMin(promo_code_id, load_dts), argMin(status, load_dts),
       assumeNotNull(argMin(created_at, load_dts))
FROM batch
WHERE (transaction_hk, hash_diff) NOT IN
      (SELECT transaction_hk, hash_diff FROM raw_vault.sat_transaction WHERE event_date = {day:Date})
GROUP BY transaction_hk, hash_diff;

INSERT INTO raw_vault.sat_transaction_source (transaction_hk, record_source, event_date, first_load_dts, object_key)
WITH batch AS (
    SELECT * FROM stg.transactions
    WHERE load_dts > {from_dts:DateTime64(3)} AND load_dts <= {to_dts:DateTime64(3)}
      AND event_date = {day:Date} AND is_valid_json = 1 AND created_at IS NOT NULL
)
SELECT transaction_hk, record_source, {day:Date}, min(load_dts), argMin(object_key, load_dts)
FROM batch
WHERE (transaction_hk, record_source) NOT IN
      (SELECT transaction_hk, record_source FROM raw_vault.sat_transaction_source WHERE event_date = {day:Date})
GROUP BY transaction_hk, record_source;
