-- Отмены -> hub_cancellation, sat_cancellation. Связь с транзакцией строит business vault.

INSERT INTO raw_vault.hub_cancellation (cancellation_hk, cancellation_bk, cancellation_id, load_dts, record_source)
SELECT cancellation_hk, any(cancellation_bk), any(cancellation_id), min(load_dts), argMin(record_source, load_dts)
FROM stg.cancellations
WHERE load_dts > {from_dts:DateTime64(3)} AND load_dts <= {to_dts:DateTime64(3)}
  AND is_valid_json = 1 AND (cancellation_id IS NOT NULL OR original_transaction_id IS NOT NULL)
  AND cancellation_hk NOT IN (SELECT cancellation_hk FROM raw_vault.hub_cancellation)
GROUP BY cancellation_hk;

INSERT INTO raw_vault.sat_cancellation
    (cancellation_hk, hash_diff, load_dts, record_source,
     original_transaction_id, reason, cancelled_at, cancelled_at_raw, refund_amount)
WITH batch AS (
    SELECT *, hex(MD5(concat_ws('|', ifNull(toString(original_transaction_id), ''), reason, cancelled_at_raw,
                                ifNull(toString(refund_amount), '')))) AS hash_diff
    FROM stg.cancellations
    WHERE load_dts > {from_dts:DateTime64(3)} AND load_dts <= {to_dts:DateTime64(3)}
      AND is_valid_json = 1 AND (cancellation_id IS NOT NULL OR original_transaction_id IS NOT NULL)
)
SELECT cancellation_hk, hash_diff, min(load_dts), argMin(record_source, load_dts),
       argMin(original_transaction_id, load_dts), argMin(reason, load_dts), argMin(cancelled_at, load_dts),
       argMin(cancelled_at_raw, load_dts), argMin(refund_amount, load_dts)
FROM batch
WHERE (cancellation_hk, hash_diff) NOT IN (SELECT cancellation_hk, hash_diff FROM raw_vault.sat_cancellation)
GROUP BY cancellation_hk, hash_diff;
