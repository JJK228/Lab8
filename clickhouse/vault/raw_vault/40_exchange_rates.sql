-- Обновления курсов -> ref_exchange_rate (одно обновление = одна строка, S3 и Kafka склеиваются по rate_update_hk).

INSERT INTO raw_vault.ref_exchange_rate
    (rate_update_hk, update_id, rate_ts, rate_tgrk_punk, rate_tgrk_rub, file_date, load_dts, record_source)
SELECT rate_update_hk, any(update_id), assumeNotNull(any(rate_ts)), argMin(rate_tgrk_punk, load_dts),
       argMin(rate_tgrk_rub, load_dts), min(file_date), min(load_dts), argMin(record_source, load_dts)
FROM stg.exchange_rates
WHERE load_dts > {from_dts:DateTime64(3)} AND load_dts <= {to_dts:DateTime64(3)}
  AND is_valid_json = 1 AND rate_ts IS NOT NULL
  AND rate_update_hk NOT IN (SELECT rate_update_hk FROM raw_vault.ref_exchange_rate)
GROUP BY rate_update_hk;
