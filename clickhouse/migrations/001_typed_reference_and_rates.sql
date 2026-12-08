-- Миграция 001: типизированные поля курсов и справочников по реальным образцам строк,
-- исправленный ключ test_users (test_user_uuid), удаление заглушки stg.raw_events.
-- Нужна для volume, созданного до этой версии: на свежем volume init/020_stage.sql уже содержит
-- эти колонки, и все команды ниже ничего не меняют. Выполняется один раз (meta.schema_migrations).

DROP TABLE IF EXISTS stg.raw_events;

ALTER TABLE stg.exchange_rates ADD COLUMN IF NOT EXISTS update_id Nullable(Int64) DEFAULT toInt64OrNull(trim(BOTH '"' FROM JSONExtractRaw(payload, 'update_id')));
ALTER TABLE stg.exchange_rates ADD COLUMN IF NOT EXISTS rate_ts_unix Nullable(Int64) DEFAULT toInt64OrNull(trim(BOTH '"' FROM JSONExtractRaw(payload, 'timestamp')));
ALTER TABLE stg.exchange_rates ADD COLUMN IF NOT EXISTS rate_ts Nullable(DateTime('UTC')) DEFAULT if(rate_ts_unix IS NULL, NULL, toDateTime(if(rate_ts_unix > 100000000000, intDiv(rate_ts_unix, 1000), rate_ts_unix), 'UTC'));
ALTER TABLE stg.exchange_rates ADD COLUMN IF NOT EXISTS rate_tgrk_punk Nullable(Decimal(18, 8)) DEFAULT toDecimal64OrNull(trim(BOTH '"' FROM JSONExtractRaw(payload, 'rate_tgrk_punk')), 8);
ALTER TABLE stg.exchange_rates ADD COLUMN IF NOT EXISTS rate_tgrk_rub Nullable(Decimal(18, 8)) DEFAULT toDecimal64OrNull(trim(BOTH '"' FROM JSONExtractRaw(payload, 'rate_tgrk_rub')), 8);
ALTER TABLE stg.exchange_rates ADD COLUMN IF NOT EXISTS rate_update_bk String DEFAULT concat_ws('|', ifNull(toString(update_id), ''), ifNull(toString(rate_ts_unix), ''));
ALTER TABLE stg.exchange_rates ADD COLUMN IF NOT EXISTS rate_update_hk String DEFAULT hex(MD5(rate_update_bk));

ALTER TABLE stg.users ADD COLUMN IF NOT EXISTS is_test_user Nullable(UInt8) DEFAULT multiIf( lower(trim(BOTH '"' FROM JSONExtractRaw(payload, 'is_test_user'))) IN ('true', '1'), 1, lower(trim(BOTH '"' FROM JSONExtractRaw(payload, 'is_test_user'))) IN ('false', '0'), 0, NULL);

ALTER TABLE stg.promo_codes ADD COLUMN IF NOT EXISTS code String DEFAULT trim(JSONExtractString(payload, 'code'));
ALTER TABLE stg.promo_codes ADD COLUMN IF NOT EXISTS max_uses Nullable(Int64) DEFAULT toInt64OrNull(trim(BOTH '"' FROM JSONExtractRaw(payload, 'max_uses')));
ALTER TABLE stg.promo_codes ADD COLUMN IF NOT EXISTS expiry_date_raw String DEFAULT trim(BOTH '"' FROM JSONExtractRaw(payload, 'expiry_date'));
ALTER TABLE stg.promo_codes ADD COLUMN IF NOT EXISTS expiry_date Nullable(Date) DEFAULT toDate(parseDateTimeBestEffortOrNull(expiry_date_raw, 'UTC'));

-- В старых строках user_uuid уже записан по старому правилу, поэтому пересчитываем.
ALTER TABLE stg.test_users MODIFY COLUMN user_uuid String DEFAULT lower(trim(multiIf( JSONHas(payload, 'test_user_uuid'), JSONExtractString(payload, 'test_user_uuid'), JSONHas(payload, 'user_uuid'), JSONExtractString(payload, 'user_uuid'), JSONHas(payload, 'uuid'), JSONExtractString(payload, 'uuid'), trim(BOTH '"' FROM trim(payload)))));
-- MATERIALIZE COLUMN не перезаписывает уже сохранённые значения, поэтому UPDATE.
ALTER TABLE stg.test_users UPDATE user_uuid = lower(trim(multiIf( JSONHas(payload, 'test_user_uuid'), JSONExtractString(payload, 'test_user_uuid'), JSONHas(payload, 'user_uuid'), JSONExtractString(payload, 'user_uuid'), JSONHas(payload, 'uuid'), JSONExtractString(payload, 'uuid'), trim(BOTH '"' FROM trim(payload))))) WHERE 1 SETTINGS mutations_sync = 1;
ALTER TABLE stg.test_users UPDATE user_hk = if(user_uuid = '', '', hex(MD5(user_uuid))) WHERE 1 SETTINGS mutations_sync = 1;
