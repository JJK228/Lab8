-- Выполняется автоматически при ПЕРВОМ старте ClickHouse (пустой volume clickhouse-data).
-- Слои хранилища (Data Vault 2.0):
--   stg            - стейджинг: сырые записи из S3 и Kafka как есть + технические поля загрузки
--   raw_vault      - хабы, линки, сателлиты (без бизнес-правил, только hash keys / load_dts / record_source)
--   business_vault - вычисляемые сателлиты, бизнес-правила (дедуп, флаги тестовых пользователей, курсы)
--   marts          - витрины под дашборд
--   meta           - служебное: журнал загрузок, отметки о прочитанных файлах
CREATE DATABASE IF NOT EXISTS stg;
CREATE DATABASE IF NOT EXISTS raw_vault;
CREATE DATABASE IF NOT EXISTS business_vault;
CREATE DATABASE IF NOT EXISTS marts;
CREATE DATABASE IF NOT EXISTS meta;
