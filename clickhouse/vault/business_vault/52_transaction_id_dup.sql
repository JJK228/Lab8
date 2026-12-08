-- transaction_id, общий для нескольких разных транзакций. Совпадение S3 и Kafka сюда не попадает:
-- одно и то же событие из двух источников это один transaction_hk.
SELECT assumeNotNull(transaction_id) AS transaction_id, toUInt32(count()) AS tx_count
FROM raw_vault.hub_transaction
WHERE transaction_id IS NOT NULL
GROUP BY transaction_id
HAVING tx_count > 1
