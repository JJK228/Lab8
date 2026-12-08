SELECT entity, record_source, reject_reason, count() AS rows
FROM business_vault.v_stage_rejects
GROUP BY entity, record_source, reject_reason
