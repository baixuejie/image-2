INSERT INTO runtime_settings (setting_key, setting_value, updated_at)
VALUES ('image.retention_days', '3', UTC_TIMESTAMP())
ON DUPLICATE KEY UPDATE setting_value = setting_value;
