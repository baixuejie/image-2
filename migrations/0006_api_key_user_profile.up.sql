ALTER TABLE api_keys
  ADD COLUMN username VARCHAR(64) NULL AFTER upstream_api_key,
  ADD COLUMN email VARCHAR(128) NULL AFTER username,
  ADD COLUMN display_name VARCHAR(128) NULL AFTER email,
  ADD COLUMN organization VARCHAR(128) NULL AFTER display_name,
  ADD COLUMN phone VARCHAR(64) NULL AFTER organization,
  ADD COLUMN remark TEXT NULL AFTER phone,
  ADD COLUMN updated_at DATETIME NULL AFTER created_at;

UPDATE api_keys SET username = name WHERE username IS NULL OR username = '';

