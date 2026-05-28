CREATE TABLE api_keys (
  id              BIGINT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
  key_hash        CHAR(64) NOT NULL,
  name            VARCHAR(64) NOT NULL,
  rate_limit_rpm  INT NOT NULL DEFAULT 60,
  rate_limit_rps  INT NOT NULL DEFAULT 5,
  enabled         TINYINT(1) NOT NULL DEFAULT 1,
  created_at      DATETIME NOT NULL,
  UNIQUE KEY uk_key_hash (key_hash)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE image_tasks (
  task_id         VARCHAR(32) PRIMARY KEY,
  api_key_id      BIGINT UNSIGNED NOT NULL,
  status          ENUM('pending','running','success','failed') NOT NULL,
  task_type       ENUM('generation','edit') NOT NULL,
  request_payload JSON NOT NULL,
  callback_url    VARCHAR(512) NULL,
  callback_secret VARCHAR(128) NULL,
  result_payload  JSON NULL,
  error_payload   JSON NULL,
  created_at      DATETIME NOT NULL,
  started_at      DATETIME NULL,
  finished_at     DATETIME NULL,
  retry_count     TINYINT NOT NULL DEFAULT 0,
  KEY idx_apikey_created (api_key_id, created_at),
  KEY idx_status_created (status, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE image_files (
  id              BIGINT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
  file_id         VARCHAR(32) NOT NULL,
  task_id         VARCHAR(32) NOT NULL,
  index_in_task   TINYINT NOT NULL,
  local_path      VARCHAR(512) NOT NULL,
  mime_type       VARCHAR(32) NOT NULL,
  size_bytes      INT UNSIGNED NOT NULL,
  created_at      DATETIME NOT NULL,
  UNIQUE KEY uk_file_id (file_id),
  KEY idx_task (task_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
