# 异步生图服务设计 (gpt-image-2)

- 日期：2026-05-28
- 状态：Draft（待评审）

## 1. 目标与背景

为调用方提供与 OpenAI Images API 入参/出参格式兼容的生图服务。底层调用的 gpt-image-2 是同步且耗时较长（30s–6min）的接口，调用方无法长时间挂起 HTTP 连接，因此本服务在中间层做异步化封装：

- 调用方提交生图请求 → 服务立即返回 `task_id`
- 调用方通过 **轮询** 或 **回调** 两种方式之一获取结果

## 2. 范围

### In Scope

- 文生图 `POST /v1/images/generations`
- 图生图 `POST /v1/images/edits`
- 任务查询 `GET /v1/tasks/{task_id}`
- 文件下载 `GET /v1/files/{file_id}`
- API Key 鉴权与按 Key 限流（rps + rpm）
- 任务持久化（MySQL）+ 队列（Redis Stream）+ Worker Pool
- 回调通知（HMAC 签名、指数退避重试）
- Prometheus 指标 + zap 结构化日志

### Out of Scope（v1 不做）

- 任务取消接口
- 多机/多容器部署（初期单机单进程）
- 对象存储集成（先用本地盘，后续可扩展）
- 任务级别的额度/计费（仅做限流）
- Web 控制台 / 仪表盘

## 3. 技术选型

| 维度 | 选型 | 备注 |
|---|---|---|
| 语言 | Go 1.22+ | IO 密集型高并发友好 |
| HTTP 框架 | Gin | 生态成熟、中间件丰富 |
| 任务队列 | Redis Stream + Consumer Group | 自带 ack/PEL/水平扩展 |
| 任务持久化 | MySQL 8.0 | 事实存储、审计 |
| 缓存 | Redis 7+ | 任务状态缓存 + 限流计数 |
| 图片存储 | 本地文件系统 | 单机部署，按日期分目录 |
| 鉴权 | API Key（SHA256 比对） | Header `Authorization: Bearer <key>` |
| 日志 | zap (JSON) | 结构化 |
| 指标 | Prometheus client | `/metrics` |
| 配置 | YAML + env 覆盖 | viper |

预估峰值 QPS 100–1000，单机单进程满足。

## 4. 接口契约（贴齐 OpenAI Images 标准）

请求体字段名/类型与 OpenAI Images API 一致，**仅响应中扩展 `task_id` 与 `status` 字段**用以承载异步语义。

### 4.1 文生图（创建任务）

`POST /v1/images/generations`

请求体：

```json
{
  "model": "gpt-image-2",
  "prompt": "A cute corgi astronaut on Mars",
  "n": 1,
  "size": "1024x1024",
  "quality": "high",
  "background": "auto",
  "output_format": "png",
  "response_format": "url",
  "style": "vivid",
  "user": "end-user-id"
}
```

可选请求头（开启回调）：

- `X-Callback-Url`: 完成后 POST 的目标 URL
- `X-Callback-Secret`: HMAC-SHA256 密钥（可选）

立即响应（HTTP 202）：

```json
{
  "task_id": "img_01HZX8K9PNQRSTVWXY",
  "status": "pending",
  "created": 1748428800,
  "data": []
}
```

### 4.2 图生图（创建任务）

`POST /v1/images/edits` （`multipart/form-data`）

字段名沿用 OpenAI 标准：

| 字段 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `image` | file（可重复，1–10） | 是 | 参考图 |
| `prompt` | string | 是 | 提示词 |
| `mask` | file | 否 | 遮罩 |
| `model` | string | 否 | 默认 `gpt-image-2` |
| `n` | int | 否 | 1–10 |
| `size` | string | 否 | `1024x1024` 等 |
| `quality` | string | 否 | `low`/`medium`/`high`/`auto` |
| `background` | string | 否 | `transparent`/`opaque`/`auto` |
| `output_format` | string | 否 | `png`/`jpeg`/`webp` |
| `response_format` | string | 否 | `url`/`b64_json` |
| `user` | string | 否 | end-user 标识 |

立即响应同 4.1。

### 4.3 查询任务

`GET /v1/tasks/{task_id}`

进行中：

```json
{ "task_id": "...", "status": "running", "created": 1748428800, "data": [] }
```

`status` 取值：`pending` / `running` / `success` / `failed`

成功（`data / created / usage` 与 OpenAI 同步响应一致）：

```json
{
  "task_id": "img_01HZX8K9PNQRSTVWXY",
  "status": "success",
  "created": 1748428800,
  "data": [
    { "url": "https://your-host/v1/files/img_xxx.png", "revised_prompt": "..." }
  ],
  "usage": {
    "total_tokens": 4096,
    "input_tokens": 256,
    "output_tokens": 3840,
    "input_tokens_details": { "text_tokens": 256, "image_tokens": 0 }
  }
}
```

当 `response_format=b64_json` 时 `data[i]` 用 `b64_json` 字段而非 `url`。

失败（沿用 OpenAI 错误体）：

```json
{
  "task_id": "...",
  "status": "failed",
  "created": 1748428800,
  "error": {
    "code": "upstream_timeout",
    "message": "Upstream gpt-image-2 timed out after 600s",
    "type": "server_error",
    "param": null
  }
}
```

### 4.4 文件下载

`GET /v1/files/{file_id}` → 返回二进制图片，Content-Type 与生成时一致。

### 4.5 回调通知

完成（成功或失败）时，若任务携带 `callback_url`，服务发起：

`POST {callback_url}`

请求体即 4.3 的成功/失败响应。

请求头：

- `Content-Type: application/json`
- `X-Signature: sha256=<hex(hmac_sha256(secret, body))>` （仅当任务设置了 secret）
- `X-Task-Id: <task_id>`

重试：指数退避 `1s, 5s, 30s, 2m, 10m`，最多 5 次；2xx 视为成功，其它视为失败。

### 4.6 状态机

```
PENDING ──(worker 取走)──► RUNNING ──(成功)──► SUCCESS
   │                          │
   │                          └──(失败/超时/重试耗尽)──► FAILED
```

### 4.7 错误码

| HTTP | type | code | 场景 |
|---|---|---|---|
| 400 | invalid_request_error | invalid_prompt | prompt 为空或超长 |
| 400 | invalid_request_error | invalid_size | size 不在白名单 |
| 400 | invalid_request_error | invalid_image | image 文件无效 |
| 401 | authentication_error | invalid_api_key | API Key 不存在/被禁用 |
| 404 | not_found_error | task_not_found | 查询不存在的 task_id |
| 404 | not_found_error | file_not_found | 文件不存在 |
| 429 | rate_limit_error | rate_limit_exceeded | 命中 rps/rpm |
| 500 | server_error | internal_error | 服务自身异常 |
| 502 | server_error | upstream_error | 上游 4xx/5xx |
| 504 | server_error | upstream_timeout | 上游超时 |

## 5. 数据模型

### 5.1 MySQL

```sql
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
```

`task_id` 与 `file_id` 使用 ULID（前缀 `img_`，如 `img_01HZX8K9PNQRSTVWXY`），保持时间有序，便于分页和排查。

### 5.2 Redis

| Key | 类型 | 用途 | TTL |
|---|---|---|---|
| `image:queue` | Stream | 任务队列，consumer group `workers` | — |
| `image:callback:queue` | Stream | 回调任务队列，consumer group `callback-workers` | — |
| `image:task:{taskId}` | String (JSON) | 任务最新状态缓存 | 1h |
| `image:ratelimit:{apiKeyId}:rps` | String counter | 每秒限流计数 | 2s |
| `image:ratelimit:{apiKeyId}:rpm` | String counter | 每分钟限流计数 | 70s |

### 5.3 本地图片目录

`/data/images/{YYYY}/{MM}/{DD}/{file_id}.{ext}`

按日期分目录避免单目录文件过多；图片清理策略由独立运维任务负责，不在本期范围。

## 6. 关键流程

### 6.1 创建任务

1. `AuthMiddleware`：解析 `Authorization: Bearer <key>` → SHA256 比对 → 加载 ApiKey 信息（带 1 分钟内存缓存）
2. `RateLimitMiddleware`：基于 Redis INCR + EXPIRE 检查 rps/rpm；超限返回 429
3. Handler：参数校验 → 生成 ULID `task_id`
4. INSERT `image_tasks`（status=PENDING，request_payload 原样存）
5. `XADD image:queue * task_id <id>`
6. 写 Redis 任务缓存（status=pending）
7. 返回 `202 { task_id, status: "pending", created, data: [] }`

兜底：若 MySQL 写成功但 XADD 失败，由后台 reaper goroutine 周期扫 `status=PENDING AND created_at < now()-60s` 的任务补投 Stream。

### 6.2 Worker 处理

1. `XREADGROUP GROUP workers worker-{n} COUNT 1 BLOCK 5s STREAMS image:queue >`
2. 读取 task_id → MySQL 加载完整任务
3. UPDATE status=RUNNING, started_at=now；刷新 Redis 缓存
4. 调上游 gpt-image-2，`context.WithTimeout(10min)`
5. 收到 image bytes → 写本地盘 → INSERT image_files（每张图）
6. UPDATE image_tasks 写入 result_payload + status=SUCCESS + finished_at；刷新 Redis 缓存
7. `XACK image:queue workers <entry_id>`
8. 若有 callback_url → `XADD image:callback:queue * task_id <id>`

### 6.3 失败与重试

两层重试，互不重叠：

- **Worker 内重试（不写 retry_count）**：单次出队期间发生上游 5xx / 超时 / 网络错，worker 在内存里重试最多 2 次，指数退避 5s/30s；仍失败则跳到下一条规则。上游 4xx 直接 status=FAILED，`error.type=invalid_request_error` / `upstream_error`，**不重试**。
- **Reaper 级重试（写 retry_count）**：worker panic / 进程崩溃导致 Stream PEL 中悬挂超过 15 分钟的 entry，由 reaper goroutine 用 `XAUTOCLAIM` 抢回重投；每次重投 `retry_count++`；超过 3 次直接标 FAILED 并 XACK。

所有更新 MySQL 与刷新 Redis 缓存的操作均以 `task_id` 作幂等键，重复处理同一条不会破坏状态。

### 6.4 宕机恢复

进程启动时执行一次：

- `XAUTOCLAIM image:queue workers boot-recover 0 0`：把所有悬挂消息认领出来
- `SELECT task_id FROM image_tasks WHERE status IN ('pending','running') AND created_at > now()-24h`：与 Stream 对齐，缺失的补 XADD（消费侧依赖 retry_count + 状态做幂等）

### 6.5 回调发送

独立的 callback worker 消费 `image:callback:queue`：

1. 读取 task_id → 加载任务
2. 计算 HMAC（如果有 secret）
3. POST 回调地址，10s 超时
4. 2xx → XACK
5. 非 2xx 或超时 → 按 `1s, 5s, 30s, 2m, 10m` 退避，第 N 次失败用延迟重投（XADD 时带延迟，或简单实现为单独的 retry stream + 时间戳）
6. 5 次仍失败 → 记 ERROR 日志，XACK 丢弃

## 7. 项目结构

```
image-2/
├── cmd/
│   └── server/main.go              # 进程入口，启动 Gin + worker
├── internal/
│   ├── api/
│   │   ├── handler_generation.go   # POST /v1/images/generations
│   │   ├── handler_edit.go         # POST /v1/images/edits
│   │   ├── handler_task.go         # GET  /v1/tasks/{id}
│   │   ├── handler_file.go         # GET  /v1/files/{id}
│   │   ├── middleware_auth.go
│   │   ├── middleware_ratelimit.go
│   │   └── errors.go               # OpenAI 风格错误响应
│   ├── task/
│   │   ├── model.go                # Task / Status 状态机
│   │   └── service.go              # CreateTask / QueryTask
│   ├── queue/
│   │   ├── producer.go             # XADD 封装
│   │   └── consumer.go             # XREADGROUP + reaper
│   ├── worker/
│   │   ├── pool.go                 # goroutine pool（默认 32）
│   │   └── processor.go            # 单任务处理逻辑
│   ├── upstream/
│   │   ├── client.go               # gpt-image-2 HTTP 客户端
│   │   └── types.go
│   ├── storage/
│   │   ├── mysql/
│   │   │   ├── task_repo.go
│   │   │   ├── apikey_repo.go
│   │   │   └── file_repo.go
│   │   ├── redis/
│   │   │   └── client.go
│   │   └── localfile/
│   │       └── store.go
│   ├── callback/
│   │   ├── sender.go               # HMAC 签名 + 指数退避
│   │   └── consumer.go
│   ├── ratelimit/
│   │   └── limiter.go
│   ├── auth/
│   │   └── apikey.go               # SHA256 + 内存缓存
│   ├── config/
│   │   └── config.go
│   ├── log/
│   │   └── logger.go
│   └── metrics/
│       └── prom.go
├── configs/
│   └── config.yaml
├── deployments/
│   └── docker-compose.yml          # mysql + redis（开发用）
├── go.mod
└── README.md
```

## 8. 配置

`configs/config.yaml`：

```yaml
server:
  addr: ":8080"
  read_timeout: 30s
  write_timeout: 30s

mysql:
  dsn: "user:pass@tcp(127.0.0.1:3306)/image2?parseTime=true&charset=utf8mb4"
  max_open_conns: 50
  max_idle_conns: 10

redis:
  addr: "127.0.0.1:6379"
  db: 0

worker:
  pool_size: 32
  upstream_timeout: 10m
  retry_max: 2

storage:
  local:
    base_dir: "/data/images"
    file_url_prefix: "https://your-host/v1/files"

upstream:
  base_url: "https://upstream.example.com"
  api_key: "${UPSTREAM_API_KEY}"

reaper:
  pending_timeout: 60s
  pel_timeout: 15m
```

环境变量覆盖：`UPSTREAM_API_KEY` 等敏感字段从 env 注入。

## 9. 可观测性

### 日志（zap JSON）

每条带 `task_id / api_key_id / status / latency_ms`，error 级别带 stack。

关键事件：`task_created`、`task_started`、`task_succeeded`、`task_failed`、`upstream_request`、`callback_sent`、`callback_failed`、`reaper_recovered`。

### Prometheus 指标（`/metrics`）

| 指标 | 类型 | 标签 |
|---|---|---|
| `image_tasks_created_total` | counter | `api_key`, `task_type` |
| `image_tasks_finished_total` | counter | `status` |
| `image_task_duration_seconds` | histogram | `status` |
| `upstream_request_duration_seconds` | histogram | `result` |
| `worker_pool_busy` | gauge | — |
| `worker_pool_size` | gauge | — |
| `queue_pending_length` | gauge | — |
| `queue_pel_length` | gauge | — |
| `ratelimit_rejected_total` | counter | `api_key`, `dim` (rps/rpm) |
| `callback_sent_total` | counter | `result` |

## 10. 测试策略

- **单元测试**：upstream client、ratelimit limiter、task service、callback signer、错误响应映射
- **集成测试**：使用 `dockertest` 起真实 MySQL + Redis；覆盖创建→查询→worker 处理→回调全链路；mock 上游用 `httptest.Server` 模拟成功 / 4xx / 5xx / 超时 / 慢响应
- **并发测试**：`go test -race`；并发 100 个创建请求验证 ULID 唯一性、Stream 不丢消息、限流计数准确
- **遵循 TDD**：每个核心模块先写表驱动测试，再实现

## 11. 安全考虑

- API Key 仅存 SHA256 hash；明文 key 仅在签发时返回一次
- 回调 secret 存数据库时使用对称加密（AES-GCM，密钥来自 env）
- HMAC 签名防回调伪造
- 文件下载接口校验 file_id 与请求 API Key 的归属（同一 task 的图只能由该 task 的 API Key 拉取）
- 上传图片大小限制（默认 10MB / 张），MIME 校验白名单 `image/png|jpeg|webp`
- 防 SSRF：callback_url 禁止内网地址（10/8、172.16/12、192.168/16、127/8、169.254/16）

## 12. 风险与权衡

| 风险 | 缓解 |
|---|---|
| 单机本地盘：节点损坏/磁盘满 → 图片丢失 | 监控磁盘使用率，日志告警；后续平滑迁移到对象存储 |
| 单机单进程：进程崩溃期间任务停滞 | systemd / supervisor 自动拉起；启动时 `XAUTOCLAIM` 恢复 |
| 上游 6min 长任务占用连接 | worker pool 限并发，配 `MaxIdleConnsPerHost`；超过 pool size 的任务在队列中等待 |
| Redis 单点故障 | 任务事实存储在 MySQL，Redis 仅做队列+缓存；故障时短期不可用，恢复后从 MySQL 重建队列 |
| 回调 URL 攻击者构造内网地址 | URL 解析 + 白名单段拒绝（见安全考虑） |

## 13. 后续演进（不在 v1）

- 切对象存储（S3/OSS/MinIO），打开多机部署
- 任务取消接口、批量查询接口
- 任务级别额度计费
- 多上游模型路由（gpt-image-2 之外的提供商）
- Web 控制台（任务列表、重放、手动重试）
