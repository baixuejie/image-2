# Images API 集成指导

本文档面向业务接入方，说明如何调用 `image-2` 提供的异步图片生成接口。服务兼容 OpenAI Images API 的主要调用方式，但会把同步图片生成流程包装成异步任务：创建任务接口会立即返回 `task_id` 和 `pending` 状态，客户端随后通过任务查询接口轮询结果，或配置回调在任务结束后接收通知。

## 接入概览

- 业务接口统一使用 `/v1` 前缀。
- 业务接口不需要携带本服务 API Key，也不需要 `Authorization` 请求头。
- 上游 API Key 由管理员在 `/admin` 的 `用户维护` 页面维护，后台 worker 调用上游图片服务时使用。
- 系统设置页面只配置上游地址、上游并发限制和图片保留天数，不配置 API Key。
- 文生图接口：`POST /v1/images/generations`。
- 图生图接口：`POST /v1/images/edits`。
- 创建任务成功后返回 `202 Accepted`、`task_id` 和初始状态。
- 任务完成后，`result_payload.data` 中会包含生成文件 URL。
- 生成文件 URL 指向 `/v1/files/{file_id}`。
- 图片默认在服务器保留 3 天，管理员可在系统设置页面调整保留天数。

示例基础地址：

```text
http://127.0.0.1:8080
```

## 鉴权与上游 Key

当前服务的业务 API 不做客户端 API Key 鉴权。业务侧调用 `/v1/images/generations`、`/v1/images/edits`、`/v1/tasks/{task_id}` 和 `/v1/files/{file_id}` 时，不需要传 `Authorization`。

管理员需要先在后台 `用户维护` 页面添加至少一个已启用的上游 API Key。服务会保存该 Key 的 SHA-256 hash 用于列表展示和唯一性约束，同时保存明文上游 Key 供 worker 调用上游服务；列表不会回显明文 Key。

如果没有可用的上游 API Key，新任务无法正常调用上游服务。添加或启用上游 Key 后，不需要重启服务，后续新任务会自动使用已启用的 Key。

## 文生图

### 接口

```http
POST /v1/images/generations
Content-Type: application/json
```

### 请求参数

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `prompt` | string | 是 | 图片生成提示词，不能为空，最长 4000 字符。 |
| `model` | string | 否 | 上游模型名称，例如 `gpt-image-2`。 |
| `n` | number | 否 | 生成数量，默认 `1`，范围 `1-10`。 |
| `size` | string | 否 | 图片尺寸，默认 `1024x1024`。支持 `1024x1024`、`1024x1536`、`1536x1024`、`auto`。 |
| `quality` | string | 否 | 图片质量参数，透传给上游。 |
| `background` | string | 否 | 背景参数，透传给上游。 |
| `output_format` | string | 否 | 输出格式，透传给上游。 |
| `response_format` | string | 否 | 响应格式。默认返回 URL 并在服务器落地保存文件；如果请求 `b64_json`，服务不保存生成文件。 |
| `style` | string | 否 | 风格参数，透传给上游。 |
| `user` | string | 否 | 终端用户标识，透传给上游。 |

### 请求示例

```bash
curl -X POST http://127.0.0.1:8080/v1/images/generations \
  -H "Content-Type: application/json" \
  -d '{
    "model": "gpt-image-2",
    "prompt": "一张干净的产品照片",
    "n": 1,
    "size": "1024x1024"
  }'
```

### 创建任务响应

```json
{
  "created": 1710000000,
  "data": [],
  "status": "pending",
  "task_id": "task_xxxxxxxxxxxxxxxx"
}
```

创建任务接口只表示任务已入队，不代表图片已经生成完成。客户端需要使用 `task_id` 查询任务状态。

## 图生图

### 接口

```http
POST /v1/images/edits
Content-Type: multipart/form-data
```

### 请求参数

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `prompt` | string | 是 | 图片编辑提示词，不能为空，最长 4000 字符。 |
| `image` | file | 是 | 输入图片，支持 1-10 张 PNG/JPEG/WEBP，每张最大 10MB。 |
| `mask` | file | 否 | 遮罩图，支持 PNG/JPEG/WEBP，最大 10MB。 |
| `model` | string | 否 | 上游模型名称，例如 `gpt-image-2`。 |
| `n` | number | 否 | 生成数量，默认 `1`，范围 `1-10`。 |
| `size` | string | 否 | 图片尺寸，默认 `1024x1024`。支持 `1024x1024`、`1024x1536`、`1536x1024`、`auto`。 |
| `quality` | string | 否 | 图片质量参数，透传给上游。 |
| `background` | string | 否 | 背景参数，透传给上游。 |
| `output_format` | string | 否 | 输出格式，透传给上游。 |
| `response_format` | string | 否 | 响应格式。默认返回 URL 并在服务器落地保存文件；如果请求 `b64_json`，服务不保存生成文件。 |

### 请求示例

```bash
curl -X POST http://127.0.0.1:8080/v1/images/edits \
  -F "prompt=把背景改成白色摄影棚" \
  -F "image=@input.png" \
  -F "size=1024x1024"
```

如果需要上传多张输入图，可以重复传递 `image` 字段：

```bash
curl -X POST http://127.0.0.1:8080/v1/images/edits \
  -F "prompt=保持主体不变，替换背景风格" \
  -F "image=@input-1.png" \
  -F "image=@input-2.png"
```

### 创建任务响应

```json
{
  "created": 1710000000,
  "data": [],
  "status": "pending",
  "task_id": "task_xxxxxxxxxxxxxxxx"
}
```

## 查询任务

### 接口

```http
GET /v1/tasks/{task_id}
```

### 请求示例

```bash
curl http://127.0.0.1:8080/v1/tasks/{task_id}
```

### 任务状态

| 状态 | 说明 |
| --- | --- |
| `pending` | 任务已创建，等待 worker 消费。 |
| `running` | 任务正在执行。 |
| `success` | 任务执行成功，可读取 `result_payload`。 |
| `failed` | 任务执行失败，可读取 `error_payload`。 |

### 成功响应示例

```json
{
  "task_id": "task_xxxxxxxxxxxxxxxx",
  "status": "success",
  "result_payload": {
    "created": 1710000000,
    "data": [
      {
        "url": "http://127.0.0.1:8080/v1/files/img_xxxxxxxxxxxxxxxx"
      }
    ]
  },
  "error_payload": null
}
```

### 失败响应示例

```json
{
  "task_id": "task_xxxxxxxxxxxxxxxx",
  "status": "failed",
  "result_payload": null,
  "error_payload": {
    "type": "server_error",
    "code": "internal_error",
    "message": "upstream request failed"
  }
}
```

## 下载文件

### 接口

```http
GET /v1/files/{file_id}
```

### 请求示例

```bash
curl -L http://127.0.0.1:8080/v1/files/{file_id} -o output.png
```

### 访问规则

- 文件下载接口不需要 `Authorization` 请求头。
- 图片默认保留 3 天，管理员可在系统设置页面调整。
- 图片过期、文件不存在、所属任务已清理时，都会返回 `file_not_found`，避免泄露文件存在性。

## 回调

创建文生图或图生图任务时，可以通过请求头配置回调：

```http
X-Callback-Url: https://example.com/callback
X-Callback-Secret: your-callback-secret
```

任务进入 `success` 或 `failed` 终态后，服务会异步发送回调。

### 回调说明

- `X-Callback-Url`：接收任务终态通知的 HTTP/HTTPS 地址。
- `X-Callback-Secret`：用于生成回调签名。
- 生产环境建议同时设置 `IMAGE2_SECRET_KEY`，用于加密保存回调密钥。
- 回调地址不允许使用 loopback、内网、link-local 等 SSRF 风险地址。

### 带回调的请求示例

```bash
curl -X POST http://127.0.0.1:8080/v1/images/generations \
  -H "Content-Type: application/json" \
  -H "X-Callback-Url: https://example.com/image-callback" \
  -H "X-Callback-Secret: your-callback-secret" \
  -d '{
    "model": "gpt-image-2",
    "prompt": "一张干净的产品照片"
  }'
```

## 错误响应格式

接口错误响应统一为 JSON：

```json
{
  "error": {
    "code": "invalid_prompt",
    "message": "prompt is required.",
    "type": "invalid_request_error",
    "param": "prompt"
  }
}
```

字段说明：

| 字段 | 说明 |
| --- | --- |
| `error.code` | 具体错误码，业务侧建议主要根据该字段做分支处理。 |
| `error.message` | 可读错误信息，用于日志或调试。 |
| `error.type` | 错误类型，例如 `invalid_request_error`、`server_error`、`not_found_error`。 |
| `error.param` | 相关参数名；没有明确参数时为 `null`。 |

## 错误码

| HTTP | error.type | error.code | 说明 | 处理建议 |
| --- | --- | --- | --- | --- |
| 400 | `invalid_request_error` | `invalid_request` | 请求体格式错误，例如 JSON 或 multipart 解析失败。 | 检查 `Content-Type` 和请求体格式。 |
| 400 | `invalid_request_error` | `invalid_prompt` | `prompt` 缺失或超过 4000 字符。 | 传入非空 `prompt`，并控制长度。 |
| 400 | `invalid_request_error` | `invalid_n` | `n` 不在 `1-10` 范围内。 | 将 `n` 设置为 `1` 到 `10`。 |
| 400 | `invalid_request_error` | `invalid_size` | `size` 不受支持。 | 使用 `1024x1024`、`1024x1536`、`1536x1024` 或 `auto`。 |
| 400 | `invalid_request_error` | `invalid_image` | 图生图 `image` 数量错误、文件过大或读取失败。 | 上传 1-10 张图片，每张不超过 10MB。 |
| 400 | `invalid_request_error` | `invalid_image_type` | `image` 文件类型不支持，或声明类型与实际内容不一致。 | 上传有效 PNG、JPEG 或 WEBP 文件。 |
| 400 | `invalid_request_error` | `invalid_mask` | `mask` 文件过大或读取失败。 | 确认 `mask` 文件可读且不超过 10MB。 |
| 400 | `invalid_request_error` | `invalid_mask_type` | `mask` 文件类型不支持，或声明类型与实际内容不一致。 | 上传有效 PNG、JPEG 或 WEBP 遮罩文件。 |
| 400 | `invalid_request_error` | `invalid_callback_url` | 回调地址不允许访问，通常是协议不支持或命中 SSRF 防护。 | 使用公网可访问的 HTTP/HTTPS 回调地址。 |
| 404 | `not_found_error` | `task_not_found` | 任务不存在或已清理。 | 检查 `task_id` 是否正确，并确认任务未被清理。 |
| 404 | `not_found_error` | `file_not_found` | 文件不存在、所属任务已清理或图片已过期。 | 确认 `file_id` 和图片保留时间。 |
| 500 | `server_error` | `internal_error` | 服务内部错误、存储失败或上游调用失败。 | 查看管理后台日志，并检查上游配置、上游 API Key 和上游服务状态。 |

## 管理后台相关配置

管理员可在 `/admin` 登录后台后维护以下内容：

- 用户维护：添加、启用或禁用上游 API Key。该 Key 由 worker 调用上游服务时使用，业务客户端不需要传入。
- 日志查看：查看服务运行日志。
- 系统设置：配置上游地址、上游并发限制、图片保留天数。这里不配置 API Key。

默认管理员账号密码可通过环境变量覆盖：

```text
IMAGE2_ADMIN_USERNAME
IMAGE2_ADMIN_PASSWORD
IMAGE2_ADMIN_SESSION_SECRET
```

默认本地账号：

```text
用户名：admin
密码：admin123
```
