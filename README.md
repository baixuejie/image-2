# image-2

`image-2` 是 `gpt-image-2` 同步图片生成接口的异步任务包装服务。服务暴露 OpenAI 兼容的 Images API，但创建图片时会立即返回 `task_id`，客户端可以轮询任务状态，也可以在任务完成后接收回调。

设计说明见 `docs/superpowers/specs/2026-05-28-async-image-generation-design.md`。

## Docker 部署

先确认本机已安装 Docker 和 Docker Compose，然后在仓库根目录执行：

```sh
docker compose -f deployments/docker-compose.yml up --build -d
```

该命令会启动四个服务：

- `mysql`：MySQL 8.0，默认数据库为 `image2`，仅在 compose 网络内访问。
- `redis`：Redis 7，仅在 compose 网络内访问。
- `migrate`：一次性迁移任务，启动前执行 `migrations/` 下的数据库迁移。
- `image2`：应用服务，默认监听宿主机 `8080` 端口。

检查服务状态：

```sh
docker compose -f deployments/docker-compose.yml ps
curl http://127.0.0.1:8080/healthz
```

管理台地址：

```text
http://127.0.0.1:8080/admin
```

集成指导页面可公开访问：

```text
http://127.0.0.1:8080/admin/guide
```

默认管理员账号为 `admin`，默认密码为 `admin123`。生产环境必须通过环境变量覆盖默认密码和 session secret。

## 管理台功能

- `集成指导`：公开访问，展示业务 API 对接方式、文生图、图生图、任务查询、文件下载、回调和错误码说明。
- `用户维护`：管理员登录后访问，用于维护上游 API Key。这里的 Key 是 worker 调用上游图片服务时使用的 Key，不是业务客户端调用当前服务时需要传入的 Key。
- `日志查看`：管理员登录后访问，展示服务启动后的内存日志。
- `系统设置`：管理员登录后访问，用于设置上游地址、上游并发限制和图片保留天数。系统设置不配置 API Key。

业务接口不需要携带本服务 API Key，也不需要 `Authorization` 请求头。用户请求仍会进入 Redis 队列并立即返回 `task_id`；后台 worker 调用上游前会获取并发许可，实际同时调用上游的任务数不会超过 `upstream_concurrency_limit`。

`系统设置` 中的运行时配置会写入 MySQL 的 `runtime_settings` 表，保存后对新任务立即生效，不需要重启容器。图片默认保留 3 天，管理员可以在系统设置中调整。

## 上游 API Key

请登录 `/admin`，在 `用户维护` 页面添加上游 API Key。服务会保存该 Key 的 SHA-256 hash 用于列表展示和唯一性约束，同时保存明文上游 Key 供 worker 调用上游服务；列表不会回显明文 Key。

如果没有已启用的上游 API Key，新建图片任务会失败。添加 Key 后无需重启服务，后续新任务会使用已启用的 Key。

## 常用环境变量

Compose 文件支持通过环境变量覆盖容器配置：

- `IMAGE2_UPSTREAM_BASE_URL`：上游同步图片生成服务地址，默认 `http://host.docker.internal:9000`。
- `IMAGE2_UPSTREAM_CONCURRENCY_LIMIT`：上游并发限制默认值，默认 `32`；管理台保存后的数据库设置优先生效。
- `IMAGE2_SECRET_KEY`：回调密钥落库加密 key，要求为 base64 编码的 16、24 或 32 字节 AES key。
- `IMAGE2_STORAGE_LOCAL_FILE_URL_PREFIX`：返回给客户端的文件访问 URL 前缀，默认 `http://127.0.0.1:8080/v1/files`。
- `IMAGE2_MYSQL_DSN`：MySQL DSN，默认指向 compose 内的 `mysql:3306`，并包含迁移所需的 `multiStatements=true`。
- `IMAGE2_REDIS_ADDR`：Redis 地址，默认 `redis:6379`。
- `IMAGE2_ADMIN_USERNAME`：管理台管理员账号，默认 `admin`。
- `IMAGE2_ADMIN_PASSWORD`：管理台管理员密码，默认 `admin123`，生产环境必须覆盖。
- `IMAGE2_ADMIN_SESSION_SECRET`：管理台 cookie 签名密钥，生产环境必须设置为随机长字符串。

示例：

```sh
IMAGE2_UPSTREAM_BASE_URL="https://example-upstream.internal" \
IMAGE2_ADMIN_PASSWORD="replace-with-strong-password" \
IMAGE2_ADMIN_SESSION_SECRET="replace-with-random-session-secret" \
docker compose -f deployments/docker-compose.yml up --build -d
```

## 业务 API 示例

创建文生图任务：

```sh
curl -X POST http://127.0.0.1:8080/v1/images/generations \
  -H "Content-Type: application/json" \
  -d '{"model":"gpt-image-2","prompt":"一张干净的产品照片","n":1,"size":"1024x1024"}'
```

查询任务：

```sh
curl http://127.0.0.1:8080/v1/tasks/{task_id}
```

下载图片：

```sh
curl -L http://127.0.0.1:8080/v1/files/{file_id} -o output.png
```

更完整的接入说明见 `docs/images-api-integration-guide.md`，也可以访问 `/admin/guide`。

## 日志与停止服务

查看应用日志：

```sh
docker compose -f deployments/docker-compose.yml logs -f image2
```

停止服务：

```sh
docker compose -f deployments/docker-compose.yml down
```

如果需要同时删除 MySQL、Redis 和生成文件的数据卷：

```sh
docker compose -f deployments/docker-compose.yml down -v
```

## 本地开发

只启动依赖服务：

```sh
docker compose -f deployments/docker-compose.yml -f deployments/docker-compose.local.yml up -d mysql redis
go run ./cmd/server
```
