# image-2

Async wrapper service for the gpt-image-2 model. Exposes an OpenAI-compatible
Images API but returns a `task_id` immediately; clients poll or receive a
callback when the upstream synchronous generation finishes.

See `docs/superpowers/specs/2026-05-28-async-image-generation-design.md`.

## Quickstart

```sh
docker compose -f deployments/docker-compose.yml up -d
go run ./cmd/server
```
