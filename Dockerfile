# syntax=docker/dockerfile:1

FROM golang:1.25-alpine AS builder

WORKDIR /src

ARG GOPROXY=https://goproxy.cn,direct
ENV GOPROXY=${GOPROXY}

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/image2-server ./cmd/server && \
    CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/image2-migrate ./cmd/migrate

FROM node:24-alpine AS admin-web

WORKDIR /src/web/admin
COPY web/admin/package.json web/admin/package-lock.json ./
RUN npm ci
COPY web/admin ./
RUN npm run build

FROM alpine:3.20

RUN apk add --no-cache ca-certificates && \
    addgroup -S image2 && adduser -S -G image2 image2

WORKDIR /app
COPY --from=builder /out/image2-server /usr/local/bin/image2-server
COPY --from=builder /out/image2-migrate /usr/local/bin/image2-migrate
COPY configs ./configs
COPY migrations ./migrations
COPY --from=admin-web /src/web/admin/dist ./web/admin/dist

RUN mkdir -p /app/data/images && chown -R image2:image2 /app

USER image2
EXPOSE 8080

ENTRYPOINT ["image2-server"]
CMD ["-config", "configs/config.docker.yaml"]
