# courier-gateway

[![CI](https://github.com/ChumelRamirez/courier-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/ChumelRamirez/courier-gateway/actions/workflows/ci.yml)

The API gateway for **Courier**: the only public entry point. It serves REST and WebSockets to browsers, authenticates every call, and talks gRPC to the user, chat and notifications services behind it. It also serves a small web client.

> Part of [Courier](https://github.com/ChumelRamirez/courier-deploy): [deploy & architecture](https://github.com/ChumelRamirez/courier-deploy) · [proto](https://github.com/ChumelRamirez/courier-proto) · **gateway** · [user](https://github.com/ChumelRamirez/courier-user) · [chat](https://github.com/ChumelRamirez/courier-chat) · [notifications](https://github.com/ChumelRamirez/courier-notifications)

![Courier web client](docs/screenshot.png)

## Responsibilities

- **REST → gRPC translation** with consistent JSON (snake_case, via protojson) and gRPC-code → HTTP-status mapping (`NotFound` → 404, `PermissionDenied` → 403, `Unavailable` → 503…). Internal errors never leak details.
- **Authentication.** Verifies the user service's HS256 JWTs locally (signature, issuer, expiry), then checks a **Redis denylist** so `POST /auth/logout` revokes a token immediately on every replica.
- **WebSockets** (`/ws`) for sending messages and receiving `message`, `notification`, `ack` and `error` frames.
- **Rate limiting in Redis**, shared by all replicas: 20 login/register attempts per IP per minute, 20 messages per user per 10 s. If Redis is down the limiter fails open, so chat keeps working.
- **Presence.** Every open socket heartbeats `courier:presence:<user>` (hash field per socket, 60 s TTL).

## How live delivery scales across replicas

```
chat / notifications ──PUBLISH courier:user:<id>──▶ Redis ──▶ only the gateway pods holding that user's sockets
```

Each gateway pod keeps **one** Redis pub/sub connection. When a user's first socket connects to a pod, the hub `SUBSCRIBE`s to that user's channel; when their last socket closes, it `UNSUBSCRIBE`s. A user can have tabs open on different pods and every tab gets every message.

Back-pressure is explicit: each socket has a 64-frame buffer, and a client too slow to drain it is disconnected rather than allowed to block the hub. Sockets ping every 30 s, close when the token expires, and receive a `going away` close frame on shutdown so they reconnect to another pod. The web client reconnects with exponential backoff.

## Endpoints

See the [API table in courier-deploy](https://github.com/ChumelRamirez/courier-deploy#api). Health: `/healthz` (liveness), `/readyz` (Redis reachable).

## Run locally

The easiest path is the full stack from [courier-deploy](https://github.com/ChumelRamirez/courier-deploy) (`docker compose up`). To run the gateway on its own against running services:

```sh
JWT_SECRET=<same as courier-user> go run ./cmd/gateway
open http://localhost:8080
```

| Env | Default |
| --- | --- |
| `HTTP_ADDR` | `:8080` |
| `JWT_SECRET` | (required, shared with courier-user) |
| `REDIS_URL` | `redis://localhost:6379/0` |
| `USER_ADDR` / `CHAT_ADDR` / `NOTIFICATIONS_ADDR` | `localhost:50051` / `:50052` / `:50053` |
| `WS_ORIGIN_PATTERNS` | `localhost:*,127.0.0.1:*` (same-origin is always allowed) |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | (off) |

## Test

```sh
go test -race ./...
```

The tests need no infrastructure: they use [miniredis](https://github.com/alicebob/miniredis) and fake gRPC clients. They cover token verification and revocation, rate-limit windows, error mapping, and a WebSocket flow with two sockets for one user (fan-out, presence bookkeeping, send → ack, rate limiting, and unsubscribe when the last socket closes).

## License

MIT
