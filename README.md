# Enterprise AI Gateway

A high-throughput, low-latency reverse proxy built in Go + Fiber that sits in front of business microservices and AI endpoints. It centralises authentication, authorisation, rate limiting, load balancing, observability, and audit logging — so individual upstream services do not need to implement any of these themselves.

---

## Features

| Category | Capabilities |
|----------|-------------|
| **Auth** | JWT RS256 (JWKS), SHA-256-hashed API keys, static admin token for dev |
| **Authorisation** | Scope-based RBAC per route; IP CIDR allowlist per route |
| **Load Balancing** | Round-robin, weighted, least-connections, IP-hash, random |
| **Rate Limiting** | Per-tenant per-route Redis sliding-window; returns `Retry-After` |
| **Circuit Breaker** | Per-upstream gobreaker; fast-fail while open; automatic half-open probe |
| **AI Routing** | Model aliasing, token-budget enforcement per tenant/minute, cost tagging |
| **Observability** | Prometheus metrics on `:9090`; four pre-built Grafana dashboards |
| **Audit Logging** | Every request published async to Kafka; Elasticsearch indexing via ILM |
| **Admin API** | Full CRUD for tenants, services, upstreams, routes, API keys |
| **Health** | `/healthz` liveness; `/readyz` readiness (checks Redis + PostgreSQL) |

---

## Architecture

```
Clients (web / mobile / B2B)
        │
        ▼
┌──────────────────────────────────────────────────────┐
│               Gateway (Go + Fiber v2)                │
│                                                      │
│  RequestID → RateLimit → Auth → Authorize → CORS     │
│  → Timeout → Metrics → CircuitBreaker → Proxy        │
│  → ResponseLogger (async Kafka)                      │
└──────────────┬───────────────────────────────────────┘
               │
    ┌──────────┼──────────┐
    ▼          ▼          ▼
Business    AI Services  Admin API
Backends    (LLM/ML)     (internal)

Shared Infrastructure
┌──────────┐  ┌──────────┐  ┌──────────────────┐  ┌───────────────┐
│  Redis   │  │ Postgres │  │  Kafka (3-broker) │  │ Elasticsearch │
│  cache   │  │ registry │  │  audit + logs     │  │  log search   │
└──────────┘  └──────────┘  └──────────────────┘  └───────────────┘

Observability
┌────────────┐   ┌─────────────────────────────┐
│ Prometheus │──▶│ Grafana (4 dashboards)      │
└────────────┘   └─────────────────────────────┘
```

For the full architecture doc, sequence diagrams, and data model see [architecture.md](architecture.md).

---

## Quick Start

### Prerequisites

- Go 1.25+
- Docker + Docker Compose
- `psql` client (optional, for direct DB access)

### 1 — Start infrastructure

```bash
# Kafka, PostgreSQL, Redis, Elasticsearch, Kibana
docker compose -f infra/docker-compose-infra.yml up -d

# Prometheus + Grafana
docker compose -f infra/docker-compose-monitoring.yml up -d
```

Verify all containers are healthy:

```bash
docker ps --format 'table {{.Names}}\t{{.Status}}\t{{.Ports}}'
```

### 2 — Configure environment

Copy and edit the env file:

```bash
cp .env.example .env   # or edit .env directly
```

Minimum required variables:

```env
ADMIN_TOKEN=dev-secret            # static bypass for /admin in local dev
POSTGRES_DSN=postgres://user:pass@localhost:5432/gateway?sslmode=disable
HTTP_ADDR=:8090
HEALTH_CHECK_INTERVAL=5s
```

### 3 — Run the gateway

```bash
go run ./cmd/server/
```

The process auto-applies database migrations on startup (v1–v7) and begins listening on `:8090`. Metrics are served on `:9090/metrics`.

### 4 — Verify

```bash
curl http://localhost:8090/healthz   # → {"status":"ok"}
curl http://localhost:8090/readyz    # → {"status":"ok"} once DB+Redis are reachable
```

---

## End-to-End Test Flow

The following walks through registering a backend service and sending traffic through the gateway.

### Create a tenant

```bash
TENANT=$(curl -s -X POST http://localhost:8090/admin/tenants \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer dev-secret" \
  -d '{"name":"acme","rate_limit_rpm":1000}' | jq -r '.id')

echo "Tenant: $TENANT"
```

### Issue an API key

```bash
API_KEY=$(curl -s -X POST http://localhost:8090/admin/tenants/$TENANT/api-keys \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer dev-secret" \
  -d '{"name":"dev-key","scopes":["read","write"]}' | jq -r '.key')

echo "API Key: $API_KEY"
```

The raw key is shown **once** at issuance. Only its SHA-256 hash is stored.

### Register a backend service

```bash
SERVICE=$(curl -s -X POST http://localhost:8090/admin/services \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer dev-secret" \
  -d '{
    "name": "httpbin",
    "type": "backend",
    "description": "HTTP testing service",
    "upstreams": [
      {"url": "https://httpbin.org", "weight": 100, "health_check_path": "/get"}
    ],
    "routes": [
      {
        "path_prefix":    "/test",
        "methods":        ["GET","POST"],
        "strip_prefix":   true,
        "auth_required":  true,
        "lb_strategy":    "round_robin",
        "rate_limit_rpm": 500,
        "timeout_ms":     10000
      }
    ]
  }' | jq -r '.id')

echo "Service: $SERVICE"
```

### Send traffic

```bash
curl -s http://localhost:8090/test/get \
  -H "X-API-Key: $API_KEY" | jq .
```

The gateway authenticates the API key, enforces rate limiting, selects an upstream via round-robin, proxies the request, and asynchronously publishes an access event to Kafka.

### Generate load for metrics

```bash
for i in $(seq 1 200); do
  curl -s http://localhost:8090/test/get -H "X-API-Key: $API_KEY" -o /dev/null
done
```

---

## Observability

### Prometheus

Available at [http://localhost:9091](http://localhost:9091) (exposed via monitoring compose).

Useful queries:

```promql
# Request rate per route
sum by (route) (rate(gateway_requests_total[1m]))

# P99 latency
histogram_quantile(0.99, sum by (le) (rate(gateway_request_duration_seconds_bucket[5m])))

# Error rate
sum(rate(gateway_requests_total{status_code=~"5.."}[5m]))
  / sum(rate(gateway_requests_total[5m]))
```

### Grafana

Available at [http://localhost:3000](http://localhost:3000) (anonymous access, Admin role).

Pre-provisioned dashboards:

| Dashboard | Content |
|-----------|---------|
| **Gateway Overview** | RPS, P50/P95/P99 latency, error rate, in-flight requests |
| **Upstream Health** | Circuit breaker states, health check pass/fail per upstream |
| **Auth & Security** | Auth failures by reason, rate-limit rejections, top denied tenants |
| **AI Usage** | Token spend per tenant/model, cost projection, budget utilisation |

The default home dashboard is Gateway Overview.

### Key Metrics

| Metric | Type | Description |
|--------|------|-------------|
| `gateway_requests_total` | Counter | Labelled by method, route, upstream, status_code, tenant |
| `gateway_request_duration_seconds` | Histogram | Full proxy latency per route |
| `gateway_requests_in_flight` | Gauge | Current in-flight proxied requests |
| `gateway_upstream_health` | Gauge | 1 = healthy, 0 = unhealthy, per upstream |
| `gateway_circuit_breaker_state` | Gauge | 0 = closed, 1 = open, 2 = half-open |
| `gateway_ratelimit_rejected_total` | Counter | Rate-limited requests per tenant/route |
| `gateway_auth_failures_total` | Counter | Auth failures by reason and HTTP method |
| `gateway_ai_tokens_total` | Counter | Token usage by model, tenant, type (input/output) |
| `gateway_kafka_publish_errors_total` | Counter | Kafka publish failures per topic |

---

## Admin API Reference

All `/admin` endpoints require `Authorization: Bearer <ADMIN_TOKEN>` in local dev, or a JWT with `admin:*` scopes in production.

### Tenants

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/admin/tenants` | Create tenant |
| `GET` | `/admin/tenants` | List tenants |
| `GET` | `/admin/tenants/:id` | Get tenant |
| `DELETE` | `/admin/tenants/:id` | Delete tenant |
| `POST` | `/admin/tenants/:id/api-keys` | Issue API key |
| `DELETE` | `/admin/tenants/:id/api-keys/:key_id` | Revoke API key |

### Services

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/admin/services` | Register service with upstreams and routes |
| `GET` | `/admin/services` | List services |
| `GET` | `/admin/services/:id` | Get service |
| `DELETE` | `/admin/services/:id` | Remove service (cascades upstreams + routes) |

### Upstreams

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/admin/services/:id/upstreams` | Add upstream to service |
| `DELETE` | `/admin/upstreams/:id` | Remove upstream |

### Routes

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/admin/services/:id/routes` | Add route to service |
| `DELETE` | `/admin/routes/:id` | Remove route |

---

## Configuration Reference

All values are read from environment variables (`.env` is loaded automatically).

| Variable | Default | Description |
|----------|---------|-------------|
| `HTTP_ADDR` | `:8080` | Main listener address |
| `METRICS_ADDR` | `:9090` | Internal metrics endpoint |
| `ADMIN_TOKEN` | — | Static bypass token for `/admin` (local dev only) |
| `POSTGRES_DSN` | — | `postgres://user:pass@host:5432/db?sslmode=disable` |
| `REDIS_ADDR` | `localhost:6379` | Redis address |
| `KAFKA_BROKERS` | — | Comma-separated broker list |
| `ELASTICSEARCH_ADDRESSES` | `http://localhost:9200` | ES node list |
| `ELASTICSEARCH_USERNAME` | — | ES basic auth user |
| `ELASTICSEARCH_PASSWORD` | — | ES basic auth password |
| `JWT_JWKS_URL` | — | JWKS endpoint for public key fetch |
| `JWT_ISSUER` | — | Expected `iss` claim |
| `JWT_AUDIENCE` | — | Expected `aud` claim |
| `HEALTH_CHECK_INTERVAL` | `10s` | Upstream active probe interval |
| `CIRCUIT_BREAKER_THRESHOLD` | `5` | Consecutive failures to open circuit |
| `CIRCUIT_BREAKER_TIMEOUT` | `30s` | Open → HalfOpen wait duration |
| `SHUTDOWN_TIMEOUT` | `10s` | Graceful drain window on SIGTERM |

---

## Testing

```bash
# Unit tests
go test ./...

# With race detector
go test -race ./...

# Verbose output
go test -v ./internal/...

# Integration tests (requires running infra)
go test -v ./test/integration/...

# Benchmark proxy throughput
go test -bench=. -benchmem ./test/bench/...
```

---

## Project Structure

```
gateway/
├── cmd/server/              # Entry point: wires config → app → listen
├── internal/
│   ├── app/                 # Fiber app factory, middleware wiring, migrations
│   ├── admin/               # Admin REST handlers and route registration
│   ├── auth/                # JWT RS256 verifier, API key service, JWKS client
│   ├── cache/               # Redis client and typed helpers
│   ├── circuitbreaker/      # gobreaker wrapper
│   ├── events/              # Kafka async batch producer, topic constants
│   ├── loadbalancer/        # round-robin, weighted, least-conn, ip-hash, random
│   ├── logging/             # Kafka→Elasticsearch log shipper, ILM index naming
│   ├── metrics/             # Prometheus metric descriptors
│   ├── middleware/          # Auth, authorize, rate-limit, metrics, CORS, timeout, …
│   ├── models/              # Domain structs (Service, Route, Tenant, APIKey, Event)
│   ├── proxy/               # fasthttp reverse proxy, header transformer
│   └── registry/            # Service registry (PostgreSQL + Redis cache), health checks
├── infra/
│   ├── docker-compose-infra.yml        # Kafka, PostgreSQL, Redis, Elasticsearch
│   ├── docker-compose-monitoring.yml   # Prometheus, Grafana
│   ├── prometheus/                     # prometheus.yml, alerts.yml
│   └── grafana/
│       ├── provisioning/               # Grafana datasource + dashboard provider config
│       └── dashboards/                 # gateway-overview, upstream-health, auth-security, ai-usage
├── migrations/              # Reference SQL files (applied in-code via migrate.go)
├── test/
│   ├── integration/         # End-to-end gateway tests
│   └── bench/               # Proxy throughput benchmarks
├── .env                     # Local dev environment variables
├── go.mod
└── architecture.md          # Full design doc with sequence diagrams
```

---

## Technology Stack

| Component | Choice | Why |
|-----------|--------|-----|
| HTTP framework | Fiber v2 + fasthttp | Zero-allocation path; ~2–3× throughput vs `net/http` for proxy workloads |
| Database | PostgreSQL 15 + pgx/v5 | ACID service registry; pgx is the fastest Go PG driver |
| Cache | Redis 7 | Sub-millisecond latency; atomic INCR for rate limiting |
| Event bus | Apache Kafka | Durable, replayable; decouples gateway from log shipper |
| Log storage | Elasticsearch 7 + ILM | Full-text search; automatic hot/warm/cold/delete lifecycle |
| Auth tokens | JWT RS256 | Public-key-only verification; no secret sharing across replicas |
| Key hashing | SHA-256 | Raw API key never persisted; shown once at issuance |
| Circuit breaker | sony/gobreaker | Battle-tested; thin wrapper adds per-instance state |
| Metrics | Prometheus + Grafana | De facto standard in Go/Kubernetes ecosystem |
| Structured logging | zap | Zero-allocation JSON logger |
| Concurrency | automaxprocs | Automatically sets `GOMAXPROCS` to cgroup CPU quota in containers |

---

## Security Notes

- **API keys**: raw key is returned once at issuance and never stored; only the SHA-256 hash is persisted.
- **JWT**: gateway holds only the JWKS public key; private key never leaves the identity provider.
- **Admin token**: `ADMIN_TOKEN` in `.env` is for local development only. In production, remove it and enforce JWT with `admin:*` scopes on a separate internal ingress.
- **Upstream credentials**: `upstream_api_key` on AI services is injected by the gateway and never forwarded from the client — client auth headers are stripped before proxying.
- **Audit trail**: all auth events are published to the `gateway.auth` Kafka topic with 30-day retention.

---

## Production Checklist

- [ ] Remove `ADMIN_TOKEN` from environment; use JWT `admin:*` scopes behind an internal ingress
- [ ] Set `JWT_JWKS_URL`, `JWT_ISSUER`, `JWT_AUDIENCE` to your identity provider
- [ ] Switch Redis to Redis Cluster or Sentinel for HA
- [ ] Scale Kafka to 3 brokers with replication factor ≥ 2 (already in infra compose)
- [ ] Set Elasticsearch credentials and enable TLS
- [ ] Configure Prometheus `AlertManager` receivers (Slack/PagerDuty) for the pre-built alert rules
- [ ] Enable TLS termination at the ingress layer (or pass a TLS config to Fiber)
- [ ] Set `GF_AUTH_ANONYMOUS_ENABLED=false` in Grafana and configure OIDC/LDAP
- [ ] Tune `CIRCUIT_BREAKER_THRESHOLD` and `HEALTH_CHECK_INTERVAL` per upstream SLA
