# Enterprise AI & Business Gateway — Architecture

## Table of Contents

1. [Overview](#1-overview)
2. [Goals & Non-Goals](#2-goals--non-goals)
3. [High-Level Architecture](#3-high-level-architecture)
4. [Component Breakdown](#4-component-breakdown)
   - 4.1 [Gateway Core (Fiber)](#41-gateway-core-fiber)
   - 4.2 [Middleware Pipeline](#42-middleware-pipeline)
   - 4.3 [Auth Subsystem](#43-auth-subsystem)
   - 4.4 [Load Balancer](#44-load-balancer)
   - 4.5 [Service Registry](#45-service-registry)
   - 4.6 [Cache Layer (Redis)](#46-cache-layer-redis)
   - 4.7 [Event Bus (Kafka)](#47-event-bus-kafka)
   - 4.8 [Log Pipeline (Elasticsearch)](#48-log-pipeline-elasticsearch)
   - 4.9 [Observability (Prometheus + Grafana)](#49-observability-prometheus--grafana)
5. [Directory Structure](#5-directory-structure)
6. [Data Models](#6-data-models)
7. [Sequence Diagrams](#7-sequence-diagrams)
   - 7.1 [Authenticated API Request](#71-authenticated-api-request)
   - 7.2 [API Key Issuance](#72-api-key-issuance)
   - 7.3 [Service Registration](#73-service-registration)
   - 7.4 [AI Service Request with Token Budget](#74-ai-service-request-with-token-budget)
   - 7.5 [Circuit Breaker Trip & Recovery](#75-circuit-breaker-trip--recovery)
   - 7.6 [Rate Limit Exceeded](#76-rate-limit-exceeded)
   - 7.7 [Log Shipping Pipeline](#77-log-shipping-pipeline)
   - 7.8 [Metrics Scrape](#78-metrics-scrape)
8. [Scalability Design](#8-scalability-design)
9. [Security Design](#9-security-design)
10. [Configuration Reference](#10-configuration-reference)
11. [Technology Decisions](#11-technology-decisions)

---

## 1. Overview

This gateway is a **high-throughput, low-latency reverse proxy** built on Go + Fiber (fasthttp underneath) that sits in front of:
- Internal business microservices (payment, order, user, inventory, …)
- External and internal AI services (LLM APIs, embedding models, inference endpoints)

It centralises authentication, authorisation, rate limiting, load balancing, observability, and audit logging so that individual upstream services do not need to implement these themselves.

```
Clients (web / mobile / B2B)
        │
        ▼
┌──────────────────────┐
│  Enterprise Gateway  │  ← this system
│  (Go + Fiber)        │
└──────────────────────┘
   │          │
   ▼          ▼
Business    AI Services
Backends    (OpenAI, Anthropic,
            internal LLMs, …)
```

---

## 2. Goals & Non-Goals

### Goals

| # | Goal |
|---|------|
| G1 | Sub-millisecond overhead on the hot path (auth hit from cache, direct proxy) |
| G2 | Horizontal scale-out with zero shared mutable state in the gateway process |
| G3 | Centralised AuthN (JWT RS256 / API keys) and AuthZ (RBAC scopes) |
| G4 | Per-tenant, per-route rate limiting backed by Redis sliding window |
| G5 | Pluggable load-balancing strategies: round-robin, weighted, least-connections |
| G6 | Circuit breaker per upstream to prevent cascade failures |
| G7 | Async, non-blocking audit event stream via Kafka |
| G8 | Full structured request/response logs shipped to Elasticsearch |
| G9 | RED metrics (Rate, Errors, Duration) exposed to Prometheus; dashboards in Grafana |
| G10 | AI-specific routing: token budget enforcement, model aliasing, cost tagging |

### Non-Goals

- This gateway does **not** transform business logic — it is a transparent proxy.
- This gateway does **not** store user data beyond session tokens (managed by upstream identity provider).
- Service mesh sidecar functionality (that is left to Istio/Envoy if needed at the mesh layer).

---

## 3. High-Level Architecture

```
┌─────────────────────────────────────────────────────────────────────────┐
│                          CLIENT LAYER                                   │
│  Web App / Mobile / Partner API / CLI                                  │
└────────────────────────────┬────────────────────────────────────────────┘
                             │ HTTPS / HTTP2
┌────────────────────────────▼────────────────────────────────────────────┐
│                     GATEWAY CLUSTER (stateless)                         │
│                                                                         │
│  ┌──────────────┐   ┌──────────────┐   ┌──────────────┐                │
│  │  Gateway #1  │   │  Gateway #2  │   │  Gateway #N  │  ← Kubernetes  │
│  │  :8080       │   │  :8080       │   │  :8080       │    HPA or      │
│  └──────┬───────┘   └──────┬───────┘   └──────┬───────┘    bare-metal  │
│         └──────────────────┴──────────────────┘            replicas    │
│                             │                                           │
│  ┌──────────────────────────▼──────────────────────────────────────┐    │
│  │                    MIDDLEWARE PIPELINE                          │    │
│  │  RequestID → RateLimit → Auth → CORS → Timeout → Metrics →     │    │
│  │  CircuitBreaker → LoadBalancer → Proxy → ResponseLogger        │    │
│  └─────────────────────────────────────────────────────────────────┘    │
└────────────────────────────┬────────────────────────────────────────────┘
                             │
          ┌──────────────────┼──────────────────┐
          │                  │                  │
          ▼                  ▼                  ▼
   ┌─────────────┐   ┌──────────────┐   ┌──────────────┐
   │  Business   │   │  AI Services │   │  Admin API   │
   │  Backends   │   │  (LLM / ML)  │   │  (internal)  │
   └─────────────┘   └──────────────┘   └──────────────┘

SHARED INFRASTRUCTURE
┌──────────┐  ┌──────────┐  ┌─────────────────┐  ┌───────────────────┐
│  Redis   │  │ Postgres │  │  Kafka (3-node)  │  │  Elasticsearch    │
│ (cache,  │  │ (service │  │  (audit events,  │  │  + Kibana         │
│  rl,     │  │  registry│  │   logs, metrics) │  │  (log search)     │
│  sess.)  │  │  apikeys)│  └─────────────────┘  └───────────────────┘
└──────────┘  └──────────┘

OBSERVABILITY
┌──────────────────────┐   ┌──────────────────────┐
│  Prometheus          │   │  Grafana             │
│  (scrapes /metrics)  │──▶│  (dashboards, alerts)│
└──────────────────────┘   └──────────────────────┘
```

---

## 4. Component Breakdown

### 4.1 Gateway Core (Fiber)

- Built on **Fiber v2** which uses `fasthttp` — avoids `net/http` allocations, uses object pools for request/response objects.
- Each gateway replica is a **single stateless Go process**; all shared state lives in Redis or PostgreSQL.
- Prefork mode disabled in favour of Kubernetes replica scaling (prefork complicates graceful shutdown).
- Graceful shutdown: `SIGTERM` drains in-flight requests for up to `SHUTDOWN_TIMEOUT` seconds before exit.
- Health endpoints:
  - `GET /healthz` — liveness (always 200 if process is up)
  - `GET /readyz` — readiness (checks Redis, PostgreSQL connections)

### 4.2 Middleware Pipeline

Executed in order for every inbound request:

| Order | Middleware | Responsibility |
|-------|-----------|----------------|
| 1 | `RequestID` | Inject `X-Request-ID` (UUID v4); propagate to upstream via header |
| 2 | `Recover` | Catch panics, return 500, log stack trace |
| 3 | `CORS` | Per-route CORS policy from service registry |
| 4 | `Timeout` | Per-route deadline; cancel upstream call and return 504 |
| 5 | `RateLimit` | Redis sliding-window counter; keyed by `tenant:route:ip` |
| 6 | `Auth` | Verify JWT (RS256) or API key; populate `ctx.Locals("claims")` |
| 7 | `Authorize` | Check required scopes from route definition against token claims |
| 8 | `Metrics` | Start timer, increment in-flight counter |
| 9 | `CircuitBreaker` | Reject fast if upstream is open-circuited |
| 10 | `Proxy` | Load-balance and forward to upstream; strip/add headers |
| 11 | `ResponseLogger` | Async: publish access log event to Kafka |

### 4.3 Auth Subsystem

Two mutually-exclusive authentication modes, selected by the presence of the `Authorization` header:

**JWT (RS256)**
- Gateway holds only the **public key** (or fetches from JWKS endpoint of the identity provider and caches in Redis with a 10-minute TTL).
- Claims are validated: `exp`, `iat`, `iss`, `aud`, `sub`.
- Custom claim `scopes` (string array) is used for route-level authorisation.
- Token introspection cache: `redis:jwt:<sha256(token)>` → claims JSON, TTL = remaining token lifetime (capped at 5 min).

**API Key**
- 32-byte random secret hashed with SHA-256; only the hash is stored in PostgreSQL.
- Full API key → tenant ID + scopes + rate-limit tier lookup: `redis:apikey:<hash>` → metadata JSON, TTL = 60 s.
- On Redis miss, PostgreSQL is queried; result is written back to Redis.
- Key rotation: new key issued, old key stays valid for a grace window (configurable per tenant).

**mTLS (future)**
- Client certificate presented at TLS termination; `X-Client-Cert-Fingerprint` header forwarded downstream.

### 4.4 Load Balancer

Pluggable interface:

```go
type LoadBalancer interface {
    Next(upstream []*Upstream) *Upstream
    Report(upstream *Upstream, latency time.Duration, success bool)
}
```

Implementations:

| Strategy | Use case |
|----------|----------|
| `RoundRobin` | Default; equal-weight distribution |
| `WeightedRoundRobin` | Different-capacity nodes; weights in service registry |
| `LeastConnections` | Long-lived upstream connections (streaming AI endpoints) |
| `IPHash` | Session affinity where upstream state matters |
| `Random` | Simple; good baseline for many equal nodes |

Active health checks run in the background (configurable `HealthCheckInterval`); unhealthy nodes are removed from the rotation until they pass the liveness probe.

### 4.5 Service Registry

Stored in **PostgreSQL**, cached in **Redis**.

The registry maps:
- `route prefix` → `list of upstream URLs + load-balance strategy + circuit breaker config + auth requirements + rate-limit tier`
- Cache key: `redis:route:<method>:<path_prefix>` TTL = 30 s (refreshed on admin API mutations).

Services are tagged as `type: backend | ai`. AI services have additional fields:
- `model_alias`: maps gateway-level name (e.g. `gpt4`) to upstream-level model ID
- `token_budget_rpm`: max tokens per minute per tenant
- `cost_per_1k_tokens`: for cost tagging on Kafka events

### 4.6 Cache Layer (Redis)

Redis 7 (single node for dev, Redis Cluster or Sentinel for production).

Key namespaces:

| Key pattern | Value | TTL | Purpose |
|-------------|-------|-----|---------|
| `rl:{tenant}:{route}:{window}` | integer count | 1 s sliding | Rate limiting |
| `apikey:{hash}` | JSON metadata | 60 s | API key lookup |
| `jwt:{sha256}` | JSON claims | token exp − now | JWT introspection |
| `jwks:{iss}` | JSON JWKS | 600 s | Public key cache |
| `route:{method}:{prefix}` | JSON route config | 30 s | Route config |
| `cb:{upstream_id}` | state (closed/open/half) | permanent (state machine) | Circuit breaker state |
| `sess:{session_id}` | JSON session | configurable | Optional session store |

### 4.7 Event Bus (Kafka)

3-broker KRaft cluster (no ZooKeeper). Schema Registry for Avro schemas.

Topics:

| Topic | Partitions | Retention | Content |
|-------|-----------|-----------|---------|
| `gateway.access` | 24 | 7 days | Every proxied request: timestamp, tenant, route, upstream, status, latency |
| `gateway.auth` | 12 | 30 days | Auth events: login, key rotation, auth failure (for SIEM) |
| `gateway.errors` | 12 | 30 days | 5xx events with full request context |
| `gateway.ai.usage` | 12 | 30 days | AI token usage, cost, model, tenant |
| `gateway.admin` | 6 | 90 days | Service registration, config changes (audit trail) |

Gateway publishes to Kafka **asynchronously** after the response is sent to the client — never on the hot path. A dedicated goroutine pool drains a buffered channel and batches events to Kafka (up to 500 events / 50 ms, whichever comes first).

A separate **log-shipper** consumer reads `gateway.access` and `gateway.errors` and indexes into Elasticsearch.

### 4.8 Log Pipeline (Elasticsearch)

Elasticsearch 7.x (single node for dev, 3-node cluster for production).

Index strategy: **ILM (Index Lifecycle Management)**

```
gateway-access-YYYY.MM.DD   ← hot (write), 30 GB max or 1 day
gateway-errors-YYYY.MM.DD
gateway-auth-YYYY.MM.DD
```

- Hot phase: 1 replica, fast SSD
- Warm phase (7 days): 1 replica, standard disk
- Cold phase (30 days): 0 replicas, frozen
- Delete phase (90 days)

Kibana dashboards:
- Real-time request rate per upstream
- Error rate heatmap by tenant
- Slow request histogram
- Auth failure geolocation map

### 4.9 Observability (Prometheus + Grafana)

`GET /metrics` exposed via Fiber (not on the main port; separate internal port `:9090/metrics` to avoid exposing to clients).

Key metrics:

| Metric | Type | Labels |
|--------|------|--------|
| `gateway_requests_total` | Counter | `method`, `route`, `upstream`, `status_code`, `tenant` |
| `gateway_request_duration_seconds` | Histogram | `method`, `route`, `upstream`, `tenant` |
| `gateway_requests_in_flight` | Gauge | `upstream` |
| `gateway_upstream_health` | Gauge | `upstream_id` (1=healthy, 0=unhealthy) |
| `gateway_circuit_breaker_state` | Gauge | `upstream_id` (0=closed, 1=open, 2=half-open) |
| `gateway_ratelimit_rejected_total` | Counter | `tenant`, `route` |
| `gateway_auth_failures_total` | Counter | `reason`, `method` |
| `gateway_cache_hits_total` | Counter | `cache`, `key_type` |
| `gateway_cache_misses_total` | Counter | `cache`, `key_type` |
| `gateway_ai_tokens_total` | Counter | `model`, `tenant`, `type` (input/output) |
| `gateway_kafka_publish_errors_total` | Counter | `topic` |

Grafana dashboards (provisioned via `infra/grafana/dashboards/`):
- **Gateway Overview**: RPS, P50/P95/P99 latency, error rate
- **Upstream Health**: circuit breaker states, health check results
- **Auth & Security**: auth failures, rate limit events, top denied tenants
- **AI Usage**: token spend per tenant/model, cost projection
- **Infrastructure**: Redis/Kafka/PG connection pools, queue depths

---

## 5. Directory Structure

```
gateway/
├── cmd/
│   └── server/
│       └── main.go                   # Wiring: config → app → listen
├── internal/
│   ├── app/
│   │   ├── app.go                    # Fiber app factory, middleware wiring
│   │   └── config.go                 # Env-based config (LoadConfig)
│   ├── middleware/
│   │   ├── requestid.go              # X-Request-ID injection
│   │   ├── recover.go                # Panic handler
│   │   ├── cors.go                   # CORS from route config
│   │   ├── timeout.go                # Per-route deadline
│   │   ├── ratelimit.go              # Redis sliding-window rate limit
│   │   ├── auth.go                   # JWT + API key dispatcher
│   │   ├── authorize.go              # Scope-based authorisation
│   │   ├── metrics.go                # Prometheus instrumentation
│   │   └── logger.go                 # Async Kafka access-log publisher
│   ├── auth/
│   │   ├── jwt.go                    # JWT RS256 verify + claims cache
│   │   ├── apikey.go                 # API key hash lookup (Redis→PG)
│   │   └── jwks.go                   # JWKS fetch + public key cache
│   ├── proxy/
│   │   ├── proxy.go                  # fasthttp reverse proxy core
│   │   └── transformer.go            # Header rewrite, path stripping
│   ├── loadbalancer/
│   │   ├── interface.go
│   │   ├── roundrobin.go
│   │   ├── weighted.go
│   │   ├── leastconn.go
│   │   └── iphash.go
│   ├── circuitbreaker/
│   │   └── breaker.go                # Gobreaker wrapper with Redis state sync
│   ├── registry/
│   │   ├── service.go                # Service CRUD (PostgreSQL + Redis cache)
│   │   └── health.go                 # Active health check loop
│   ├── cache/
│   │   └── redis.go                  # Redis client + typed helpers
│   ├── events/
│   │   ├── producer.go               # Kafka async batch producer
│   │   └── topics.go                 # Topic name constants + Avro schemas
│   ├── logging/
│   │   ├── shipper.go                # Kafka consumer → Elasticsearch indexer
│   │   └── index.go                  # ES index name resolver (ILM)
│   ├── metrics/
│   │   └── prometheus.go             # Metric descriptors + registry
│   ├── admin/
│   │   ├── handler.go                # Admin REST API handlers
│   │   └── routes.go                 # Admin route registration
│   └── models/
│       ├── service.go                # Service + Upstream structs
│       ├── route.go                  # Route config struct
│       ├── apikey.go                 # APIKey struct
│       ├── tenant.go                 # Tenant struct
│       └── event.go                  # Kafka event structs
├── pkg/
│   └── xhash/
│       └── sha256.go                 # Deterministic key hashing helper
├── infra/
│   ├── docker-compose-infra.yml      # Kafka, PG, Redis, ES, Kibana
│   ├── docker-compose-monitoring.yml # Prometheus, Grafana
│   └── grafana/
│       └── dashboards/
│           ├── gateway-overview.json
│           ├── upstream-health.json
│           ├── auth-security.json
│           └── ai-usage.json
├── migrations/
│   ├── 001_create_tenants.sql
│   ├── 002_create_services.sql
│   ├── 003_create_upstreams.sql
│   ├── 004_create_routes.sql
│   └── 005_create_api_keys.sql
├── .env
├── go.mod
├── go.sum
├── architecture.md
└── README.md
```

---

## 6. Data Models

### PostgreSQL Schema (simplified)

```sql
-- Tenants
CREATE TABLE tenants (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name        TEXT NOT NULL UNIQUE,
    tier        TEXT NOT NULL DEFAULT 'standard',  -- standard | premium | enterprise
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Services (logical grouping)
CREATE TABLE services (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name            TEXT NOT NULL UNIQUE,
    type            TEXT NOT NULL,          -- backend | ai
    description     TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Upstreams (physical instances behind a service)
CREATE TABLE upstreams (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    service_id          UUID NOT NULL REFERENCES services(id),
    url                 TEXT NOT NULL,
    weight              INT NOT NULL DEFAULT 100,
    health_check_path   TEXT NOT NULL DEFAULT '/healthz',
    is_healthy          BOOL NOT NULL DEFAULT true,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Routes
CREATE TABLE routes (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    service_id          UUID NOT NULL REFERENCES services(id),
    path_prefix         TEXT NOT NULL,
    methods             TEXT[] NOT NULL DEFAULT '{GET,POST,PUT,DELETE,PATCH}',
    strip_prefix        BOOL NOT NULL DEFAULT false,
    auth_required       BOOL NOT NULL DEFAULT true,
    required_scopes     TEXT[] NOT NULL DEFAULT '{}',
    lb_strategy         TEXT NOT NULL DEFAULT 'round_robin',
    rate_limit_rpm      INT NOT NULL DEFAULT 1000,
    timeout_ms          INT NOT NULL DEFAULT 30000,
    cors_origins        TEXT[] NOT NULL DEFAULT '{}',
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(path_prefix, methods)
);

-- API Keys (only hash stored)
CREATE TABLE api_keys (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID NOT NULL REFERENCES tenants(id),
    key_hash        TEXT NOT NULL UNIQUE,   -- SHA-256 of raw key
    scopes          TEXT[] NOT NULL DEFAULT '{}',
    expires_at      TIMESTAMPTZ,
    revoked         BOOL NOT NULL DEFAULT false,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

---

## 7. Sequence Diagrams

### 7.1 Authenticated API Request

Normal request flow: JWT auth hit from Redis cache, route resolved from Redis cache, proxied to upstream.

```mermaid
sequenceDiagram
    participant C as Client
    participant GW as Gateway (Fiber)
    participant RD as Redis
    participant PG as PostgreSQL
    participant UP as Upstream Service
    participant KF as Kafka

    C->>GW: POST /api/v1/orders  (Authorization: Bearer <jwt>)
    GW->>GW: [Middleware 1] Inject X-Request-ID
    GW->>RD: INCR rl:{tenant}:{route}:{window}
    RD-->>GW: count = 42  (< limit 1000) ✓
    GW->>RD: GET jwt:{sha256(token)}
    RD-->>GW: HIT → JSON claims {sub, scopes, tenant_id}
    GW->>GW: [Middleware 6] Validate claims: exp ✓, scopes ✓
    GW->>RD: GET route:POST:/api/v1/orders
    RD-->>GW: HIT → route config {service_id, upstreams, lb=round_robin}
    GW->>GW: [CB] circuit_breaker state = CLOSED ✓
    GW->>GW: [LB] round_robin.Next() → upstream URL
    GW->>UP: POST /api/v1/orders  (X-Request-ID, X-Tenant-ID, X-User-ID forwarded)
    UP-->>GW: 201 Created  {order_id: "abc"}
    GW-->>C: 201 Created  {order_id: "abc"}
    GW--)KF: async publish → gateway.access {request_id, tenant, route, status=201, latency_ms=12}
```

### 7.2 API Key Issuance

```mermaid
sequenceDiagram
    participant Admin as Admin Client
    participant GW as Gateway Admin API
    participant PG as PostgreSQL
    participant RD as Redis
    participant KF as Kafka

    Admin->>GW: POST /admin/tenants/{id}/api-keys  (admin JWT)
    GW->>GW: Verify admin JWT + require scope "admin:apikeys:write"
    GW->>GW: Generate 32-byte crypto/rand key
    GW->>GW: Compute SHA-256 hash of key
    GW->>PG: INSERT INTO api_keys (tenant_id, key_hash, scopes, expires_at)
    PG-->>GW: key record created
    GW->>RD: SET apikey:{hash} {metadata} EX 60
    GW--)KF: async publish → gateway.admin {event="key_created", tenant_id, key_id}
    GW-->>Admin: 201 Created  {key: "<raw key — shown once>", key_id, expires_at}
```

### 7.3 Service Registration

```mermaid
sequenceDiagram
    participant Dev as DevOps / CI
    participant GW as Gateway Admin API
    participant PG as PostgreSQL
    participant RD as Redis

    Dev->>GW: POST /admin/services  {name, type, upstreams, routes}
    GW->>GW: Validate payload schema
    GW->>PG: BEGIN
    GW->>PG: INSERT INTO services
    GW->>PG: INSERT INTO upstreams (for each upstream)
    GW->>PG: INSERT INTO routes (for each route)
    PG-->>GW: COMMIT OK
    GW->>RD: DEL route:* (invalidate affected route cache keys)
    GW->>GW: Trigger background health checker for new upstreams
    GW-->>Dev: 201 Created  {service_id, route_ids[]}
```

### 7.4 AI Service Request with Token Budget

```mermaid
sequenceDiagram
    participant C as Client
    participant GW as Gateway
    participant RD as Redis
    participant AI as AI Upstream (LLM)
    participant KF as Kafka

    C->>GW: POST /ai/v1/chat  {model: "gpt4", messages: [...]}
    GW->>RD: GET jwt:{hash}
    RD-->>GW: HIT → claims {tenant_id, scopes}
    GW->>RD: GET ai_budget:{tenant_id}:{model}:{minute_window}
    RD-->>GW: current_tokens = 12000  (budget = 20000 RPM)
    GW->>GW: Estimate prompt tokens from payload (tiktoken-like heuristic)
    GW->>GW: 12000 + estimated_tokens < 20000 ✓

    GW->>GW: Rewrite {model: "gpt4"} → {model: "gpt-4-turbo"}  (model alias)
    GW->>GW: Inject X-Tenant-ID, strip client auth header, inject upstream API key

    GW->>AI: POST /v1/chat/completions  {model: "gpt-4-turbo", messages: [...]}
    AI-->>GW: 200 OK  {usage: {prompt_tokens: 320, completion_tokens: 180}}

    GW->>RD: INCRBY ai_budget:{tenant}:{model}:{window} 500  EX 60
    GW-->>C: 200 OK  {choices: [...]}
    GW--)KF: async publish → gateway.ai.usage {tenant, model, prompt_t=320, completion_t=180, cost_usd=...}
```

### 7.5 Circuit Breaker Trip & Recovery

```mermaid
sequenceDiagram
    participant C as Client
    participant GW as Gateway
    participant RD as Redis
    participant UP as Upstream Service
    participant HC as Health Checker (bg goroutine)

    Note over UP: Upstream starts failing (5xx)

    C->>GW: GET /api/orders
    GW->>UP: GET /api/orders
    UP-->>GW: 503 Service Unavailable
    GW->>RD: Record failure for upstream_id (fail count → 5 within 10s)
    GW-->>C: 502 Bad Gateway

    Note over GW: Circuit OPENS after threshold

    C->>GW: GET /api/orders
    GW->>RD: GET cb:{upstream_id}  → state=OPEN
    GW-->>C: 503 Service Unavailable  (fast-fail, no upstream call)

    Note over HC: After 30s open window

    HC->>UP: GET /healthz  (probe)
    UP-->>HC: 200 OK  (upstream recovered)
    HC->>RD: SET cb:{upstream_id} half_open

    C->>GW: GET /api/orders
    GW->>RD: GET cb:{upstream_id}  → state=HALF_OPEN
    GW->>UP: GET /api/orders  (allow one probe request through)
    UP-->>GW: 200 OK
    GW->>RD: SET cb:{upstream_id} closed  (reset failure count)
    GW-->>C: 200 OK
```

### 7.6 Rate Limit Exceeded

```mermaid
sequenceDiagram
    participant C as Client
    participant GW as Gateway
    participant RD as Redis
    participant KF as Kafka

    C->>GW: POST /api/payments  (1001st request in current window)
    GW->>RD: INCR rl:{tenant}:{route}:{window}
    RD-->>GW: count = 1001  (limit = 1000)
    GW-->>C: 429 Too Many Requests  (Retry-After: 1s, X-RateLimit-Limit: 1000)
    GW--)KF: async publish → gateway.access {status=429, rate_limited=true}
    Note over GW: Upstream is never contacted
```

### 7.7 Log Shipping Pipeline

```mermaid
sequenceDiagram
    participant GW as Gateway
    participant KF as Kafka (gateway.access)
    participant SHP as Log Shipper (consumer)
    participant ES as Elasticsearch

    GW--)KF: Batch publish access log events (up to 500 / 50ms)
    KF-->>SHP: Poll batch (max 100 records)
    SHP->>SHP: Enrich: geo-IP, user-agent parse
    SHP->>ES: Bulk index → gateway-access-YYYY.MM.DD
    ES-->>SHP: 200 OK
    SHP->>KF: Commit offset

    Note over ES: ILM rolls index at midnight or 30 GB
    Note over ES: Kibana reads gateway-access-* alias
```

### 7.8 Metrics Scrape

```mermaid
sequenceDiagram
    participant PR as Prometheus
    participant GW as Gateway (internal :9090)
    participant GF as Grafana

    loop every 15s
        PR->>GW: GET :9090/metrics
        GW-->>PR: 200 text/plain (Prometheus exposition format)
        PR->>PR: Store time-series
    end

    GF->>PR: PromQL query  (dashboard load / alert eval)
    PR-->>GF: time-series data
    GF-->>GF: Render panel / evaluate alert rule
```

---

## 8. Scalability Design

### Stateless Gateway Replicas

All request state lives outside the gateway process:
- Auth state → Redis
- Route config → Redis (read) + PostgreSQL (write)
- Rate limit counters → Redis atomic INCR
- Circuit breaker state → Redis

A new replica added by HPA is immediately production-ready with no warm-up.

### Redis Scaling

- Dev / small: single Redis 7 instance
- Production: Redis Cluster (3 masters × 1 replica = 6 nodes), hash-slot sharding
- Alternatively: Redis Sentinel for HA with a single shard

### Kafka Scaling

- 3-broker KRaft cluster already in `docker-compose-infra.yml`
- Partition count (24 for `gateway.access`) allows 24 parallel consumer instances in the log-shipper consumer group
- Increase partitions and consumer group instances horizontally as throughput grows

### PostgreSQL Scaling

- Read path: route lookups and auth are cached in Redis → PostgreSQL is rarely hit on the hot path
- Write path: service registration, API key CRUD — low volume, handled by a single primary
- Replicas: add read replicas for admin dashboard queries if needed
- Connection pooling: `pgx/v5` pool with `MaxConns = 20` per gateway replica

### Load Balancer (Ingress → Gateway)

- Kubernetes: `HorizontalPodAutoscaler` on `gateway_requests_in_flight` custom metric or CPU
- Bare metal: HAProxy or Nginx in front of gateway replicas
- DNS round-robin for ultra-simple deployments

---

## 9. Security Design

| Layer | Mechanism |
|-------|-----------|
| Transport | TLS 1.3 termination at ingress (or at gateway if no ingress) |
| Authentication | JWT RS256 (no symmetric secrets shared) or SHA-256 hashed API keys |
| Authorisation | Scope-based RBAC; scopes defined per-route in service registry |
| Rate Limiting | Per-tenant per-route sliding window; prevents brute force and DDoS |
| Input Validation | Max body size enforced by Fiber; path length limits |
| Secret Management | Raw API keys never logged; only hash stored; shown once at issuance |
| Audit Trail | All auth events on `gateway.auth` Kafka topic (30-day retention) |
| IP Allowlist | Optional per-route `allowed_cidrs` field in route config |
| Header Security | Strip upstream auth headers from client requests; inject service-level credentials |
| Circuit Breaker | Prevents auth service cascade if identity provider is degraded |
| Admin API Isolation | Admin routes require `admin:*` scope; should be on a separate internal ingress |

---

## 10. Configuration Reference

All configuration is loaded from environment variables via `internal/app/config.go`.

| Variable | Default | Description |
|----------|---------|-------------|
| `APP_NAME` | `ai-gateway` | Service name (appears in logs/metrics) |
| `APP_ENV` | `local` | Environment tag |
| `HTTP_ADDR` | `:8080` | Main HTTP listener address |
| `METRICS_ADDR` | `:9090` | Internal metrics endpoint |
| `SHUTDOWN_TIMEOUT` | `10s` | Graceful drain window |
| `LOG_LEVEL` | `info` | `debug\|info\|warn\|error` |
| `POSTGRES_DSN` | — | `postgres://user:pass@host:5432/dbname` |
| `REDIS_ADDR` | `localhost:6379` | Redis address (or `REDIS_CLUSTER_ADDRS` for cluster) |
| `KAFKA_BROKERS` | — | Comma-separated broker list |
| `KAFKA_TOPIC` | `gateway.events` | Legacy single-topic fallback |
| `ELASTICSEARCH_ENABLED` | `true` | Toggle ES log shipping |
| `ELASTICSEARCH_ADDRESSES` | `http://localhost:9200` | Comma-separated |
| `ELASTICSEARCH_USERNAME` | — | Basic auth user |
| `ELASTICSEARCH_PASSWORD` | — | Basic auth password |
| `JWT_JWKS_URL` | — | JWKS endpoint for public key fetch |
| `JWT_ISSUER` | — | Expected `iss` claim value |
| `JWT_AUDIENCE` | — | Expected `aud` claim value |
| `CIRCUIT_BREAKER_THRESHOLD` | `5` | Failure count to open circuit |
| `CIRCUIT_BREAKER_TIMEOUT` | `30s` | Open→HalfOpen wait |
| `HEALTH_CHECK_INTERVAL` | `10s` | Upstream probe interval |

---

## 11. Technology Decisions

| Decision | Choice | Rationale |
|----------|--------|-----------|
| HTTP framework | Fiber v2 (fasthttp) | Zero-allocation path, object pools, ~2–3× throughput vs net/http for proxy workloads |
| Auth token format | JWT RS256 | Public key verification only on gateway; no need to share secrets |
| Cache | Redis | Sub-millisecond latency; atomic INCR for rate limiting; wide ecosystem |
| Event bus | Apache Kafka | Durable, replayable, high-throughput; decouples gateway from log shipper |
| Log storage | Elasticsearch | Full-text search; Kibana integration; ILM for cost control |
| Config DB | PostgreSQL + pgx/v5 | ACID guarantees for service registry; pgx is the fastest Go PG driver |
| Metrics | Prometheus + Grafana | De facto standard in Go ecosystem; pull model fits Kubernetes well |
| Tracing | OpenTelemetry (already in go.mod) | Vendor-neutral; export to Jaeger or Tempo |
| Circuit breaker | `sony/gobreaker` wrapped with Redis state | Per-instance breaker state synced to Redis for cluster-wide visibility |
| Key hashing | SHA-256 (crypto/sha256) | Fast, collision-resistant; raw key never persisted |
