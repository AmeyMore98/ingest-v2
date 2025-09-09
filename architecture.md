# Backend Architecture: LLM-Assisted Context Ingestion → Postgres

**Tech choices:** Python (FastAPI + Tortoise ORM + async workers), Kafka (or Redpanda) for streams, Redis (cache), Postgres (state), OpenRouter (external LLM API)

---

## 1) Repository Layout (files & folders)

```
repo/
├─ services/
│  ├─ api/
│  │  ├─ app.py
│  │  ├─ routers/
│  │  │  └─ ingest.py
│  │  ├─ producers/
│  │  │  └─ context_writer.py
│  │  ├─ schemas/
│  │  │  └─ context.py
│  │  └─ deps/
│  │     └─ auth.py
│  │
│  ├─ bufferer/                 # Stage A: build per-user batches
│  │  ├─ main.py
│  │  ├─ consumer.py
│  │  ├─ batcher.py
│  │  └─ timers.py
│  │
│  ├─ llm_invoker/              # Stage B: call LLM, persist to Postgres, refresh cache
│  │  ├─ main.py
│  │  ├─ consumer.py
│  │  ├─ llm_client.py
│  │  ├─ persistence.py
│  │  └─ idempotency.py
│  │
│  └─ common/
│     ├─ config.py
│     ├─ kafka.py
│     ├─ db.py
│     ├─ redis.py
│     ├─ logging.py
│     └─ models.py              # Pydantic/SQLAlchemy entities
│
├─ infra/
│  ├─ docker-compose.yml        # local dev: Postgres, Redis, Redpanda (Kafka compat), apps
│  ├─ k8s/                      # manifests (Deployments, Services, Secrets, HPAs)
│  └─ sql/
│     └─ migrations/
│        ├─ 001_init.sql
│        ├─ 002_indexes.sql
│        └─ 003_llm_result_audit.sql
│
├─ tests/
│  ├─ api/
│  ├─ bufferer/
│  └─ llm_invoker/
│
└─ README.md
```

---

## 2) Topics, Tables, and State (where data lives)

### Kafka Topics (durable streaming state)

- **`context.raw`** (key = `user_id`, value = `{user_id, context, ts}`)
  _Purpose:_ ingress buffer; preserves global ordering per user.
- **`context.batches`** (key = `user_id`, value = `BatchEnvelope`)
  _Purpose:_ hand-off from bufferer to invoker; one message = one per-user batch.
- **Dead Letters**: `context.raw.dlq`, `context.batches.dlq`, `llm.errors`
  _Purpose:_ quarantines malformed/failed payloads.

> **Partitioning:** All topics partitioned by `user_id` hash → guarantees **per-user order + isolation**. Many partitions → many users progress in parallel.

### Postgres (system of record)

- **`user_state`**

  ```
  user_id TEXT PRIMARY KEY,
  state JSONB NOT NULL,                -- latest LLM-consolidated state
  version BIGINT NOT NULL DEFAULT 0,   -- monotonic; CAS guard
  last_batch_id TEXT NOT NULL,         -- idempotency (dedupe)
  updated_at TIMESTAMPTZ NOT NULL
  ```

- **`llm_result_audit`** (append-only)

  ```
  id BIGSERIAL PRIMARY KEY,
  user_id TEXT NOT NULL,
  batch_id TEXT NOT NULL,
  input_events_count INT NOT NULL,
  llm_latency_ms INT,
  prompt_tokens INT, completion_tokens INT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  state_snapshot JSONB                  -- optional, size-capped
  ```

- _(Optional)_ **`raw_event_log`** (if you want a full historical ledger; can be skipped at scale since Kafka retains)

### Redis (ephemeral cache)

- **Key:** `state:{user_id}` → JSON (the latest user state + `version`)
  _Purpose:_ fast reads for LLM prompts; TTL (e.g., 15–30 min).
  Cache refreshed after each successful Postgres upsert.

---

## 3) End-to-End Data Flow (how parts connect)

```mermaid
flowchart LR
  A[Client] -->|JSON context<br/>every 5s| B(API Gateway)
  B -->|produce| C[(Kafka topic: context.raw)]
  C --> D[Bufferer Workers (Stage A)]
  D -->|per-user micro-batch| E[(Kafka topic: context.batches)]
  E --> F[LLM Invoker Workers (Stage B)]
  F -->|GET current state| G[(Redis cache)]
  G --> F
  F -->|LLM call (OpenRouter)| H[External LLM]
  H --> F
  F -->|UPSERT| I[(Postgres: user_state)]
  I -->|refresh| G
```

**Freshness budget:** micro-batch `MaxWait` ≤ 60s; p95 LLM \~60s dominates E2E; all users move concurrently.

---

## 4) What Each Part Does

### `services/api/` (FastAPI)

- **`routers/ingest.py`**

  - AuthN/AuthZ (e.g., token or signed key per device).
  - Parse & validate tiny JSON (≈8 bytes).
  - Produce to `context.raw` with **key = user_id** (ensures per-user order).
  - Return 202 immediately (async id generation for traceability).

- **`producers/context_writer.py`**

  - Async Kafka producer (aiokafka).
  - Retries + idempotent producer enabled.

- **`deps/auth.py`**: shared auth utilities.

### `services/bufferer/` (Stage A)

- **`consumer.py`**

  - Subscribes to `context.raw` with a consumer group sized to partitions.
  - For each message: forward to `batcher.append(user_id, context, ts)`.

- **`batcher.py`**

  - In-memory `defaultdict(list)` of **per-user buffers** + metadata:

    - `first_timestamp`, `max_offset`, `count`.

  - **Flush triggers** (any):

    - `len(buffer[user]) >= MaxEvents` (e.g., 20)
    - `now - first_timestamp >= MaxWait` (e.g., 30–60s)

  - On flush: build `BatchEnvelope`:

    ```
    {
      batch_id,                 # deterministic: sha256(user_id, end_offset, prev_version?)
      user_id,
      events: [{context, ts, offset}, ...],
      window: {start_ts, end_ts},
      offsets: {start, end}
    }
    ```

    Produce to `context.batches` (key = `user_id`).

- **`timers.py`**

  - Lightweight timer-wheel (asyncio Tasks) to enforce time-based flushes per user.

> **Isolation:** one user’s hot stream only grows their own buffer; others continue on separate partitions.

### `services/llm_invoker/` (Stage B)

- **`consumer.py`**

  - Subscribes to `context.batches`.
  - For each `BatchEnvelope`:

    1. **Fetch current state**: `Redis.get(state:{user_id})` → if miss, `SELECT` from Postgres and cache it.
    2. **Compose prompt**: `{existing_state, events}` (compact; 8-byte events → huge batching headroom).
    3. **Call LLM** via `llm_client.py` (OpenRouter): retries with jitter; circuit breaker.
    4. **Upsert** to Postgres with CAS on `version` and **idempotency** on `batch_id`.
    5. **Refresh Redis** with the new state + version.

- **`llm_client.py`**

  - Async HTTP (httpx) client.
  - `Authorization: Bearer ${OPENROUTER_API_KEY}`; base URL configurable.
  - Timeouts > p95 (e.g., 120–150s), robust retry policy for 429/5xx.

- **`persistence.py`**

  - Postgres upsert:

    - If `user_id` exists and `last_batch_id == batch_id` → **no-op** (replay safe).
    - Else `UPDATE ... SET state=?, version=version+1, last_batch_id=?, updated_at=now() WHERE user_id=?;`
    - Else (not exists) `INSERT ...`.

  - Write minimal audit in `llm_result_audit` (masked if needed).

- **`idempotency.py`**

  - `batch_id = sha256(user_id + ':' + end_offset + ':' + prev_version)`
  - Guarantees de-duplication across consumer retries/rebalances.

### `services/common/`

- **`config.py`**: `MAX_EVENTS`, `MAX_WAIT_S`, topic names, LLM timeouts, etc.
- **`kafka.py`**: aiokafka producer/consumer factories, serializers (JSON/MsgPack).
- **`db.py`**: async SQLAlchemy engine/session.
- **`redis.py`**: aioredis client + helper ops.
- **`logging.py`**: structured logs (JSON), trace IDs, MDC (user_id/batch_id).
- **`models.py`**: Pydantic schemas (`ContextEvent`, `BatchEnvelope`, `UserState`).

---

## 5) Configuration (env vars)

```
# Kafka / Redpanda
KAFKA_BROKERS=broker:9092
KAFKA_CONTEXT_RAW_TOPIC=context.raw
KAFKA_CONTEXT_BATCHES_TOPIC=context.batches
KAFKA_DLQ_TOPIC=context.raw.dlq
KAFKA_BATCHES_DLQ_TOPIC=context.batches.dlq

# Batching
BATCH_MAX_EVENTS=20
BATCH_MAX_WAIT_SECONDS=45

# Postgres
POSTGRES_DSN=postgresql+asyncpg://user:pass@postgres:5432/ingestion

# Redis
REDIS_URL=redis://redis:6379/0
REDIS_STATE_TTL_SECONDS=1800

# OpenRouter (LLM)
OPENROUTER_BASE_URL=https://<configure>/api/v1
OPENROUTER_API_KEY=...

# LLM client
LLM_TIMEOUT_SECONDS=150
LLM_MAX_RETRIES=3
```

---

## 6) Database Schema (migrations)

**`001_init.sql`**

```sql
CREATE TABLE user_state (
  user_id TEXT PRIMARY KEY,
  state JSONB NOT NULL,
  version BIGINT NOT NULL DEFAULT 0,
  last_batch_id TEXT NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE llm_result_audit (
  id BIGSERIAL PRIMARY KEY,
  user_id TEXT NOT NULL,
  batch_id TEXT NOT NULL,
  input_events_count INT NOT NULL,
  llm_latency_ms INT,
  prompt_tokens INT,
  completion_tokens INT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  state_snapshot JSONB
);
```

**`002_indexes.sql`**

```sql
CREATE INDEX ON llm_result_audit (user_id, created_at DESC);
```

---

## 7) Key Algorithms (concise pseudocode)

### Stage A — **Per-user micro-batching**

```python
# bufferer/batcher.py
buffers: dict[user_id, list[ContextEvent]] = {}
first_ts: dict[user_id, float] = {}
max_offset: dict[user_id, int] = {}

def append(user_id, event):
    buffers[user_id].append(event)
    first_ts.setdefault(user_id, event.ts)
    max_offset[user_id] = max(max_offset.get(user_id, -1), event.offset)
    maybe_schedule_flush(user_id)

def should_flush(user_id, now):
    return (len(buffers[user_id]) >= BATCH_MAX_EVENTS
            or now - first_ts[user_id] >= BATCH_MAX_WAIT_SECONDS)

async def flush(user_id):
    evs = buffers.pop(user_id)
    start_ts, end_ts = first_ts.pop(user_id), max(e.ts for e in evs)
    end_off = max_offset.pop(user_id)
    batch_id = sha256(f"{user_id}:{end_off}:{/*prev_version_hint*/}")
    payload = BatchEnvelope(user_id, batch_id, evs, window=(start_ts, end_ts))
    await produce_to_batches_topic(user_id, payload)
```

### Stage B — **LLM + persistence (idempotent)**

```python
# llm_invoker/consumer.py
async def handle_batch(batch: BatchEnvelope):
    state = await redis.get(f"state:{batch.user_id}") or await load_and_cache_postgres(batch.user_id)
    prompt = build_prompt(state, batch.events)
    t0 = now()
    llm_state = await llm_client.call(prompt)  # OpenRouter
    lat = now() - t0

    # idempotent upsert
    with session.begin():
        row = session.get(UserState, batch.user_id)
        if row and row.last_batch_id == batch.batch_id:
            return  # duplicate, skip
        if row:
            row.state = llm_state
            row.version += 1
            row.last_batch_id = batch.batch_id
            row.updated_at = now()
        else:
            session.add(UserState(user_id=batch.user_id, state=llm_state,
                                  version=0, last_batch_id=batch.batch_id))
        session.add(Audit(..., input_events_count=len(batch.events), llm_latency_ms=lat))

    await redis.set(f"state:{batch.user_id}", json.dumps({"v": row.version, "state": row.state}), ex=REDIS_TTL)
```

---

## 8) Operational Guarantees

- **User Isolation:** Kafka partitioning by `user_id` ensures one user’s load never blocks others.
- **Batching:** `(count ∨ time)` triggers minimize LLM calls while capping lag ≤ 60s.
- **Idempotency:** `batch_id` dedup + `last_batch_id` in Postgres guarantees safe replay after crashes.
- **Ordering:** Per-user ordering preserved from `context.raw` → `context.batches` → Postgres.
- **Backpressure:** If Stage B slows (LLM p95>60s), raw ingress continues; buffers grow only for affected users; others proceed unhindered.
- **Observability:** Emit metrics: queue lag (raw & batches), batch size & dwell time, LLM latency, Postgres upsert latency, cache hit rate.

---

## 9) Local Dev & Deployment

- **Local:** `docker-compose.yml` runs Postgres, Redis, Redpanda (Kafka-compatible), and the three Python services.
- **K8s:** 3 Deployments (api, bufferer, llm-invoker). Set partition count high enough to exploit parallelism.
- **Secrets:** OpenRouter API key and DB creds via K8s Secrets/Env.
- **Autoscaling:** HPA on consumer lag and LLM latency (scale workers, not Postgres/LLM per your current constraint).

---

## 10) Why This Meets Requirements

- **Reduce LLM cost:** Micro-batching per user dramatically lowers call count (amortizes tokens + call overhead).
- **User isolation:** Per-user partitions + two-stage pipeline prevent a heavy user from delaying others.
- **Fresh state:** Time-capped batching (≤ 60s) + concurrent workers keep lag small; Postgres persists the authoritative state quickly.

---

## 11) Quick Interfaces (schemas)

```python
# services/common/models.py (Pydantic)
class ContextEvent(BaseModel):
    user_id: str
    context: dict  # ~8 bytes JSON
    ts: int        # epoch ms
    offset: int | None = None  # filled by consumer

class BatchEnvelope(BaseModel):
    batch_id: str
    user_id: str
    events: list[ContextEvent]
    window: dict   # {"start_ts": int, "end_ts": int}
```

---

## 12) Minimal HTTP surface

- `POST /ingest`
  **Body:** `{"user_id":"u123","context":{...},"ts":1736472000000}`
  **Response:** `202 Accepted`, headers include `X-Request-Id` for tracing.
