# tasks.md — MVP Build Plan (Granular, Testable, One Concern Each)

**Goal**: Ship an MVP of the LLM-assisted context ingestion pipeline up to Postgres persistence, based on the finalized architecture (API → `context.raw` → Bufferer (A) → `context.batches` → LLM Invoker (B) → Postgres (+ Redis refresh)).
**Tech**: Python, FastAPI, aiokafka, Redis (aioredis), Postgres (SQLAlchemy async), OpenRouter (via HTTP client), Redpanda (Kafka-compatible) for local dev.

---

## Conventions for Each Task

- **Start**: Inputs or preconditions to begin.
- **Steps**: Clear actions to perform.
- **Done**: Verifiable acceptance criteria.
- **Test**: How to test this task in isolation (unit/integration).

---

## Phase 0 — Bootstrap & Infrastructure (Local)

### ✅ Task 0.1 — Initialize repository & Python toolchain

**Start**: Empty repo.
**Steps**:

- Initialize the curren directory with `pyproject.toml` (poetry or hatch), `.editorconfig`, `.gitignore`.
- Add dev deps: `ruff`, `mypy`, `pytest`, `pytest-asyncio`, `httpx`, `pytest-cov`.
- Add runtime deps: `fastapi`, `uvicorn[standard]`, `pydantic`, `sqlalchemy[asyncio]`, `asyncpg`, `aiokafka`, `redis`, `httpx`, `python-json-logger`.
- Add `pre-commit` with ruff + black hooks.
  **Done**: `poetry install` (or `pip install -r requirements.txt`) succeeds; `pre-commit run --all-files` passes.
  **Test**: `pytest -q` runs 0 tests without error.

---

### ✅ Task 0.2 — docker-compose for Postgres, Redis, Redpanda

**Start**: Task 0.1 complete.
**Steps**:

- Create `infra/docker-compose.yml` with services: `postgres`, `redis`, `redpanda`, `console` (optional UI).
- Expose ports: Postgres `5432`, Redis `6379`, Redpanda `9092/19092`.
- Add volumes for data persistence.
  **Done**: `docker compose up -d` runs; containers healthy.
  **Test**: `psql` connects, `redis-cli PING` returns `PONG`, `rpk cluster info` shows a running cluster.

---

### ✅ Task 0.3 — Makefile for common dev commands

**Start**: 0.2 done.
**Steps**:

- Add `make up`, `make down`, `make logs`, `make test`, `make fmt`, `make lint`, `make mypy`, `make migrate`.
  **Done**: `make up` starts infra; `make test` runs tests.
  **Test**: Manual verification of commands.

---

### ✅ Task 0.4 — Common config module

**Start**: Repo ready.
**Steps**:

- Create `services/common/config.py` to read env vars with sane defaults.
- Provide: Kafka brokers, topic names, batch thresholds, DB DSN, Redis URL, OpenRouter URL/key.
  **Done**: Importing `config.py` yields structured settings object.
  **Test**: Unit test: override env, assert parsed values.

---

### Task 0.5 — DB schema migrations

**Start**: Infra up.
**Steps**:

- Create `infra/sql/migrations/001_init.sql` with `user_state` and `llm_result_audit` tables.
- Add `infra/sql/migrations/002_indexes.sql` (audit index on `(user_id, created_at DESC)`).
- Provide a tiny migration runner (python script) or use `alembic` (optional).
  **Done**: Tables created in local Postgres.
  **Test**: Query `\d user_state` shows expected columns.

---

### Task 0.6 — Common DB & Redis clients

**Start**: 0.5 done.
**Steps**:

- `services/common/db.py`: async SQLAlchemy engine/session factory + healthcheck query.
- `services/common/redis.py`: aioredis client factory + `get/set/json` helpers + healthcheck.
  **Done**: Importable factories; healthcheck succeeds against local services.
  **Test**: Unit tests mocking env & verifying connection, plus `pytest-asyncio` integration healthcheck.

---

### Task 0.7 — Common models & logging

**Start**: 0.6 done.
**Steps**:

- `services/common/models.py`: Pydantic models: `ContextEvent`, `BatchEnvelope`, `UserStateRecord`.
- `services/common/logging.py`: JSON formatter, request/trace id helpers.
  **Done**: Models serialize/validate; logger emits JSON lines.
  **Test**: Unit tests for model validation & logging format.

---

## Phase 1 — API Service (Ingress)

### Task 1.1 — FastAPI scaffold

**Start**: Bootstrap done.
**Steps**:

- `services/api/app.py` creates FastAPI app with `/health`.
- Add lifespan startup/shutdown logs.
  **Done**: `uvicorn services.api.app:app` shows `/health` OK.
  **Test**: `httpx` test calls `/health` → 200.

---

### Task 1.2 — Ingest router & schema

**Start**: 1.1 done.
**Steps**:

- `services/api/routers/ingest.py`: `POST /ingest` with body `{user_id, context, ts}`.
- Validate: `user_id` str, `context` dict (~8 bytes), `ts` int ms.
  **Done**: Endpoint returns 422 on invalid input, 202 on valid.
  **Test**: Unit tests with good/bad payloads.

---

### Task 1.3 — Auth stub (optional header)

**Start**: 1.2 done.
**Steps**:

- `services/api/deps/auth.py`: verify `Authorization: Bearer <token>` if `REQUIRE_AUTH=true`.
  **Done**: 401 when missing/invalid if enabled; open otherwise.
  **Test**: Unit tests toggling env var.

---

### Task 1.4 — Kafka producer factory

**Start**: 1.2 done.
**Steps**:

- `services/common/kafka.py`: aiokafka producer singleton; JSON serializer.
- Graceful startup/shutdown hooks integrated into FastAPI lifespan.
  **Done**: Producer connects to Redpanda.
  **Test**: Smoke test send → topic exists.

---

### Task 1.5 — Ingest endpoint produces to `context.raw`

**Start**: 1.4 done.
**Steps**:

- `services/api/producers/context_writer.py`: `write_raw(event, key=user_id)`.
- Router calls writer, returns `202 Accepted` + `X-Request-Id`.
  **Done**: Messages appear in `context.raw` with key = `user_id`.
  **Test**: Integration: produce via HTTP; consume 1 msg with `rpk` or a test consumer and assert payload.

---

## Phase 2 — Bufferer Service (Stage A)

### Task 2.1 — Bufferer scaffold & consumer

**Start**: Raw topic produces messages.
**Steps**:

- `services/bufferer/main.py` + `consumer.py`: aiokafka consumer subscribed to `context.raw` (group `bufferer`).
- Per-message handler dispatches to batcher.
  **Done**: Service starts, logs consumed offsets.
  **Test**: Integration: push 3 events → see logs.

---

### Task 2.2 — Per-user in-memory batcher

**Start**: 2.1 done.
**Steps**:

- `services/bufferer/batcher.py`: dict-based buffers keyed by `user_id`; track `first_ts`, `end_offset`.
- Config: `BATCH_MAX_EVENTS`, `BATCH_MAX_WAIT_SECONDS`.
  **Done**: Append and compute readiness to flush.
  **Test**: Unit tests for buffer growth & readiness (count vs time).

---

### Task 2.3 — Timer wheel for time-based flush

**Start**: 2.2 done.
**Steps**:

- `services/bufferer/timers.py`: lightweight scheduler to trigger flush callbacks when `MaxWait` elapses.
  **Done**: Timers fire; flush invoked exactly once per user per window.
  **Test**: Unit tests using `asyncio.sleep` with tight timeouts.

---

### Task 2.4 — Produce batches to `context.batches`

**Start**: 2.3 done.
**Steps**:

- On flush, build `BatchEnvelope` `{batch_id, user_id, events[], window{}}` and produce with key=`user_id`.
  **Done**: Messages on `context.batches` with correct schema.
  **Test**: Integration: send 5 events (same user), assert 1 batch produced with 5 events.

---

### Task 2.5 — Backpressure & DLQ for malformed events

**Start**: 2.4 done.
**Steps**:

- Try/except around deserialization; malformed → `context.raw.dlq` with reason metadata.
- Log batch dwell time metric (prom-counter/gauge placeholder).
  **Done**: Malformed events don’t crash consumer; appear in DLQ.
  **Test**: Inject bad payload → assert DLQ contains it.

---

## Phase 3 — LLM Invoker Service (Stage B)

### Task 3.1 — Invoker scaffold & consumer

**Start**: Batches topic is populated.
**Steps**:

- `services/llm_invoker/main.py` + `consumer.py`: aiokafka consumer on `context.batches` (group `invoker`).
- Handler skeleton wired.
  **Done**: Service starts, logs batch receipts.
  **Test**: Integration: push a fake batch → handler invoked.

---

### Task 3.2 — Redis-backed state fetch with Postgres fallback

**Start**: 3.1 done.
**Steps**:

- Lookup `state:{user_id}`. On miss: read from Postgres; if not found, use `{}` default.
- Cache with TTL.
  **Done**: Cache hit/miss paths verified.
  **Test**: Unit tests with Redis fake; integration against real Redis/Postgres.

---

### Task 3.3 — LLM client (interface + fake server for tests)

**Start**: 3.1 done.
**Steps**:

- `services/llm_invoker/llm_client.py`: async `call(prompt)` using `httpx` to OpenRouter (URL/key from config).
- Create **fake LLM** test server (FastAPI) that echoes deterministic transformed state.
  **Done**: Client configurable to target fake or real endpoint.
  **Test**: Unit tests hitting fake server; retries on 429/5xx with jitter.

---

### Task 3.4 — Prompt builder

**Start**: 3.3 done.
**Steps**:

- Compose prompt: `{existing_state, events}` (compact JSON), instruct LLM to return merged state JSON.
  **Done**: Produces bounded-size payload given tiny events.
  **Test**: Unit tests ensuring deterministic prompt for given inputs.

---

### Task 3.5 — Idempotency strategy

**Start**: 2.4 done.
**Steps**:

- `idempotency.py`: derive `batch_id` from `{user_id, end_offset, prior_version_hint?}` (already in envelope if provided).
- Ensure consumer handles duplicate batches safely.
  **Done**: Duplicate batch results in no-op.
  **Test**: Replay same batch twice → single DB row version increment.

---

### Task 3.6 — Postgres upsert of user state

**Start**: 3.5 done.
**Steps**:

- `persistence.py`: transaction with `SELECT FOR UPDATE` (optional) or optimistic CAS.
- If `last_batch_id == batch_id` → no-op; else update `state`, `version += 1`, `last_batch_id`, `updated_at`.
  **Done**: Row updated/inserted correctly.
  **Test**: Unit test with pre-seeded record; integration test through consumer.

---

### Task 3.7 — Redis refresh after DB write

**Start**: 3.6 done.
**Steps**:

- After successful commit, set `state:{user_id}` with new `{version, state}`.
  **Done**: Next fetch hits updated cache.
  **Test**: Integration: process batch → cache reflects DB.

---

### Task 3.8 — Audit write (minimal)

**Start**: 3.6 done.
**Steps**:

- Insert into `llm_result_audit` with `{user_id, batch_id, input_events_count, llm_latency_ms}`.
  **Done**: Row exists for each processed batch.
  **Test**: Integration: assert audit count equals batches processed.

---

### Task 3.9 — Error handling & DLQ for failed LLM calls

**Start**: 3.3 done.
**Steps**:

- Implement retries with exponential backoff; on max-fail, publish to `llm.errors` with batch payload.
  **Done**: Failing batches land in DLQ; consumer stays healthy.
  **Test**: Fake LLM returns 500 → DLQ contains batch.

---

## Phase 4 — Service Quality, Tests & CI

### Task 4.1 — Structured logging & correlation IDs

**Start**: All services scaffolded.
**Steps**:

- Include `X-Request-Id` from API through Kafka headers to consumers; log it everywhere.
  **Done**: Logs for a flow share same correlation id.
  **Test**: Send one request; trace id appears in all service logs.

---

### Task 4.2 — Metrics (placeholders)

**Start**: 2.x & 3.x done.
**Steps**:

- Add counters/gauges (even if just log-based now): raw-consumed, batch-size, batch-dwell-ms, llm-latency, db-latency, cache-hit-rate.
  **Done**: Metrics visible in logs or `/metrics` stub.
  **Test**: Assert counters increase in test run.

---

### Task 4.3 — Health & readiness endpoints

**Start**: Services running.
**Steps**:

- API: `/health`, `/readiness` (Kafka producer ready).
- Bufferer/Invoker: `/health` (process alive), `/readiness` (Kafka consumer connected).
  **Done**: Endpoints return 200 with status JSON.
  **Test**: `httpx` tests.

---

### Task 4.4 — End-to-end (E2E) test with fake LLM

**Start**: All core paths implemented.
**Steps**:

- Bring up infra + fake LLM.
- Post 5 events for user `u1`, 3 for `u2`.
- Wait for batches → invoker → DB.
- Query Postgres: `user_state` rows for both users updated; versions incremented; `llm_result_audit` has 2 rows.
  **Done**: E2E green.
  **Test**: Automated `pytest` E2E script with timeouts.

---

### Task 4.5 — Basic load probe (smoke perf)

**Start**: 4.4 done.
**Steps**:

- Write a small async client that posts events for 100 users @ 5s cadence (accelerated for test).
- Verify: (a) both users progress independently, (b) batches formed (size/time), (c) no consumer crashes.
  **Done**: Test completes; no DLQs except for intentional ones.
  **Test**: Script asserts DB versions > 0 for all users.

---

### Task 4.6 — CI pipeline

**Start**: Unit/integration tests exist.
**Steps**:

- GitHub Actions (or similar): set up Python matrix, cache deps, run `ruff`, `mypy`, unit + integration (compose services).
  **Done**: CI green on PR.
  **Test**: Open PR; pipeline passes.

---

## Phase 5 — Docs & DevEx

### Task 5.1 — README & local runbook

**Start**: MVP working locally.
**Steps**:

- Document: setup, env vars, `make up`, `make run-api`, `make run-bufferer`, `make run-invoker`, E2E test.
  **Done**: New dev can run MVP in <10 minutes.
  **Test**: Follow README on a clean machine.

---

### Task 5.2 — Config hardening

**Start**: MVP done.
**Steps**:

- Validate defaults; enforce required secrets for OpenRouter; safe timeouts; bounded batch sizes.
  **Done**: App fails fast on invalid config.
  **Test**: Unit test config validation.

---

## Optional (Post-MVP) Enhancements

- **Per-user rate limits** in API to prevent unbounded buffer growth.
- **Prometheus/Grafana** metrics & dashboards.
- **DLQ processors** with requeue tools.
- **Blue/green config** to switch fake vs real LLM at runtime.

---

## Quick Acceptance Checklist for MVP

- [ ] API receives context and produces to `context.raw`.
- [ ] Bufferer creates per-user micro-batches under (count ∨ time) rules and writes `context.batches`.
- [ ] Invoker fetches state (Redis/postgres), calls (fake) LLM, upserts Postgres, refreshes Redis.
- [ ] Idempotency prevents duplicate writes on replays.
- [ ] E2E test demonstrates user isolation and bounded lag.
