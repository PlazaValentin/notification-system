# Notifications System — Design

## 1. Problem statement

A service that accepts notification requests over HTTP and delivers them through different channels (email, SMS, push) asynchronously, surviving transient failures and crashes of any single component.

In scope:

- Synchronous accept (`202 Accepted`), asynchronous delivery
- Per-attempt retries with exponential backoff, terminal DLQ for poison messages
- At-least-once delivery to Kafka combined with idempotent processing in the worker

Explicitly out of scope:

- Authentication, multi-tenancy, per-user rate limiting and quotas
- Templates, user preferences, quiet hours, priority queues
- Real provider integrations (Twilio/SES/FCM); `MockSender` simulates delivery with a configurable failure probability
- Distributed tracing, dashboards, alerting

## 2. Why this problem

Among the canonical problems in Alex Xu's book, the notification system is the one that naturally exercises the surface area of senior backend work without inflating scope:

- An asynchronous, event-driven backbone — justifies Kafka instead of forcing it
- Idempotent processing under at-least-once delivery
- Failure modes that map cleanly to real incidents: broker outage, partial commit, poison message

A rate limiter is shorter but mostly algorithmic. A URL shortener is mostly storage-bound. The notification system hits messaging, persistence, and failure handling at once.

## 3. High-level architecture

```
client ──POST /notifications──▶  Notifications.Api
                                   │ 1. INSERT notification (PENDING)
                                   │ 2. INSERT outbox             (same tx)
                                   ▼
                                Postgres
                                   ▲
                                   │ OutboxRelay (BackgroundService, 500ms tick)
                                   │ 3. SELECT WHERE published_at IS NULL
                                   │ 4. ProduceAsync, then UPDATE published_at
                                   ▼
                                 Kafka  ── notifications.created ──▶ Notifications.Worker
                                                                       │ KafkaConsumerService
                                                                       │ 5. UPDATE … RETURNING (acquire)
                                                                       │ 6. ISender.SendAsync (3× retry, backoff)
                                                                       │ 7. UPDATE → SENT
                                                                       │      or → DLQ + produce notifications.dlq
                                                                       │
                                                                       │ StuckNotificationSweeper (60s tick)
                                                                       │ 8. SELECT WHERE status='SENDING'
                                                                       │      AND updated_at < now - 5m
                                                                       │ 9. Re-produce to notifications.created
                                                                       │ 10. UPDATE → PENDING (re-armed)
                                                                       ▼
                                                                    Postgres
```

The state machine that ties all of this together:

```
PENDING ─acquire─▶ SENDING ─send ok──────▶ SENT
                     │     └─send fail (3×)─▶ DLQ
                     └─worker crash─▶ stuck ─sweeper after 5m─▶ PENDING (loop)
```

Two services. Two topics. One database. The Api hosts one `BackgroundService` (`OutboxRelay`); the Worker hosts two (`KafkaConsumerService`, `StuckNotificationSweeper`).

## 4. Key design decisions

### 4.1 State machine in Postgres, not Redis SETNX

The standard Redis-based idempotency pattern is:

```
SETNX processed:{id} 1
do_work()
```

This has a race that is not theoretical: if the worker dies between `SETNX` and `do_work()`, the message is permanently marked as processed without ever having been processed. From the logs it is indistinguishable from a successful send.

Instead, every notification has an explicit state column:

```
PENDING → SENDING → SENT
                  → DLQ
```

`TryAcquireAsync` runs:

```sql
UPDATE notifications
SET    status = 'SENDING', attempt = attempt + 1, updated_at = now()
WHERE  id = $1 AND status IN ('PENDING','FAILED')
RETURNING *;
```

If the row is already `SENDING`, `SENT`, or `DLQ`, the predicate doesn't match, the `UPDATE` returns zero rows, and `TryAcquireAsync` returns `null`. The worker acks the Kafka message and moves on.

This is APOSD's *define errors out of existence*: duplicate delivery is not a case to handle, it is impossible by construction. Postgres's row-level lock during `UPDATE` makes the transition atomic across all consumers, including across worker instances in the same consumer group.

### 4.2 Transactional Outbox

Without an outbox, the API would do:

```
BEGIN;
INSERT INTO notifications …;
COMMIT;
producer.ProduceAsync(…);   // ← if the process dies here, the row is in PENDING forever
```

Two systems, no shared transaction — the dual-write problem. With the outbox:

```
BEGIN;
INSERT INTO notifications …;
INSERT INTO outbox …;       -- same transaction
COMMIT;
```

A separate `OutboxRelay` polls `outbox WHERE published_at IS NULL` every 500ms, publishes to Kafka, then marks `published_at = now()`. If the relay crashes mid-batch, not-yet-marked rows are simply re-published on the next tick. That is the at-least-once contract; the state machine in 4.1 handles the duplicates.

Cost: ~500ms median publish latency and one extra insert per request. Benefit: it is impossible for a notification to exist in Postgres but never reach Kafka.

**Polling vs CDC.** A production deployment would replace the polling relay with CDC on the `outbox` table — Debezium + Kafka Connect, or `pgoutput` consumed directly. CDC removes the polling latency and the duplicate inserts disappear from the write path. Polling was chosen here because it is one file (`OutboxRelay.cs`) instead of a Connect cluster; the contract on the Kafka side (at-least-once, keyed by `aggregate_id`) is identical, so the swap is local.

### 4.3 Retry in-process, not retry topics

| Option | Shape | Use when |
| --- | --- | --- |
| In-process retry | `RetryPolicy.ExecuteAsync` blocks the consumer for 1s, 2s, 4s | Low/medium throughput, retry windows of seconds |
| Tiered retry topics | `notifications.retry.5s`, `…30s`, etc.; consumer sleeps until `timestamp + delay` | High throughput, retry windows of minutes |

For a single-instance consumer with `MaxAttempts=3` and `baseDelayMs=1000`, the worst case is one message blocking its partition for ~7 seconds. With N partitions and an N-instance consumer group, that is parallelizable. Tiered topics are correct at scale but add real complexity (Kafka has no native delay; you implement it with timestamp + sleep or an external scheduler).

Documented; not implemented. The interface (`RetryPolicy` injected by DI) is in place to swap strategies.

### 4.4 Two services, not three

The naive split has a third "delivery" service that calls Twilio/SES. For a prototype where delivery is mocked, that third service is a binary doing HTTP plus serialization plus DI registration to wrap a method call.

`ISender` lives in `Notifications.Core`. `MockSender` implements it inside the worker. The day a real provider is needed, a new implementation is added — the boundary is already there, the deployment topology stays at two services. This is *deep modules*: a narrow interface (`SendAsync(notification, ct)`) hiding meaningful logic. Adding a third process for that one method would be ceremony.

### 4.5 No Redis

Considered as either an idempotency store (rejected, see 4.1) or a "already processed" cache. Postgres with a partial index on `status` answers `TryAcquireAsync` in single-digit milliseconds at this scale; the cache wouldn't measurably move latency and would add an operational dependency. Excluded.

## 5. Failure modes

| Component | Failure | Guarantee | Recovery |
| --- | --- | --- | --- |
| `POST /notifications` crashes mid-handler | Transaction rolls back | No partial state | Client retries (caveat in §8 — currently creates a duplicate) |
| `OutboxRelay` crashes after produce, before mark-published | Same row re-produced next tick | At-least-once to Kafka | State machine deduplicates |
| Kafka unavailable | Relay logs and retries; `outbox` grows | No data loss | Resumes when broker recovers |
| Postgres unavailable | API returns 5xx; worker retries on consume | No data loss | Resumes when DB recovers |
| Worker crashes after `TryAcquire`, before final status | Row stuck in `SENDING` | Recovered automatically by `StuckNotificationSweeper` after ~5 min | Re-armed to `PENDING`, re-queued to Kafka |
| Sender fails 3× | Produced to `notifications.dlq`, status `DLQ` | Bounded failure | Operator inspects DLQ topic |
| Unparseable Kafka key | Logged, offset committed | Stream keeps moving | One-off investigation |

## 6. Concurrency model

- **Kafka partitions are the parallelism unit.** A topic with N partitions and an N-instance consumer group yields N messages in flight. Per-partition ordering is preserved, so messages keyed by `userId` are processed in order per user.
- **No explicit concurrency inside the worker.** Each consumer handles its messages sequentially. Horizontal scale is via additional worker instances, not threads.
- **Three `BackgroundService`s coexist** in the deployment, each with an independent loop:
  - `OutboxRelay` (Api host) — polls Postgres every 500ms, publishes to Kafka, marks rows.
  - `KafkaConsumerService` (Worker host) — consumes `notifications.created`, processes one message at a time per consumer.
  - `StuckNotificationSweeper` (Worker host) — sweeps every 60s, re-arms rows in `SENDING` older than 5 minutes.
- **Kafka producer settings**: `Acks=Leader` (single-broker prototype; production would use `Acks=All` with `min.insync.replicas≥2`); `MessageTimeoutMs=5000`. Consumer uses `EnableAutoCommit=false` and commits manually only after `ProcessAsync` returns successfully — the message is never acknowledged before the state transition is durable. `auto.offset.reset=earliest` so a fresh consumer group still drains pre-existing messages.
- **Postgres pool sized `MinPoolSize=5, MaxPoolSize=20`** per service instance. EF Core's `DbContext` is scoped per Kafka message and per HTTP request; the pool is shared.
- **I/O timeouts**:
  - HTTP: 30s default policy via the `RequestTimeouts` middleware
  - Postgres commands: 10s (Npgsql `CommandTimeout`)
  - Kafka producer: 5s (`MessageTimeoutMs`)
  - Worker per-message pipeline: 5s linked CTS, cancels the whole `ProcessAsync` if exceeded. On timeout the offset is **not** committed; the message is re-delivered and `TryAcquireAsync` rejects it as a duplicate if the prior attempt already advanced state.
- **Cancellation propagates.** Every async method takes a `CancellationToken` and forwards it. `Host.StopAsync` flows down to a Kafka `Flush(5s)` and `Close()`.

### How duplicate processing is prevented

1. Kafka guarantees at-least-once delivery, not exactly-once. A duplicate can arrive because of a producer retry (relay crash before marking published), a consumer rebalance (offset committed but message re-fetched), or a manual replay.
2. On every consume the worker calls `TryAcquireAsync(id)`.
3. The atomic `UPDATE … WHERE status IN ('PENDING','FAILED') RETURNING *` either acquires the row exactly once or returns no rows.
4. If no rows, the worker acks the Kafka offset and discards the message.

The window between Kafka's at-least-once guarantee and the worker's idempotent state transition is closed by the database row lock.

## 7. Testing strategy

| Layer | Project | What it covers |
| --- | --- | --- |
| Unit | `Notifications.Core.Tests` | `RetryPolicy` (delays, max attempts, cancellation); `INotificationRepository` state-machine contract via an in-memory fake — proves duplicates are no-ops without touching Postgres. |
| Unit | `Notifications.Worker.Tests` | `MockSender` failure probability holds within tolerance; `NotificationProcessor` happy path, retry-then-success, and 3× failure → DLQ, all with hand-written stubs (no mocking framework). |
| Integration (E2E) | `Notifications.IntegrationTests` | Real Postgres + Kafka via Testcontainers. Three scenarios: happy path → `SENT`, sender always fails → `DLQ` after 3 attempts, **same Kafka message delivered 5 times → processed exactly once** (the idempotency guarantee from §4.1, exercised end-to-end). |

The deliberate omissions: no mocking of EF Core, no `IConfiguration` ceremony, no abstractions over Kafka invented just for the tests. Every test that needs a real broker uses one; every test that doesn't, doesn't. `StuckNotificationSweeper` recovery is verified manually (kill the worker mid-`ProcessAsync`, wait 5 min, observe the row re-armed); a deterministic test would require injecting time, which adds more code than it documents.

## 8. Trade-offs accepted

- **No client-supplied idempotency key.** Server-generated `id`; a retried `POST` creates a duplicate. Mitigation: `Idempotency-Key` header → `(key, id)` mapping. Out of scope.
- **Synchronous DB write on the inbound POST.** A slow Postgres pushes back into the API. Acceptable for the small, short transaction. If load became a concern, a write-ahead buffer would absorb spikes.
- **Mock delivery only.** Real provider integration is a one-day task on top of `ISender`.
- **Single-broker, single-region Kafka, single Postgres.** Production needs replication factor ≥ 3 and multi-AZ.
- **No schema registry.** The Kafka payload is `{ "id": "<guid>" }`; the worker re-fetches everything by id. Richer payloads would warrant a registry.
- **No metrics endpoint, no tracing — deliberately deferred.** Structured Serilog logs are enough to debug the prototype end-to-end. Half-implemented metrics (a `Counter` instance that nobody scrapes, a span that doesn't propagate context) are worse than none: they signal a system the author didn't finish. The interview material is the same with or without them — the system design conversation is about idempotency, outbox, and failure modes, not about exporters. A real deployment would add `/metrics` (notifications produced/sent/DLQ'd, outbox lag, sweeper re-arms, P50/P99 send latency) and OpenTelemetry traces correlating Api → Outbox → Kafka → Worker.
- **`/health` is liveness only.** Returns `200 OK` if the process is running; does not probe Postgres or Kafka. A real readiness probe would reject traffic if the outbox lag exceeds a threshold or Postgres is unreachable. Out of scope.

## 9. How it scales

- **Producer side:** add API instances behind a load balancer. They share Postgres and the `outbox` table; no further coordination needed.
- **Consumer side:** raise the partition count, then add worker instances up to the partition count. Consumer-group rebalancing handles assignment.
- **Outbox bottleneck:** the relay is a single polling loop on `ix_outbox_unpublished`. Past ~10k events/s split into shards keyed by `aggregate_id % N`, each relay instance owning a shard.
- **Notifications table hotspot:** Postgres handles tens of thousands of small inserts/s on commodity hardware. Beyond that, partition by `created_at` (monthly) and let old partitions go read-only.
- **Tiered retry topics** become worthwhile once retry windows extend beyond seconds or once one slow message blocking a partition is unacceptable (§4.3).

## 10. What's missing for production

- AuthN / AuthZ (API keys or OAuth client credentials, RBAC)
- Per-tenant rate limiting and quotas
- `Idempotency-Key` header on the API
- Real `ISender` implementations (Twilio, SES, FCM)
- Schema registry + payload versioning
- OpenTelemetry tracing, Prometheus metrics, alerting
- Multi-AZ Kafka, Postgres read replicas / multi-region
- Secret management (Vault / AWS Secrets Manager)
- Backpressure on the API when the outbox grows past a threshold
- Rolling-deploy strategy with consumer-group offset preservation

## 11. AI usage disclosure

The skeleton was scaffolded with AI assistance: project files, EF Core entity configuration, `docker-compose.yml`, and test boilerplate. Every architectural decision in §4 was made by the engineer; AI output was reviewed and edited to match. Specifically:

- The idempotency design (state machine vs Redis SETNX) is a manual decision; the AI's first proposal used Redis. §4.1 documents the change.
- The Outbox Pattern was added explicitly to close the dual-write gap; not present in the AI's first draft.
- The collapse from three services to two was manual.
- Tests use plain stub classes, not Moq — rewritten by hand for clarity.
- Comments were pruned: nothing in the codebase explains *what* a line does, only *why* it is done that way. The "AI slop" comments the README warns about (`// save the entity`, `// return the result`) were removed during review.

The AI was used as an accelerator, not as an author.

## 12. How to run

Prerequisites: Docker Desktop, .NET 10 SDK.

```bash
# from notification-system/
make up                                               # start Postgres + Kafka
dotnet run --project src/Notifications.Api           # terminal 1 — listens on http://localhost:5146
dotnet run --project src/Notifications.Worker        # terminal 2
```

Migrations are applied automatically when the Api starts (`db.Database.MigrateAsync()`); no manual step is needed.
The `dotnet ef` tool remains useful for ad-hoc operations: generating new migrations, inspecting the schema, or performing rollbacks.

Send a notification — three equivalent ways:

```bash
curl -X POST http://localhost:5146/notifications \
  -H 'Content-Type: application/json' \
  -d '{"userId":"u1","type":"email","message":"hello"}'
```

- `src/Notifications.Api/Notifications.Api.http` — runnable directly from VS / VSCode / Rider.
- `http://localhost:5146/openapi/v1.json` — the OpenAPI document (Development only). Pipe it into any client generator or paste into the Scalar / Swagger UI of your choice.

Watch it move through the state machine:

```bash
docker compose exec postgres psql -U postgres -d notifications \
  -c "SELECT id, status, attempt, last_error FROM notifications ORDER BY created_at DESC LIMIT 5;"
```

Tests:

```bash
dotnet test                                           # unit + integration; integration tests require Docker
dotnet test --filter "FullyQualifiedName!~IntegrationTests"   # unit tests only, no Docker needed
```

Tear down:

```bash
make down                                             # stops containers and removes the Postgres volume
```
