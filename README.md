# Notifications System

An event-driven notification service: a REST API accepts notification requests, persists them through a Transactional Outbox, and a Kafka-driven worker delivers them with idempotent processing, retries, and a DLQ for poison messages.

This is the prototype for the **Notification System** problem from Alex Xu's *System Design Interview* book, scoped per the IOL challenge guidelines (working prototype, not production).

> **The "why" lives in [`DESIGN.md`](./DESIGN.md).** This file is the "how to run".

## Stack

- **.NET 10** — `Notifications.Api` (ASP.NET Core minimal API) and `Notifications.Worker` (host with three `BackgroundService`s).
- **PostgreSQL 16** — source of truth for notification state and the outbox.
- **Apache Kafka** (KRaft, Confluent image) — `notifications.created` and `notifications.dlq` topics.
- **Serilog** — structured console logging.
- **xUnit + FluentAssertions + Testcontainers** — tests.

## Prerequisites

- Docker Desktop (running)
- .NET 10 SDK

That's it. No `dotnet-ef` global tool, no broker installs. Migrations are applied automatically when the API starts.

## Quickstart

```bash
# from notification-system/
make up                                                    # start Postgres + Kafka, ~30s for Kafka health

dotnet run --project src/Notifications.Api                 # terminal 1 — http://localhost:5146
dotnet run --project src/Notifications.Worker              # terminal 2

# send a notification
curl -X POST http://localhost:5146/notifications \
  -H 'Content-Type: application/json' \
  -d '{"userId":"u1","type":"email","message":"hello"}'
# → 202 Accepted with { "id": "<guid>" }

# watch it transition through the state machine
docker compose exec postgres psql -U postgres -d notifications \
  -c "SELECT id, status, attempt, last_error FROM notifications ORDER BY created_at DESC LIMIT 5;"
```

Expected outcome: within a couple of seconds the row reaches `status=SENT, attempt=1`. With the default `MockSender` failure probability (0.3) some notifications will retry once or twice before settling.

There's also an `.http` file ready to run from VS / VSCode / Rider:

```
src/Notifications.Api/Notifications.Api.http
```

In Development, the OpenAPI document is served at:

```
http://localhost:5146/openapi/v1.json
```

## Tests

```bash
# unit tests only — no Docker required
dotnet test --filter "FullyQualifiedName!~IntegrationTests"

# everything — integration tests spin up Postgres + Kafka via Testcontainers
dotnet test
```

Integration tests share container lifecycles via `ContainerFixture`. Each test uses a unique Kafka consumer group so they don't interfere.

## Project layout

```
notification-system/
├── src/
│   ├── Notifications.Api/         REST endpoint + OutboxRelay
│   ├── Notifications.Worker/      Kafka consumer + sender + StuckNotificationSweeper
│   ├── Notifications.Core/        Domain entities, enums, interfaces, RetryPolicy
│   └── Notifications.Infra/       EF Core: DbContext, repositories, migrations
├── tests/
│   ├── Notifications.Core.Tests/         RetryPolicy, state machine contract
│   ├── Notifications.Worker.Tests/       MockSender, NotificationProcessor
│   └── Notifications.IntegrationTests/   3 E2E tests with Testcontainers
├── docker-compose.yml             Postgres + Kafka (KRaft mode)
├── Makefile                       up / down / logs / ef-add-migration
├── DESIGN.md                      design decisions, failure modes, trade-offs
├── Directory.Packages.props       centralized NuGet versions
└── notification-system.slnx
```

## Tear down

```bash
make down                          # stops containers and removes volumes
```

## Configuration knobs

All configurable via `appsettings.json` or environment variables:

| Key | Default | Purpose |
|---|---|---|
| `ConnectionStrings:Postgres` | `Host=localhost;…;MinPoolSize=5;MaxPoolSize=20` | Pool sized for moderate concurrency |
| `Kafka:BootstrapServers` | `localhost:9092` | Broker address |
| `Kafka:ConsumerGroupId` | `notification-workers` | Consumer group |
| `Sender:FailureProbability` | `0.3` | Mock sender failure rate (0.0–1.0) |
| `Sender:MinDelayMs` / `Sender:MaxDelayMs` | `50 / 200` | Mock sender simulated latency |
