[![R2DBC](https://img.shields.io/maven-central/v/io.github.fnasibov/transactional-inbox-outbox-starter-r2dbc?label=R2DBC&color=blue)](https://central.sonatype.com/artifact/io.github.fnasibov/transactional-inbox-outbox-starter-r2dbc)
[![JDBC](https://img.shields.io/maven-central/v/io.github.fnasibov/transactional-inbox-outbox-starter-jdbc?label=JDBC&color=blue)](https://central.sonatype.com/artifact/io.github.fnasibov/transactional-inbox-outbox-starter-jdbc)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
<img referrerpolicy="no-referrer-when-downgrade" src="https://static.scarf.sh/a.png?x-pxid=dfbc9d9c-c0c5-4e8d-b14c-c48fe4d77ee9" />
# Transactional Inbox/Outbox Starter

A lightweight Spring Boot starter for transactional inbox/outbox processing with either **JDBC** or **R2DBC**. The processing engine uses Kotlin coroutines internally, while client code can choose suspending or ordinary blocking contracts.

The starter polls event rows from your database, dispatches them to typed handlers, applies retry rules, and moves exhausted events to `DEAD_LETTER`.

## Contents

- [Installation](#installation)
- [Project Modules](#project-modules)
- [Quick Start](#quick-start)
  - [1. Define an event entity](#1-define-an-event-entity)
  - [2. Create the table](#2-create-the-table)
  - [3. Register a handler](#3-register-a-handler)
  - [4. Enable the starter](#4-enable-the-starter)
- [Demos](#demos)
  - [R2DBC](#r2dbc)
  - [JDBC](#jdbc)
- [Configuration](#configuration)
- [Custom Batch Fetching](#custom-batch-fetching)
- [Batch Processing](#batch-processing)
  - [Mark the batch key](#mark-the-batch-key)
  - [Implement a batch handler](#implement-a-batch-handler)
  - [Batch handling without a batch key](#batch-handling-without-a-batch-key)
  - [How batches are formed](#how-batches-are-formed)
  - [Limitations](#limitations)
  - [Try it in the demo](#try-it-in-the-demo)
- [Processing Flow](#processing-flow)
- [Observability](#observability)
- [Notes](#notes)
- [Contact](#contact)

## Installation

Choose exactly one starter.

R2DBC:

```kotlin
dependencies {
    implementation("io.github.fnasibov:transactional-inbox-outbox-starter-r2dbc:5.1.3")
}
```

JDBC:

```kotlin
dependencies {
    implementation("io.github.fnasibov:transactional-inbox-outbox-starter-jdbc:5.1.3")
}
```

Auto-configuration selects the repository adapter from the infrastructure supplied by the chosen starter: `R2dbcEntityTemplate` plus `ReactiveTransactionManager`, or `JdbcAggregateOperations` plus `PlatformTransactionManager`. A client-provided `EventRepository` overrides both defaults.

## Project Modules

This repository follows the Spring Boot starter layout:

| Module | Purpose |
| --- | --- |
| `transactional-inbox-outbox-core` | Database-independent contracts, processing pipeline, retry policy, and configuration model. |
| `transactional-inbox-outbox-r2dbc` | R2DBC repository adapter. |
| `transactional-inbox-outbox-jdbc` | JDBC repository adapter. |
| `transactional-inbox-outbox-autoconfigure` | Shared conditional auto-configuration that resolves the available adapter. |
| `transactional-inbox-outbox-starter-r2dbc` | R2DBC dependency starter. |
| `transactional-inbox-outbox-starter-jdbc` | JDBC dependency starter. |
| `transactional-inbox-outbox-demo` | Reactive R2DBC demo application. |
| `transactional-inbox-outbox-demo-jdbc` | Blocking JDBC demo application. |

## Quick Start

### 1. Define an event entity

Each event type is a Spring Data Relational entity. Extend `BaseEvent` to inherit the lifecycle columns and add only your domain-specific fields. The same model contract works with Spring Data JDBC and R2DBC.

```kotlin
import com.fnasibov.transactional.inbox.outbox.core.api.model.BaseEvent
import org.springframework.data.relational.core.mapping.Table
import java.util.UUID

@Table("payment_events")
data class PaymentEvent(
    val paymentId: UUID,
    val amount: Long,
    val currency: String
) : BaseEvent()
```

`BaseEvent` provides `id`, `status`, `createdAt`, `updatedAt`, `retryCount`, `lastAttemptAt`, and `nextRetryAt` with sensible defaults. If your model cannot extend it, implement `Event` directly and provide the same lifecycle fields yourself.

The table name is read from `@Table`, so the annotation is required for default polling.

### 2. Create the table

The default repository expects the lifecycle columns from `BaseEvent` / `Event` to exist in snake case.

```sql
CREATE TABLE payment_events (
    id UUID PRIMARY KEY,
    status VARCHAR(32) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ,
    retry_count INT NOT NULL DEFAULT 0,
    last_attempt_at TIMESTAMPTZ,
    next_retry_at TIMESTAMPTZ,

    payment_id UUID NOT NULL,
    amount BIGINT NOT NULL,
    currency VARCHAR(3) NOT NULL
);

CREATE INDEX idx_payment_events_polling
    ON payment_events (status, next_retry_at, created_at);
```

### 3. Register a handler

Every event type that should be processed must have at least one `EventHandler` bean.

```kotlin
import com.fnasibov.transactional.inbox.outbox.core.api.EventHandler
import org.springframework.stereotype.Component

@Component
class PaymentEventHandler(
    private val paymentPublisher: PaymentPublisher
) : EventHandler<PaymentEvent> {

    override fun supportedEventType(): Class<PaymentEvent> =
        PaymentEvent::class.java

    override suspend fun handle(event: PaymentEvent) {
        paymentPublisher.publish(
            paymentId = event.paymentId,
            amount = event.amount,
            currency = event.currency
        )
    }

    override suspend fun handleDeadLetter(event: PaymentEvent, error: Throwable) {
        // Called only when the event is moved to DEAD_LETTER.
        // Use it for logging, metrics, alerts, or compensating actions.
    }
}
```

Multiple handlers can support the same event type. They are executed sequentially for a consumed event; if any handler fails, the event is marked as failed according to the retry policy.

Clients that do not use coroutines can implement `BlockingEventHandler` instead:

```kotlin
@Component
class PaymentEventHandler : BlockingEventHandler<PaymentEvent> {
    override fun supportedEventType() = PaymentEvent::class.java

    override fun handle(event: PaymentEvent) {
        paymentPublisher.publish(event)
    }

    override fun handleDeadLetter(event: PaymentEvent, error: Throwable) {
        logger.error("Payment event moved to dead letter", error)
    }
}
```

Blocking handlers are moved to `Dispatchers.IO` before execution, so they do not block the processor's default coroutine dispatcher.

The same option exists for infrastructure overrides: implement `BlockingEventRepository` when a custom repository is required without coroutine methods. It is automatically adapted and takes precedence over both default adapters.

### 4. Enable the starter

```yaml
transactional:
  enabled: true
```

When enabled, auto-configuration creates the repository, processor, coroutine scope, and lifecycle starter. Processing starts with the Spring application.

## Demos

Two standalone Spring Boot demo applications are available: the reactive R2DBC demo in `transactional-inbox-outbox-demo` and the blocking JDBC demo in `transactional-inbox-outbox-demo-jdbc`.

### R2DBC

Start PostgreSQL:

```shell
docker compose -f transactional-inbox-outbox-demo/docker-compose.yml up -d
```

Run it from the repository root on Windows:

```powershell
.\gradlew.bat :transactional-inbox-outbox-demo:bootRun
```

Run it from the repository root on macOS/Linux:

```shell
./gradlew :transactional-inbox-outbox-demo:bootRun
```

Create a new pending demo event:

```shell
curl -X POST http://localhost:8080/demo-events \
  -H "Content-Type: application/json" \
  -d '{"payload":"Hello from HTTP","priority":25}'
```

### JDBC

Start its PostgreSQL instance on port `5434`:

```shell
docker compose -f transactional-inbox-outbox-demo-jdbc/docker-compose.yml up -d
```

Run the blocking demo on port `8081`:

```powershell
.\gradlew.bat :transactional-inbox-outbox-demo-jdbc:bootRun
```

Create a new pending JDBC event:

```shell
curl -X POST http://localhost:8081/demo-events \
  -H "Content-Type: application/json" \
  -d '{"payload":"Hello from JDBC HTTP","priority":25}'
```

## Configuration

All properties live under the `transactional` prefix.

```yaml
transactional:
  enabled: true

  polling:
    # Polling interval while events are available.
    active-interval: 100ms

    # Maximum idle interval after exponential backoff when no events are found.
    max-idle-interval: 30s

    # Number of rows fetched by one poller in one database batch.
    batch-size: 15

    # Internal channel capacity between pollers and workers.
    channel-capacity: 25

    # Time after which PROCESSING events are considered stale and eligible again.
    processing-stale-timeout: 5m

  processing:
    # Default number of worker coroutines per event type.
    concurrency: 5

    # Optional event type specific processing settings.
    event-types:
      - event-type: PaymentEvent
        concurrency: 2
        retry:
          max-attempts: 10
          initial-delay: 5s
          multiplier: 1.5
          max-delay: 10m
      - event-type: com.example.billing.InvoiceEvent
        concurrency: 8
        # Delete the event row after successful processing instead of
        # marking it as PROCESSED. Default: false.
        delete-on-success: true
        retry:
          max-attempts: 5

    # Maximum time to drain already fetched events during shutdown.
    shutdown-timeout: 30s

  retry:
    # Number of failed processing attempts before DEAD_LETTER.
    max-attempts: 3

    # Exponential backoff settings before a FAILED event is retried.
    initial-delay: 1s
    multiplier: 2.0
    max-delay: 1m
```

Defaults:

| Property | Default |
| --- | --- |
| `transactional.enabled` | `false` |
| `transactional.polling.active-interval` | `100ms` |
| `transactional.polling.max-idle-interval` | `30s` |
| `transactional.polling.batch-size` | `15` |
| `transactional.polling.channel-capacity` | `25` |
| `transactional.polling.processing-stale-timeout` | `5m` |
| `transactional.processing.concurrency` | `5` |
| `transactional.processing.event-types` | empty |
| `transactional.processing.event-types[].delete-on-success` | `false` |
| `transactional.processing.shutdown-timeout` | `30s` |
| `transactional.retry.max-attempts` | `3` |
| `transactional.retry.initial-delay` | `1s` |
| `transactional.retry.multiplier` | `2.0` |
| `transactional.retry.max-delay` | `1m` |

Event-specific retry fields under `transactional.processing.event-types[].retry` are optional. Any omitted field falls back to the matching global `transactional.retry.*` value.

Event-specific success handling can be changed with `transactional.processing.event-types[].delete-on-success`. By default (`false`), a successfully processed event is kept in the database and marked as `PROCESSED`. When an event type sets `delete-on-success: true`, the built-in JDBC and R2DBC repositories delete the event row after successful processing instead of marking it. The setting is matched per event type — by simple or fully qualified event class name — not per handler bean, so it applies to every handler registered for that event type. Event types without a matching entry keep the default `PROCESSED` marking behavior.

Duration properties support readable values such as `100ms`, `1s`, `30s`, and `1m`.

## Custom Batch Fetching

By default, the starter fetches eligible events from the table mapped by `@Table`, locks them with `FOR UPDATE SKIP LOCKED`, updates their status to `PROCESSING`, and returns the selected entities.

Register `FetchBatchStrategy` when an event type needs custom selection, priority ordering, partitioning, or database-specific locking.

```kotlin
import com.fnasibov.transactional.inbox.outbox.core.api.FetchBatchStrategy
import org.springframework.stereotype.Component

@Component
class PaymentFetchStrategy(
    private val repository: CustomPaymentEventRepository
) : FetchBatchStrategy<PaymentEvent> {

    override val eventType: Class<PaymentEvent> =
        PaymentEvent::class.java

    override suspend fun fetchBatch(): List<PaymentEvent> {
        return repository.fetchPriorityBatch()
    }
}
```

Custom strategies are responsible for their own locking, transaction boundaries, and status transitions.

For a non-suspending implementation use `BlockingFetchBatchStrategy<E>` with an ordinary `fun fetchBatch(): List<E>`. It is adapted to the same processing pipeline and executed on `Dispatchers.IO`.

## Batch Processing

By default a handler is invoked once per event. To process events together, register a `BatchEventHandler` instead of a regular handler. Optionally mark exactly one persisted property of the event model with `@BatchKey` to constrain a fetched batch to a single key value; without `@BatchKey` the handler still receives the whole fetched batch, which may mix key values (see [Batch handling without a batch key](#batch-handling-without-a-batch-key)).

### Mark the batch key

Apply `@BatchKey` to exactly one persisted property of the event model. Events stored with the same key value form one group; the default fetch path selects a group in batches bounded by `transactional.polling.batch-size`, so a large group may take several fetches to drain.

```kotlin
import com.fnasibov.transactional.inbox.outbox.core.api.model.BatchKey
import com.fnasibov.transactional.inbox.outbox.core.api.model.BaseEvent
import org.springframework.data.relational.core.mapping.Table

@Table("batch_demo_events")
data class BatchDemoEvent(
    @BatchKey
    val batchKey: String,
    val payload: String
) : BaseEvent()
```

The backing database column is derived from the annotated member name using snake case: `batchKey` maps to `batch_key`, `accountId` maps to `account_id`. When the physical column does not follow that convention, set the column name explicitly:

```kotlin
@BatchKey(columnName = "tenant_key")
val tenant: String
```

A model must not declare more than one `@BatchKey` member. The annotation is optional for `BatchEventHandler`: event models without a `@BatchKey` member keep the default fetch behavior described in [Batch handling without a batch key](#batch-handling-without-a-batch-key) below and in Custom Batch Fetching above.

### Implement a batch handler

Register a `BatchEventHandler` bean for the event type. It receives a whole fetched batch in a single `handleBatch` invocation and must return a `BatchResult` with exactly one outcome for every event id in that batch:

```kotlin
import com.fnasibov.transactional.inbox.outbox.core.api.BatchEventHandler
import com.fnasibov.transactional.inbox.outbox.core.api.model.BatchEventOutcome
import com.fnasibov.transactional.inbox.outbox.core.api.model.BatchResult
import org.springframework.stereotype.Component
import java.util.UUID

@Component
class BatchDemoEventHandler(
    private val publisher: BatchPublisher
) : BatchEventHandler<BatchDemoEvent> {

    override fun supportedEventType(): Class<BatchDemoEvent> =
        BatchDemoEvent::class.java

    override suspend fun handleBatch(events: List<BatchDemoEvent>): BatchResult {
        // Send the whole batch to the downstream system and learn which
        // events it accepted.
        val acceptedIds: Set<UUID> = publisher.publish(events)

        // The result must contain exactly one outcome for every event id of
        // the batch: no id omitted and no id outside the batch.
        // PROCESSED acknowledges an event and excludes it from later retries.
        // RETRY routes it through the standard retry lifecycle.
        return BatchResult.of(
            events.associate { event ->
                val id = event.id!!
                val outcome = if (id in acceptedIds) {
                    BatchEventOutcome.PROCESSED
                } else {
                    BatchEventOutcome.RETRY
                }
                id to outcome
            }
        )
    }

    override suspend fun handleDeadLetter(events: List<BatchDemoEvent>, error: Throwable) {
        // Called only for events whose retry limit is exhausted.
    }
}
```

Outcome rules:

- `BatchEventOutcome.PROCESSED` marks the event as processed; it is never retried again.
- `BatchEventOutcome.RETRY` routes the event through the standard failure lifecycle: it becomes `FAILED` with retry backoff and moves to `DEAD_LETTER` once the retry limit is exhausted.
- `BatchResult.of(mapOf(...))` builds mixed outcomes, while `BatchResult.allProcessed(events)` and `BatchResult.allRetried(events)` cover whole batches.
- The result must contain exactly the ids of the processed batch. An omitted id or an id outside the batch rejects the whole batch, which is then reported as failed and follows the retry lifecycle, so no event can be left stuck in `PROCESSING`.
- When `handleBatch` throws, every event of the batch is retried, exactly as if each had been reported for retry.
- `handleDeadLetter` is invoked with exactly the events whose retry limit is exhausted, together with the failure that caused or justified the retry.

An event type must be registered with either `EventHandler` beans or `BatchEventHandler` beans, never both. Mixing the two styles for the same event type is rejected at startup. Event types handled with regular `EventHandler` beans are unaffected and continue to be processed one event at a time.

### Batch handling without a batch key

`BatchEventHandler` does not require `@BatchKey`. When the event model has no `@BatchKey` member, register the `BatchEventHandler` for the event type exactly as shown above; the starter passes the entire fetched batch to a single `handleBatch` invocation, and the same `BatchResult` rules apply. This is useful when the downstream system accepts any mix of events of that type and the caller only needs one fetch's worth of work per call.

The default fetch path returns up to `transactional.polling.batch-size` eligible events ordered by creation time. The configured size is a maximum, not a target: if fewer rows are eligible, the handler receives a smaller batch, so client code must never assume an exact batch size. To make one fetch carry more events, raise `transactional.polling.batch-size` (the default is `15`; for example `100`). Even with enough eligible events, batches can still be smaller — for instance while rows are still being written.

Every event in the batch belongs to the same event type, the one the handler is registered for. Without `@BatchKey` the batch is not grouped by key, so it may contain events with different key values. Use this shape when a mixed batch of that event type is acceptable; add `@BatchKey` when all events of a single key value must stay together.

### How batches are formed

With a `@BatchKey` member, the default fetch path selects one key group per fetch: the eligible events of a single key value, ordered by creation time and capped by `transactional.polling.batch-size`. The fetched batch boundaries are preserved through the pipeline, so one fetched batch reaches exactly one `handleBatch` invocation. While a fetched batch is being processed, other fetches cannot claim events with the same key; events with different keys remain independently fetchable.

If a custom `FetchBatchStrategy` is registered for the event type, it is used instead of the default fetch path and the `@BatchKey` grouping is not applied by the starter. Such strategies are responsible for their own grouping, locking, and status transitions.

### Limitations

- The `@BatchKey` member must be persisted to a column that exists in the event table and that is written for stored rows. The default fetch path groups by that column; a `null` column value is treated as its own group, and a column that does not exist fails at fetch time.
- There is no active heartbeat. The key claim is derived from rows in `PROCESSING` whose `last_attempt_at` is newer than `transactional.polling.processing-stale-timeout`. The built-in fetch path sets `PROCESSING` and `last_attempt_at` at fetch time — before the batch is handed to `handleBatch` — so the timeout is consumed by the whole fetch-to-completion duration, including the time the fetched batch waits in the internal channel while other batches are being processed. If fetch time + channel queue wait + `handleBatch` time exceeds `transactional.polling.processing-stale-timeout`, the batch may be treated as stale and reclaimed by another fetch, so for a `@BatchKey` group the same key group can be processed concurrently (and the events handled more than once). Account for this when sizing the timeout: it must cover the worst-case queue wait plus handler duration, and handlers should tolerate duplicate or concurrent handling (for example by being idempotent). Custom `FetchBatchStrategy` implementations define their own claim semantics and are responsible for avoiding this themselves.
- A missing `@BatchKey` does not guarantee homogeneous batches. Without the annotation the default fetch path returns up to `transactional.polling.batch-size` eligible events ordered by creation time, and one batch may contain events with different key values. A `BatchEventHandler` registered without `@BatchKey` still receives that whole fetched batch in one `handleBatch` call. Only models with `@BatchKey` get single-key batches from the built-in fetch path.
- Custom fetch strategies bypass the `@BatchKey` fetch path entirely and must implement equivalent grouping and locking themselves.

### Try it in the demo

The R2DBC demo already registers a batch event and handler:

- `transactional-inbox-outbox-demo/src/main/kotlin/.../BatchDemoEvent.kt` — the model with `@BatchKey val batchKey`.
- `transactional-inbox-outbox-demo/src/main/kotlin/.../BatchDemoEventHandler.kt` — the `BatchEventHandler` that logs each batch and returns `BatchResult.allProcessed`.
- `transactional-inbox-outbox-demo/src/main/resources/schema.sql` — the `batch_demo_events` table with its `batch_key` column.
- `transactional-inbox-outbox-demo/src/main/resources/data.sql` — three `PENDING` rows that share `batch_key = 'account-42'`.

The demo sets `spring.sql.init.mode: always` and a `transactional.polling.batch-size` of `5`, so starting the demo seeds those three rows and fetches them as one batch. The handler logs a line such as `Handled batch of 3 event(s) for batchKey=account-42 ...`, showing that all three events arrived in a single `handleBatch` call.

## Processing Flow

```text
Database -> EventPoller -> Event type channel -> EventWorker -> EventHandler(s)
                                              \-> BatchEventWorker -> BatchEventHandler(s)
```

For each registered event type, the starter starts a poller, a dedicated coroutine channel, and worker coroutines for that type. Regular event types dispatch one event per `EventWorker` to `EventHandler` beans; types registered with `BatchEventHandler` beans dispatch a fetched batch per `BatchEventWorker` to `handleBatch`. If an item in `transactional.processing.event-types` matches the event class by fully qualified or simple name, its `concurrency` controls that type's worker count; otherwise the starter falls back to `transactional.processing.concurrency`.

Lifecycle statuses:

```text
PENDING -> PROCESSING -> PROCESSED
                    \-> FAILED -> PROCESSING
                    \-> DEAD_LETTER
```

Failure behavior:

- Handler failures call `markAsFailed`.
- Failed events are retried with exponential backoff using `retry.initial-delay`, `retry.multiplier`, and `retry.max-delay`.
- Retry settings can be overridden per event type using `transactional.processing.event-types[].retry`.
- Once `retry.max-attempts` is reached, the event moves to `DEAD_LETTER`.
- `handleDeadLetter` is called only after the event reaches `DEAD_LETTER`.

## Observability

When a `MeterRegistry` is available, the starter publishes Micrometer meters:

| Meter | Meaning |
| --- | --- |
| `transactional.events.fetched` | Number of events fetched for processing |
| `transactional.events.processed` | Number of successfully processed events |
| `transactional.events.failed` | Number of processing failures |
| `transactional.events.dead_letter` | Number of events moved to `DEAD_LETTER` |
| `transactional.events.processing.duration` | Handler processing duration |

When Spring Boot health contributor support is on the classpath, the starter also contributes a `transactionalInboxOutboxHealthIndicator` bean.

## Notes

- Both starters are database-backed and do not require an external broker.
- Add one of `starter-jdbc` or `starter-r2dbc`; the shared auto-configuration backs off when the required infrastructure beans are absent or when the client supplies `EventRepository`.
- Default polling uses `FOR UPDATE SKIP LOCKED`, so it is intended for databases that support this locking style.
- A handler is required for an event type to be polled because pollers are created from registered handler event types.
- Extend `BaseEvent` for the standard lifecycle columns, or implement `Event` directly when you need a fully custom model.
- Event classes can contain any domain-specific columns in addition to the lifecycle fields required by the starter.

## Contact

Feel free to contact me about anything at fakhri.nasibov@gmail.com.
