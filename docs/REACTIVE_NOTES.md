# Reactive notes (patterns used in this service)

Rules of the codebase: every I/O method returns `Mono` / `Flux`; business code never calls `.block()` or `.subscribe()`.
The only subscriptions are the lifecycle components that must start a stream: `ReactiveKafkaListener`, `OutboxRelay`,
`ResponseTimeoutWatchdog`, `RfiScheduler`. `SeedLoader` blocks once at start-up (infrastructure, before consumers start).

**Nothing happens until someone subscribes.** A `Mono` is a recipe. `payments.insert(x)` alone does not insert; the Kafka
listener (or a test's `StepVerifier`) triggers it. That is why every handler returns the `Mono` instead of running it.

**`Mono.defer` - build the recipe late.** `IdempotentRunner.once` wraps the whole unit in `defer` so the
processed_events insert and the work are created inside the transaction, and again on every retry.
```java
Mono.defer(() -> processed.markProcessed(consumer, eventId).then(Mono.defer(work)))
    .as(tx::transactional)
```

**`as(tx::transactional)` - one transaction around a pipeline.** Every Mongo call in the pipeline joins the transaction through
the Reactor context. If any step errors, all writes (state, outbox [status + audit events], processed_events) roll back together.

**`flatMap` for "now do another async thing".** Insert the request, then record the receive, then audit, then parse:
```java
payments.insert(created)
    .flatMap(saved -> tracker.recordReceived(...).thenReturn(saved))
    .flatMap(saved -> parseAndRoute(saved, env, inbound, ctx));
```
`map` is only for pure transformations (e.g. `AuditEventView`-style conversions); `thenReturn` keeps a value across a `Mono<Void>` step.

**`then` - sequence steps that return nothing.** `audit.record(...).then(transitions.apply(...))` runs the audit write first, then the state change.

**`onErrorResume(Class, fallback)` - turn a known failure into a normal branch.** A malformed message becomes VALIDATION_FAILED,
not a crashed consumer; a duplicate key becomes "already done".
```java
parsers.parse(inbound).flatMap(c -> startScreening(...)).onErrorResume(ParseFailure.class, f -> rejectInvalid(...))
```

**`switchIfEmpty` / `defaultIfEmpty` - "not found".** `findByRequestId(...).switchIfEmpty(Mono.error(() -> new PoisonEventException(...)))`.

**`retryWhen(Retry.fixedDelay(n, d))` + `filter`.** Consumer: 3 retries x 500 ms for anything except `PoisonEventException`
(which can never succeed). Sender: `Retry.fixedDelay(attempts-1, 500ms)` gives 3 attempts in total, and `doBeforeRetryAsync` writes the `SEND_RETRY` audit without breaking the chain.

**`concatMap` - one at a time, in order.** Used for the outbox (events of one payment must leave in order), for each consumer record, and for the watchdog. `flatMap` would run them in parallel and lose the order.

**`Flux.interval(...).onBackpressureDrop().concatMap(...)` - a safe timer.** If a poll takes longer than the interval, the extra ticks are dropped instead of piling up.

**`Mono.zip` - run independent reads together.** `L3Escalation` loads the screening result, the AI result and the AI event id at the same time.

**Commit after work.** `process(record)` ends with `.then(Mono.defer(() -> record.receiverOffset().commit()))`: the offset moves only after the Mongo transaction succeeded. If the work errors after its retries the stream stops with no commit.
