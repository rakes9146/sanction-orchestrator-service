# sanction-orchestrator-service

The pass-through and decision maker of the sanctions-screening POC (synthetic data only). Java 21, Spring Boot 4.1.1
(WebFlux), reactive MongoDB, Reactor Kafka. Spec: `service-skills/sanction-orchestrator-service/SKILL.md`.

It owns a payment from `payments.inbound.v1` until the final `payment.status.v1`: parses NEFT / RTGS / MT103 / pacs.008,
creates the one `request_id`, drives the screening, AI and review services **only over Kafka**, decides the routing,
keeps the payment state, retries sends, and tracks every message.

## Flow
```
payments.inbound.v1 -> [parse, request_id, audit] -> screening.request.v1
screening.result.v1 -> AG-01 (no hit) RELEASED | AG-03 (incomplete) L3 | AG-02 (hit) PA-01/03/04/05 -> ai.review.request.v1
ai.review.result.v1 -> routing rules -> RELEASED | review.requested.v1 (REVIEW_PENDING_L3)
review.decision.command.v1 -> validate -> RELEASED / REJECTED / BLOCKED / RFI_PENDING -> review.status.v1
every state change -> payment.status.v1 ;  every step -> audit.events.v1
```

| Kind | Topics |
|---|---|
| Consumes (group) | `payments.inbound.v1` (`orch-inbound`), `screening.result.v1` (`orch-screening-result`), `ai.review.result.v1` (`orch-ai-result`), `review.decision.command.v1` (`orch-review-decision`) |
| Produces | `screening.request.v1`, `ai.review.request.v1`, `review.requested.v1`, `review.status.v1`, `payment.status.v1`, `audit.events.v1`, `orchestrator.dlq.v1` |
| Collections (`orchestrator_db`) | `payment_requests`, `screening_results`, `ai_results`, `review_links`, `message_tracking`, `processed_events`, `outbox`, `format_configs`, `customer_master`, `good_guys` |

## Run
```
docker compose -f ../service-skills/_shared/docker-compose.infra.yml -f docker/docker-compose.yml up --build
./gradlew bootRun          # on the host, against the infra above
./gradlew test             # 38 unit tests, no Docker needed
./gradlew integrationTest  # end-to-end with real Kafka + MongoDB (Testcontainers; the test plays screening / AI / review)
```

| Env var | Default | Meaning |
|---|---|---|
| `KAFKA_BOOTSTRAP` | `localhost:9092` | Kafka |
| `MONGO_URI` | `mongodb://localhost:27017/orchestrator_db?replicaSet=rs0&directConnection=true` | needs the replica set (transactions) |
| `SCREENING_TIMEOUT_MS` / `AI_TIMEOUT_MS` | `2000` / `45000` | response timeouts (watchdog) |
| `AI_ENABLED` | `true` | `false` = kill switch, floor G-08, straight to L3 |
| `AI_L2_MAY_CLEAR_FLOOR_L2` | `false` | routing rule 5 switch |
| `STATUS_PUBLISH_MODE` | `ALL_TRANSITIONS` | or `FINAL_ONLY` |
| `RFI_DAYS` / `L3_DUE_HOURS` | `5` / `24` | RFI window (business days), L3 `due_at` |
| `CONSUMER_CONCURRENCY` | `3` | consumers per topic (= partitions) |
| `SERVER_PORT` | `8081` | HTTP port |

Read-only ops endpoints (no auth in the POC; keep them off the public network): `GET /ops/requests/{requestId}`,
`GET /ops/tracking/summary`, `GET /ops/tracking/{requestId}`, `GET /actuator/health`.

## How the rules are implemented
- **State**: `PaymentState` holds the allowed transitions; `PaymentTransitions.apply` is the only code that changes state. In one Mongo transaction it does a
  version-guarded update (`findOneAndUpdate` on `{_id, payment_version}`), a `STATE_TRANSITION` audit event and a `payment.status.v1` outbox row. An illegal transition changes nothing and is audited as `ILLEGAL_TRANSITION`.
- **Exactly-once effect**: each consumer inserts `{consumer, event_id}` into `processed_events` in the same transaction as its work (`IdempotentRunner`). A duplicate key means "already done" and the offset is still committed. `{source_system, txn_ref}` is unique too, so a re-sent payment with a new event id is skipped.
- **Outbox**: nothing is sent from inside business code. Events are written to `outbox` in the same transaction as the state change; `OutboxRelay` publishes `PENDING` rows oldest first.
- **Retry**: 3 send attempts in total, fixed 500 ms, same `event_id`, header `x-attempt` 1..3. After the last failure: outbox + tracking row `FAILED`, audit `SEND_FAILED`, and a screening / AI request that never left sets the payment to `PROCESSING_ERROR`.
- **Tracking & timeouts**: `message_tracking` row per send (`SENT` -> `ACKED` -> `RESPONSE_RECEIVED`, or `FAILED` / `TIMED_OUT`) and per receive. `ResponseTimeoutWatchdog` (every second) re-sends an unanswered request once with the same `event_id`, then times it out: screening -> AG-03 (`SCREENING_INCOMPLETE` -> L3, floor G-07, never cleared), AI -> routing rule 2 (floor G-07).
- **Routing** (`RoutingDecider`, a pure function): floors = union of screening / PA-03 / AI floors; AI failure -> L3; AI clear with no floors -> release (+ a QA case so a human validates the clear: for every AI clear by default, `TRACK_ALL_AI_CLEARS=false` limits it to the AI service's sample; the case carries `ai_level` L1 or L2); AI `L3` or any L3 floor -> L3; floor-L2-only -> L3 unless the switch is on and the AI gate passed. The AI can never reject or block.
- **Parsers**: `NeftParser`, `RtgsParser`, `Mt103Parser`, `Pacs008Parser` (StAX, DTD and external entities off). A format is usable only if it has an enabled `format_configs` row and a parser bean.
- **Answer key**: `expected`, `scenario`, `scenario_id`, `category`, `test_case` on an inbound payload are stripped before storing, logged at WARN and audited `ANSWER_KEY_FIELD_IGNORED`.

## Open decisions (service skill section 14 + what I had to decide)
1. Good-guy records and the customer master are seeded in this DB (`resources/seed/*.json`, customer master built from the mock's `parties.json`). The real owner is a bank system.
2. `status.publish-mode` default publishes every transition; the request said "one event when all responses are in".
3. `ai-l2-may-clear-floor-l2` default `false` (policy SCP-8.1 / 8.2 unresolved).
4. INJ-01..07 regex text (`injection-patterns.yml`) and the FRD 6.1 corroboration table need the BA's final versions. Floor map is `floor-rules.yml` (proposed).
5. RFI window (5 business days, weekends only, no bank holidays) and L3 `due_at` (24 h) are placeholders.
6. **Contract gaps I worked around:**
   - There is no topic for an RFI *reply*, so the only way out of `RFI_PENDING` is the timeout (`RfiScheduler`). The case is re-announced on `review.requested.v1` with the same `case_id` and reason `RFI_EXPIRED`.
   - `PROCESSING_ERROR` has no recovery endpoint (the service has no write API); the manual-recovery transition exists in `PaymentState` only.
   - `LATE_RESPONSE_IGNORED` is an extra audit action (a result arriving after a timeout is ignored, not applied).
   - The **payment mock** still validates `payment.status.v1` against the old schema (states `BASE_SCREENING`, `AI_SCREENING`, `REVIEW_PENDING_L2`, no `AI_REVIEW`, no `ai_level` field). The orchestrator sends the new states and `ai_level`; the mock must be updated (README of the skill pack already asks for this).
   - `routing.yml` from the layout is not a separate file: the routing switches live in `application.yml` (skill section 11). Floors stay in `floor-rules.yml`.
   - A 12-digit number in free text is always removed by PA-04 (Aadhaar-like), including a real 12-digit account number written in the text.
7. Not done: MDC-based JSON log fields (the ids are in the message text, `requestId=... paymentId=...`), consumer-lag gauge, auth on `/ops`.

## How to trace one payment
`requestId` appears in every log line of this service and in every audit event: search the logs for it, or `GET /ops/requests/{requestId}` (state, stage results, history) and `GET /ops/tracking/{requestId}` (every message sent / received for it).
