---
name: add-kafka-event
description: Add or change a Kafka event end-to-end in Mini-Shop using a contract-first workflow (event catalog, common-events record, outbox producer, idempotent consumer, tests). Use when the user wants a new event type, a new field on an event, or a new consumer of an existing event.
---

# Add / change a Kafka event (contract-first)

Read `docs/04-event-catalog.md` and `docs/03-patterns.md` §2–§5 first. Explain the reasoning to the user in Vietnamese.

## 1. Classify the change
| Change | Compatible? | Action |
|---|---|---|
| Add optional field | ✅ | Add field; consumers must tolerate missing value (null-safe) |
| New event type on existing topic | ⚠️ | Deploy/upgrade **consumers first**; consumers must ignore unknown types |
| Rename / remove / retype field | ❌ | Do NOT. Create a new event or bump `version` and support both |
| New topic | ✅ | Define single owner, key, partitions, DLT |

If the change is ❌, stop and propose the compatible alternative to the user.

## 2. Contract (docs first)
- Update `docs/04-event-catalog.md`: topic, key, JSON payload example, producer, consumers, changelog row with today's date.
- Name: `<Aggregate><PastTenseVerb>` (e.g. `PaymentCompleted`).

## 3. common-events module
- Add `record` implementing the topic's sealed interface (e.g. `OrderEvent`).
- Add it to the `permits` clause and to `@JsonSubTypes` with the **logical name** (= record simple name).
- New topic → add constant to `Topics`.
- `./mvnw -pl common-events install`.

## 4. Producer side
- Write the event via `OutboxWriter` **inside the same `@Transactional` use case** that changes the aggregate. Never call `KafkaTemplate` directly from business code.
- Key = aggregate id (orderId for order/inventory flows).
- New topic → `NewTopic` bean + `.DLT` topic with same partition count.

## 5. Consumer side
- Add a `case` in the listener's `switch` over the sealed interface; keep `default ->` logging DEBUG.
- Delegate to an application service method that is `@Transactional` and checks/inserts `processed_events` (idempotency) in the same transaction.
- Invalid state transitions → log WARN and skip (or throw a not-retryable exception if it should go to DLT — decide explicitly).

## 6. Tests
- Unit test for any domain state change.
- Integration test (`@SpringBootTest` + Testcontainers Kafka/Postgres, Awaitility):
  - happy path: event published → consumer effect visible
  - duplicate: same `eventId` sent twice → effect applied once
- `./mvnw verify`

## 7. Done checklist
- [ ] Catalog updated
- [ ] Record + `@JsonSubTypes` + `permits`
- [ ] Producer via outbox, key set
- [ ] Consumer idempotent, unknown types ignored
- [ ] Tests green
- [ ] Deploy order noted (consumer before producer)
