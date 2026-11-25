---
name: kafka-troubleshoot
description: Diagnose Kafka problems in Mini-Shop - orders stuck in PENDING, consumers not receiving messages, consumer lag, rebalancing loops, messages in DLT, deserialization errors, connection errors to localhost:9092/kafka:19092. Use when the user reports something "not working" with events or Kafka.
---

# Kafka troubleshooting

Work from the producer side to the consumer side. Run commands, show the user the output, and explain what each result means (in Vietnamese). Use `docker exec kafka /opt/kafka/bin/<tool>.sh --bootstrap-server localhost:9092 ...` (add `winpty` in Git Bash if `-it` is needed).

## 0. Is the infrastructure up?
```bash
docker compose ps
docker logs kafka --tail 50
```

## 1. Did the producer write to the outbox? (order/inventory services)
```bash
docker exec postgres psql -U postgres -d orderdb -c \
 "SELECT id, event_type, status, attempts, created_at FROM outbox_events ORDER BY created_at DESC LIMIT 10;"
```
- Rows stay `NEW` with attempts growing → publisher cannot reach Kafka (check `bootstrap-servers`, service logs).
- No rows → the use case did not write the outbox (bug in application layer).

## 2. Is the message in the topic?
```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic order.events
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic order.events --from-beginning --max-messages 20 \
  --formatter-property print.key=true --formatter-property print.partition=true --formatter-property print.headers=true
```
Check: key is set (= orderId), headers `eventId`/`eventType` present, JSON `type` field correct.

## 3. Is the consumer group consuming?
```bash
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group inventory-service
```
- Group missing → service not started / wrong `group-id` / failed to connect.
- `LAG` growing, consumer assigned → listener is failing or slow → check service logs for retries.
- No active members → service down or stuck in rebalance (`max.poll.interval.ms` exceeded).

## 4. Did it end up in the DLT?
```bash
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic order.events.DLT --from-beginning --formatter-property print.headers=true --max-messages 10
```
Headers `kafka_dlt-exception-fqcn` and `kafka_dlt-exception-message` explain why.

## 5. Common root causes
| Symptom | Likely cause | Fix |
|---|---|---|
| `UnknownHostException: kafka` | App on host using docker profile | Use `localhost:9092` locally |
| Connects then hangs/timeouts | Wrong advertised listeners | Check `KAFKA_ADVERTISED_LISTENERS` |
| Infinite error loop for one message | No `ErrorHandlingDeserializer` | Wrap value deserializer |
| `No type information in header` / class not found | Type headers mismatch | `use.type.headers=false` + `@JsonTypeInfo` + default type |
| Effect applied twice | Idempotency not in same transaction | Move `processed_events` insert into the `@Transactional` use case |
| Stock negative / oversell | Missing `@Version` | Add optimistic locking, keep it retryable |
| Group never receives old messages | `auto-offset-reset=latest` on new group | Use `earliest` |

## 6. Replay (after fixing a bug)
Stop the consumer service, then:
```bash
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group inventory-service --topic order.events --reset-offsets --to-earliest --execute
```
Safe only because consumers are idempotent — remind the user of this.

Finish with: root cause, fix applied, and which key note in `docs/07-key-notes.md` it relates to.
