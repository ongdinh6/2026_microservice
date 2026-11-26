# CLAUDE.md — Mini-Shop (Microservices + Kafka learning project)

## Project context
- Learning project, built from scratch: an event-driven order system using **Java 21 + Spring Boot + Apache Kafka**.
- The user is **learning** microservices and Kafka. **Respond in Vietnamese** (keep English technical terms). Explain *why*, not only *what*. Teach through the project's real code.
- Current progress lives in [docs/00-roadmap.md](docs/00-roadmap.md). **Check it before starting work**, stay inside the current phase, and tick `[x]` when a task is done.
- Platform: Windows 10. Shells: Git Bash (`./mvnw`) and PowerShell (`.\mvnw.cmd`).

## Local environment (Docker runs inside WSL2 — read before any docker command)
- **Two Docker engines on this machine:**
  - **WSL2 Ubuntu Docker (28.x)** runs the compose stack (Kafka/Kafka UI/Postgres). Ports are forwarded by `wslrelay`, so apps on Windows use `localhost:9092`, `localhost:8090`, `localhost:5433`.
  - **Docker Desktop (29.x, Windows)** is what **Testcontainers** uses (auto-detected via named pipe; `~/.testcontainers.properties` was written by Testcontainers itself). Docker Desktop must be running for integration tests.
  - `docker` is not on the Git Bash PATH; never start the compose stack on Docker Desktop too (port clash).
- From Git Bash, run docker like: `MSYS_NO_PATHCONV=1 wsl -e sh -c 'cd /mnt/d/Git-Workspace/2026_microservice && docker compose ps'` (without `MSYS_NO_PATHCONV=1`, `/mnt/d/...` gets mangled → `WSL/ERROR_PATH_NOT_FOUND`). All `docker ...` lines in docs/skills must be wrapped this way.
- **WSL shuts its VM down when no process is attached → all containers stop (exit 143).** Before relying on containers in a session, start a background keep-alive: `MSYS_NO_PATHCONV=1 wsl -e sh -c 'exec sleep 7200'` (run_in_background). Compose services use `restart: unless-stopped`.
- Kafka 4.3 CLI: use `--reader-property` (producer) / `--formatter-property` (consumer); `--property` is deprecated.
- **Postgres host port is 5433**, not 5432: a native Windows PostgreSQL service (`postgres.exe`) owns 5432. Inside the docker network it is still `postgres:5432`.
- **`JAVA_HOME` points to JDK 20** on this machine while `java` on PATH is 21 → Maven fails with `release version 21 not supported`. Until the user fixes it, prefix builds: `JAVA_HOME="/c/Program Files/Eclipse Adoptium/jdk-21.0.9.10-hotspot" ./mvnw ...`.
- DB users: `order_svc`/`inventory_svc`/`notification_svc` (password = username), each can CONNECT only to its own DB.

## Architecture (summary — details in docs/01-architecture.md)
| Module | Port | Role | DB | Produces | Consumes |
|---|---|---|---|---|---|
| `api-gateway` | 8080 | Spring Cloud Gateway, routing only | — | — | — |
| `order-service` | 8081 | Order lifecycle (PENDING→CONFIRMED/CANCELLED) | orderdb | `order.events` | `inventory.events` |
| `inventory-service` | 8082 | Products & stock reservation | inventorydb | `inventory.events` | `order.events` |
| `notification-service` | 8083 | Notifications (logged) | notificationdb | — | `order.events` |
| `common-events` | — | Event contracts only (records + sealed interfaces, `Topics`) | — | — | — |

Infra (docker compose): Kafka 4.x KRaft `localhost:9092` (in docker: `kafka:19092`), Kafka UI `localhost:8090`, Postgres 17 `localhost:5433` (in docker: `postgres:5432`).
Base package: `com.minishop.<service>`. Layers: `api → application → domain ← messaging`.

## Commands
```bash
docker compose up -d                              # infra
./mvnw clean install -DskipTests                  # build all (common-events first)
./mvnw -pl order-service spring-boot:run          # run one service
./mvnw verify                                     # all tests (needs Docker: Testcontainers)
./mvnw -pl inventory-service -am test             # test one module
docker compose down -v                            # reset all data
```

## Non-negotiable rules (see docs/07-key-notes.md)
1. **Every consumer is idempotent**: check + business change + insert `processed_events` in ONE `@Transactional` application-service method.
2. **No dual-write**: business code never calls `KafkaTemplate` directly; write events through the **outbox** in the same transaction (from Phase 3 on).
3. **Kafka key = aggregate id** (`orderId`), including on `inventory.events`.
4. **Database per service**: never read/write another service's DB; no synchronous REST between services in the business flow.
5. **Events**: past tense (`OrderCreated`), immutable, **additive-only** changes. Logical type name via `@JsonTypeInfo`. Kafka values are JSON **strings** encoded/decoded with `common-events` `EventJson` (ADR-0005) — no Spring Kafka JSON serializer/type headers. Always write envelopes with the full generic type (type erasure drops `"type"`).
6. **Error handling**: `DefaultErrorHandler` (exponential backoff 0.5s×2, 3 retries) + `DeadLetterPublishingRecoverer` with explicit resolver → `<topic>.DLT` same partition. Permanent errors (`EventJson.EventDecodingException`, `IllegalArgumentException`, `NullPointerException`) are not-retryable. Optimistic-lock failures stay retryable. Producer `max.block.ms=5000`.
7. Listeners are thin; unknown event types → log DEBUG and return; invalid state transitions → log WARN and skip.
8. Schema via **Flyway**, `ddl-auto=validate`. IDs are `UUID`. Async create endpoints return **202 + PENDING**.
9. Topics declared explicitly (`NewTopic`, 3 partitions, DLT same count); broker auto-create is off. Listener `concurrency ≤ partitions`.
10. Changing an event or topic → update [docs/04-event-catalog.md](docs/04-event-catalog.md) in the **same change**.

## Versions — be careful
- Pinned: **Spring Boot 4.2.0** (root `pom.xml` parent), **Spring Cloud 2026.0.0**, Maven 3.10.1 (wrapper), Kafka `apache/kafka:4.3.2`, `kafbat/kafka-ui:v1.5.1`, `postgres:17-alpine`. Modules never override the Boot version.
- Boot 4 = Jackson 3 + Spring Kafka 4 (`JacksonJsonSerializer`/`JacksonJsonDeserializer`). Verify class/property names against the docs for these versions before writing serializer/gateway config — don't copy Boot 3 tutorials blindly.
- Spring Cloud Gateway: property prefix `spring.cloud.gateway.server.webflux.*` (verify for 2026.0).

## Current state (update when a phase ends)
- Done: Phase 0–5. **One branch per phase, stacked** (user wants to diff phases): `master` = `feature/p0-p2-foundation` (Phase 0–2) → `feature/p3-reliability` → `feature/p4-notification-gateway` → `feature/p5-observability`. Start Phase N from the Phase N-1 branch as `feature/p<N>-<desc>`; never merge into master unless the user asks. Modules: `common-events`, `order-service` (8081), `inventory-service` (8082), `notification-service` (8083), `api-gateway` (8080).
- Observability (Phase 5, ADR-0006): `observability/Correlation` + `CorrelationIdFilter` copied per servlet service; gateway `CorrelationIdGlobalFilter` generates/validates `X-Correlation-Id`. Publishers MUST use `EventEnvelope.of(id, payload, Correlation.current())`; listeners MUST wrap handling in `Correlation.bind(envelope.correlationId())`. Tracing: `spring-boot-starter-zipkin` (Brave), `management.tracing.export.zipkin.endpoint` (Boot 4 name), `ObservationPredicate` drops `@Scheduled` spans. Zipkin UI :9411 (compose).
- Gateway routes are pure YAML (`spring.cloud.gateway.server.webflux.routes`, verified in gateway 5.1.0 jar); backend URLs via `services.{order,inventory,notification}.url`.
- Phase 3 building blocks (copy per service, intentionally not a shared lib): `messaging/outbox/` (OutboxWriter MANDATORY tx, OutboxRelay @Scheduled + SKIP LOCKED), `application/idempotency/ProcessedEvents` (INSERT ON CONFLICT DO NOTHING), `messaging/KafkaConfig` (topics + DLT + DefaultErrorHandler), `Product.@Version`. Use cases call ports (`OrderEventPublisher`/`InventoryEventPublisher`), never Kafka.
- `app.chaos.fail-after-publish` is kept on purpose for Labs 02/03 (before/after comparison) — never enable outside labs.
- Phase 3–5 integration tests (23) were written but NOT yet run (Docker Desktop closed every session) — when Docker Desktop is up: run `./mvnw verify` on the latest phase branch and fix anything red (fix on the phase branch where the bug was introduced if practical).
- Seed products (inventorydb, Flyway V2): `aaaaaaaa-0000-0000-0000-000000000001` Keyboard 10, `...0002` Mouse 3, `...0003` Monitor 0.
- Integration tests (Testcontainers) need **Docker Desktop running**; when it is closed they are SKIPPED (not failed) — always report skipped counts honestly.

## Testing
- Boot 4.2 test annotations moved: `org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest`/`AutoConfigureMockMvc`, `org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest`, `org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase`. Testcontainers 2.x: `org.testcontainers.postgresql.PostgreSQLContainer` (non-generic).
- Use `MockMvcTester` and **always call `.exchange()` once** before asserting — otherwise every `assertThat(request)` re-sends the request.
- Testcontainers-based classes carry `@Testcontainers(disabledWithoutDocker = true)` so they skip (not fail) without Docker.
- Unit: domain state machine. Slice: `@WebMvcTest`. Integration: `@SpringBootTest` + Testcontainers (`@ServiceConnection` Kafka & Postgres).
- Async assertions use **Awaitility**, never `Thread.sleep`.
- Every new consumer gets a duplicate-delivery test (same `eventId` twice → effect once).

## Project skills (.claude/skills)
- `/add-microservice` — scaffold a new service following conventions
- `/add-kafka-event` — contract-first workflow for a new or changed event
- `/kafka-troubleshoot` — diagnose stuck orders, lag, DLT, connection issues
- `/run-local-stack` — start infra + services and smoke-test end to end
- `/explain-concept` — teaching-mode explanation tied to project code

## Docs map
| Need | File |
|---|---|
| What to do next | [docs/00-roadmap.md](docs/00-roadmap.md) |
| Architecture & flows | [docs/01-architecture.md](docs/01-architecture.md) |
| Kafka basics, configs, CLI | [docs/02-kafka-fundamentals.md](docs/02-kafka-fundamentals.md) |
| Patterns with code (Saga, Outbox, Idempotency, DLT, Envelope, Locking) | [docs/03-patterns.md](docs/03-patterns.md) |
| Topics & event contracts | [docs/04-event-catalog.md](docs/04-event-catalog.md) |
| Coding conventions | [docs/05-conventions.md](docs/05-conventions.md) |
| Daily workflows, docker-compose, debugging | [docs/06-workflows.md](docs/06-workflows.md) |
| ⭐ Key notes & pitfalls | [docs/07-key-notes.md](docs/07-key-notes.md) |
| Architecture decisions | [docs/adr/](docs/adr/) |
| Hands-on labs (CLI experiments, verified commands) | [docs/labs/](docs/labs/) |

## Working style for Claude
- Before coding, state which phase/task it is and which pattern applies.
- When reviewing or writing Kafka/DB code, ask out loud: *"what happens if the process crashes right after this line?"*
- Prefer the simplest thing that satisfies the current phase; don't introduce tools listed under "deliberately not used" in docs/01-architecture.md §7 without a new ADR.
- Commits: Conventional Commits (`feat(order): ...`), branch `feature/p<phase>-<desc>`. Commit only when asked.
