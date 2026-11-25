---
name: add-microservice
description: Scaffold a new Spring Boot microservice module in the Mini-Shop project (Maven module, package layout, Kafka/Postgres config, Flyway, gateway route, docs). Use when the user asks to create/add a new service such as payment-service or shipping-service.
---

# Add a new microservice

Follow project conventions in `docs/05-conventions.md` and architecture rules in `docs/01-architecture.md`. Explain each step to the user in Vietnamese (they are learning).

## Inputs to confirm
- Service name (kebab-case, suffix `-service`), e.g. `payment-service`
- Port: next free one after the existing services (8081 order, 8082 inventory, 8083 notification → 8084...)
- Which topics it **produces** (it becomes the single owner) and **consumes**
- Does it need a database? (default: yes, its own `<name>db`)

## Steps
1. **Maven module**
   - Create `<service>/pom.xml` with parent = root POM; dependencies: `spring-boot-starter-web`, `spring-boot-starter-actuator`, `spring-boot-starter-validation`, `spring-kafka`, and if DB: `spring-boot-starter-data-jpa`, `postgresql`, `flyway-core` + `flyway-database-postgresql`; module `common-events`.
   - Test deps: `spring-boot-starter-test`, `spring-kafka-test`, `spring-boot-testcontainers`, Testcontainers `kafka` + `postgresql`, `awaitility`.
   - Add `<module>` to root `pom.xml`.
2. **Package layout** `com.minishop.<short>`: `api/`, `application/`, `domain/`, `messaging/` (+ `outbox/` if it produces), `config/`.
3. **application.yml** (local defaults) + **application-docker.yml** (`kafka:19092`, `postgres:5432`):
   - `server.port`, `spring.application.name`
   - `spring.kafka.consumer.group-id` = service name, `auto-offset-reset: earliest`, `enable-auto-commit: false`
   - `ErrorHandlingDeserializer` wrapping the JSON deserializer, `spring.json.use.type.headers: false`
   - producer `acks: all`, `spring.json.add.type.headers: false`
   - `spring.jpa.hibernate.ddl-auto: validate`, `spring.jpa.open-in-view: false`
4. **Database**: add `CREATE DATABASE <name>db;` to `infra/postgres/init.sql` (remind user: needs `docker compose down -v` to re-run). Flyway `V1__init.sql` incl. `processed_events` (and `outbox_events` if producing).
5. **Kafka config**: `NewTopic` beans for owned topics (3 partitions) + their `.DLT` topics; `DefaultErrorHandler` with `DeadLetterPublishingRecoverer` and exponential backoff (copy from an existing service — keep identical).
6. **Gateway**: add route in `api-gateway` if the service exposes HTTP.
7. **Docker**: add `Dockerfile` and a compose service entry under profile `app` if Phase 6 is reached.
8. **Docs** (same change):
   - `docs/01-architecture.md`: service table, diagram, ports
   - `docs/04-event-catalog.md`: topics/consumers
   - `docs/00-roadmap.md`: tick or add task
   - `CLAUDE.md` service/port table
9. **Verify**: `./mvnw -pl <service> -am verify`, start the service, check `GET /actuator/health` and the consumer group in Kafka UI (http://localhost:8090).

## Guardrails
- Never let the new service read another service's database.
- Never put business entities/DTOs in `common-events` — only event contracts.
- Prefer copying the config of an existing service over inventing new styles.
