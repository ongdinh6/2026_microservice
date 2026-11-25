---
name: run-local-stack
description: Start, smoke-test, and stop the Mini-Shop local environment (docker compose Kafka/Kafka UI/Postgres + Spring Boot services + end-to-end order test). Use when the user wants to run the app, verify a change end-to-end, or reset local data.
---

# Run the local stack

Windows machine: prefer Git Bash with `./mvnw`; in PowerShell use `.\mvnw.cmd`.

## 1. Infrastructure
```bash
docker compose up -d
docker compose ps        # kafka should be healthy
```
Compose runs on the **WSL2 Ubuntu** Docker engine — wrap commands as described in CLAUDE.md "Local environment" and start the WSL keep-alive first. Testcontainers needs **Docker Desktop** running. If either is down, tell the user — do not try to work around it.

## 2. Build
```bash
./mvnw clean install -DskipTests
```

## 3. Start services (each in background, logs to scratchpad)
Order: inventory-service → order-service → notification-service → api-gateway.
```bash
./mvnw -pl inventory-service spring-boot:run
```
Wait for each `GET http://localhost:<port>/actuator/health` → `UP` before the next.

## 4. Smoke test (through gateway :8080)
```bash
curl -s http://localhost:8080/api/products                       # pick a productId
curl -s -X POST http://localhost:8080/api/orders -H "Content-Type: application/json" \
  -d '{"customerId":"11111111-1111-1111-1111-111111111111","productId":"<id>","quantity":1}'
curl -s http://localhost:8080/api/orders/<orderId>               # expect PENDING → CONFIRMED
```
Also test the failure path with a huge `quantity` → expect CANCELLED.
Confirm in Kafka UI http://localhost:8090 (topics `order.events`, `inventory.events`) and notification-service logs.

## 5. Stop / reset
```bash
docker compose down        # keep data
docker compose down -v     # wipe data (re-runs infra/postgres/init.sql)
```
Stop background Spring Boot processes you started.

Report: which steps passed, the final order statuses, and anything abnormal (lag, DLT messages, errors in logs).
