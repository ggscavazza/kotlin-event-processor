<div align="center">

# `kotlin-event-processor` — Resilient Fleet Event Processor

**Hexagonal Architecture · Transactional Outbox · RabbitMQ · Idempotent Consumer · DLQ Reprocessing · JSON Logs (MDC) · Prometheus**

[![CI](https://img.shields.io/badge/CI-GitHub%20Actions-2088FF?style=flat-square&logo=githubactions&logoColor=white)](./.github/workflows/ci.yml)
[![Kotlin](https://img.shields.io/badge/Kotlin-2.1.10%20(Spring%20Boot%203.4)-7F52FF?style=flat-square&logo=kotlin&logoColor=white)](https://kotlinlang.org/)
[![English](https://img.shields.io/badge/Docs-English-blue?style=flat-square)](#english)
[![Português](https://img.shields.io/badge/Docs-Português-green?style=flat-square)](#português)

</div>

---

## <a id="english"></a>🇺🇸 English

### Objective
Project 4 of the **Kotlin Portfolio Track (Junior → Senior)** — demonstrating senior distributed systems patterns with **Hexagonal Architecture** (pure Kotlin domain core decoupled from Spring/JDBC/RabbitMQ), **Transactional Outbox Pattern**, **Idempotency** via PostgreSQL unique key, **Dead Letter Queue (DLQ)** inspection & reprocessing, structured JSON logs with **`Correlation ID` (`MDC`)**, and **Prometheus/Micrometer** metrics.

### Architecture
```mermaid
flowchart LR
    API["POST /api/v1/events (CorrelationIdFilter)"] --> TX["PostgreSQL Transaction"]
    TX --> FE["fleet_events"]
    TX --> OB["outbox_events (PENDING)"]
    RELAY["OutboxRelayWorker"] --> OB
    RELAY --> RMQ["RabbitMQ Exchange + DLX/DLQ"]
    API2["GET /api/v1/dlq & POST /reprocess"] --> DLQ["dead_letter_events"]
    PROM["Prometheus (:9090)"] --> MET["/actuator/prometheus"]
```

### Quick Start & Testing
```bash
# Start PostgreSQL + RabbitMQ + API + Prometheus
docker compose up --build
```
- **API:** `http://localhost:8082/api/v1/events`
- **DLQ Inspection:** `http://localhost:8082/api/v1/dlq`
- **RabbitMQ UI:** `http://localhost:15672` (`guest` / `guest`)
- **Prometheus:** `http://localhost:9090`

```bash
# Run ktlint, unit tests, Testcontainers PostgreSQL tests, and build
./gradlew ktlintCheck test build
```

---

## <a id="português"></a>🇵🇹/🇧🇷 Português

### Objetivo
Projeto 4 da **Trilha de Portfólio Kotlin (Júnior → Sênior)** — aplicando padrões sênior de sistemas distribuídos: **Arquitetura Hexagonal**, **Transactional Outbox Pattern**, **RabbitMQ**, **Idempotência** garantida no PostgreSQL, **Dead Letter Queue (DLQ)** com inspeção e reprocessamento, logs estruturados JSON com **`Correlation ID` (`MDC`)** e métricas **Prometheus/Micrometer**.

### Como Subir e Testar
```bash
# Subir PostgreSQL + RabbitMQ + API + Prometheus
docker compose up --build
```
- **API:** `http://localhost:8082/api/v1/events`
- **DLQ:** `http://localhost:8082/api/v1/dlq`
- **RabbitMQ Management:** `http://localhost:15672` (`guest` / `guest`)
- **Prometheus:** `http://localhost:9090`

```bash
# Rodar lint, testes unitários, Testcontainers e build
./gradlew ktlintCheck test build
```
> No Windows PowerShell, use `.\gradlew.bat` no lugar de `./gradlew`.
