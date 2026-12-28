# Distributed Job Queue (Node.js + Kafka + PostgreSQL)

A production-style, observable distributed job queue built with **Node.js (Express + TypeScript)**, **Apache Kafka (KafkaJS)**, **PostgreSQL (Prisma)**, **Prometheus**, and **Grafana**.

## Architecture

```mermaid
flowchart LR
  Client[Client / k6] -->|POST /api/v1/jobs| API[Express API :3000]
  API -->|Single DB Tx: Job + JobEvent + OutboxEvent| PG[(PostgreSQL)]
  Relay[Outbox Relay] -->|Poll PENDING| PG
  Relay -->|Key: tenantId| Main[Kafka: jobs.main\n6 partitions]
  Main -->|eachBatch + Manual Offsets| W1[Worker 1 :9100]
  Main -->|eachBatch + Manual Offsets| W2[Worker 2 :9100]
  W1 -->|Atomic Claim & Updates| PG
  W2 -->|Atomic Claim & Updates| PG
  W1 -.->|Transient Error| Retry[Retry Topics\n5s / 30s / 5m]
  Retry -->|Backoff Elapsed| Main
  W1 -.->|Max Attempts Exceeded| DLQ[Kafka: jobs.dlq]
  Prom[Prometheus :9090] -->|Scrape /metrics| API
  Prom -->|Scrape /metrics| W1
  Prom -->|Scrape /metrics| W2
  Grafana[Grafana :3001] --> Prom