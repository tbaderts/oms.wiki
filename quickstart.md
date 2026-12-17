# OMS Quickstart

The **OMS** is a Java 25 / Spring Boot 4 order management system built on event sourcing, CQRS and
a transactional outbox to Kafka. Clients create orders over REST. A simulated exchange acknowledges
and fills them over Kafka. Live blotters in a React UI show the result as it happens.

## Modules

| Module | What it is | Port |
|---|---|---|
| `oms-contracts` | OpenAPI specs and Avro schemas, and the models generated from them. The only home of contracts | — |
| `oms-core` | Command and query service: event log, outbox, end of day, archiving | 8090 |
| `oms-query` (compose service) | The same oms-core jar in profile `query`: read-only query API on the archive replica | 8093 |
| `oms-streaming-service` | Live blotter streams over RSocket/WebSocket | 8092 / 7000 |
| `oms-exchange-simulator` | Simulated FIX-style venue over Kafka | 8094 |
| `oms-price-service` | Market data: Alpha Vantage within a budget, end-of-day fallback | 8098 |
| `oms-ui` | React admin SPA and its thin Spring Boot shell | 8080 |
| `mission-control` | Load runs with end-to-end latency figures | 8097 |
| `oms-knowledge-base` | Requirements, domain, ADRs, patterns (OKF bundle) | — |
| `specs` | Spec tickets, policies and the gate CLI | — |
| `tools` | KB checker, retrieval evals, REST templates, Stooq converter, `rsc` | — |

The knowledge server that serves `oms-knowledge-base` and this wiki to AI assistants, and the
developer cockpit, live in separate repositories (`knowledge-server`, `developer-cockpit`). The
hand-maintained context and container diagrams are in
`oms-knowledge-base/architecture/context/c4-model.md`.

## Build, run, test

```bash
./gradlew buildAll           # every module (composite build); testAll / cleanAll / bootJarAll also exist
docker compose up -d         # whole stack + oms-query, Kafka, Postgres (+ replica), LGTM observability
#   UI http://localhost:8080 · Swagger http://localhost:8090/swagger-ui.html · Grafana http://localhost:3000

cd oms-core && ./gradlew bootRun      # host-native; KAFKA_ENABLED=false by default
cd oms-core && ./gradlew check        # tests (Testcontainers: needs Docker)
```

Most service images copy a prebuilt jar, so build before `docker compose up --build`. The details
are in [Local Stack and Configuration](https://github.com/tbaderts/oms/wiki/operations-local-stack-and-configuration).

## How an order flows

1. `POST /api/command/execute` with an `OrderCreateCmd`.
2. oms-core validates the order and persists it as **UNACK**. It appends `order_events` v1 and stages
   an outbox row, all in one transaction.
3. The outbox relay publishes an `OrderMessage` to `oms_orders`.
4. The exchange simulator answers on `commands` with `OrderAcceptCmd` (state LIVE) and one or more
   `ExecutionCreateCmd` fills (cumQty, avgPx, then FILLED).
5. The streaming service pushes each change to the UI. At end of day, finished orders are closed.
   After 30 days they are archived to the replica.

A desk-worked order is a **client order** (leg `CLI`) that never goes to the venue; the desk places
**market orders** from it with `OrderPlaceCmd`, and their fills ripple up to it. See
[Order Trees](https://github.com/tbaderts/oms/wiki/oms-core-order-trees).

The full picture is in [System Overview](https://github.com/tbaderts/oms/wiki/architecture-system-overview).

## Where to go for…

| Task | Read |
|---|---|
| Understand the architecture and services | [System Overview](https://github.com/tbaderts/oms/wiki/architecture-system-overview) |
| Find your way around oms-core's packages, or the query profile | [oms-core Components](https://github.com/tbaderts/oms/wiki/oms-core-components) |
| Change an API, Avro schema or generated model | [Build and Shared Contracts](https://github.com/tbaderts/oms/wiki/architecture-build-and-contracts) |
| Add or change a command, or debug a 400/409/501 | [Command Intake and Dispatch](https://github.com/tbaderts/oms/wiki/oms-core-command-processing) |
| Change order or fill behaviour, states, cancel/replace, busts and corrections, end of day | [Order Lifecycle and Execution Processing](https://github.com/tbaderts/oms/wiki/oms-core-order-and-execution-flows) |
| Client and market orders, placement, ripple and fan-out, the root lock | [Order Trees](https://github.com/tbaderts/oms/wiki/oms-core-order-trees) |
| Write a pipeline task or change a state machine | [Task Pipelines and State Machines](https://github.com/tbaderts/oms/wiki/oms-core-task-pipelines-and-state-machines) |
| Event log, versions, `expectedVersion`, replay, reconciliation | [Event Log, Versioning and Replay](https://github.com/tbaderts/oms/wiki/oms-core-event-log-and-versioning) |
| Kafka publishing, ordering, stuck outbox rows | [Transactional Outbox and Kafka Publishing](https://github.com/tbaderts/oms/wiki/oms-core-outbox-and-kafka-publishing) |
| Search filters, one order or a tree, the query service, metamodel, projections | [Query API, Metamodel and Projections](https://github.com/tbaderts/oms/wiki/oms-core-query-api-and-projections) |
| Schema migrations, partitions, replica, replication lag, retention, leadership | [Persistence, Partitioning and Archiving](https://github.com/tbaderts/oms/wiki/oms-core-persistence-and-archiving) |
| Which topic carries what, retries, dead-letter topics, the admin API | [Kafka Error Policy and Dead Letters](https://github.com/tbaderts/oms/wiki/integrations-kafka-error-policy-and-dead-letters) |
| The simulated venue's rules | [Exchange Simulator](https://github.com/tbaderts/oms/wiki/services-exchange-simulator) |
| Live blotter streaming | [Streaming Service](https://github.com/tbaderts/oms/wiki/services-streaming-service) |
| Quotes, instruments, Alpha Vantage budget | [Price Service](https://github.com/tbaderts/oms/wiki/services-price-service) |
| The React UI, order entry, operator views | [OMS UI](https://github.com/tbaderts/oms/wiki/services-oms-ui) |
| Ports, env vars, feature flags | [Local Stack and Configuration](https://github.com/tbaderts/oms/wiki/operations-local-stack-and-configuration) |
| Metrics, logs, traces (pipeline and task spans), dashboards | [Observability](https://github.com/tbaderts/oms/wiki/operations-observability) |
| Which tests exist and how to run them | [Testing Strategy](https://github.com/tbaderts/oms/wiki/testing-testing-strategy) |
| Load runs, the developer cockpit, the knowledge server and other tooling | [Mission Control and Developer Tools](https://github.com/tbaderts/oms/wiki/tools-mission-control-and-dev-tools) |
| How changes are made (spec tickets, policies, knowledge base) | [Spec-Driven Development Workflow](https://github.com/tbaderts/oms/wiki/workflows-spec-driven-development) |

## Conventions worth knowing

- **Contracts first.** Edit `oms-contracts`, rebuild, and never hand-write generated models.
- **Jackson 3** (`tools.jackson.databind`) in services. Lombok and MapStruct throughout.
- **Every order change appends an event.** The event log's unique `(order_id, version)` key is the
  optimistic lock.
- **Never publish to Kafka directly.** Stage through `OrderEventAppender`.
- **Lock the tree's root first.** Any change to an order goes through `TreeLock`, so writes to one
  order tree are serialised.
- **Schema changes are new Liquibase changesets.** Hibernate only validates the schema.
- **Git.** Work happens on `main` with Conventional Commits naming the spec ticket.
- **Code comments cite `SPEC-NNNN`.** Look in `specs/changes` or `specs/archive` for the reasoning.
