# System Overview

The OMS is a set of Spring Boot services around one write-side service, **oms-core**. oms-core owns
all order and execution state in PostgreSQL. The other services reach that state through oms-core's
REST APIs or the Kafka topics it publishes. They never touch its database.

**System context and containers** are drawn by hand in the knowledge base's
[C4 Model](https://github.com/tbaderts/oms/blob/main/oms-knowledge-base/architecture/context/c4-model.md) and are not repeated here. This
page and the rest of the wiki cover the levels below: how the containers cooperate on an order, and
what happens inside them. The component view of oms-core is in
[oms-core Components](https://github.com/tbaderts/oms/wiki/oms-core-components).

## Services

| Service | Port(s) | Role |
|---|---|---|
| **oms-core** | 8090 | Command API, query API, event log, outbox relay to Kafka, end-of-day jobs, archiving |
| **oms-query** | 8093 | The same oms-core image in profile `query`: the read-only query API on the archive replica (SPEC-0021) |
| **oms-streaming-service** | 8092 HTTP, 7000 RSocket/WebSocket | Live blotter streams: a snapshot from oms-core's query API, then Kafka updates |
| **oms-exchange-simulator** | 8094 | Simulated venue: consumes market orders, answers with accept/fill/reject/cancel/replace commands |
| **oms-price-service** | 8098 | Only caller of the market data provider (Alpha Vantage); quotes, instruments, end-of-day closes |
| **oms-ui** | 8080 | Serves the React admin SPA, its runtime config, and a market-data proxy to the price service |

Infrastructure from the root `docker-compose.yml` on network `app-net`:

- **Kafka**: Confluent `cp-kafka` broker on 9092, Schema Registry on 8081, Control Center on 9021.
- **Databases**: PostgreSQL primary on 5432 and the `postgres-replica` archive replica on 5433, with
  pgAdmin alongside. `oms-query` reads the replica.
- **Observability**: the LGTM stack. Alloy takes OTLP on 4317/4318, and Grafana runs on 3000 with
  Loki, Mimir and Tempo behind it. A Grafana MCP server listens on 127.0.0.1:8096.

See [Local Stack and Configuration](https://github.com/tbaderts/oms/wiki/operations-local-stack-and-configuration) and
[Observability](https://github.com/tbaderts/oms/wiki/operations-observability).

## End-to-end order flow

```mermaid
sequenceDiagram
  autonumber
  participant UI as oms-ui SPA
  participant Core as oms-core
  participant DB as PostgreSQL primary
  participant K as Kafka
  participant Sim as oms-exchange-simulator
  participant Str as oms-streaming-service

  UI->>Core: REST POST /api/command/execute (OrderCreateCmd)
  Core->>DB: JDBC, one tx: orders, order_events, outbox, command_log
  Core-->>UI: 201 CommandResult (id, eventVersion)
  Core->>K: OutboxRelay: oms_orders / OrderMessage (Avro)
  K->>Sim: oms_orders / OrderMessage (leg MKT, state UNACK)
  Sim->>K: commands / OrderAcceptCmd, then ExecutionCreateCmd
  K->>Core: CommandListener consumes commands
  Core->>DB: JDBC, one tx per command: order, execution, events, outbox
  Core->>K: oms_orders, oms_executions, oms_order_executions
  K->>Str: oms_orders / oms_executions
  Str-->>UI: RSocket over WebSocket: blotter updates
```

The REST call returns as soon as the create commits. Everything after that is asynchronous and goes
through Kafka, so the venue's answers reach oms-core on the same path as any other command.

1. **Create.** The SPA (or any client) posts an `OrderCreateCmd` to oms-core's command API.
   `CommandDispatcher` runs the create pipeline in one transaction. That transaction writes the order
   row, appends an `order_events` entry, stages outbox rows and writes the command-log row. See
   [Command Intake and Dispatch](https://github.com/tbaderts/oms/wiki/oms-core-command-processing).
2. **Publish.** `OutboxRelay` drains the outbox to Kafka. Order state goes to `oms_orders` as
   `OrderMessage`, venue fills go to `oms_executions`, and fills joined with their order go to
   `oms_order_executions`. See [Transactional Outbox](https://github.com/tbaderts/oms/wiki/oms-core-outbox-and-kafka-publishing).
3. **Venue.** The exchange simulator consumes `oms_orders` and works market orders (leg `MKT`)
   only. It prices each order against reference prices from the price service, then answers on the
   `commands` topic with FIX-style responses: an acknowledgement becomes `OrderAcceptCmd`, a trade
   becomes `ExecutionCreateCmd`, and rejects, cancels and replaces become their own commands. See
   [Exchange Simulator](https://github.com/tbaderts/oms/wiki/services-exchange-simulator).
4. **Apply.** oms-core's Kafka `CommandListener` consumes `commands` and dispatches each one through
   the same `CommandDispatcher` as REST. Fills update quantities, average price and order state.
   See [Order Lifecycle and Execution Processing](https://github.com/tbaderts/oms/wiki/oms-core-order-and-execution-flows).
5. **View.** The streaming service sends the browser a snapshot from oms-core's query API, then
   streams the matching `oms_orders` and `oms_executions` events over RSocket. In REST mode the UI
   queries oms-core directly. See [Streaming Service](https://github.com/tbaderts/oms/wiki/services-streaming-service) and
   [OMS UI](https://github.com/tbaderts/oms/wiki/services-oms-ui).

A desk-worked order adds one level. A **client order** (leg `CLI`) never goes to the venue. The desk
places **market orders** from it with `OrderPlaceCmd`, and their fills, rejects and cancels ripple up
to the client order in the same transaction. See [Order Trees](https://github.com/tbaderts/oms/wiki/oms-core-order-trees).

## Architectural properties

- **Event log with current state.** Every change appends to `order_events` with a per-order
  `version`, in the same transaction as the `orders` row. Commands and queries have separate APIs
  and models, but they read the same tables. The read-only `oms-query` service serves the same query
  API from the archive replica, which also keeps archived orders. See
  [Event Log, Versioning and Replay](https://github.com/tbaderts/oms/wiki/oms-core-event-log-and-versioning) and
  [Query API and Projections](https://github.com/tbaderts/oms/wiki/oms-core-query-api-and-projections).
- **No direct publishing.** Kafka publication goes through the transactional outbox, so a committed
  change is never lost and a rolled-back change is never published.
- **One command path.** REST, Kafka and the scheduled jobs (expiry, end of day) all dispatch through
  `CommandDispatcher`. Every command gets a command-log row and the same duplicate detection.
- **One writer per order tree.** A command that changes an order locks the root of its tree first,
  then the order, so writes to one tree are serialised and different trees run in parallel.
- **Contracts in one place.** OpenAPI specs and Avro schemas live in `oms-contracts`. See
  [Build and Shared Contracts](https://github.com/tbaderts/oms/wiki/architecture-build-and-contracts).
- **One Kafka error policy.** Every consumer and producer retries with the same back-off and
  dead-letters to `<topic>.<service>.DLT`. See
  [Kafka Error Policy and Dead Letters](https://github.com/tbaderts/oms/wiki/integrations-kafka-error-policy-and-dead-letters).
- **Kafka is optional for oms-core.** With `KAFKA_ENABLED=false` (the host-native default), it still
  records events and stages outbox rows, but no relay or listener runs.

## Further reading

The project's own knowledge base, `oms-knowledge-base/`, holds the domain model, ADRs and
requirements. Start at `oms-knowledge-base/index.md`. How changes are proposed and verified is in
[Spec-Driven Development Workflow](https://github.com/tbaderts/oms/wiki/workflows-spec-driven-development).
