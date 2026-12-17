# oms-core Components

oms-core is one Spring Boot application with two runtime shapes. The **default** shape is the write
side: it takes commands, keeps orders and their event log in PostgreSQL, and publishes to Kafka. The
**query** profile (`SPRING_PROFILES_ACTIVE=query`, the `oms-query` container, SPEC-0021) runs the
same jar as a read-only query service on the archive replica. Context and containers are drawn in
the knowledge base's [C4 Model](https://github.com/tbaderts/oms/blob/main/oms-knowledge-base/architecture/context/c4-model.md); this page
is the level below.

## Component diagram

```mermaid
flowchart LR
  ui["oms-ui / REST clients"]:::ext
  sim["oms-exchange-simulator"]:::container
  kafka(["Kafka: commands, oms_orders, oms_executions, oms_order_executions"]):::topic
  pg[("PostgreSQL primary")]:::ext
  rep[("postgres-replica")]:::ext

  subgraph api["API"]
    cc["CommandController /api/command/execute"]
    qc["QueryController, OrderQueryController, ExecutionViewController"]
    ac["AdminController /api/query/admin"]
  end
  subgraph app["Application"]
    cl["CommandListener"]
    disp["CommandDispatcher"]
    procs["Processors: create, place, execution, execution lifecycle, order lifecycle"]
    sched["EndOfDayScheduler, RetentionJob, EventLogReconciler"]
  end
  subgraph domain["Domain"]
    orch["TaskOrchestrator + tasks"]
    sm["OrderStateMachines"]
    tree["TreeLock, RippleToParentTask, FanOutToChildrenTask"]
  end
  subgraph persist["Persistence"]
    repo["Repositories (JPA)"]
    app_ev["OrderEventAppender"]
  end
  subgraph msg["Messaging"]
    relay["OutboxRelay"]
    dlt["DeadLetterSender, OutboxDeadLetterPublisher"]
  end

  ui --"REST /api/command/execute" --> cc
  ui --"REST /api/query/**" --> qc
  sim --"Kafka commands" --> kafka
  kafka --"commands / Avro *Cmd" --> cl
  cc --> disp
  cl --> disp
  sched --> disp
  disp --> procs --> orch
  orch --> sm & tree & app_ev
  app_ev --"order_events + outbox (same tx)" --> repo
  repo --"JDBC" --> pg
  qc --"JDBC" --> pg
  relay --"reads outbox" --> pg
  relay --"Kafka OrderMessage / Execution / OrderExecution (Avro)" --> kafka
  pg --"logical replication oms_history" --> rep

  classDef container fill:#438dd5,stroke:#2e6295,color:#fff
  classDef ext fill:#8a8a8a,stroke:#6b6b6b,color:#fff
  classDef topic fill:#f5a623,stroke:#b87a14,color:#000
```

Every write enters through `CommandDispatcher`, whatever the entry point, and ends in one
transaction that holds the order, its events and its outbox rows. Kafka is reached only by the
relay, after commit.

## Layers and packages

| Layer | Package(s) | What it holds |
|---|---|---|
| API | `oms.api` | `CommandController` (generated `ExecuteApi`), the query controllers (generated `SearchApi` operations), `AdminController` for outbox and dead letters, `MetamodelController`, `GlobalExceptionHandler` (RFC 7807) |
| Intake and dispatch | `oms.config.CommandListener`, `oms.service.command` | Kafka decoding, `CommandDispatcher`, `CommandOrigin`/`CommandContext` |
| Processors | `oms.service.command`, `.place`, `.execution`, `.lifecycle` | One processor per command family, each a task pipeline. See [Command Intake and Dispatch](https://github.com/tbaderts/oms/wiki/oms-core-command-processing) |
| Orchestration and state | `org.example.common.orchestration`, `org.example.common.state` | `TaskOrchestrator`, `TaskPipeline`, the order, cancel and execution state machines. See [Task Pipelines and State Machines](https://github.com/tbaderts/oms/wiki/oms-core-task-pipelines-and-state-machines) |
| Order trees | `oms.service.tree` | Root-first locking, upward ripple, downward fan-out, pending-request resolution. See [Order Trees](https://github.com/tbaderts/oms/wiki/oms-core-order-trees) |
| Event log | `oms.service.OrderEventAppender`, `OrderReplayService`, `oms.service.reconciliation` | Appending events with versions, replay, runtime reconciliation. See [Event Log and Versioning](https://github.com/tbaderts/oms/wiki/oms-core-event-log-and-versioning) |
| Projections | `oms.projection` | Write-path projections and their rebuild endpoint. See [Query API and Projections](https://github.com/tbaderts/oms/wiki/oms-core-query-api-and-projections) |
| Messaging | `oms.service.OutboxRelay`, `MessagePublisher`, `oms.kafka.errors` | Outbox draining and the shared Kafka error policy. See [Outbox and Kafka Publishing](https://github.com/tbaderts/oms/wiki/oms-core-outbox-and-kafka-publishing) |
| Archive and health | `oms.archive`, `oms.health` | Partition maintenance, retention, replica schema set-up, replication heartbeat and lag. See [Persistence and Archiving](https://github.com/tbaderts/oms/wiki/oms-core-persistence-and-archiving) |
| Instance roles | `oms.service.leadership` | Advisory-lock roles so several instances can run side by side (SPEC-0048) |
| Jobs | `oms.service.endofday` | GTD expiry and end-of-day close, dispatched as commands |

## Instance roles

Several oms-core instances may run against one database (SPEC-0048). Work that must happen once,
such as draining the outbox or running a scheduled job, belongs to a **role**. `Leadership` takes each
role as a session-level PostgreSQL advisory lock on its own connection, outside the pool. If an
instance dies, PostgreSQL drops its session and the lock, and another instance takes the role on its
next attempt. Command processing needs no role: the row locks keep concurrent writers correct.

## The default and query profiles

The query profile turns the write side off. `application-query.yml` sets the switches, and
`QueryProfileGuard` refuses to start when a switch is overridden the wrong way, for example by
`KAFKA_ENABLED=true` in an environment file, which would outrank the profile file.

| Part | Default | `query` |
|---|---|---|
| `/api/command/**`, `/api/query/admin/**` | on | off (`@Profile("!query")`) |
| `/api/query/**` orders, executions, events, command log | on | on |
| Kafka listener and `OutboxRelay` | when `kafka.enabled=true` | off, guard enforces `kafka.enabled=false` |
| Liquibase migrations | on | off, guard enforces |
| `@Scheduled` jobs (relay poll, partitions, retention, reconciliation, end of day) | on | off (`SchedulingConfig` is `!query`) |
| Projection rebuild actuator endpoint | on | off |
| Datasource | read-write | read-only sessions: `SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY` |
| Health | leadership and others | adds `replication` (lag, heartbeat, subscription) at `/actuator/health/replica` |
| `service.name` | `oms-core` | `oms-query` |

Making the whole session read-only matters: `hikari.read-only` alone only marks transactions
read-only in pgjdbc, so an autocommit write could still slip through.

Related: [System Overview](https://github.com/tbaderts/oms/wiki/architecture-system-overview),
[Local Stack and Configuration](https://github.com/tbaderts/oms/wiki/operations-local-stack-and-configuration).
