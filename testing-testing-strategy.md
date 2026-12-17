# Testing Strategy

The project works test-first. Each module has its own suite, and the
[spec workflow](https://github.com/tbaderts/oms/wiki/workflows-spec-driven-development) requires every acceptance criterion to be
traced to a passing test.

## Running tests

| Scope | Command |
|---|---|
| Everything (Java) | `./gradlew testAll` (or `buildAll`) from the root |
| One module | `cd <module> && ./gradlew check` |
| oms-ui frontend | `cd oms-ui/frontend && npm test -- --watchAll=false --ci` |
| Mission Control | `cd mission-control && npm run typecheck && npm test` |
| KB checker | `node tools/okf-check/okf-check.mjs oms-knowledge-base` (its own tests in `tools/okf-check/test`) |

`specs/config.json` lists the **verify commands** the spec gates run per module:

- `./gradlew check` for every Java module.
- For oms-ui: `npm test -- --watchAll=false --passWithNoTests`, then the Gradle check.
- For mission-control: `npm run typecheck` and `npm test`.
- For developer-cockpit (the sibling repository `../developer-cockpit`): `npm run typecheck` and
  `npm test`.
- For the spec tooling itself (`specs/tools`): `node --test`, which runs `spec.test.mjs`.
- oms-knowledge-base has no verify command.

A change to **oms-contracts** is declared to impact oms-core, the streaming service, the exchange
simulator and the price service, so their checks run too.

Most Java integration tests need a running **Docker** daemon, because they use Testcontainers.

## Test inventory

| Module | Test files | Focus |
|---|---|---|
| oms-core | ~180 | Framework unit tests, mappers, Kafka error policy, and a large Testcontainers integration suite |
| oms-ui | ~50 | Jest + React Testing Library over components and services. A few JUnit tests for the shell |
| oms-exchange-simulator | ~20 | Engine and pricing rules as pure functions, plus Kafka integration |
| oms-streaming-service | ~20 | Filters, mappers, the error policy, `StreamedFieldsTest` |
| oms-contracts | 13 | Schema and compatibility guards |
| oms-price-service | ~10 | Budget, EOD store, provider parsing, API |
| mission-control | ~12 | Vitest |

## oms-core

### Unit tests

- `common/orchestration/*Test` and `common/state/*Test`: pipelines and state machines. See
  [Task Pipelines and State Machines](https://github.com/tbaderts/oms/wiki/oms-core-task-pipelines-and-state-machines).
- `mapper/*Test`: Avro and DTO mapping.
- `kafka/errors/*Test`: `ErrorClassifierTest` pins the classification table shared by all
  services.
- `api/*WebMvcTest`: HTTP mapping.
- `config/*Test`: listener, consumer, logging and telemetry configuration.

### Integration tests (`integration/`)

`AbstractKafkaPostgresIntegrationTest` starts **singleton** containers, once per JVM, on a shared
Testcontainers network:

- `postgres:16-alpine`, with alias `oms-primary`.
- `confluentinc/cp-kafka:7.9.3`.

They are deliberately not `@Container` fields. Spring caches application contexts across test
classes, and per-class containers left cached contexts pointing at stopped containers. The Schema
Registry is replaced by Confluent's in-memory `mock://oms-it`, and auto-registration is on.

The integration tests use PostgreSQL 16, while the compose stack runs 18.6.

Specialised bases and helpers:

| Class | Purpose |
|---|---|
| `AbstractFillFlowIntegrationTest` | Full create → accept → fill flows |
| `AbstractArchiveIntegrationTest`, `ReplicaTestSupport` | Primary plus archive replica, for retention and partitions |
| `SecondInstance` | A second oms-core context on the same database, for leadership and concurrency (`TwoInstanceIntegrationTest`, `OutboxHoldTwoInstanceIntegrationTest`, `RetentionLeadershipIntegrationTest`) |
| `TestCommands` | Command builders |
| `SqlCounter` | Asserts how many statements a fill costs (`FillWriteSetIntegrationTest`, SPEC-0047) |
| `MockOtlpReceiver` | An OTLP endpoint for `OtlpExportIntegrationTest` |
| `AbstractOrderTreeIntegrationTest` | Client orders with market orders placed from them, for the tree tests |
| `QueryInstance` | An oms-core context in profile `query` on the replica (SPEC-0021) |

The tests cover, by area:

| Area | Tests |
|---|---|
| **Migrations** | `LiquibaseMigrationIntegrationTest` and one `*MigrationIntegrationTest` per data-changing changelog, which check upgrades of existing data |
| **Event sourcing** | `EventSourcingIntegrationTest`, `EventMetadataIntegrationTest`, `OrderVersion*`, `EventLogReconcilerIntegrationTest` |
| **Commands** | `CommandListener*`, `CommandLog*`, `DuplicateCommand*`, `ExpectedVersion*`, `CommandDeadLetter*`, `CommandErrorPolicy*`, `CommandRetryBudget*` |
| **Outbox** | `PointerOutbox*`, `OutboxClaim*`, `OutboxHold*`, `OutboxNudge*`, `OutboxDeadLetter*`, `OutboxInspector*` |
| **Business flows** | `OrderLifecycle*`, `ExecutionLifecycle*`, `ExchangeWorkflow*`, `OrderExpiryClose*`, `EndOfDay*`, `DecimalPrecision*`, `MarketOrderReplace*` |
| **Order trees** (SPEC-0022/0023) | `OrderPlace*`, `OrderTreeRipple*`, `ClientReplace*`, `OrderTreeConcurrency*`, `TreeRequestConcurrency*`, `OrderTreeMigration*`, `OrderRepositoryTree*` |
| **Busts and corrections** (SPEC-0030) | `ExecutionBust*`, `ExecutionCorrection*`, `ExecutionTreeRipple*`, `ExecutionLifecycleKafka*`, `ExecutionLifecycleConcurrency*`, `ExecutionLifecycleMigration*` |
| **Read side** | `OrderSpecifications*`, `QuerySearchVersion*`, `ExecutionSearch*`, `ExecutionViewQuery*`, `Projection*`, `OrderTreeQuery*` |
| **Query service** (SPEC-0021) | `QueryProfileIntegrationTest`, `QueryServiceReplicaIntegrationTest`, and the unit test `config/QueryProfileGuardTest` |
| **Storage** | `Partition*`, `Replica*`, `RetentionJob*`, `PooledSequence*` |
| **Observability** | `OrderFlowMetrics*`, `GrafanaDashboardsTest` (checks the dashboards are provisioned and every dashboard metric exists), `OtlpExport*`, `DeadLetterTopics*`, `PipelineTracing*` (processor, pipeline and task spans and timers, SPEC-0082) |

### Replay harness (`replay/`)

`ReplayHarness` (SPEC-0024) works like this:

1. It reads a source event log with plain JDBC.
2. It decodes each stored command under the upcasting rule (`StoredEventDecoder`).
3. It re-executes each command through `CommandDispatcher` against a fresh database, in replay
   order: id order, but holding an event back until its order's previous version has been
   replayed, because pooled ids can be out of order.
4. It diffs the resulting snapshots with `SnapshotDiff`.

Every recorded event was an applied command, so a replayed command that is refused is a regression.
`ReplayHarnessIntegrationTest` runs it.

### Load suite (`load/`)

`LoadSuiteRunnerTest` (SPEC-0024) is **opt-in**: it runs only with `OMS_LOAD_SUITE=true`, against
the running compose stack with Kafka and the exchange simulator. It:

- submits MARKET orders through the command API;
- waits for each to reach a terminal state, polling `GET /api/query/orders/{orderId}`;
- writes a report of throughput and the SLA timer percentiles, using `PrometheusSnapshot` and
  `LoadReportWriter`;
- reports the **WAL bytes** written, read through `OMS_LOAD_DB_URL`/`_USER`/`_PASSWORD`, as the run's
  write volume.

`RetentionProjection` estimates storage under the retention settings. For interactive load runs with
latency charts, see [Mission Control](https://github.com/tbaderts/oms/wiki/tools-mission-control-and-dev-tools).

## oms-contracts

Schema guards for policy P-04, compatible evolution:

- **Compatibility in both directions** against released baselines in
  `src/test/resources/compat/`. The event tests are `OrderMessage*`, `Execution*` and
  `OrderExecutionCompatibilityTest`. `CommandCompatibilityTest` covers each command.
- Contract decisions are pinned by `CommandBaseContractTest`, `DecimalPrecisionContractTest`,
  `LifecycleCommandsContractTest`, `OrderEventContractTest`, `ExecutionViewContractTest` and
  `CommandLogContractTest`.
- `SchemaRegistrarTest` covers subject naming and the all-or-nothing registration.

See [Build and Shared Contracts](https://github.com/tbaderts/oms/wiki/architecture-build-and-contracts).

## oms-ui frontend

Jest and React Testing Library tests sit next to their sources (`*.test.ts(x)`). They cover:

- app behaviour: `App.*.test.tsx` for keep-mounted views, operations and order entry;
- the services: `OMSApiService`, the streaming client, `rowStore`, `orderTicket` and filters.

`frameScheduler` exists as its own module so tests can hold frames back. The **load harness**
(`?loadHarness`) measures the live blotter under a synthetic event rate in a real browser. See
[OMS UI](https://github.com/tbaderts/oms/wiki/services-oms-ui).

## Other suites

- The **streaming service**'s `StreamedFieldsTest` keeps the UI's `streamedFields.json` aligned
  with the DTOs.
- The **exchange simulator** unit-tests `OrderEvaluator`, `LimitPriceRules` and `FillSlicer` as pure
  functions, and runs Kafka integration tests under `check`.
- **tools/stooq-eod** has `test_stooq_eod.py`.
- The **exchange simulator** also has `ExchangeEngineLegTest` (only MKT legs are worked) and
  `ExchangeEngineReplaceTest` (the replace protocol).
- The **LGTM smoke test** (`oms-core/scripts/lgtm-smoke-test.ps1`) is an acceptance check of the
  running observability stack, and `dashboard-panel-check.ps1` runs every dashboard panel query. See
  [Observability](https://github.com/tbaderts/oms/wiki/operations-observability).
- The **query service smoke test** (`oms-core/scripts/query-service-smoke-test.ps1`) checks the
  running `oms-query` container. See [Local Stack and Configuration](https://github.com/tbaderts/oms/wiki/operations-local-stack-and-configuration).
