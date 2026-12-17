# Observability

The local stack runs the **Grafana LGTM** set, with **Grafana Alloy** as the only telemetry agent
(SPEC-0031/0032/0033):

```mermaid
flowchart LR
  core["oms-core / oms-query"]:::container
  str["oms-streaming-service"]:::container
  sim["oms-exchange-simulator"]:::container
  price["oms-price-service"]:::container
  infra["infrastructure containers (Kafka, Postgres, ...)"]:::ext
  alloy["Alloy :4317 gRPC / :4318 HTTP"]
  tempo[("Tempo")]:::ext
  mimir[("Mimir")]:::ext
  loki[("Loki")]:::ext
  graf["Grafana :3000"]:::ext
  mcp["grafana-mcp :8096"]:::ext

  core & str & sim & price --"OTLP/HTTP: traces, metrics, logs" --> alloy
  infra --"stdout via Docker socket" --> alloy
  alloy --"OTLP gRPC tempo:4317" --> tempo
  alloy --"OTLP http://mimir:9009/otlp" --> mimir
  alloy --"OTLP http://loki:3100/otlp" --> loki
  graf --"TraceQL / PromQL / LogQL" --> tempo & mimir & loki
  mcp --"Grafana HTTP API" --> graf

  classDef container fill:#438dd5,stroke:#2e6295,color:#fff
  classDef ext fill:#8a8a8a,stroke:#6b6b6b,color:#fff
```

Alloy is the only agent. The services push; nothing is scraped. Container stdout is collected only
for the infrastructure, because the services already send their logs over OTLP.

**Nothing scrapes `/actuator/prometheus` any more.** The endpoint still exists for ad-hoc looks.
Everything is pushed over OTLP.

## Turning telemetry on

Spring Boot's OTLP exporters are off unless `OTLP_EXPORT_ENABLED=true`:

| Variable | Default | Compose value |
|---|---|---|
| `OTLP_EXPORT_ENABLED` | false | true |
| `OTLP_ENDPOINT` | `http://localhost:4318` | `http://alloy:4318` |
| `TRACING_SAMPLING_PROBABILITY` | 0.1 | 1.0 |
| `DEPLOYMENT_ENVIRONMENT` | local | compose |

oms-core sends traces to `/v1/traces`, logs to `/v1/logs`, and metrics to `/v1/metrics` with a 15 s
step. Resource attributes are `service.name=oms-core`, `service.namespace=oms` and
`deployment.environment`. Every Loki stream, Tempo trace and Mimir series is therefore labelled
`service_name` (`oms-core`, `oms-exchange-simulator`, …). Mimir series also carry
`job="oms/<service>"`.

Tracing spans (SPEC-0082):

- Kafka listener containers and templates have observation enabled, so a consumer span continues
  the producer's trace from the record headers.
- Below each command's entry span (HTTP `POST /api/command/execute` or Kafka `commands process`):
  the processor's `@Observed` span (`oms.order-create-processor.process`,
  `oms.order-place-processor.process`, `oms.execution-processor.process`,
  `oms.execution-lifecycle-processor.process`, `oms.order-lifecycle-processor.process`), then
  `pipeline <name>`, then one `task <name>` span per task. See
  [Task Pipelines](https://github.com/tbaderts/oms/wiki/oms-core-task-pipelines-and-state-machines).
- Pipeline spans carry `oms.order_id`, `oms.correlation_id` and `oms.command_type`.
- The outbox relay's sends are `outbox publish <topic>` spans in their own trace, with the same
  `oms.order_id` and `oms.correlation_id`. See [Outbox](https://github.com/tbaderts/oms/wiki/oms-core-outbox-and-kafka-publishing).

Find every trace of one business flow, the command's and the publish's, with
`{ span.oms.correlation_id = "<id>" }`. The Grafana MCP server's `search_tempo_traces` returns
nothing; search through `grafana_api_request` on
`/api/datasources/proxy/uid/oms-tempo/api/search` instead.

## Logs

`logback-spring.xml` attaches two appenders:

- Spring Boot's **console** appender.
- An **`OTEL`** appender, `OpenTelemetryAppender`, which exports every record over OTLP with the MDC
  as attributes and the trace context attached.

`config/OpenTelemetryLogging` connects that appender to the SDK Spring Boot creates, which Boot does
not do by itself, and replays records logged before startup finished.

The console pattern's correlation block is
`[app,traceId,spanId,commandId,correlationId]`. `CommandListener` puts `commandId` and
`correlationId` into the MDC for each Kafka command. See
[Command Intake and Dispatch](https://github.com/tbaderts/oms/wiki/oms-core-command-processing).

Alloy also discovers compose containers through the Docker socket and ships their **stdout** to Loki.
It **drops** `oms-core`, `streaming-service` and `exchange-simulator` (the regex in
`oms-core/alloy-config.alloy`), because those already send
their logs over OTLP and would otherwise appear twice. `price-service` also has OTLP enabled but is
not in the drop rule, so its lines can arrive in Loki both ways.

## Grafana

- URL `http://localhost:3000`. Admin password `$GF_SECURITY_ADMIN_PASSWORD`, default `secret`.
- Datasources Mimir, Loki and Tempo are provisioned from `oms-core/grafana/provisioning/datasources`,
  with trace→log and trace→metric links.
- Dashboards (SPEC-0038) are provisioned **read-only** (`allowUiUpdates: false`) into the **OMS**
  folder from `oms-core/grafana/dashboards/*.json`:
  - **OMS Overview** (`oms-overview`):
    - order events/s, orders by state, fills/s and filled quantity/s by side;
    - commands consumed/s, order SLA latency p99;
    - outbox pending, stuck and oldest age;
    - end of day over the last 24 h, oms-core warnings and errors.
  - **OMS Services** (`oms-services`): per-service health and JVM/HTTP views, plus dead letters,
    leadership, event-log reconciliation, retention, command-log failures and the DB pool.
  - **OMS Pipeline** (`oms-pipeline`, SPEC-0082): command intake (by type and outcome, HTTP, Kafka
    listener p95); pipeline runs, latency p50/p95/p99 and failure ratio; task p95, mean time per
    task, slowest tasks and failures; processor latency and errors; outbox publish rate, p95,
    backlog, dead letters and producer errors; DB connection pool and repository p95; and Tempo
    tables of slow, failed and recent pipelines that link to traces.
- To change a dashboard, edit the JSON in the repo. Edits made in the UI are refused.
- The **Grafana MCP server** (`grafana-mcp`, `http://localhost:8096/mcp`, registered as `grafana` in
  `.mcp.json`) lets AI assistants query Grafana and draft dashboards. To keep a draft, export its JSON
  into `oms-core/grafana/dashboards/`.
- The `GrafanaDashboardsTest` integration test checks that the three dashboards are provisioned from
  the repository and that every OMS metric they query is one oms-core really exports.

## oms-core metrics

Micrometer names use dots. In Mimir/Prometheus they appear with underscores and unit suffixes, for
example `oms_order_events_total`.

### Order flow

`OrderFlowMetrics` (SPEC-0038). Recorded **after commit**, so rolled-back changes never show. All
series are pre-registered at 0.

| Metric | Labels | Meaning |
|---|---|---|
| `oms.order.events` | `event` | Order events appended |
| `oms.orders.by_state` | `state` | Orders currently in each state (gauge) |
| `oms.executions.quantity` | `side` | Filled quantity |

### SLA latencies

`OrderSlaRecorder` stamps four checkpoints on each order, named after FIX `TrdRegTimestamps` (tag
770), and records the latencies between them:

| Checkpoint | Meaning |
|---|---|
| `orderReceivedTime` (770=2 TimeIn) | Command crossed the OMS boundary: REST receipt or Kafka delivery |
| `ackTime` | Validated, responsibility assumed |
| `marketSendTime` (770=3 TimeOut) | Released downstream |
| `marketAckTime` (770=4 BrokerReceipt) | Venue acknowledged (`OrderAcceptCmd`) |

| Timer | From → to | Whose time |
|---|---|---|
| `oms.order.time_to_ack` | received → ack | the client-facing promise |
| `oms.order.oms_processing_time` | received → market send | ours alone |
| `oms.order.market_round_trip` | market send → market ack | the broker or venue |
| `oms.order.time_to_market` | received → market ack | the headline number |

The checkpoints are new fields. `transactTime` changes on every event, and `sendingTime` is on the
counterparty's clock, so neither is a valid start point. The timers carry a `leg` tag for when order
routing starts filling it in. Today nothing populates it.

### Pipelines, tasks and publishing (SPEC-0082)

| Metric (Prometheus name) | Tags | Meaning |
|---|---|---|
| `oms.pipeline` (`oms_pipeline_*`, ms) | `oms.pipeline`, `oms.command_type`, `outcome`, `error` | One timer per pipeline run |
| `oms.task` (`oms_task_*`, ms) | `oms.pipeline`, `oms.task`, `outcome`, `error` | One timer per task run |
| `oms.outbox.publish` (`oms_outbox_publish_*`, ms) | `topic`, `oms.aggregate_type` | Send to broker acknowledgement |
| `oms.<processor>.process` | `error` | The processors' `@Observed` timers |

All of them publish histogram buckets, so dashboards can compute percentiles. Ids are never tags.

### Commands, outbox, Kafka, jobs

| Metric | Source |
|---|---|
| `oms.commands.consumed{type,outcome}` | Kafka command outcomes: applied / refused / failed |
| `oms.command_log.write_failures` | Audit rows that could not be written |
| `oms.outbox.pending`, `oms.outbox.stuck`, `oms.outbox.oldest.age`, `oms.outbox.drains` | [Transactional Outbox](https://github.com/tbaderts/oms/wiki/oms-core-outbox-and-kafka-publishing) |
| `kafka.dead.letters{service,topic,side,exception}`, `kafka.dead.letters.failed` | [Kafka Error Policy](https://github.com/tbaderts/oms/wiki/integrations-kafka-error-policy-and-dead-letters) |
| `oms.event_log.inconsistent`, `oms.event_log.gaps`, `oms.event_log.sampled` | [Event Log reconciler](https://github.com/tbaderts/oms/wiki/oms-core-event-log-and-versioning) |
| `oms.end-of-day.orders{step}`, `oms.end-of-day.failures{step}` | [End of day](https://github.com/tbaderts/oms/wiki/oms-core-order-and-execution-flows) |
| `oms.retention.failures` | [Retention](https://github.com/tbaderts/oms/wiki/oms-core-persistence-and-archiving) |
| `oms.replica.heartbeat.failures` (primary), `oms.query.replication.lag` (query service, ms) | [Replication lag](https://github.com/tbaderts/oms/wiki/oms-core-persistence-and-archiving) |

Leadership also has metrics and a health group, `/actuator/health/leadership`.

## Other UIs

| URL | What |
|---|---|
| `http://localhost:12345` | Alloy UI and readiness |
| `http://localhost:9009/prometheus` | Mimir Prometheus API |
| `http://localhost:3100` | Loki |
| `http://localhost:3200` | Tempo (API only; OTLP arrives in-network from Alloy) |

## Smoke test

```powershell
powershell -File oms-core/scripts/lgtm-smoke-test.ps1 [-AdminPassword <password>]
```

The script checks the acceptance criteria of SPEC-0032, SPEC-0033 and SPEC-0038 against the running
stack: image versions, datasources, OTLP data from each service, dashboards and their queries, and
the Grafana MCP server. Since SPEC-0082 it also checks that the processor, pipeline and task spans
and the pipeline metrics reach the stack after its test traffic, and calls the panel check. It prints
PASS or FAIL per criterion and exits 0 only if all pass.

```powershell
powershell -File oms-core/scripts/dashboard-panel-check.ps1 [-Minutes 15]
```

Runs every panel query of the provisioned dashboards through Grafana and prints PASS, EMPTY or FAIL
per panel. It exits 1 on any FAIL, and on any EMPTY panel that is not on its list of rare-event
panels (dead letters, failures, end of day).

`oms-core/scripts/instrumentation-overhead.ps1` measures what the instrumentation costs: p99 of
`oms_order_oms_processing_time` over a run of `OrderCreateCmd`s, compared with a baseline
(SPEC-0082 AC-8).

Related: [Local Stack and Configuration](https://github.com/tbaderts/oms/wiki/operations-local-stack-and-configuration).
