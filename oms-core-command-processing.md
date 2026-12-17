# Command Intake and Dispatch

oms-core has one write path. Every change to an order is a **command**. It arrives through one of
three entry points, and each of them hands it to `CommandDispatcher.dispatch(command, origin)`:

| Entry point | Class | `CommandOrigin` |
|---|---|---|
| REST `POST /api/command/execute` | `api/CommandController` (implements generated `ExecuteApi`) | `REST`, no principal yet |
| Kafka topic `commands` (only when `kafka.enabled=true`) | `config/CommandListener` | `KAFKA`, principal = header `producer` |
| Scheduled jobs (GTD expiry, end of day) | `service/endofday/*` | `SCHEDULER`, principal = job name |

`CommandOrigin` also carries `receivedAt`, which is the order's SLA starting point. For REST it is
taken at the top of the controller, before dispatch. For Kafka it is taken on delivery, so consumer
lag counts against the SLA.

## Command model

Commands are the generated `org.example.common.model.cmd` classes, polymorphic on the `type`
discriminator in `oms-cmd-api.yml`: `OrderCreateCmd`, `OrderAcceptCmd`, `ExecutionCreateCmd`,
`OrderRejectCmd`, `OrderCancelCmd`, `OrderCancelRequestCmd`, `OrderCancelRejectCmd`,
`OrderExpireCmd`, `OrderCloseCmd`, `OrderPlaceCmd` (SPEC-0022), `OrderReplaceRequestCmd` and
`OrderReplaceCmd` (SPEC-0023), and `ExecutionBustCmd`, `ExecutionWhackCmd` and `ExecutionCorrectCmd`
(SPEC-0030). Every command can carry header fields:

- `commandId` (≤ 64 characters): identity of the command, unique per order. Used for duplicate
  detection.
- `correlationId`: the root order. `causationId`: the triggering event as `orderId:eventId`.
- `sentAt`.
- `expectedVersion`: the order version the sender acted on. 0 for a create.

On Kafka, each command is a **bare Avro record**, such as `org.example.common.model.msg.OrderAcceptCmd`.
Its record name is its type and its first field is the shared `CommandHeader`. Subjects use
`TopicRecordNameStrategy`. See [Build and Shared Contracts](https://github.com/tbaderts/oms/wiki/architecture-build-and-contracts).

## Kafka intake

`CommandListener.consume` receives `ConsumerRecord<String, byte[]>` and decodes it itself with
`CommandDecoder`, a `KafkaAvroDeserializer` configured from the consumer properties. Decoding in the
listener, rather than in the container, means a record that cannot be handled still has its original
bytes when it is dead-lettered. An empty, undecodable or non-`SpecificRecord` value raises
`UndecodableCommandException`.

`handle` then:

1. Puts `commandId` and `correlationId` from the header into the MDC. They appear in the log
   correlation block.
2. Maps the Avro record to the command-API model explicitly, because Jackson cannot convert Avro
   records. Every command in the command API has a mapping. A record type without one, such as
   `QuoteCreateCmd`, which exists only as a schema, throws `IllegalArgumentException`. That is
   non-retryable, so it is dead-lettered at once.
3. Dispatches, and counts `oms.commands.consumed{type,outcome}` as `applied`, `refused` or `failed`.

The listener **does not catch exceptions**. An earlier version caught `RuntimeException` and returned,
which committed the offset of a failed command, and the fill was lost. Exceptions now go to the
container's error handler, which retries and dead-letters per
[Kafka Error Policy and Dead Letters](https://github.com/tbaderts/oms/wiki/integrations-kafka-error-policy-and-dead-letters). A
*refusal* (an unsuccessful result such as a duplicate or an invalid transition) is acknowledged, not
retried. That acknowledgement is what makes redelivery idempotent instead of an endless retry.

## CommandDispatcher

`dispatch` is `@Transactional`. The processor joins that transaction. Before routing, `dispatch`
binds the `CommandOrigin` in `CommandContext` (a transaction-synchronization resource), so
`OrderEventAppender` can record the event's `source` and `principal`. A nested dispatch, such as a
scheduler job dispatching per order, binds its own origin and restores the outer one afterwards.

Routing, checked in this order:

| Command | Processor | Applied result |
|---|---|---|
| `OrderCreateCmd` | `OrderCreateCommandProcessor` | created (`201`), result id = new orderId |
| `ExecutionCreateCmd` | `ExecutionCommandProcessor` | created (`201`), result id = execId |
| `OrderPlaceCmd` | `place/OrderPlaceCommandProcessor` | created (`201`), logged under the client order, result id = the new market order |
| bust / whack / correct | `execution/ExecutionLifecycleCommandProcessor` (`supports(command)`) | `200`, result id = execId |
| accept / reject / cancel / cancel-request / cancel-reject / expire / close / replace-request / replace | `OrderLifecycleCommandProcessor` (`supports(command)`) | `200` |
| anything else | none | `Unsupported` |

```mermaid
sequenceDiagram
  participant C as REST client
  participant Sim as Venue (simulator)
  participant CC as CommandController
  participant CL as CommandListener
  participant D as CommandDispatcher
  participant P as Processor pipeline
  participant DB as PostgreSQL
  participant Log as CommandLogWriter

  alt REST
    C->>CC: POST /api/command/execute (Command JSON)
    CC->>D: dispatch(cmd, CommandOrigin.rest)
  else Kafka
    Sim->>CL: Kafka commands / Avro *Cmd
    CL->>CL: CommandDecoder.decode, map to cmd model
    CL->>D: dispatch(cmd, CommandOrigin.kafka)
  end
  Note over D,DB: @Transactional: one transaction from here
  D->>P: process(cmd)
  P->>DB: TreeLock: root row, then order row (SELECT ... FOR UPDATE)
  P->>DB: validate, apply, OrderEventAppender: order_events + outbox
  alt applied
    D->>Log: applied (same tx, MANDATORY), flush
    D-->>CC: Applied, then commit
  else refused
    D->>D: setRollbackOnly
    D->>Log: refused (REQUIRES_NEW)
  else exception
    D->>Log: failed (REQUIRES_NEW), rethrow
  end
```

The change, its events, its outbox rows and the `APPLIED` log row commit or roll back together. Only
the refused and failed log rows are written outside the command's transaction, so they survive its
rollback.

Processors run [task pipelines](https://github.com/tbaderts/oms/wiki/oms-core-task-pipelines-and-state-machines) and report failures as
**results, not exceptions**. They mark the transaction rollback-only when a pipeline fails. The
business flows themselves are described in
[Order Lifecycle and Execution Processing](https://github.com/tbaderts/oms/wiki/oms-core-order-and-execution-flows).

### Outcomes and the command log

Every attempt writes a row to `command_log` through `CommandLogWriter` (SPEC-0046):

| Outcome | Transaction behaviour | Command-log row |
|---|---|---|
| **Applied** | Commits | `APPLIED` with the resulting `eventVersion`, written **in** the command's transaction (`Propagation.MANDATORY`), then `entityManager.flush()` so a write failure still surfaces as a failure |
| **Refused** (validation, invalid transition, duplicate, stale version) | Dispatcher also marks its transaction rollback-only, so the commit rolls back quietly | `REFUSED` with reason, in a `REQUIRES_NEW` transaction |
| **Unsupported** | Rolled back | `REFUSED` |
| **Exception** | Propagates | `FAILED` with the most specific cause, in its own transaction; then rethrown |

A refused or failed row is an audit record. If writing it fails, the error is logged and counted in
`oms.command_log.write_failures`, but it never changes the command's answer. Reasons are truncated to
`CommandLogEntry.MAX_REASON_LENGTH`. The log for an order is readable at
`GET /api/query/orders/{orderId}/commands`.

## Idempotency and concurrency

Different checks catch different kinds of repeated or stale commands:

- **Create:** `(session_id, cl_ord_id)` is unique. `PersistOrderTask` checks first as a fast path,
  then uses `saveAndFlush`, so the constraint violation surfaces inside the pipeline as a refusal
  rather than at commit as a 500.
- **Fill:** `(order_id, exec_id)` is unique for executions. `PersistExecutionTask` refuses a
  redelivered fill so `cumQty` is never double-counted.
- **Lifecycle and fill replays:** `DeduplicateCommandTask` (order 75) refuses a command whose
  `commandId` is already in that order's `order_events.command_id`. The event log is the record of
  applied commands. State preconditions alone are not enough: after a cancel request and a cancel
  reject the order is LIVE again, so a replayed cancel request would pass its precondition. A
  command without `commandId` is not checked. `OrderEventAppender` also maps a unique-constraint
  violation on `command_id` to `DuplicateCommandException`.
- **Placement, bust, whack and correction** reuse `DeduplicateCommandTask` and
  `CheckExpectedVersionTask`, so a redelivered placement is a 409 duplicate even after the client
  order changed.
- **Expected version:** `CheckExpectedVersionTask` runs in the create, lifecycle, fill, place and
  execution-lifecycle pipelines,
  after the order is loaded under its row lock and after deduplication. It refuses the command if
  `expectedVersion` ≠ the order's `txNr` (its event version). Resending cannot succeed, so this is a
  refusal, not a conflict.
- **Concurrent writers:** losing a race for an order's next version raises a
  `ConcurrencyFailureException`. Over REST this is a 409 `concurrent-modification` that the client
  may retry. On Kafka it is retried without limit and never dead-lettered.

## HTTP mapping

`CommandController` maps the `CommandDispatch` outcome, and `GlobalExceptionHandler` maps exceptions
to RFC 7807 problem details:

| Situation | Status | Problem type |
|---|---|---|
| Applied, created order/execution | 201 | — (`CommandResult` with `eventVersion` for read-your-writes) |
| Applied, other | 200 | — |
| Refused | 400 | — (`CommandResult` status `FAILED`, message) |
| Placement refused, client order not found | 404 | `urn:oms:error:not-found` |
| Placement refused, other reason | 400 | `urn:oms:error:placement-refused` |
| Bust, whack or correction refused | 400 | `urn:oms:error:execution-refused` |
| Duplicate `commandId` | 409 | `urn:oms:error:duplicate-command` |
| Unsupported type | 501 | — |
| Bean validation failure | 400 | `urn:oms:error:validation-failed` |
| `IllegalArgumentException` | 400 | `urn:oms:error:bad-request` |
| `StateTransitionException` | 409 | `urn:oms:error:invalid-state-transition` |
| `DataIntegrityViolationException` | 409 | `urn:oms:error:conflict` |
| `ConcurrencyFailureException` | 409 | `urn:oms:error:concurrent-modification` |
| anything else | 500 | `urn:oms:error:internal` |

## Tests

Relevant tests in `oms-core/src/test/java/org/example/oms`:

- `api/CommandControllerWebMvcTest`, `api/CommandModelValidationTest`: HTTP mapping and validation.
- `config/CommandListenerTest`, `integration/CommandListenerKafkaIntegrationTest`: Kafka intake.
- `integration/CommandHeaderIntegrationTest`.
- `integration/CommandLogIntegrationTest`, `integration/CommandLogKafkaIntegrationTest`: command log.
- `integration/DuplicateCommandIntegrationTest`, `integration/ExpectedVersionIntegrationTest`.
- `integration/CommandDeadLetterIntegrationTest`, `integration/CommandErrorPolicyIntegrationTest`,
  `integration/CommandRetryBudgetIntegrationTest`.
- `integration/TwoInstanceIntegrationTest`: concurrent writers.
- `integration/OrderPlaceIntegrationTest`, `integration/ExecutionLifecycleKafkaIntegrationTest`: the
  newer commands over REST and Kafka.
- `integration/PipelineTracingIntegrationTest`: processor, pipeline and task spans under the entry
  span (SPEC-0082).
