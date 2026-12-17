# Task Pipelines and State Machines

Two generic building blocks live in `org.example.common` inside oms-core:

- **`common.orchestration`**: a task pipeline runner.
- **`common.state`**: an enum-based state machine.

Every command processor composes them. The flows built on them are described in
[Order Lifecycle and Execution Processing](https://github.com/tbaderts/oms/wiki/oms-core-order-and-execution-flows).

## Task orchestration

### Building blocks

| Type | Role |
|---|---|
| `Task<T extends TaskContext>` | A Spring bean with `TaskResult execute(T)`, `getName()` (defaults to the class name) and `getOrder()` (lower runs first, default 0). May throw `TaskExecutionException` |
| `ConditionalTask<T>` | A `Task` with `shouldExecute(context)` and `getSkipReason(context)`. If `shouldExecute` is false, the task is reported `SKIPPED`, not run |
| `TaskContext` | A string-keyed value map plus a metadata map, shared by every task in a run |
| `OrderTaskContext` | oms-core's typed subclass: `order`, `execution`, `command`, `receivedTime`, `lifecycleAction`, `event`, the calculated `cumQty`/`leavesQty`/`avgPx`/`newOrderState`, `errorMessage`, and the `duplicateCommand` flag. Set them with `markValidationFailed(msg)` and `markDuplicate(msg)` |
| `TaskResult` | Status `SUCCESS`, `FAILED`, `SKIPPED` or `WARNING`, plus a message and an optional exception |
| `TaskPipeline<T>` | Named, ordered task list. Builder options `sortByOrder(true)` (sort by `getOrder()`) and `stopOnFailure(true)`, which is the default |
| `TaskOrchestrator` | Runs a pipeline and returns a `PipelineResult` with the task results, success flag and duration. Wraps the run and each task in Micrometer observations (see below) |

### Execution semantics

`TaskOrchestrator.execute(pipeline, context)`:

1. Runs tasks in list order. Processors use `sortByOrder(true)`, so the order is each task's
   `getOrder()`, not the order they were added.
2. For a `ConditionalTask` whose `shouldExecute` is false, records `SKIPPED`.
3. **Converts every exception into a `FAILED` result.** A `TaskExecutionException` or any other
   exception thrown by a task becomes a failed result. It is never propagated. A `null` result counts
   as success.
4. With `stopOnFailure`, stops at the first failure.
5. Returns a `PipelineResult`. `success` is false if any task failed.

The orchestrator never throws, so **the processor decides what a failure means**. That is the one
rule every processor must follow.

### Tracing and metrics (SPEC-0082)

Each run is an `oms.pipeline` observation and each task reached an `oms.task` observation inside
it. Below the command's entry span (HTTP `POST /api/command/execute` or Kafka `commands process`)
and the processor's `@Observed` span, a trace therefore shows:

```mermaid
flowchart LR
  entry["entry span HTTP POST or Kafka commands process"] --> proc["processor span oms.order-lifecycle-processor.process"]
  proc --> pipe["pipeline OrderLifecyclePipeline oms.order_id, oms.correlation_id, oms.command_type"]
  pipe --> t1["task LoadOrderTask"]
  pipe --> t2["task ValidateLifecycleActionTask"]
  pipe --> t3["task ... RippleToParentTask"]
```

- **Span names**: `pipeline <name>` and `task <name>`. A failed task marks its span and the
  pipeline's as errors, also when it failed with a result rather than an exception
  (`TaskFailureException` is created only to carry the message; it is never thrown).
- **Attributes**: the context supplies them. `OrderTaskContext.lowCardinalityObservationKeys()`
  adds `oms.command_type` (also a metric tag); `highCardinalityObservationKeys()` adds
  `oms.order_id` and `oms.correlation_id` as span attributes only, never metric tags.
- **Timers**: `oms.pipeline` tagged `oms.pipeline`, `outcome` (`success`/`failure`) and
  `error`; `oms.task` tagged `oms.pipeline`, `oms.task`, `outcome` and `error`. In Prometheus
  format they appear as `oms_pipeline_*` and `oms_task_*`, in milliseconds.

The processors' `@Observed` names are `oms.order-create-processor.process`,
`oms.order-place-processor.process`, `oms.execution-processor.process`,
`oms.execution-lifecycle-processor.process` and `oms.order-lifecycle-processor.process`. See
[Observability](https://github.com/tbaderts/oms/wiki/operations-observability).

### What processors do with a failed pipeline

The processors are `OrderCreateCommandProcessor`, `OrderPlaceCommandProcessor`,
`OrderLifecycleCommandProcessor`, `ExecutionCommandProcessor` and
`ExecutionLifecycleCommandProcessor`. Each is `@Transactional`, runs its pipeline inside the dispatcher's
transaction, and on failure:

1. **Marks the transaction rollback-only.** Earlier tasks may already have written rows, such as a
   persisted execution. Without this, those rows would commit while the caller is told the command
   was refused. A refused command must leave no trace.
2. **Rethrows a concurrency failure** with `PipelineResults.rethrowConcurrencyFailure`. The place,
   lifecycle, execution and execution-lifecycle processors do this. The create processor works on a brand-new order and
   relies on the `(sessionId, clOrdId)` constraint instead. This applies
   to any Spring `ConcurrencyFailureException` found in a failed task's cause chain: a lost
   event-version race, a lock timeout or a deadlock. Returned as a result, a Kafka command would be
   acknowledged and lost. Thrown, it becomes a REST 409 or a Kafka retry.
3. **Classifies the refusal:**
   - `PipelineResults.isDuplicate` reports a duplicate if the context was marked, or a
     `DuplicateCommandException` is in a cause chain (the unique-key race).
   - `refusalReason` picks the message: the context's error, then the duplicate's message, then the
     first failed task's message.

`CommandDispatcher` turns the processor result into Applied, Refused or Unsupported. See
[Command Intake and Dispatch](https://github.com/tbaderts/oms/wiki/oms-core-command-processing).

### Writing a new task

- Implement `Task<OrderTaskContext>` as a `@Component` and choose `getOrder()` relative to the
  neighbouring tasks. The existing convention:

  | Order | Step |
  |---|---|
  | 50 | load |
  | 75 | dedup |
  | 80 | version |
  | 100 | validate |
  | 200–300 | calculate / state |
  | 400 | persist |
  | 500–600 | update / publish |
  | 600 | fan out to children, record placement |
  | 700 | project |
  | 1000 | ripple to parent (always last) |

  The pipelines as built:

  | Processor | Tasks |
  |---|---|
  | Create | `CheckExpectedVersion`(80) → `ValidateOrder`(100) → `AssignOrderId`(200) → `SetOrderState`(300) → `PersistOrder`(400) → `PublishOrderEvent`(500) |
  | Place | `PlaceOrder`(50, root lock) → `DeduplicateCommand`(75) → `CheckExpectedVersion`(80) → `ValidatePlacement`(100) → `BuildMarketOrder`(200) → `SetOrderState` → `PersistOrder` → `PublishOrderEvent` → `RecordPlacement`(600) |
  | Order lifecycle | `LoadOrder`(50) → `DeduplicateCommand` → `CheckExpectedVersion` → `ValidateLifecycleAction`(100) → `ApplyLifecycleAction`(300) → `SaveOrder`(400) → `PublishOrderEvent`(500) → `FanOutToChildren`(600) → `RippleToParent`(1000) |
  | Fill | (root lock) → `DeduplicateCommand` → `CheckExpectedVersion` → `ValidateExecution` → `CalculateOrderQuantities` → `DetermineOrderState` → `PersistExecution` → `UpdateOrder` → `PublishExecutionEvent` → `Project`(700) → `RippleToParent`(1000) |
  | Execution lifecycle | (root lock) → `DeduplicateCommand` → `CheckExpectedVersion` → `ValidateExecutionLifecycle`(100) → `ApplyExecutionLifecycle`(200) → `RecordExecutionLifecycle`(500) → `Project`(700) → `RippleToParent`(1000) |

- Report a business refusal with `context.markValidationFailed(msg)` and return
  `TaskResult.failed(...)`. Do not throw for a refusal.
- Let infrastructure exceptions propagate, or wrap them in `TaskExecutionException`. The orchestrator
  records them and the processor rethrows concurrency failures.
- Add the task to the processor's `buildPipeline()`.

## State machines

### Generic machine

`StateMachineConfig<S>` is built with:

- `addInitialState`, `addTransition(from, to)`, `addTransitions(from, to...)`;
- `addTerminalState`.

`StateMachine<S>` is immutable and thread-safe. It offers:

- `isValidTransition(from, to)` and `transition(from, to)`, which returns an `Optional`;
- `transitionSequence` and `validateSequence` for multi-step paths;
- `getValidTransitions(from)`, `isTerminalState` and `isInitialState`.

An invalid transition raised as `StateTransitionException` becomes a 409
`invalid-state-transition` over REST.

A transition from a state to itself is not valid unless configured. For example, LIVE→LIVE is
absent, which is why a partial fill skips the check.

### The three machines

**Order state.** Two configurations in `OrderStateMachineConfig`, drawn as state diagrams on
[Order Lifecycle and Execution Processing](https://github.com/tbaderts/oms/wiki/oms-core-order-and-execution-flows):

```text
product() (market orders, SPEC-0029)      client() (client orders, leg CLI, SPEC-0022)
NEW -> UNACK                               NEW -> LIVE
UNACK -> LIVE | REJ | EXP                  LIVE -> FILLED | CXL | EXP | CLOSED
LIVE -> FILLED | CXL | REJ | EXP | CLOSED  FILLED -> LIVE (bust) | CLOSED
FILLED -> LIVE (bust) | CLOSED             CXL | EXP -> CLOSED
CXL | REJ | EXP -> CLOSED                  CLOSED is terminal
```

Obtain it through `OrderStateMachines.forOrder(order)`, a Spring bean: an order with leg `CLI` gets
the client machine, every other order the product machine. Processors never build a machine
themselves.

**Cancel state.** `CancelStateMachineConfig` (SPEC-0044) is orthogonal to the order state. It runs
over `Node`, which adds `NONE` for an order with no cancel activity, because `CancelState` is a
contract enum and cannot gain that value:

```text
NONE | REJ | CXL | PMOD -> PCXL   (cancel request; refused while one is pending)
PCXL -> REJ | CXL                 (venue refused / cancelled)
NONE -> CXL                       (unsolicited cancel)
NONE | REJ -> PMOD                (replace request, SPEC-0023)
PMOD -> REJ | NONE                (venue refused / replaced)
```

Rules about the order itself stay in `ValidateLifecycleActionTask`: a cancel request needs a LIVE
order with open quantity, a cancel reject needs a non-CLOSED order, a replace needs a working order,
and only one cancel or replace may be pending.

**Execution status.** `ExecutionStatusMachineConfig` (SPEC-0044):

```text
APPLIED -> BUSTED | CORRECTED
CORRECTED -> BUSTED
BUSTED (terminal)
```

`OrderEventAppender` consults it before recording a bust, correction or whack. A repeated bust is
therefore refused rather than applied twice.

## Tests

Under `oms-core/src/test/java/org/example/common`:

- `orchestration/TaskOrchestratorTest`, `TaskContextTest`, `TaskResultTest`.
- `orchestration/TaskOrchestratorObservationTest` and the oms-core integration test
  `PipelineTracingIntegrationTest` for spans and timers.
- `state/StateMachineTest`, `OrderStateMachineConfigTest`, `CancelStateMachineConfigTest`,
  `ExecutionStatusMachineConfigTest`, `OrderStateMachinesTest`.

The processors' rollback behaviour is covered by the integration tests listed in
[Order Lifecycle and Execution Processing](https://github.com/tbaderts/oms/wiki/oms-core-order-and-execution-flows).
