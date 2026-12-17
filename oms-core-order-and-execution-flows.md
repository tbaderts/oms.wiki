# Order Lifecycle and Execution Processing

Every flow on this page runs as a [task pipeline](https://github.com/tbaderts/oms/wiki/oms-core-task-pipelines-and-state-machines) inside the
transaction opened by `CommandDispatcher`. See [Command Intake and Dispatch](https://github.com/tbaderts/oms/wiki/oms-core-command-processing).
Each one ends by calling `OrderEventAppender`, which writes the event and the outbox rows. See
[Event Log, Versioning and Replay](https://github.com/tbaderts/oms/wiki/oms-core-event-log-and-versioning). How a client order and its market
orders affect each other is on [Order Trees](https://github.com/tbaderts/oms/wiki/oms-core-order-trees); this page covers one order at a time.

## Order states

`OrderStateMachines.forOrder(order)` picks the machine by leg (SPEC-0022). A market order (leg `MKT`,
or no leg) runs `OrderStateMachineConfig.product()`. A client order (leg `CLI`) runs `client()`. Both
match `oms-knowledge-base/domain/model/order-state.md`.

**Market order** (the venue acknowledges, fills, rejects and cancels it):

```mermaid
stateDiagram-v2
  [*] --> NEW
  NEW --> UNACK: OrderCreateCmd / OrderPlaceCmd
  UNACK --> LIVE: OrderAcceptCmd
  UNACK --> REJ: OrderRejectCmd
  UNACK --> EXP: OrderExpireCmd
  LIVE --> FILLED: ExecutionCreateCmd, leavesQty = 0
  LIVE --> CXL: OrderCancelCmd
  LIVE --> REJ: OrderRejectCmd
  LIVE --> EXP: OrderExpireCmd
  LIVE --> CLOSED: OrderCloseCmd
  FILLED --> LIVE: bust or whack reopens quantity
  FILLED --> CLOSED: end of day
  CXL --> CLOSED: end of day
  REJ --> CLOSED: end of day
  EXP --> CLOSED: end of day
  CLOSED --> [*]
```

**Client order** (never sent to a venue; its quantities follow its market orders):

```mermaid
stateDiagram-v2
  [*] --> NEW
  NEW --> LIVE: OrderCreateCmd (leg CLI)
  LIVE --> FILLED: a market order fill leaves nothing open
  LIVE --> CXL: cancel request, no open market order, or the last cancel answer
  LIVE --> EXP: OrderExpireCmd
  LIVE --> CLOSED: OrderCloseCmd
  FILLED --> LIVE: bust of a market order fill
  FILLED --> CLOSED: end of day
  CXL --> CLOSED: end of day
  EXP --> CLOSED: end of day
  CLOSED --> [*]
```

The client order has no UNACK and no REJ: nobody acknowledges or rejects it. A partial fill is
LIVE→LIVE, which is deliberately not a transition in either machine. CLOSED is the only terminal
state.

Each order also has a **cancel state** (`CancelState`, checked by `CancelStateMachineConfig`). It
tracks a request on its own: `PCXL` is a pending cancel, `PMOD` a pending replace (with
`pendingOrderQty`/`pendingPrice`), `REJ` means the venue refused the latest request, and `CXL` means
the order was cancelled. Executions have an `ExecutionStatus` machine of their own: APPLIED → BUSTED
or CORRECTED, and CORRECTED → BUSTED.

## Create: `OrderCreateCommandProcessor`

Pipeline `OrderCreationPipeline` (sorted by task order, stop on first failure):

| Order | Task | What it does |
|---|---|---|
| 80 | `CheckExpectedVersionTask` | `expectedVersion`, if set, must be 0 |
| 100 | `ValidateOrderTask` | Required: symbol, side, orderQty, ordType, account, **sessionId**, clOrdId. Quantity > 0. LIMIT needs a price, STOP needs a stopPx. A named parent may not be a client order: market orders for a client order are placed with `OrderPlaceCmd` |
| 200 | `AssignOrderIdTask` | Generates the `orderId` |
| 300 | `SetOrderStateTask` | Sets the leg (`MKT` when none) and makes a root its own `rootOrderId`. A market order goes NEW→**UNACK** with `transactTime`, `sendingTime` and the SLA checkpoints; a client order goes NEW→**LIVE** |
| 400 | `PersistOrderTask` | `saveAndFlush`. Refuses a duplicate `(sessionId, clOrdId)` |
| 500 | `PublishOrderEventTask` | Conditional on a persisted order. Appends `NEW_ORDER` and records the event version |

A new market order is therefore published as **UNACK**: accepted by the OMS and released to the
market, waiting for the venue's acknowledgement. If the pipeline fails, the processor marks the
transaction rollback-only, so a refused create leaves nothing behind, not even the assigned id.

## Lifecycle commands: `OrderLifecycleCommandProcessor`

The FIX-style changes to an existing order share one table-driven pipeline:
load (root first) → deduplicate → check version → validate → apply → save → record event →
fan out to children → ripple to parent. Each command maps to one `LifecycleAction`:

| Command | FIX meaning | Action | Target state | Cancel state | Event | Closes open qty | `rejectReason` |
|---|---|---|---|---|---|---|---|
| `OrderAcceptCmd` | ExecType=0 New | `ACCEPT` | LIVE | — | `ACK` | no | unchanged |
| `OrderRejectCmd` | ExecType=8 Rejected | `REJECT` | REJ | — | `REJ` | yes | **set** |
| `OrderCancelCmd` | ExecType=4 Canceled | `CANCEL` | CXL | CXL | `CXL` | yes | unchanged |
| `OrderCancelRequestCmd` | 35=F from the client | `CANCEL_REQUEST` | — | PCXL | `CXL_REQUEST` | no | **cleared** |
| `OrderCancelRejectCmd` | 35=9 | `CANCEL_REJECT` | — | REJ | `CXL_REJ` | no | **set** |
| `OrderExpireCmd` | ExecType=C | `EXPIRE` | EXP | — | `EXP` | yes | unchanged |
| `OrderCloseCmd` | administrative or end of day | `CLOSE` | CLOSED | — | `CLOSE` | yes | unchanged |
| `OrderReplaceRequestCmd` | 35=G from the client | `REPLACE_REQUEST` | — | PMOD | `REPLACE_REQUEST` | no | **cleared** |
| `OrderReplaceCmd` | ExecType=5 Replaced | `REPLACE` | — | cleared | `REPLACE` | no | unchanged |

Validation can swap the action for a variant (SPEC-0022, SPEC-0023):

- `CANCEL_REJECT` on an order in PMOD becomes **`REPLACE_REJECT`** (FIX CxlRejResponseTo 2): the
  pending values are dropped, cancelState REJ, event `REPLACE_REJ`.
- A cancel request on a client order with no open market order becomes **`CANCEL_CLIENT`**: CXL at
  once, nothing to ask a venue.
- A replace request on a client order that needs no venue becomes **`REPLACE_CLIENT`**, applied at
  once with event `REPLACE`.

The `text` field from the client is never touched. Only `rejectReason`, the venue's latest refusal,
follows the rule in the last column.

Tasks and preconditions:

- `LoadOrderTask` (50) locks the tree's root row and then the order's (`TreeLock`), so concurrent
  commands on one tree run one after the other instead of racing for the next version. It also
  remembers the loaded state for the event's `changes` diff.
- `DeduplicateCommandTask` (75) and `CheckExpectedVersionTask` (80) are described in
  [Command Intake and Dispatch](https://github.com/tbaderts/oms/wiki/oms-core-command-processing).
- `ValidateLifecycleActionTask` (100) checks:
  - `ACCEPT` only from **UNACK**. FILLED→LIVE exists in the machine, but only for busts.
  - `REJECT`, `CANCEL`, `EXPIRE`, `CLOSE` and `CANCEL_CLIENT`: the state-machine transition must be
    valid.
  - `CANCEL_REQUEST` only when the order is LIVE, `leavesQty > 0`, and the cancel state allows PCXL.
  - `CANCEL_REJECT` and `REPLACE_REJECT` when the order is not CLOSED and the cancel state allows REJ.
    A pending cancel survives expiry.
  - `REPLACE_REQUEST` on a working order (LIVE, or UNACK for a market order) whose cancel state
    allows PMOD; `REPLACE` only in PMOD with pending values, and refused when fills have overtaken
    the pending quantity.
  - **One request at a time:** no replace while a cancel or replace is pending, and on a client order
    no cancel either. A market order may still be cancelled while its replace is pending.
  - Venue answers (`ACCEPT`, `REJECT`, `CANCEL`, `CANCEL_REJECT`, `REPLACE`) on a **client order**
    are refused: they address its market orders.

  Each precondition stops holding once its action has been applied. That is a second idempotency
  guard on top of `commandId`.
- `ApplyLifecycleActionTask` (300) applies the action. For actions that close the open quantity it
  sets `leavesQty` to 0. For `ACCEPT` it stamps the market-ack SLA checkpoint. A replace applies the
  pending (or requested) `orderQty` and `price`, with `leavesQty = orderQty − cumQty`.
- `SaveOrderTask` (400) saves the order, then the appender records the event.
- `FanOutToChildrenTask` and `RippleToParentTask` carry the change down or up a tree. See
  [Order Trees](https://github.com/tbaderts/oms/wiki/oms-core-order-trees).

A refusal (unknown order, action not allowed, duplicate) is a result, so the transaction rolls back
with no trace. An optimistic-locking conflict is rethrown, because a retry can succeed.

## Fills: `ExecutionCommandProcessor`

An `ExecutionCreateCmd` carries one venue execution (`execId`, `lastQty`, `lastPx`, instrument, …).
The processor locks the tree's root and then the order before the pipeline starts. A fill must name
an existing order: an unknown `orderId` throws `IllegalArgumentException`.

| Order | Task | What it does |
|---|---|---|
| 75 | `DeduplicateCommandTask` | Refuses a `commandId` already applied to the order |
| 80 | `CheckExpectedVersionTask` | Optional version guard |
| 100 | `ValidateExecutionTask` | orderId, execId, lastQty > 0, lastPx > 0. The instrument (symbol or securityId) must not contradict the order's (SPEC-0069). The order must be **LIVE** and not a client order |
| 200 | `CalculateOrderQuantitiesTask` | Computes `cumQty`, `leavesQty` and `avgPx` (below) |
| 300 | `DetermineOrderStateTask` | `leavesQty == 0` → FILLED, else stays LIVE |
| 400 | `PersistExecutionTask` | Refuses a redelivered `(orderId, execId)`. Stores the resulting `cumQty`/`leavesQty` on the execution, as a FIX ExecutionReport carries them |
| 500 | `UpdateOrderTask` | Writes the new quantities and state to the order |
| 600 | `PublishExecutionEventTask` | `appendExecutionEvent` with `PARTIAL_FILL` or `FILL`. Stages the order and the execution |
| 700 | `ProjectTask` | Runs projections, such as the order-execution projection that stages `OrderExecution` to `oms_order_executions`. See [Query API, Metamodel and Projections](https://github.com/tbaderts/oms/wiki/oms-core-query-api-and-projections) |
| 1000 | `RippleToParentTask` | On a market order placed from a client order: the client's `cumQty`, `leavesQty`, `avgPx` and state follow, in the same transaction |

```mermaid
sequenceDiagram
  participant V as Venue (simulator)
  participant P as ExecutionCommandProcessor
  participant M as Market order M
  participant C as Client order C (if any)
  participant A as OrderEventAppender

  V->>P: Kafka commands / ExecutionCreateCmd (M, 300 @ 170)
  P->>P: TreeLock: lock root C, then M
  P->>M: cumQty += 300, leavesQty, avgPx, LIVE or FILLED
  P->>A: appendExecutionEvent(M, PARTIAL_FILL or FILL)
  A-->>P: version, outbox: oms_orders, oms_executions
  P->>A: ProjectTask stages OrderExecution to oms_order_executions
  P->>C: RippleToParentTask: cumQty, leavesQty, avgPx, FILLED when nothing open
  P->>A: appendOrderEvent(C, PARTIAL_FILL or FILL, cause M:version)
```

A fill on a standalone order stops after the projection. On a placed market order the client order
changes in the same transaction, so the client never shows a fill its market order does not.

### Quantity maths

- `cumQty = previous cumQty + lastQty`. A fill that would make `cumQty > orderQty` is refused.
- `leavesQty = orderQty − cumQty`.
- `avgPx = (Σ stored fills' lastQty × lastPx + this fill's) / cumQty`. It is summed from stored fills
  (`sumNotionalByOrderId`) rather than kept as a running average, so it stays exact.

Every quantity and price uses `decimal(18,8)` (SPEC-0039):

- Quantities use `RoundingMode.UNNECESSARY`. Sums of inputs at that scale never need rounding, so
  any rounding would be a bug and fails loudly instead.
- `avgPx` is a quotient and uses `HALF_EVEN`.

A partial fill leaves the order LIVE. LIVE→LIVE is deliberately not a transition, so
`DetermineOrderStateTask` only consults the state machine when the state actually changes. An earlier
version asked anyway, and partial fills were dropped as a result.

If the pipeline fails, the transaction is rolled back. A concurrency failure is rethrown
(`PipelineResults.rethrowConcurrencyFailure`), so Kafka retries it instead of acknowledging a refusal.

## Cancel and replace on one order

A cancel request puts the order in PCXL and publishes it; the venue answers with `OrderCancelCmd`
or `OrderCancelRejectCmd`. A replace works the same way with PMOD:

```mermaid
sequenceDiagram
  participant Cl as Client (REST)
  participant Core as oms-core
  participant V as Venue (simulator)

  Cl->>Core: OrderCancelRequestCmd
  Core->>Core: cancelState PCXL, CXL_REQUEST event
  Core->>V: Kafka oms_orders / OrderMessage (PCXL)
  alt venue cancels
    V->>Core: Kafka commands / OrderCancelCmd
    Core->>Core: state CXL, leavesQty 0, CXL event
  else venue refuses
    V->>Core: Kafka commands / OrderCancelRejectCmd
    Core->>Core: cancelState REJ, CXL_REJ event, order stays LIVE
  end
  Cl->>Core: OrderReplaceRequestCmd (orderQty and/or price)
  Core->>Core: cancelState PMOD, pendingOrderQty/pendingPrice, REPLACE_REQUEST
  Core->>V: Kafka oms_orders / OrderMessage (PMOD, pending values)
  V->>Core: Kafka commands / OrderReplaceCmd
  Core->>Core: pending values applied, cancelState cleared, REPLACE event
```

A fill can arrive while a request is pending. A replace whose pending quantity is now below `cumQty`
is refused when the venue confirms it, and an order filled in full is no longer cancellable.

## Busts, whacks and corrections: `ExecutionLifecycleCommandProcessor`

SPEC-0030 takes one execution off an order again:

- `ExecutionBustCmd`: the venue broke the trade (FIX ExecType H), event `EXEC_BUST`.
- `ExecutionWhackCmd`: an operator cancelled it, event `EXEC_WHACK`.
- `ExecutionCorrectCmd`: a correcting execution with its own `execId`, `lastQty` and `lastPx`
  replaces it, naming the original in `execRefId` (ExecType G), event `EXEC_CORRECT`.

| Order | Task | What it does |
|---|---|---|
| — | `TreeLock` | Root first, then the order, before the pipeline |
| 75 | `DeduplicateCommandTask` | Refuses a command id the order already applied |
| 80 | `CheckExpectedVersionTask` | The optional expected version |
| 100 | `ValidateExecutionLifecycleTask` | The execution exists and is APPLIED; a correction's values and `execId` are sound and do not overfill the order or its client |
| 200 | `ApplyExecutionLifecycleTask` | Recomputes the order without the execution (plus the correcting one): `cumQty`, `leavesQty`, `avgPx` from the executions still applied; FILLED ↔ LIVE; saves |
| 500 | `RecordExecutionLifecycleTask` | `OrderEventAppender.recordExecutionLifecycle`: the event, the execution's new status and `busted_at_version`, the record on `oms_executions` |
| 700 | `ProjectTask` | The `OrderExecution` with ExecType H or G and `execRefId` on `oms_order_executions` |
| 1000 | `RippleToParentTask` | The client order: `CHILD_EXEC_BUST` or `CHILD_EXEC_CORRECT` |

```mermaid
sequenceDiagram
  participant Op as Venue or operator
  participant P as ExecutionLifecycleCommandProcessor
  participant M as Order M
  participant A as OrderEventAppender
  participant C as Client order (if any)

  Op->>P: ExecutionBustCmd(orderId M, executionId E1)
  P->>P: TreeLock, dedupe, expected version
  P->>P: validate: E1 exists and is APPLIED
  P->>M: cumQty -= E1.lastQty, avgPx from applied fills, FILLED -> LIVE if reopened
  P->>A: recordExecutionLifecycle(M, E1, EXEC_BUST)
  A-->>P: E1 BUSTED at version v, oms_executions: ExecType H, execRefId E1
  P->>A: ProjectTask: OrderExecution ExecType H to oms_order_executions
  P->>C: RippleToParentTask: cumQty, avgPx, state follow
  P->>A: appendOrderEvent(C, CHILD_EXEC_BUST, cause M:v)
```

A finished order (CXL, EXP, REJ) keeps nothing open after a bust: its `cumQty` falls but its
`leavesQty` stays 0 and its state stays. A FILLED order with quantity reopened goes back to LIVE.
`OrderReplayService.executionsAt` excludes busted and corrected fills, so a replay at any version
shows the fills that counted then.

A refused bust (no `orderId`, unknown execution, an execution already busted, a correction that
would overfill) is a 400 `urn:oms:error:execution-refused` on REST and a refusal in the command log.

## Expiry and end of day

`EndOfDayScheduler` runs two jobs on its **own thread**, not on Spring's shared scheduler, which
also drains the outbox. Only the instance holding the `SCHEDULER` leadership runs them (see
[Persistence, Partitioning and Archiving](https://github.com/tbaderts/oms/wiki/oms-core-persistence-and-archiving)):

- **GTD expiry**, every `oms.end-of-day.gtd-poll-interval-ms` (1 min). `OrderExpiryService` expires
  GTD orders whose `expireTime` has passed.
- **End of day**, daily at `oms.end-of-day.time` in `oms.end-of-day.zone` (default `17:00`
  `America/New_York`). There is no trading calendar. `EndOfDayService.run(cutoff)` does two steps:
  1. Expires the DAY orders still open, including orders with no time in force, which is the FIX
     default.
  2. Closes every FILLED/CXL/REJ/EXP order whose last event is before the cutoff, plus those just
     expired. An order changed after the cutoff waits for the next end of day.

Each expiry or close is an `OrderExpireCmd` or `OrderCloseCmd`, dispatched through `CommandDispatcher`
with `CommandOrigin.scheduler(...)` and principal `oms-core:end-of-day`. The command id is derived
from the order and the day, for example `EOD-<orderId>-<yyyyMMdd>`, so a rerun, or a run that overlaps
a leadership change, is refused as a duplicate. One order's failure never stops the run.

Metrics:

- `oms.end-of-day.orders{step=expire|close}` counts applied changes.
- `oms.end-of-day.failures{step=…}` counts failures, which are retried on the next run.

Disable both jobs with `oms.end-of-day.enabled=false`.

## Who sends these commands

In the local stack, the [Exchange Simulator](https://github.com/tbaderts/oms/wiki/services-exchange-simulator) plays the venue. It
sends `OrderAcceptCmd`, `ExecutionCreateCmd`, `OrderRejectCmd`, `OrderCancelCmd`,
`OrderCancelRejectCmd` and `OrderReplaceCmd` on the `commands` topic in reaction to each market
order's `OrderMessage`. It does not send busts or corrections. Clients, such as the
[OMS UI](https://github.com/tbaderts/oms/wiki/services-oms-ui), send `OrderCreateCmd`, `OrderPlaceCmd`, `OrderCancelRequestCmd` and
`OrderReplaceRequestCmd` over REST; busts, whacks and corrections arrive over REST or Kafka.

## Tests

In `oms-core/src/test/java/org/example/oms/integration`:

- `OrderLifecycleIntegrationTest`, `OrderCommandQueryIntegrationTest`.
- `ExecutionLifecycleIntegrationTest`, `FillWriteSetIntegrationTest`.
- `ExecutionBustIntegrationTest`, `ExecutionCorrectionIntegrationTest`,
  `ExecutionLifecycleKafkaIntegrationTest`, `ExecutionLifecycleConcurrencyIntegrationTest`.
- `MarketOrderReplaceIntegrationTest`.
- `ExchangeWorkflowIntegrationTest`, `ExecutionInstrumentIntegrationTest`.
- `DecimalPrecisionIntegrationTest`.
- `OrderExpiryCloseIntegrationTest`, `EndOfDayIntegrationTest`.

State machines are covered in `common/state/*Test`.
