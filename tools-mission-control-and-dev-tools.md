# Mission Control and Developer Tools

## Mission Control (`mission-control/`)

Mission Control (SPEC-0055) is a Node 22 + TypeScript app with a Vite/React UI and a Node server. It
runs a **paced load** against oms-core and reports how long each step of an order took.

### How a run works

1. **Preflight** (`run/Preflight`). The target host must be in `MC_ALLOWED_HOSTS`, and oms-core,
   Kafka and the Schema Registry must answer. Nothing is sent otherwise.
2. **Load generator** (`run/LoadGenerator`). Creates orders through oms-core's REST command API at a
   fixed rate, up to 200 orders/s for up to 600 s, from an order template.
3. **Tracking** (`kafka/EventConsumer`, `run/OrderTracker`). Follows each order on `oms_orders` and
   `oms_order_executions` until it is filled, rejected or cancelled.
4. **Statistics** (`run/RunStats`). Exact percentiles over all samples, measured from the moment the
   order was **due** to be sent:

   | Figure | Until |
   |---|---|
   | Time to OMS ack | the REST create answers 201 |
   | Time to market | the first `OrderMessage` (UNACK) is seen |
   | Time to order live | the `OrderMessage` with state LIVE is seen |
   | Time to first fill | the first `OrderExecution` is seen |
   | Time to filled | the `OrderMessage` with state FILLED is seen |

   It also records oms-core's own SLA checkpoint deltas carried on `OrderMessage`. See
   [Observability](https://github.com/tbaderts/oms/wiki/operations-observability).
5. **Storage.** Finished runs are kept in `MC_DATA_DIR` (`./data`) and listed under *Runs*.

A run that reaches under 95 % of the target rate, or whose p99 send lateness exceeds 50 ms, is
flagged **generator-limited**. Its figures then describe Mission Control, not the OMS. The figures
also include Kafka delivery to Mission Control and record decoding. Run against an otherwise idle
stack.

### AI investigation

This is optional. With `ANTHROPIC_API_KEY` set (or `MC_AI_PROVIDER=openai|local` and the matching
settings), a run's page answers questions. The agent's tools are:

- the run summary and the slowest orders;
- an order's event history from oms-core's query API;
- Mimir (PromQL) and Loki (LogQL) queries limited to the run's window.

It is capped at 20 steps. Without a key, everything else still works.

### Running and security

```bash
cd mission-control
npm install
npm run dev               # API on http://127.0.0.1:8097, UI on http://localhost:5181
npm run build && npm start
npm run typecheck && npm test
npm run e2e -- --rate 20 --duration 60 --out run.json   # against the live stack
```

`e2e` exits 0 only if every order filled with one sample per figure and the generator kept the rate.

The server binds to **127.0.0.1** only. It accepts POSTs only with `Content-Type: application/json`,
and only from its own UI origin when an `Origin` header is present, so a web page in your browser
cannot start a run.

Port **8097** is also the documented port of the knowledge server's `kb-explorer` UI. Do not run both
with defaults. Change one with `MC_PORT`.

Configuration: `MC_PORT`, `MC_ALLOWED_HOSTS`, `MC_KAFKA_BROKERS`, `MC_SCHEMA_REGISTRY_URL`,
`MC_ORDER_TOPIC`, `MC_ORDER_EXECUTION_TOPIC`, `MC_MIMIR_URL`, `MC_LOKI_URL`, `MC_DATA_DIR` and
`MC_AI_*`, validated in `src/server/config.ts`.

For more realistic fills during a run, set `SIMULATOR_FILL_SLICES` and `SIMULATOR_FILL_DELAY` on
the [Exchange Simulator](https://github.com/tbaderts/oms/wiki/services-exchange-simulator). For a scripted run inside the JUnit suite,
see the load suite in [Testing Strategy](https://github.com/tbaderts/oms/wiki/testing-testing-strategy).

## REST request templates

- `oms-core/rest.http`: runnable examples for every oms-core endpoint (VS Code REST Client or the
  IntelliJ HTTP client).
- `tools/api-templates/orders.http` and `lifecycle.http`: command templates for new orders and
  lifecycle commands. They use `{{$guid}}` for a fresh `clOrdId`, `{{$datetime iso8601}}`, and file
  variables (`@baseUrl = http://localhost:8090`, `@sessionId`, `@account`). Symbols and prices match
  the simulator's reference prices, so LIMIT orders are accepted. The header comment still mentions
  the developer cockpit, which now lives outside this repository.

## RSocket debugging

`tools/rsc-0.9.1.jar` is the `rsc` RSocket command-line client. Use it to subscribe to the streaming
service by hand:

```bash
java -jar tools/rsc-0.9.1.jar --stream --route orders.stream --dataMimeType application/json \
  --data '{"filters":[{"field":"symbol","operator":"EQ","value":"INTC"}],"includeSnapshot":true}' \
  ws://localhost:7000/trade-blotter/stream
```

The data above is the sample `StreamFilter` in `tools/filter-intc.json`.
`oms-streaming-service/docs/FILTERED_STREAMING.md` has more examples. They still use the older URL
`ws://localhost:7000/rsocket`, but the configured mapping path is `/trade-blotter/stream`. See
[Streaming Service](https://github.com/tbaderts/oms/wiki/services-streaming-service).

## Stooq end-of-day converter

`tools/stooq-eod/stooq_eod.py` (Python 3.10+, standard library only, tested by
`test_stooq_eod.py`) turns Stooq daily downloads into the price service's end-of-day CSV
(`symbol,date,close,previousClose,currency`) for `<data-dir>/eod/`. Stooq is behind a browser check,
so you download by hand. The tool never contacts Stooq. See [Price Service](https://github.com/tbaderts/oms/wiki/services-price-service).

## Developer cockpit and knowledge server

Both live in their own repositories, cloned next to this one; this repository only configures them.

- **`cockpit.yaml`** (SPEC-0076) is the developer cockpit's project file
  ([developer-cockpit](https://github.com/tbaderts/developer-cockpit)). Everything OMS-specific the
  cockpit shows comes from it: the knowledge-base root and its checker script, the spec CLI
  (`specs/tools/spec.mjs`), the contract paths, the code-generation commands, and more. The cockpit
  re-reads the file when it changes. `knowledgeBase.additionalRoots: [openwiki]` shows this generated
  wiki as its own section of the cockpit's folder tree, after the knowledge base.
- **The knowledge server** ([knowledge-server](https://github.com/tbaderts/knowledge-server),
  `kb-server` and `kb-explorer`, SPEC-0080) serves two repositories: `oms-knowledge-base` and
  `openwiki`. Its MCP endpoint `http://localhost:8091/mcp` is registered as `knowledge` in
  `.mcp.json` and `.vscode/mcp.json`, and the cockpit's KB chat (`knowledgeBase.serverUrl`) uses the
  same endpoint, falling back to local search without it. See
  `oms-knowledge-base/tools/knowledge-server.md`.
- **`tools/spec-hooks/check-hooks.test.mjs`** (SPEC-0081, `node --test`) checks that the spec
  workflow's Claude Code hooks are registered in `.claude/settings.json` and behave as intended. Their
  deny rules live in `specs/config.json`. See
  [Spec-Driven Development Workflow](https://github.com/tbaderts/oms/wiki/workflows-spec-driven-development).

## Knowledge-base checker

`tools/okf-check` (Node 22.18+) validates `oms-knowledge-base/` as an Open Knowledge Format bundle
against the project conventions in `oms-knowledge-base/okf-conventions.md`:

```bash
npm --prefix tools/okf-check install       # first time
node tools/okf-check/okf-check.mjs oms-knowledge-base [--json] [--fix-indexes [--dry-run]]
```

Exit codes: 0 means conformant, 1 means errors (warnings never fail), 2 means a usage error.
`check-kb-refs.mjs` checks references into the knowledge base.

## Retrieval golden queries

`tools/retrieval-evals/oms-golden-queries.yaml` is the golden query set for the knowledge server's
retrieval evaluation (moved here by SPEC-0080). It holds queries with expected documents, and
baseline floors **recall@5 ≥ 0.90** and **MRR ≥ 0.80**. It runs from a `knowledge-server` checkout
next to this repository with `./gradlew test --tests '*RetrievalEvalTest'`, pointing
`-Pkb.eval.repository` and `-Pkb.eval.golden` here. See
[Spec-Driven Development Workflow](https://github.com/tbaderts/oms/wiki/workflows-spec-driven-development) for how the knowledge
base is used.
