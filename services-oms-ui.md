# OMS UI

`oms-ui` (port **8080**) serves the **OMS Admin Tool**, a React 19 + TypeScript single-page app built
with AG Grid. The Spring Boot side is a **thin shell**: it never proxies business data. The browser
calls **oms-core** directly over REST and the **streaming service** directly over RSocket/WebSocket.

The container view is in the knowledge base's
[C4 Model](https://github.com/tbaderts/oms/blob/main/oms-knowledge-base/architecture/context/c4-model.md). Inside it:

```mermaid
flowchart LR
  core["oms-core :8090"]:::container
  str["oms-streaming-service :7000"]:::container
  price["oms-price-service :8098"]:::container
  subgraph spa["Browser: React SPA (frontend/src)"]
    tabs["App.tsx tabs: orders, executions, orderEntry, outbox, deadLetters"]
    blot["Blotters (AG Grid) metamodel-driven columns, FilterBuilder"]
    entry["Order entry"]
    hist["OrderHistory, DetailModal"]
    ops["Outbox and dead-letter monitors"]
  end
  subgraph shell["oms-ui :8080 (Spring Boot shell)"]
    cfg["ConfigController /api/config"]
    md["MarketDataController PriceServiceClient"]
  end
  tabs --> blot & entry & hist & ops
  spa --"REST /api/config" --> cfg
  blot --"REST /api/query/search, /executions/search, /api/v1/metamodel" --> core
  blot --"RSocket over WebSocket /trade-blotter/stream" --> str
  entry --"REST /api/command/execute (OrderCreateCmd)" --> core
  entry --"REST /api/market-data/*" --> md
  md --"REST /api/market-data/*" --> price
  hist --"REST /api/query/orders/{id}/events, /commands" --> core
  ops --"REST /api/query/admin/**" --> core

  classDef container fill:#438dd5,stroke:#2e6295,color:#fff
```

The Spring Boot shell serves the SPA and two small APIs; business data never passes through it. The
only server-side hop is the market-data proxy, so the price service needs no CORS.

## Spring Boot shell (`src/main/java/org/example/omsui`)

| Piece | What it does |
|---|---|
| `controller/ConfigController` `GET /api/config` | Runtime configuration for the SPA: app name, oms-core base URL, streaming URL, the order-entry session id, and feature flags (`quotes-enabled`, `quote-requests-enabled`, `streaming-enabled`). The same build can be pointed at any environment without rebuilding |
| `controller/HealthController` `GET /api/health` | Health |
| `config/WebConfig` | Forwards SPA routes to `index.html` |
| `marketdata/MarketDataController` (+ `PriceServiceClient`) | Implements the market-data API from `oms-marketdata-api.yml` (instrument lookup and quotes) by forwarding to oms-price-service. Validates parameters locally. Answers **503** when the price service cannot be reached, and order entry then accepts a hand-typed symbol |

Configuration (environment variables): `OMS_API_BASE_URL` (default `http://localhost:8090`),
`OMS_STREAMING_URL` (`ws://localhost:7000/trade-blotter/stream`), `OMS_UI_STREAMING_ENABLED`
(true), `OMS_UI_QUOTES_ENABLED` and `OMS_UI_QUOTE_REQUESTS_ENABLED` (false), `OMS_UI_SESSION_ID`
(`OMS-UI`), and `PRICE_SERVICE_URL` (`http://localhost:8098`). These URLs are what the **browser**
uses, so in compose they point at host ports. oms-core's CORS allows `http://localhost:8080`.

### Build

`build.gradle` uses the node-gradle plugin, which provisions Node 22 and npm. It runs `npmInstall`
(`--legacy-peer-deps`), then `buildReact`, then `copyReactBuild` into the static resources, then
`bootJar`. A single `./gradlew build` therefore produces a jar containing the SPA. The module
includes oms-contracts for the market-data models. Its Docker image builds the jar inside Docker,
with oms-contracts as a named build context.

## Frontend (`frontend/src`)

### Tabs

`App.tsx` defines the tabs `orders`, `executions`, `orderEntry`, `outbox` and `deadLetters`. A
`quotes` and a `quoteRequests` tab sit behind feature flags. Views are mounted the first time they are
shown and then kept mounted. Switching tabs or modes therefore never re-downloads a snapshot and
never loses a REST blotter's page, filter or open detail.

### Metamodel-driven blotters

Columns, filter controls and value types come from oms-core's metamodel API (`/api/v1/metamodel`):

- `BackendMetamodelApiService` fetches it, `MetamodelCacheService` caches it, and
  `MetamodelMappingService` maps it to grid columns. See
  [Query API, Metamodel and Projections](https://github.com/tbaderts/oms/wiki/oms-core-query-api-and-projections).
- `FilterBuilder` produces conditions in oms-core's `field__op` filter language.
- `ColumnSelector` chooses columns, persisted by `ColumnConfigService` and `BlotterStateService`.
- `DetailModal`, `DetailPanel` and `JsonTree` show a row in full.
- `OrderHistory` shows an order's event log (`/api/query/orders/{id}/events`) and command log
  (`/api/query/orders/{id}/commands`).

### Two data modes

| Mode | Components | Source |
|---|---|---|
| **History (REST)** | `OrderBlotter`, `ExecutionBlotter`, `Blotter` | `OMSApiService` → `/api/query/search` and `/api/query/executions/search`, with server-side paging, sorting and filtering |
| **Live (streaming, default)** | `StreamingOrderBlotter`, `StreamingExecutionBlotter`, `StreamingBlotter` | `RSocketStreamingService` → the streaming service. A snapshot first, then live events |

Live mode is built for high event rates (SPEC-0057):

- **Request-n flow control.** The client requests events in batches and asks for more only after
  processing half a batch, so at most one batch is outstanding and a slow blotter back-pressures the
  server.
- **`rowStore`** keeps rows outside React state, with O(1) updates. It evicts the least recently
  updated row beyond a cap and computes one AG Grid add/update/remove delta.
- **`frameScheduler`** applies all events received since the last frame in a single grid
  transaction before the next paint.
- **`streamedFields`** (`config/streamedFields.json`) lists the fields the streaming DTOs carry. A
  column the stream cannot fill is hidden in live mode but kept for history mode. The streaming
  service's `StreamedFieldsTest` keeps the list honest.

Filters in live mode are sent to the streaming service as `StreamFilter` conditions (EQ, BETWEEN, …).
See [Streaming Service](https://github.com/tbaderts/oms/wiki/services-streaming-service).

### Order entry (SPEC-0072)

`OrderEntry` and `orderTicket.ts` hold the order ticket. The ticket validates the same rules as
oms-core's `ValidateOrderTask`: required fields, a positive quantity, a price for LIMIT orders and a
stopPx for STOP orders. Invalid tickets never leave the browser. The ticket becomes an
`OrderCreateCmd` with `sessionId = OMS_UI_SESSION_ID`, posted to `/api/command/execute`. oms-core's
answer (201 with orderId, or a refusal reason) is read back into the form. `MarketDataService` looks up
instruments and quotes through oms-ui's `/api/market-data/*`.

### Operator views (SPEC-0075)

`OutboxView` and `DeadLetterView` use oms-core's read-only admin API (`/api/query/admin/outbox/*`
and `/api/query/admin/dead-letters/*`). They show waiting or parked outbox rows and dead-lettered
records with their decoded value and failure headers. See
[Kafka Error Policy and Dead Letters](https://github.com/tbaderts/oms/wiki/integrations-kafka-error-policy-and-dead-letters).

### Auth

`ApiClient` (Axios) injects an OAuth bearer token from `AuthTokenService`, which keeps it in
`sessionStorage` and falls back to memory. The token is entered through `AuthorizeModal`. oms-core
does not enforce authentication today.

## Running and testing

```bash
cd oms-ui/frontend && npm start          # dev server on :3000 with hot reload
cd oms-ui && ./gradlew bootRun           # shell on :8080
cd oms-ui && ./gradlew build             # React + jar
cd oms-ui/frontend && npm test -- --watchAll=false --ci   # Jest + React Testing Library
docker compose up -d --build oms-ui      # http://localhost:8080
```

**Load harness.** Open the app with `?loadHarness&domain=Order&rate=2000&duration=60&keys=10000&maxRows=2000`.
A real `StreamingBlotter` reads a synthetic stream (`loadHarness/`). The page reports ingest lag,
frame intervals, long tasks and heap use, and sets `window.__omsLoadResult`. Run it on the production
build in Chrome.

The `npm audit` warnings come from react-scripts build tooling, and the project accepts that risk.
