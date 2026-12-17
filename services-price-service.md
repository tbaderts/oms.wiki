# Price Service

`oms-price-service` (port **8098**, SPEC-0079) owns market data for the OMS. It is the **only**
service that holds the provider key (`ALPHAVANTAGE_API_KEY`) and the **only** caller of the provider,
Alpha Vantage. The provider's free tier is very limited (25 requests a day, 5 a minute), so the
service is built around never wasting a request and always having an answer.

The container view is in the knowledge base's
[C4 Model](https://github.com/tbaderts/oms/blob/main/oms-knowledge-base/architecture/context/c4-model.md). Inside it:

```mermaid
flowchart LR
  sim["oms-exchange-simulator"]:::container
  ui["oms-ui (Spring shell)"]:::container
  av["Alpha Vantage"]:::ext
  vol[("volume price-data /data instruments, closes, eod/*.csv")]:::ext
  subgraph api["API"]
    ctl["MarketDataController PriceExceptionHandler"]
  end
  subgraph app["Application"]
    svc["PriceService TtlCache"]
    budget["RequestBudget"]
    sched["PriceSchedule, ReferenceDataRefresher"]
  end
  subgraph data["Data"]
    cat["InstrumentCatalog"]
    eod["EndOfDayStore"]
    prov["AlphaVantageProvider"]
  end
  sim --"REST GET /api/market-data/quotes/{symbol}" --> ctl
  ui --"REST /api/market-data/instruments, /quotes" --> ctl
  ctl --> svc
  svc --> budget
  svc --> eod & cat
  svc --"within budget" --> prov
  sched --> prov
  prov --"HTTPS query API (ALPHAVANTAGE_API_KEY)" --> av
  cat & eod --"files" --> vol

  classDef container fill:#438dd5,stroke:#2e6295,color:#fff
  classDef ext fill:#8a8a8a,stroke:#6b6b6b,color:#fff
```

Every call to the provider goes through the request budget, and every answer can fall back to the
local end-of-day store, which is why a missing key or an exhausted quota degrades quotes rather than
failing them.

## Consumers

| Consumer | Uses |
|---|---|
| [Exchange Simulator](https://github.com/tbaderts/oms/wiki/services-exchange-simulator) | `GET /api/market-data/quotes/{symbol}` as the venue's reference price |
| [OMS UI](https://github.com/tbaderts/oms/wiki/services-oms-ui) backend | Forwards order-entry instrument lookup and quotes |

## API

Specified in `oms-contracts/src/main/openapi/oms-marketdata-api.yml`. The models are generated in
oms-contracts, and this module generates only the server interface.

| Endpoint | Answer |
|---|---|
| `GET /api/market-data/instruments?query=` | Instruments matching the query, from the **local instrument list**. Never a provider call |
| `GET /api/market-data/quotes/{symbol}` | A `Quote` with a `source` and an optional `notice` |

`source` is one of:

- `ALPHA_VANTAGE`: a live answer.
- `END_OF_DAY`: the last known close; `asOf` is its date.
- `REFERENCE_DATA`: the instrument list.
- `BUILT_IN`: no longer produced.

Provider limits and failures **never fail a request**. They downgrade it to an end-of-day answer whose
`notice` explains why.

## Quotes

`PriceService.quote(symbol)` tries these in order:

1. **Cache.** Live answers only, including "no quote", kept for `quote-ttl` (15 min).
2. **Provider.** Used when a key is configured, the request budget allows it, and, once the full
   listing has been downloaded, the symbol is listed. It sends one `GLOBAL_QUOTE` request. The free
   quote has the last price, the day's range and the change, but no bid or ask. A live quote is also
   **written to the end-of-day store**, so it becomes the fallback later.
3. **End-of-day store.** The last known close, with a notice. End-of-day answers are **not cached**,
   so live prices come back as soon as the budget allows.

Cache misses for one symbol are served one at a time, so concurrent requests for it cost one provider
request. A slow answer for one symbol does not hold up others. No request is spent on a blank symbol.

## Request budget

`RequestBudget` allows at most `PRICE_BUDGET_DAILY` (25) requests a day and `PRICE_BUDGET_PER_MINUTE`
(5) in any sliding 60 s.

- The day resets at 00:00 in `reset-zone` (UTC). Alpha Vantage does not document its own reset.
- A rate-limit answer from the provider marks the **rest of the day as spent**, so no further request
  is wasted.
- With a state file (`yyyy-MM-dd,used`), the day's usage survives a restart.

`AlphaVantageProvider` treats each of these as "provider unavailable":

- An HTTP error or a timeout.
- Alpha Vantage's rate-limit reply, which is HTTP **200** with a `Note`/`Information` JSON member
  even when CSV was requested.

The key is never logged (requests are logged by function, not URL) and never passed on, not even in
provider messages that echo it.

## End-of-day store

`EndOfDayStore` keeps the last close per symbol from three sources:

| Origin | Location | Precedence |
|---|---|---|
| `SEED` | `seed/eod-prices.csv` on the classpath: the simulator's demo prices | Never wins over the others, whatever its date. Its notice says so |
| `FILE` | `<dataDir>/eod/*.csv`, dropped in by an operator. Changes are picked up by `PriceSchedule` | The most recent date wins |
| `LEARNED` | `<dataDir>/learned-closes.csv`, written from every live quote | Wins a tie on date, since it is live data |

The format is `symbol,date,close[,previousClose[,currency]]` with a header row and ISO dates. A
malformed row is skipped and logged with its line number. The rest of the file is still used.

`tools/stooq-eod/stooq_eod.py` converts manually downloaded Stooq daily archives into this format.
It uses the standard library only and never contacts Stooq, whose downloads sit behind a browser
check. It keeps US symbols, strips `.US`, and writes `USD`.

## Instrument list

`InstrumentCatalog` answers searches from `<dataDir>/instruments.csv`
(`symbol,name,type,region,currency`). Before the first download it uses `seed/instruments.csv`, the
simulator's symbols. Search therefore works with no key and no network.

`ReferenceDataRefresher` replaces the list atomically with one `LISTING_STATUS` request (every active
US listing as CSV) when the list is older than `refresh-interval` (1 day) and the budget allows. If the
provider cannot answer, the current list stays.

`PriceSchedule` checks hourly, first shortly after startup. It also watches the EOD folder. Disable it
with `oms.price.reference.scheduled=false`, which tests use to count provider requests.

## Data and configuration

| Setting | Default | Notes |
|---|---|---|
| `ALPHAVANTAGE_API_KEY` | none | Without it every quote is end-of-day. Local secret in the root `.env` |
| `ALPHAVANTAGE_BASE_URL` | `https://www.alphavantage.co` | |
| `PRICE_DATA_DIR` | `./data` (compose: `/data`, volume `price-data`) | `instruments.csv`, `learned-closes.csv`, `eod/`, budget state |
| `PRICE_BUDGET_DAILY` / `PRICE_BUDGET_PER_MINUTE` | 25 / 5 | |

## Metrics

`PriceMetrics` registers:

- `oms.price.requests{kind,source,outcome}`: every search or quote, by where its answer came from and
  why.
- `oms.price.provider.budget.remaining`: provider requests left today, as a gauge.

They appear as `oms_price_*`. The service exports telemetry over OTLP like the other services. See
[Observability](https://github.com/tbaderts/oms/wiki/operations-observability).

## Running

```bash
cd oms-price-service
./gradlew build && ./gradlew bootRun          # http://localhost:8098, data in ./data
curl 'http://localhost:8098/api/market-data/instruments?query=micro'
curl http://localhost:8098/api/market-data/quotes/MSFT
```

In compose, build the jar first (`./gradlew bootJar`), because the image copies it from
`build/libs`.
