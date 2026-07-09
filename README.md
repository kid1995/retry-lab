# retry-lab

A self-contained Spring Boot lab for experimenting with HTTP retry strategies, Kafka consumer resilience, and retry storm formulas. Built to answer one question:

> **Do you need `spring-retry`, or is a plain OpenFeign `Retryer` + `ErrorDecoder` enough?**

This branch (`main`) implements the **native OpenFeign** approach: a custom `ErrorDecoder` maps transient HTTP errors (502/503/504) into a `RetryableException`, and Feign's own `Retryer.Default` handles the retry — no `spring-retry`, no AOP proxy, no extra dependency.

See the `spring-retry-approach-a` branch for the alternative: wrapping the Feign call in a `spring-retry` `RetryTemplate`.

---

## What this lab proves

| Claim | Evidence |
|---|---|
| Spring Cloud OpenFeign defaults to `Retryer.NEVER_RETRY` | Run with `--spring.profiles.active=no-retry`, hit `GET /scenario/503` — fails in ~20ms, 1 attempt |
| A custom `ErrorDecoder` + native `Retryer.Default` can retry 503s without `spring-retry` | Default profile, `GET /scenario/recovery` recovers on the 3rd attempt |
| Retry storm: calls to the deepest node = `maxAttempts^(depth-1)` | `GET /scenario/storm/4` shows 27 calls |
| Chain depth ≥ 3 risks a Kafka zombie consumer (exceeding `max.poll.interval.ms`) | `GET /scenario/formula/4` shows ❌ at depth 3 |

---

## Libraries

| Library | Why |
|---|---|
| `spring-boot-starter-web` | REST endpoints for scenarios, simulation, and stats |
| `spring-cloud-starter-openfeign` | HTTP client to call the downstream (or self). Demonstrates `Retryer.NEVER_RETRY` default, and hosts the custom `Retryer`/`ErrorDecoder` override |
| `spring-kafka` | Kafka producer + listener. Shows how retry blocks the consumer thread |
| `micrometer-registry-prometheus` | Metrics at `/actuator/prometheus` for future dashboarding |
| `wiremock-standalone` (test) | Simulates slow/failing downstream in timing tests without network |

---

## Project structure

```
retry-lab/
├── docker-compose.yml               # Kafka (apache/kafka:4.3.0, KRaft mode — no ZooKeeper)
├── build.gradle
├── src/main/java/com/example/retrylab/
│   ├── RetryLabApplication.java     # @SpringBootApplication + @EnableFeignClients
│   │
│   ├── config/
│   │   ├── AppProperties.java          # Typed config binding (app.retry.*, app.kafka.*)
│   │   ├── FeignRetryConfiguration.java# Global Retryer + ErrorDecoder beans, property-gated
│   │   ├── FeignRetryErrorDecoder.java # Maps 502/503/504 → RetryableException
│   │   └── LoggingRetryer.java         # Wraps Retryer.Default to keep attempt logging/stats
│   │
│   ├── downstream/
│   │   ├── SimulationState.java     # Thread-safe simulation state (status queue, delay)
│   │   ├── DownstreamController.java# GET /downstream/response — returns configured status
│   │   │                            # POST /downstream/configure — sets status sequence + delay
│   │   ├── DownstreamClient.java    # @FeignClient(url="${app.downstream-url}") — the HTTP client
│   │   └── DownstreamAdapter.java   # call() — retry (or its absence) is decided entirely by
│   │                                # which Retryer bean got wired at startup
│   │
│   ├── scenario/
│   │   ├── ScenarioController.java  # REST endpoints to trigger each scenario
│   │   └── ScenarioService.java     # Orchestrates: configures SimulationState → calls adapter
│   │
│   ├── kafka/
│   │   └── KafkaScenario.java       # Producer: sendScenario() / Consumer: @KafkaListener
│   │
│   └── stats/
│       ├── CallStats.java           # AtomicLong counters for calls/retries/successes/failures
│       └── StatsController.java     # GET /stats, DELETE /stats (reset)
│
├── src/main/resources/
│   ├── application.yml                   # All config (ports, timeouts, retry params, Kafka)
│   ├── application-no-retry.yml          # Profile: app.retry.enabled=false (Retryer disabled)
│   └── application-no-error-decoder.yml  # Profile: app.retry.error-decoder-enabled=false (decoder disabled)
│
└── src/test/java/com/example/retrylab/
    ├── RetryFormulaTimingTest.java   # 5 tests: prove backoff timing + retry counts with WireMock
    ├── RetryDisabledTimingTest.java  # 1 test: proves the no-retry baseline
    └── ErrorDecoderRequiredTest.java # 2 tests: proves the ErrorDecoder, not the Retryer, is the fix
```

---

## How it works

### Self-calling architecture

The app acts as **both client and downstream** in single-node mode:

```
curl → ScenarioController → ScenarioService
                                  ↓
                          DownstreamAdapter.call()
                                  ↓
                          DownstreamClient (Feign)
                                  ↓  HTTP GET (to itself!)
                          DownstreamController.respond()
                                  ↓
                          SimulationState.nextStatus() → 503 / 200 / delay
```

`SimulationState` is a shared `@Component`. `ScenarioService` configures it directly (no HTTP round-trip), then the Feign call hits the real HTTP stack so timeouts and retry behavior are genuine.

### Retry toggle — property + profile, not code

There are **two independent switches**, both config-driven, no recompiling needed:

```yaml
app:
  retry:
    enabled: true                          # gates the Retryer bean
    error-decoder-enabled: true            # gates the ErrorDecoder bean
    max-attempts: 3
    delay-ms: 100                          # period — first backoff interval
    max-period-ms: 1000                    # maxPeriod — backoff cap (native growth: period × 1.5^(attempt-1))
    retryable-statuses: [502, 503, 504]    # which HTTP statuses the decoder maps to RetryableException
    formula-timeout-ms: 1000               # T used only by the illustrative /scenario/formula/{depth} table
```

| Profile | Effect | Mechanism |
|---|---|---|
| (none, default) | Retry works | Both `Retryer` and `ErrorDecoder` beans active |
| `no-retry` (`application-no-retry.yml`) | No retry | `app.retry.enabled=false` → `Retryer.NEVER_RETRY` wired instead |
| `no-error-decoder` (`application-no-error-decoder.yml`) | No retry | `app.retry.error-decoder-enabled=false` → no custom decoder registered |

The last two rows reach the *same observable outcome* (exactly 1 attempt per call) through *different* mechanisms — see "Custom ErrorDecoder" below for why.

### Custom ErrorDecoder (the actual fix)

```java
public class FeignRetryErrorDecoder implements ErrorDecoder {
    private final Set<Integer> retryableStatuses; // from app.retry.retryable-statuses

    @Override
    public Exception decode(String methodKey, Response response) {
        int status = response.status();
        if (retryableStatuses.contains(status)) {
            return new RetryableException(status, "Transient HTTP status: " + status,
                    response.request().httpMethod(), null, null, response.request());
        }
        return new ErrorDecoder.Default().decode(methodKey, response);
    }
}
```

Feign's own `Retryer.Default` only intercepts `RetryableException` (I/O-level failures). By default it never sees HTTP 5xx responses — those are already decoded into a `FeignException` before the `Retryer` gets a chance. Mapping the response to `RetryableException` in the `ErrorDecoder` is what makes decoded HTTP errors retryable at all.

This is exactly what `ErrorDecoderRequiredTest` proves: with `app.retry.enabled=true` (Retryer fully wired) but `app.retry.error-decoder-enabled=false` (no custom decoder), a 503 still fails after exactly 1 attempt — the Retryer has nothing to act on. Spring Cloud OpenFeign doesn't expose a `retryable-status-codes` property itself; there's no config-only way to make 5xx retryable without *some* decoder in code. What you get for free via config is: which status codes that decoder treats as retryable (`app.retry.retryable-statuses`), and whether the decoder/retryer are registered at all.

### Why `ErrorDecoder.Default` alone isn't enough: the `Retry-After` gate

It's tempting to assume the stock `ErrorDecoder.Default` already retries 5xx responses on its own — it doesn't, except in one narrow case. Its actual `decode()` logic:

```java
// feign.codec.ErrorDecoder.Default
@Override
public Exception decode(String methodKey, Response response) {
    FeignException exception = errorStatus(methodKey, response);
    Date retryAfter = retryAfterDecoder.apply(firstHeaderPosition(response.headers(), RETRY_AFTER));
    if (retryAfter != null) {
        return new RetryableException(
                response.status(), exception.getMessage(), response.request().httpMethod(),
                exception, retryAfter, response.request());
    }
    return exception; // plain FeignException — the Retryer never sees this
}
```

The default decoder only produces a `RetryableException` — the one type `Retryer.Default.continueOrPropagate()` actually acts on — when the downstream response carries a `Retry-After` header. No header, no retry, regardless of status code. Most real APIs (and this lab's own `DownstreamController` simulator) never send `Retry-After` on a 502/503/504, so relying on `ErrorDecoder.Default` unmodified would silently disable retry for exactly the transient-error case this lab targets. `FeignRetryErrorDecoder` exists specifically to bypass that gate: it maps `app.retry.retryable-statuses` to `RetryableException` unconditionally, independent of any `Retry-After` header.

---

## Prerequisites

- Java 21+
- Gradle (wrapper included: `./gradlew`)
- Docker (for Kafka)

---

## Quick start — single node

```bash
# 1. Start Kafka (KRaft, no ZooKeeper)
docker compose up -d kafka

# 2. Run the app
./gradlew bootRun
# App starts on http://localhost:8080

# 3. Run scenarios (see Scenario Reference below)
```

If port 9092 is already in use by another Kafka instance, skip step 1 — the app will connect to the existing broker.

---

## Scenario reference

### Core comparison: retry enabled vs disabled

```bash
# Default profile (retry enabled) — 503 → 503 → 200, recovers on 3rd attempt
curl -s localhost:8080/scenario/recovery | jq .
# → elapsed_ms: ~375, actual_attempts: 3, success: true

# Always 503 — all attempts exhausted
curl -s localhost:8080/scenario/exhaustion | jq .
# → elapsed_ms: ~375 (= backoff sum), actual_attempts: 3, success: false
```

```bash
# Restart with: --spring.profiles.active=no-retry
curl -s localhost:8080/scenario/503 | jq .
# → elapsed_ms: ~20, actual_attempts: 1, success: false
```

### Timeout scenario (proves T in the formula)

```bash
# Downstream takes 2s, Feign read-timeout = 500ms → RetryableException per attempt
curl -s "localhost:8080/scenario/slow?downstreamDelayMs=2000" | jq .
# → elapsed_ms: ~1875 (3 × 500ms timeout + ~375ms backoff)
```

### Formula table (chain depth analysis)

```bash
curl -s localhost:8080/scenario/formula/4 | jq .
```

Sample output:
```json
"chain_table": [
  { "depth": 1, "expected_ms": 3375,   "kafka_safe": "✅ safe",                    "calls_to_deepest": 1  },
  { "depth": 2, "expected_ms": 10500,  "kafka_safe": "✅ safe",                    "calls_to_deepest": 3  },
  { "depth": 3, "expected_ms": 31875,  "kafka_safe": "❌ ZOMBIE — 31875ms > 30000ms limit", "calls_to_deepest": 9  },
  { "depth": 4, "expected_ms": 96000,  "kafka_safe": "❌ ZOMBIE — 96000ms > 30000ms limit", "calls_to_deepest": 27 }
]
```

Kafka `max.poll.interval.ms` is set to **30s** in this lab. Chain depth ≥ 3 exceeds it → zombie consumer.

### Retry storm (call amplification)

```bash
curl -s localhost:8080/scenario/storm/4 | jq .
# → calls_to_deepest_node: 27, formula: "3^(4-1) = 27"
```

### Kafka scenario

```bash
curl -s -XPOST localhost:8080/scenario/kafka/trigger \
     -H 'Content-Type: application/json' \
     -d '{"failCount":2}' | jq .
```

Watch the logs — the consumer thread blocks for the full retry duration (if retry is enabled), proving the Kafka zombie risk.

### Stats dashboard

```bash
curl -s localhost:8080/stats | jq .
# → total_scenario_calls, total_retry_attempts, downstream_responses: { HTTP_200: N, HTTP_503: N }

# Reset stats between scenarios
curl -s -XDELETE localhost:8080/stats | jq .
```

### Manual downstream control

```bash
# Configure downstream to return: 503, 502, 200, then default 200
curl -s -XPOST localhost:8080/downstream/configure \
     -H 'Content-Type: application/json' \
     -d '{"sequence":[503,502,200],"defaultStatus":200,"delayMs":0}' | jq .

curl -s localhost:8080/downstream/status | jq .
curl -s -XDELETE localhost:8080/downstream/reset | jq .
```

---

## Chain demo (multi-node — proves the multiplicative formula)

Run 3 JVM instances where each calls the next:

```
Node 1 (8080) → Node 2 (8081) → Node 3 (8082, self-simulating)
```

```bash
./gradlew bootJar

java -jar build/libs/retry-lab-0.0.1.jar --server.port=8082 --app.node-id=node-3 &
java -jar build/libs/retry-lab-0.0.1.jar --server.port=8081 --app.node-id=node-2 \
  --app.downstream-url=http://localhost:8082 &
java -jar build/libs/retry-lab-0.0.1.jar --server.port=8080 --app.node-id=node-1 \
  --app.downstream-url=http://localhost:8081 &

sleep 5

curl -s -XPOST localhost:8082/downstream/configure \
     -H 'Content-Type: application/json' \
     -d '{"sequence":[],"defaultStatus":503,"delayMs":0}'

# Node-1 retries → node-2 (3 calls per node-1 attempt)
# Node-2 retries → node-3 (3 calls per node-2 attempt)
# Total calls to node-3: 3^2 = 9
curl -s localhost:8080/scenario/exhaustion | jq .

curl -s localhost:8080/downstream/status | jq .   # node-1
curl -s localhost:8081/downstream/status | jq .   # node-2
curl -s localhost:8082/downstream/status | jq .   # node-3: should show 9 calls
```

---

## Tests

```bash
./gradlew test
```

8 tests across three classes:

| Test class | Property | What it proves |
|---|---|---|
| `RetryFormulaTimingTest` | `app.retry.enabled=true` | backoff formula, timeout formula, 503→503→200 recovery, 500 not retried |
| `RetryDisabledTimingTest` | `app.retry.enabled=false` | exactly 1 attempt, no matter the response — Retryer disabled |
| `ErrorDecoderRequiredTest` | `app.retry.enabled=true`, `app.retry.error-decoder-enabled=false` | exactly 1 attempt even with a fully-enabled Retryer — the decoder is what actually makes 5xx retryable |

**Why WireMock?** The tests need to control what the "downstream" returns without relying on the self-calling app. WireMock runs in-process, responds instantly, and supports stateful scenarios (503→503→200 in sequence).

---

## Reusing for other experiments

**Circuit Breaker (Resilience4j):**
Add `resilience4j-spring-boot3` and wrap `DownstreamAdapter.call()` with a `CircuitBreaker`. Add `/scenario/circuit-breaker/open` to demonstrate the open state.

**Bulkhead (thread pool isolation):**
Add a `ThreadPoolBulkhead` around the Feign call to limit concurrent downstream calls per scenario.

**Dead Letter Topic:**
In `KafkaScenario.consume()`, catch the exception after N fast attempts and send to a `retry-lab-dlt` topic instead of blocking the consumer thread.

**Different maxAttempts or backoff:**
```bash
./gradlew bootRun --args='--app.retry.max-attempts=5 --app.retry.delay-ms=200'
```
Then re-run `/scenario/formula/4` to see how the table changes.
