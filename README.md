# retry-lab (spring-retry approach)

A self-contained Spring Boot lab for experimenting with HTTP retry strategies, Kafka consumer resilience, and retry storm formulas. Built to answer one question:

> **Does `spring-retry` genuinely improve resilience, or is OpenFeign's default retry enough?**

This branch implements the **`spring-retry` + AOP** approach: wraps the Feign call in a `RetryTemplate`, which can retry `FeignException` subclasses (decoded HTTP 5xx responses) that OpenFeign's own `Retryer` cannot see.

See the `main` branch for the alternative: a custom `ErrorDecoder` + native OpenFeign `Retryer.Default`, with no `spring-retry` dependency at all.

---

## What this lab proves

| Claim | Evidence |
|---|---|
| Spring Cloud OpenFeign defaults to `Retryer.NEVER_RETRY` | `GET /scenario/no-retry/503` fails in ~20ms, 1 attempt |
| `spring-retry` can catch `FeignException.ServiceUnavailable` (503) | `GET /scenario/with-retry/503-503-200` recovers on 3rd attempt |
| Retry storm: calls to deepest node = `maxAttempts^(depth-1)` | `GET /scenario/storm/4` shows 27 calls |
| Chain depth ≥ 3 risks Kafka zombie consumer (exceed `max.poll.interval.ms`) | `GET /scenario/formula/4` shows ❌ at depth 3 |

---

## Libraries

| Library | Why |
|---|---|
| `spring-boot-starter-web` | REST endpoints for scenarios, simulation, and stats |
| `spring-cloud-starter-openfeign` | HTTP client to call the downstream (or self). Demonstrates `Retryer.NEVER_RETRY` default |
| `spring-retry` | Wraps Feign call in `RetryTemplate` — catches `FeignException` subclasses that OpenFeign cannot retry |
| `spring-boot-starter-aop` | Required by spring-retry's `@Retryable` support (unused in this lab, but needed on classpath) |
| `spring-kafka` | Kafka producer + listener. Shows how the retry blocks the consumer thread |
| `micrometer-registry-prometheus` | Metrics at `/actuator/prometheus` for future dashboarding |
| `wiremock-standalone` (test) | Simulates slow/failing downstream in timing tests without network |

---

## Project structure

```
retry-lab/
├── docker-compose.yml               # Kafka (apache/kafka:4.3.0, KRaft mode — no ZooKeeper)
├── build.gradle
├── src/main/java/com/example/retrylab/
│   ├── RetryLabApplication.java     # @SpringBootApplication + @EnableFeignClients + @EnableRetry
│   │
│   ├── config/
│   │   ├── AppProperties.java       # Typed config binding (app.retry.*, app.kafka.*)
│   │   └── RetryTemplateConfig.java # RetryTemplate bean: policy + backoff + listener
│   │
│   ├── downstream/
│   │   ├── SimulationState.java     # Thread-safe simulation state (status queue, delay)
│   │   ├── DownstreamController.java# GET /downstream/response — returns configured status
│   │   │                            # POST /downstream/configure — sets status sequence + delay
│   │   ├── DownstreamClient.java    # @FeignClient(url="${app.downstream-url}") — the HTTP client
│   │   └── DownstreamAdapter.java   # callWithRetry() and callWithoutRetry() — key comparison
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
│   ├── application.yml              # All config (ports, timeouts, retry params, Kafka)
│   └── logback-spring.xml           # Colored console output with node-id tag
│
└── src/test/java/com/example/retrylab/
    └── RetryFormulaTimingTest.java  # 5 tests: prove backoff timing + retry counts with WireMock
```

---

## How it works

### Self-calling architecture

The app acts as **both client and downstream** in single-node mode:

```
curl → ScenarioController → ScenarioService
                                  ↓
                          DownstreamAdapter.callWithRetry()
                                  ↓
                          RetryTemplate.execute()
                                  ↓
                          DownstreamClient (Feign)
                                  ↓  HTTP GET (to itself!)
                          DownstreamController.respond()
                                  ↓
                          SimulationState.nextStatus() → 503 / 200 / delay
```

`SimulationState` is a shared `@Component`. `ScenarioService` configures it directly (no HTTP round-trip), then the Feign call hits the real HTTP stack so timeouts and retry behavior are genuine.

### Retry config (scaled at 1:10 for fast demos)

```yaml
app:
  retry:
    max-attempts: 3
    delay-ms: 100       # → representative production value: 1000ms
    multiplier: 2.0     # backoff: 100 + 200 = 300ms (last sleep skipped)

spring.cloud.openfeign.client.config.downstream:
  connect-timeout: 500  # → T = 500ms + 500ms = 1s (on localhost, connect ≈ 0ms so T ≈ read-timeout)
  read-timeout: 500
```

### Retry exception map (important!)

```java
Map.of(
    FeignException.ServiceUnavailable.class, true,  // 503 ✅
    FeignException.BadGateway.class,         true,  // 502 ✅
    FeignException.GatewayTimeout.class,     true,  // 504 ✅
    RetryableException.class,                true   // I/O timeout ✅
    // FeignException.InternalServerError (500) → NOT retried — logic/data bug, retrying makes it worse
)
```

---

## Prerequisites

- Java 21+
- Gradle (wrapper included: `./gradlew`)
- Docker (for Kafka)

---

## Quick start — single node

```bash
# 1. Start Kafka (KRaft, no ZooKeeper — uses cached apache/kafka:4.3.0)
docker compose up -d kafka

# 2. Run the app
./gradlew bootRun
# App starts on http://localhost:8080

# 3. Run scenarios (see Scenario Reference below)
```

If port 9092 is already in use by another Kafka instance, skip step 1 — the app will connect to the existing broker.

---

## Scenario reference

### Core comparison: no-retry vs with-retry

```bash
# Without spring-retry — immediate failure on 503, 1 attempt only
curl -s localhost:8080/scenario/no-retry/503 | jq .
# → elapsed_ms: ~20, attempts: 1

# With spring-retry — 503 → 503 → 200, recovered on 3rd attempt
curl -s localhost:8080/scenario/with-retry/503-503-200 | jq .
# → elapsed_ms: ~310, attempts: 3, success: true

# With spring-retry — always 503, all attempts exhausted
curl -s localhost:8080/scenario/with-retry/always-503 | jq .
# → elapsed_ms: ~300, max_attempts: 3 (= backoff 100+200 = 300ms)
```

### Timeout scenario (proves T in the formula)

```bash
# Downstream takes 2s, Feign read-timeout = 500ms → RetryableException per attempt
curl -s "localhost:8080/scenario/with-retry/slow?downstreamDelayMs=2000" | jq .
# → elapsed_ms: ~1800 (3 × 500ms timeout + ~300ms backoff)
```

### Formula table (chain depth analysis)

```bash
curl -s localhost:8080/scenario/formula/4 | jq .
```

Sample output:
```json
"chain_table": [
  { "depth": 1, "expected_ms": 3700,   "kafka_safe": "✅ safe",                    "calls_to_deepest": 1  },
  { "depth": 2, "expected_ms": 11800,  "kafka_safe": "✅ safe",                    "calls_to_deepest": 3  },
  { "depth": 3, "expected_ms": 36100,  "kafka_safe": "❌ ZOMBIE — 36100ms > 30000ms limit", "calls_to_deepest": 9  },
  { "depth": 4, "expected_ms": 109000, "kafka_safe": "❌ ZOMBIE — 109000ms > 30000ms limit", "calls_to_deepest": 27 }
]
```

**Formula:** `time(n) = 3 × time(n-1) + 700ms` where `700ms = 1s+2s+4s` (pessimistic backoff, scaled at 1:10).

Kafka `max.poll.interval.ms` is set to **30s** (scaled from 300s). Chain depth ≥ 3 exceeds it → zombie consumer.

### Retry storm (call amplification)

```bash
curl -s localhost:8080/scenario/storm/4 | jq .
# → calls_to_deepest_node: 27, formula: "3^(4-1) = 27"
```

### Kafka scenario

```bash
# Trigger via Kafka message (with-retry: 2 failures then success)
curl -s -XPOST localhost:8080/scenario/kafka/trigger \
     -H 'Content-Type: application/json' \
     -d '{"scenario":"with-retry","failCount":2}' | jq .

# Trigger via Kafka (no-retry: immediate failure)
curl -s -XPOST localhost:8080/scenario/kafka/trigger \
     -H 'Content-Type: application/json' \
     -d '{"scenario":"no-retry"}' | jq .
```

Watch the logs — the consumer thread blocks for the full retry duration, proving the Kafka zombie risk.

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

# Check downstream state
curl -s localhost:8080/downstream/status | jq .

# Reset downstream
curl -s -XDELETE localhost:8080/downstream/reset | jq .
```

---

## Chain demo (multi-node — proves the multiplicative formula)

Run 3 JVM instances where each calls the next:

```
Node 1 (8080) → Node 2 (8081) → Node 3 (8082, self-simulating)
```

```bash
# Build the fat JAR first
./gradlew bootJar

# Start node 3 (the "real" downstream — configure it to fail)
java -jar build/libs/retry-lab-0.0.1.jar \
  --server.port=8082 --app.node-id=node-3 &

# Start node 2 (middle hop)
java -jar build/libs/retry-lab-0.0.1.jar \
  --server.port=8081 --app.node-id=node-2 \
  --app.downstream-url=http://localhost:8082 &

# Start node 1 (entry point)
java -jar build/libs/retry-lab-0.0.1.jar \
  --server.port=8080 --app.node-id=node-1 \
  --app.downstream-url=http://localhost:8081 &

# Give nodes 5 seconds to start
sleep 5

# Configure node-3 to always return 503
curl -s -XPOST localhost:8082/downstream/configure \
     -H 'Content-Type: application/json' \
     -d '{"sequence":[],"defaultStatus":503,"delayMs":0}'

# Trigger from node-1 — watch logs in all 3 terminals
# Node-1 retries → node-2 (3 calls per node-1 attempt)
# Node-2 retries → node-3 (3 calls per node-2 attempt)
# Total calls to node-3: 3^2 = 9
curl -s localhost:8080/scenario/with-retry/always-503 | jq .

# Verify call counts
curl -s localhost:8080/downstream/status | jq .   # node-1 downstream calls
curl -s localhost:8081/downstream/status | jq .   # node-2 downstream calls
curl -s localhost:8082/downstream/status | jq .   # node-3: should show 9 calls
```

---

## Tests

```bash
./gradlew test
```

5 tests in `RetryFormulaTimingTest`:

| Test | What it proves |
|---|---|
| `backoffFormula_proves_700ms_when_immediate503` | 2 real backoffs (100+200=300ms), last sleep is skipped |
| `timeoutFormula_proves_3T_plus_700ms` | T=read-timeout on localhost, total ≈ 3×500+300=1800ms |
| `withRetry_recovers_503_503_200` | spring-retry catches FeignException.ServiceUnavailable, 3 WireMock calls made |
| `withoutRetry_fails_immediately_on_503` | No retry: exactly 1 WireMock call, throws immediately |
| `withRetry_does_NOT_retry_500_InternalServerError` | 500 excluded from retry map, 1 call only |

**Why WireMock?** The tests need to control what the "downstream" returns without relying on the self-calling app. WireMock runs in-process, responds instantly, and supports stateful scenarios (503→503→200 in sequence).

---

## Reusing for other experiments

The lab is designed for reuse. Examples of new experiments you can add:

**Circuit Breaker (Resilience4j):**
Add `resilience4j-spring-boot3` dependency and wrap `callWithRetry()` with a `CircuitBreaker`. Add `/scenario/circuit-breaker/open` to demonstrate the open state.

**Bulkhead (thread pool isolation):**
Add a `ThreadPoolBulkhead` around the Feign call to limit concurrent downstream calls per scenario type.

**Dead Letter Topic:**
In `KafkaScenario.consume()`, catch the exception after N fast attempts and send to a `retry-lab-dlt` topic instead of blocking the consumer thread.

**Different maxAttempts or multiplier:**
Override via command line:
```bash
./gradlew bootRun --args='--app.retry.max-attempts=5 --app.retry.delay-ms=200'
```
Then re-run `/scenario/formula/4` to see how the table changes.
