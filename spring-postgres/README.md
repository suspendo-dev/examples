# Spring Boot + PostgreSQL — the order workflow

The pitch workflow — `fetch → charge → delayUntil("remind", 24h) → notify` — on a
Spring Boot 3.5 server using `suspendo-spring-boot-starter`, journaled in
PostgreSQL, using only public [Suspendo](https://github.com/suspendo-dev/suspendo)
APIs: `Suspendo.workflow`, `WorkflowContext.step` / `delayUntil`, `TimerPoller`,
`PostgresJournal`, and the starter's autoconfigured `SuspendoLifecycle` and
`SuspendoHealthIndicator`. **Suspend a step, survive a crash.**

What this example demonstrates:

- Spring Boot autoconfiguration via `suspendo-spring-boot-starter` — define a
  `Journal` bean (`PostgresJournal`) and `suspendo.*` properties; the starter
  wires `SuspendoSettings`, `SuspendoLifecycle` (`SmartLifecycle`),
  `SuspendoHealth`, and `/actuator/health`;
- the basic `step` DSL, including a retry policy (`step("charge", retry = Backoff.exponential())`);
- a durable sleep — the run *yields* at `delayUntil`, and a `TimerPoller` re-invokes it when the timer is due;
- lease-based recovery (D5) — a run orphaned by a crash is re-adopted once its lease expires;
- the crash story: kill the process mid-run, restart — the run finishes by itself.

Stack: Kotlin 2.4.21, Spring Boot 3.5.16, Kotest 6.2.7, Testcontainers. A
standalone Gradle project — no shared build with other examples.

## Requirements

- JDK 21
- Docker (for Postgres and the app container)

## Dependencies

This example targets released `io.github.suspendo-dev:suspendo-*:0.11.0` from
Maven Central — no bootstrap needed. To build against unreleased library
`main` instead, publish it into your local Maven repository — `mavenLocal()`
is already in this build — then run tasks here with `-PsuspendoVersion=<version>`
(the version `publishToMavenLocal` installed) — no `build.gradle.kts` edit needed:

```bash
git clone https://github.com/suspendo-dev/suspendo
cd suspendo
./gradlew publishToMavenLocal
```
Then, back in this example:

```bash
./gradlew <task> -PsuspendoVersion=<version>
```

## Try it in 3 minutes

```bash
./gradlew bootJar                    # host build: resolves Suspendo 0.11.0 from Maven Central
docker compose up -d --wait postgres # postgres (5432) — starts empty; --wait blocks until healthy
# Apply the schema from the suspendo-postgres jar: it ships the migrations as
# db/V*.sql classpath resources and never auto-applies them.
curl -fsSL -o /tmp/suspendo-postgres.jar \
  https://repo1.maven.org/maven2/io/github/suspendo-dev/suspendo-postgres/0.11.0/suspendo-postgres-0.11.0.jar
mkdir -p /tmp/suspendo-db && unzip -j -o /tmp/suspendo-postgres.jar 'db/V*.sql' -d /tmp/suspendo-db
for f in $(ls /tmp/suspendo-db/V*.sql | sort -V); do docker compose exec -T postgres psql -U suspendo -d suspendo < "$f"; done
docker compose up --build -d         # the app (8080)
docker compose logs -f app
```

`docker-compose.yml` shrinks the durable sleep to 5 seconds
(`SUSPENDO_REMIND_DELAY: 5s`) and the step lease to 5 seconds
(`SUSPENDO_LEASE_DURATION: 5s`); the code defaults are `24h` and `30s`. Expect:

```
adoption worker worker-… started (lease 5s, poll 1s)
timer poller started (scan interval 1s)
starting demo workflow 'demo-1' — no journal state, first run
workflow demo-1: first run — nothing journaled yet
workflow demo-1: step 'fetch' started
workflow demo-1: step 'fetch' completed
workflow demo-1: step 'charge' started (retry = exponential backoff)
workflow demo-1: step 'charge' completed
workflow demo-1: entering durable sleep 'remind' for 5s
workflow demo-1: YIELDED at durable sleep 'remind' — nothing is parked, the timer poller resumes this run
timer poller: 'remind' due for workflow demo-1 — resuming the run
workflow demo-1: step 'fetch' already COMPLETED in the journal — replay skips it
workflow demo-1: step 'charge' already COMPLETED in the journal — replay skips it
workflow demo-1: step 'notify' started (after the durable sleep)
workflow demo-1: step 'notify' completed
workflow demo-1: COMPLETED — end of body reached
```

Check Spring Boot Actuator health (served by `SuspendoHealthIndicator`):

```bash
curl http://localhost:8080/actuator/health
```

The `components.suspendo` block reports `status: "UP"` along with `stepCounts`
from the Postgres journal.

## The crash story

While the log shows `step 'charge' started`, kill the app container — SIGKILL,
no graceful shutdown, exactly what a node crash looks like:

```bash
docker kill $(docker ps -q --filter name=spring-postgres-app)
docker compose up -d app
```

Steps sleep `SUSPENDO_STEP_DELAY` (4s in compose) so there is time to hit them
mid-flight, and the killed worker's lease (`SUSPENDO_LEASE_DURATION`, 5s in
compose) expires while Postgres stays up. After the restart the adoption worker
claims the orphaned run, completed steps are skipped, and the interrupted one
re-executes:

```
adoption worker worker-… started (lease 5s, poll 1s)
demo workflow 'demo-1' has journal state — the adoption worker and timer poller own its recovery
adopted workflow demo-1 — step 'charge' (attempt 1) re-executes, completed steps are skipped
workflow demo-1: step 'fetch' already COMPLETED in the journal — replay skips it
workflow demo-1: step 'charge' started (retry = exponential backoff)
workflow demo-1: step 'charge' completed
workflow demo-1: entering durable sleep 'remind' for 5s
workflow demo-1: YIELDED at durable sleep 'remind' — nothing is parked, the timer poller resumes this run
timer poller: 'remind' due for workflow demo-1 — resuming the run
workflow demo-1: step 'fetch' already COMPLETED in the journal — replay skips it
workflow demo-1: step 'charge' already COMPLETED in the journal — replay skips it
workflow demo-1: step 'notify' started (after the durable sleep)
workflow demo-1: step 'notify' completed
workflow demo-1: COMPLETED — end of body reached
```

## Run your own orders

```bash
curl http://localhost:8080/actuator/health
curl -X POST http://localhost:8080/orders/my-order-7
```

## Configuration

Starter properties in `application.yml` (bound by `SuspendoProperties`):

| Property | Default | Meaning |
|---|---|---|
| `suspendo.workers` | `4` | placeholder worker coroutines — the starter pulls no journal work (the demo app's own adoption worker provides crash recovery) |
| `suspendo.drain-timeout-millis` | starter default `30000`; this example's `application.yml` sets `10000` | shutdown drain bound, ms |

Demo env vars (parity with `ktor-postgres`):

| Env var | Default | Meaning |
|---|---|---|
| `SUSPENDO_DB_URL` | `jdbc:postgresql://localhost:5432/suspendo` | Postgres JDBC URL |
| `SUSPENDO_DB_USER` / `SUSPENDO_DB_PASSWORD` | `suspendo` / `suspendo` | database credentials |
| `SUSPENDO_REMIND_DELAY` | `24h` | the durable sleep in the workflow (`5s`, `500ms`…) |
| `SUSPENDO_STEP_DELAY` | `2s` | simulated work per step — the kill window |
| `SUSPENDO_POLL_INTERVAL` | `1s` | timer poller scan interval |
| `SUSPENDO_LEASE_DURATION` | `30s` | step lease lifetime; adoption waits for expiry (D5) |
| `SUSPENDO_ADOPTION_INTERVAL` | `1s` | pause between adoption worker polls |
| `SUSPENDO_DEMO_ORDER_ID` | `demo-1` | workflow started on boot when the journal has no state for it; blank disables |
| `PORT` | `8080` | HTTP port |

## How the schema gets applied

The library never auto-migrates: the `suspendo-postgres` jar ships the schema as
versioned SQL migrations (`db/V1__create_step_journal.sql`,
`db/V2__create_side_effect_journal.sql`, …) as classpath resources, and the
consumer applies them. The smoke tests enumerate the resolved jar's `db/V*.sql`
entries and apply them in version order on the Testcontainers database — the same
jar provides the code under test and the schema, so the two cannot drift. This
example exercises the V1 journal — step journal, leases, and the durable-timer
table `suspendo_timer_journal` the durable sleep waits on; the other migrations
add optional features this example does not use. Running against your own
Postgres? Apply the same `db/V*.sql` files in version order — the commands in
"Try it in 3 minutes" do exactly that. The module README lists every migration
and what it adds:
[suspendo-postgres](https://github.com/suspendo-dev/suspendo/blob/main/suspendo-postgres/README.md).

## Smoke test

```bash
./gradlew build
```

compiles the example and runs the Kotest smoke tests against a Testcontainers
Postgres: (1) the full durable-sleep cycle, (2) lease recovery via `claimNext`,
and (3) Spring Boot starter autoconfiguration + `SuspendoHealthIndicator` UP
check.
