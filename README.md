# Suspendo examples

[![CI](https://github.com/suspendo-dev/examples/actions/workflows/ci.yml/badge.svg)](https://github.com/suspendo-dev/examples/actions/workflows/ci.yml)

Runnable, self-contained examples of [Suspendo](https://github.com/suspendo-dev/suspendo)
— coroutine-native durable execution for Kotlin — with different databases and
frameworks. **Suspend a step, survive a crash.**

Each folder is a standalone Gradle project: no shared build, no shared versions.
Every example demonstrates the same crash-recovery story: kill the process
mid-run, restart, completed steps are skipped, the run finishes.

| Example | Framework | Database | Shows |
|---|---|---|---|
| [`ktor-postgres`](ktor-postgres/) | Ktor | PostgreSQL | basic `step` DSL, durable `delayUntil`, drain-aware shutdown (M1) |
| [`spring-postgres`](spring-postgres/) | Spring Boot 3.5 | PostgreSQL | starter autoconfiguration, `SmartLifecycle` workers, `/actuator/health`, durable `delayUntil` |
| [`sqlite-quickstart`](sqlite-quickstart/) | None (plain Kotlin `main`) | SQLite | retries, durable `delayUntil`, crash recovery — no server, no Docker |
| [`approval-gate`](approval-gate/) | Ktor | PostgreSQL | human-in-the-loop `awaitSignalOrNull` with deadline, `Suspendo.sendSignal`, `SignalPoller` (M4) |
| [`events-pipeline`](events-pipeline/) | Ktor | PostgreSQL | outbound events: `publishEvent` progress, `Suspendo.pollEvent` from HTTP, crash-safe resume (M10) |
| [`update-roundtrip`](update-roundtrip/) | Ktor | PostgreSQL | updates with a result: `awaitUpdateOrNull` + `replyUpdate` in the workflow, `Suspendo.sendUpdate` + `UpdateHandle.reply` from the caller (D19) |
| [`queue-worker`](queue-worker/) | Ktor | PostgreSQL | durable queues: `Suspendo.enqueue`, `QueueSpec` concurrency gate, `QueuePoller` drain with lease-based crash recovery (D22) |

## Conventions

- Examples use **only public Suspendo APIs** — no engine internals.
- Every example README has a **"Try it in 3 minutes"** section with exact
  commands and the log lines to expect across a kill/restart cycle.
- Examples are updated in the same change that breaks the public API they use.
