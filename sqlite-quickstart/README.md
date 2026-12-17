# SQLite quickstart — try Suspendo in 3 minutes

The smallest runnable [Suspendo](https://github.com/suspendo-dev/suspendo)
example: plain Kotlin `main`, a file-backed `SqliteJournal`, and a
`TimerPoller` — **no HTTP server, no Postgres, no Docker**.

One workflow demonstrates the core durable-execution story:

```
prepare → flakyStep (fails once, retries) → delayUntil("reminder", 3s) → notify
```

- **Retries**: `flakyStep` fails on attempt 1 and succeeds on attempt 2 via
  `Backoff.exponential(...)`.
- **Durable sleep**: `delayUntil("reminder", reminderDelay.toJavaDuration())`
  (`reminderDelay` is 3 seconds) yields the run and records a timer in SQLite;
  `TimerPoller` wakes the workflow when it comes due.
- **Crash recovery**: kill the process mid-run and re-run `./gradlew run` —
  completed steps are skipped from `./data/suspendo.db` and the run finishes.

Stack: Kotlin 2.4.21, `suspendo-core` + `suspendo-sqlite`, Kotest 6.2.7. A
standalone Gradle project — no shared build with other examples.

## Requirements

- JDK 21 (that's it — `SqliteJournal` ships the SQLite JDBC driver and creates
  its schema automatically on first run).

## Try it in 3 minutes

This resolves `io.github.suspendo-dev:suspendo-core` and `suspendo-sqlite` at 0.11.0 from Maven Central — no bootstrap needed; to build against unreleased library `main` instead, see the optional Maven Local section at the end.

```bash
./gradlew run
```

Expect (timestamps vary):

```
[quickstart-1] first run — nothing in SQLite journal yet
[quickstart-1] step 'prepare' started
[quickstart-1] step 'prepare' completed
[quickstart-1] step 'flakyStep' started (attempt 1)
[quickstart-1] step 'flakyStep' failed on attempt 1 — Suspendo will retry
[quickstart-1] step 'flakyStep' started (attempt 2)
[quickstart-1] step 'flakyStep' completed (attempt 2)
[quickstart-1] entering durable sleep 'reminder' for 3s
[quickstart-1] YIELDED at durable sleep 'reminder' — waiting for TimerPoller (Ctrl+C now to test crash recovery!)
[timer] 'reminder' due for 'quickstart-1' — resuming workflow
[quickstart-1] step 'prepare' already COMPLETED in journal — skipped
[quickstart-1] step 'flakyStep' already COMPLETED in journal — skipped
[quickstart-1] step 'notify' started
[quickstart-1] step 'notify' completed
[quickstart-1] COMPLETED — end of workflow reached
[quickstart-1] journal persisted at data/suspendo.db (run `rm -rf data` to reset)
```

Re-running `./gradlew run` without clearing `./data` replays the completed
workflow as a no-op — all three steps are skipped immediately.

## The crash story

Reset the journal, start the run, and **kill the process with Ctrl+C** as soon
as you see `YIELDED at durable sleep 'reminder'` (or even earlier, right after
`step 'prepare' completed`):

```bash
rm -rf data
./gradlew run
# press Ctrl+C during the 3-second sleep
```

Then run it again:

```bash
./gradlew run
```

`SqliteJournal` reopens `./data/suspendo.db`, sees the pending timer, skips the
steps that already finished, and completes the workflow:

```
[quickstart-1] resumed from data/suspendo.db — asleep at 'reminder' until 2026-11-30T22:20:00.715Z
[timer] 'reminder' due for 'quickstart-1' — resuming workflow
[quickstart-1] step 'prepare' already COMPLETED in journal — skipped
[quickstart-1] step 'flakyStep' already COMPLETED in journal — skipped
[quickstart-1] step 'notify' started
[quickstart-1] step 'notify' completed
[quickstart-1] COMPLETED — end of workflow reached
[quickstart-1] journal persisted at data/suspendo.db (run `rm -rf data` to reset)
```

If you kill earlier — after `prepare` completes, while `flakyStep` is still in
flight — re-running `./gradlew run` skips `prepare` and re-executes only
`flakyStep` onward. The in-process attempt counter starts over, so `flakyStep`
re-runs from attempt 1 and fails once more before succeeding, exactly like the
first run:

```
[quickstart-1] step 'prepare' already COMPLETED in journal — skipped
[quickstart-1] step 'flakyStep' started (attempt 1)
[quickstart-1] step 'flakyStep' failed on attempt 1 — Suspendo will retry
[quickstart-1] step 'flakyStep' started (attempt 2)
[quickstart-1] step 'flakyStep' completed (attempt 2)
...
```

If the process instead died in the narrower window after `flakyStep` failed on
attempt 1 but before its retry began, the journal holds the step's FAILED
outcome and the next run additionally reports
`[quickstart-1] step 'flakyStep' FAILED on attempt 1 — re-executing` before the
step runs again.

## Where state lives & how to reset

- The SQLite journal file is stored at `./data/suspendo.db` (override with
  `SUSPENDO_DB_PATH`). The `./data` directory is created automatically and
  git-ignored.
- To start fresh from an empty journal:

```bash
rm -rf data
```

## Smoke test

```bash
./gradlew build
```

Compiles the example and runs the Kotest smoke test against a file-backed
SQLite database in a temporary directory (no Testcontainers, no Docker):
verifies `flakyStep` retries on attempt 1, yields at `reminder`, closes and
reopens `SqliteJournal` on the same file, resumes via `TimerPoller`, confirms
completed steps are skipped without re-running, and verifies a final replay is
a no-op.

## Bootstrap: publish Suspendo to Maven Local (optional)

Released Suspendo versions resolve from Maven Central (`0.11.0`). To build
against unreleased library sources, publish them locally — `mavenLocal()` is
already configured in `build.gradle.kts`:

```bash
git clone https://github.com/suspendo-dev/suspendo
cd suspendo
./gradlew publishToMavenLocal
```

Then point this example at the locally published version without editing the
build file:

```bash
./gradlew run -PsuspendoVersion=<version>   # e.g. the -SNAPSHOT you just published
```
