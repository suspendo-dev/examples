-- Suspendo journal (design notes, D3 — journal-first storage; D4 — durable
-- timers; D5 — leases). Apply this migration to the database before using
-- PostgresJournal; the module ships it as a resource and never auto-migrates.
--
-- Clock contract: time is owned by the database. updated_at is written by
-- now() on every insert/update and lease_until by now() + interval — the
-- application never passes timestamps for those columns, so lease queries
-- (D5) compare against database time only. Timer rows (D4) carry the due
-- instant the engine scheduled, and their delivery is additionally gated by
-- now() — see PostgresJournal.pollDueTimers.
--
-- PRIMARY KEY (workflow_id, step_name) provides the UNIQUE constraint the
-- M1 issue asks for; attempt and updated_at are maintained by the journal's
-- upserts (see PostgresJournal). V1 is extended in place with lease columns
-- (pre-release M1), with the timer journal table (issue #34, pre-release),
-- and with the workflow run-header table (issue #60, pre-release; no shipped
-- schema to migrate from).

CREATE TABLE IF NOT EXISTS suspendo_step_journal (
    workflow_id   text        NOT NULL,
    step_name     text        NOT NULL,
    status        text        NOT NULL CHECK (status IN ('RUNNING', 'COMPLETED', 'FAILED')),
    payload       jsonb       NULL,
    error_message text        NULL,
    retryable     boolean     NULL,
    attempt       int         NOT NULL DEFAULT 1,
    updated_at    timestamptz NOT NULL DEFAULT now(),
    leased_by     text        NULL,
    lease_until   timestamptz NULL,
    PRIMARY KEY (workflow_id, step_name)
);

CREATE INDEX IF NOT EXISTS suspendo_step_journal_due
    ON suspendo_step_journal (lease_until ASC NULLS FIRST, updated_at ASC)
    WHERE status <> 'COMPLETED';

-- Timer half (design notes, D4 — durable sleep is a record, not a delay).
-- The sleep is the row: scheduleTimer appends it, the poller delivers it once
-- due, and the resumed run consumes it via markTimerFired (SCHEDULED ->
-- FIRED, at-least-once). PRIMARY KEY (workflow_id, timer_name) is the UNIQUE
-- constraint behind scheduleTimer's replace-on-ref and markTimerFired's
-- transactional consume.
CREATE TABLE IF NOT EXISTS suspendo_timer_journal (
    workflow_id text        NOT NULL,
    timer_name  text        NOT NULL,
    due_at      timestamptz NOT NULL,
    status      text        NOT NULL CHECK (status IN ('SCHEDULED', 'FIRED')),
    PRIMARY KEY (workflow_id, timer_name)
);

-- Mirrors the lease index pattern: a partial index shaped to the scan's
-- filter and delivery order, so pollDueTimers is a single narrow indexed
-- read and FIRED rows (the steady-state majority) never enter the index.
CREATE INDEX IF NOT EXISTS suspendo_timer_journal_due
    ON suspendo_timer_journal (due_at ASC, workflow_id ASC, timer_name ASC)
    WHERE status = 'SCHEDULED';

-- Workflow run header (issue #60 — the minimal D10 run-header pulled
-- forward). One row per workflow run: the workflow-level verdict the worker
-- adoption loop honors. PostgresWorker marks a replayed run COMPLETED when
-- its body returns, journal.kill marks it FAILED, journal.retry reopens it
-- RUNNING, and every step start keeps it RUNNING via markRunning. claimNext
-- skips step rows whose header is terminal (COMPLETED/FAILED), which is what
-- eliminates the deleted-step infinite re-claim loop: a replayed run that no
-- longer calls a journaled step finalizes its header, and the orphaned row is
-- never claimed again. Step rows without a header (journals written before
-- this table existed) stay claimable. The same clock contract as above:
-- updated_at is written by now() only, never by the application.
CREATE TABLE IF NOT EXISTS suspendo_workflows (
    workflow_id text        NOT NULL PRIMARY KEY,
    status      text        NOT NULL CHECK (status IN ('RUNNING', 'COMPLETED', 'FAILED')),
    updated_at  timestamptz NOT NULL DEFAULT now()
);

-- Suspendo side-effect journal (design notes, D12 — write-ahead intent
-- journaling for external side effects). Apply this migration after
-- V1__create_step_journal.sql before using WorkflowContext.sideEffect;
-- the module ships it as a resource and never auto-migrates.
--
-- Clock contract: created_at and updated_at are owned strictly by Postgres
-- via now() — the application never passes timestamps for those columns.
--
-- PRIMARY KEY (workflow_id, step_name) enforces atomic first-writer intent
-- registration: INSERT ... ON CONFLICT DO NOTHING pins the first committed
-- idempotency_key forever and distinguishes first-writer from replay/race.
-- Payloads are stored as jsonb (D13): valid JSON, normalized by Postgres.

CREATE TABLE IF NOT EXISTS suspendo_side_effect_journal (
    workflow_id     text        NOT NULL,
    step_name       text        NOT NULL,
    idempotency_key text        NOT NULL,
    status          text        NOT NULL CHECK (status IN ('INTENT_RECORDED', 'COMPLETED', 'FAILED')),
    payload         jsonb       NULL,
    error_message   text        NULL,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workflow_id, step_name)
);

-- Partial index for operator/reconciler discovery of unresolved intents
-- (W2-W4 crashes or timeouts under FAIL_WITH_MANUAL_RESOLUTION).
CREATE INDEX IF NOT EXISTS suspendo_side_effect_unknown
    ON suspendo_side_effect_journal (updated_at ASC)
    WHERE status = 'INTENT_RECORDED';

-- Suspendo scheduled workflows (design notes, D16 — code-declared startup
-- reconciliation over an additive schedules table). Apply this migration after
-- V1__create_step_journal.sql before using Suspendo.applySchedules or
-- SchedulePoller; the module ships it as a resource and never auto-migrates.
--
-- Clock contract (D4/D5/D16): updated_at is owned strictly by Postgres via now().
-- next_due_at stores the JVM-computed UTC instant (from ZonedDateTime in the
-- schedule's IANA timezone), and claimDueSchedule gates eligibility against
-- Postgres now() with FOR UPDATE SKIP LOCKED.

CREATE TABLE IF NOT EXISTS suspendo_schedules (
    schedule_id        text        NOT NULL PRIMARY KEY,
    trigger_type       text        NOT NULL CHECK (trigger_type IN ('CRON', 'ONE_SHOT')),
    cron_expr          text        NULL,
    one_shot_at        timestamptz NULL,
    timezone           text        NOT NULL,
    next_due_at        timestamptz NULL,
    last_fired_at      timestamptz NULL,
    active_workflow_id text        NULL,
    status             text        NOT NULL CHECK (status IN ('ACTIVE', 'PAUSED', 'COMPLETED')),
    overlap_policy     text        NOT NULL CHECK (overlap_policy IN ('SKIP', 'ALLOW')),
    missed_run_policy  text        NOT NULL CHECK (missed_run_policy IN ('SKIP_MISSED', 'FIRE_ONCE_LATEST')),
    catchup_window_ms  bigint      NULL,
    updated_at         timestamptz NOT NULL DEFAULT now()
);

-- Partial index matching claimDueSchedule's scan filter and ordering so
-- PAUSED and COMPLETED schedules never enter the hot index.
CREATE INDEX IF NOT EXISTS suspendo_schedules_due
    ON suspendo_schedules (next_due_at ASC, schedule_id ASC)
    WHERE status = 'ACTIVE';

-- Suspendo signals (design notes, D17 — yield-model external events over
-- additive signal tables, reusing D4 wakeup and D7 payloads). Apply this
-- migration after V1__create_step_journal.sql before using
-- WorkflowContext.awaitSignal / awaitSignalOrNull, Suspendo.sendSignal, or
-- SignalPoller; the module ships it as a resource and never auto-migrates.
--
-- Clock contract (D4/D5/D17): received_at and consumed_at are owned strictly
-- by Postgres via now(). Signal-wait deadlines are gated by both the scan
-- clock and Postgres now() so a host clock ahead of the database can never
-- wake or time out a wait early.
--
-- Payloads are stored as jsonb (D13): valid JSON, normalized by Postgres.

CREATE TABLE IF NOT EXISTS suspendo_signals (
    signal_id        bigserial   PRIMARY KEY,
    workflow_id      text        NOT NULL,
    signal_name      text        NOT NULL,
    idempotency_key  text        NULL,
    payload          jsonb       NULL,
    status           text        NOT NULL CHECK (status IN ('PENDING', 'CONSUMED')),
    received_at      timestamptz NOT NULL DEFAULT now(),
    consumed_at      timestamptz NULL,
    consumed_by_wait text        NULL
);

-- Producer deduplication across both PENDING and CONSUMED signals when an
-- idempotency_key is supplied; NULL keys remain unrestricted (at-least-once).
CREATE UNIQUE INDEX IF NOT EXISTS suspendo_signals_idempotency
    ON suspendo_signals (workflow_id, signal_name, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

-- FIFO claim index: earliest PENDING signal per (workflow_id, signal_name).
CREATE INDEX IF NOT EXISTS suspendo_signals_pending
    ON suspendo_signals (workflow_id, signal_name, signal_id ASC)
    WHERE status = 'PENDING';

CREATE TABLE IF NOT EXISTS suspendo_signal_waits (
    workflow_id      text        NOT NULL,
    wait_name        text        NOT NULL,
    signal_name      text        NOT NULL,
    deadline         timestamptz NULL,
    status           text        NOT NULL CHECK (status IN ('WAITING', 'RESOLVED', 'TIMED_OUT')),
    resolved_payload jsonb       NULL,
    PRIMARY KEY (workflow_id, wait_name)
);

-- Wakeup scan index for signal arrival (matching WAITING waits to PENDING signals).
CREATE INDEX IF NOT EXISTS suspendo_signal_waits_waiting
    ON suspendo_signal_waits (workflow_id, signal_name)
    WHERE status = 'WAITING';

-- Wakeup scan index for timed waits (deadline expiry gated by Postgres now()).
CREATE INDEX IF NOT EXISTS suspendo_signal_waits_deadline
    ON suspendo_signal_waits (deadline ASC)
    WHERE status = 'WAITING' AND deadline IS NOT NULL;

-- Suspendo durable queues (design notes, D18 — durable workflow dispatch with
-- a per-queue concurrency lease gate over one additive table). Apply this
-- migration after V1__create_step_journal.sql before using Suspendo.enqueue or
-- QueuePoller; the module ships it as a resource and never auto-migrates.
--
-- Clock contract (D5/D18): enqueued_at, updated_at, and lease_until are owned
-- strictly by Postgres via now().
--
-- Payloads are stored as jsonb (D13): valid JSON, normalized by Postgres.

CREATE TABLE IF NOT EXISTS suspendo_queue_items (
    item_id           bigserial   PRIMARY KEY,
    queue_name        text        NOT NULL,
    deduplication_key text        NULL,
    workflow_id       text        NOT NULL UNIQUE,
    payload           jsonb       NULL,
    status            text        NOT NULL CHECK (status IN ('PENDING', 'RUNNING', 'COMPLETED', 'FAILED')),
    leased_by         text        NULL,
    lease_until       timestamptz NULL,
    enqueued_at       timestamptz NOT NULL DEFAULT now(),
    updated_at        timestamptz NOT NULL DEFAULT now()
);

-- Producer deduplication when deduplication_key is supplied; NULL keys remain unrestricted.
CREATE UNIQUE INDEX IF NOT EXISTS suspendo_queue_items_dedup
    ON suspendo_queue_items (queue_name, deduplication_key)
    WHERE deduplication_key IS NOT NULL;

-- FIFO claim index: oldest PENDING item per queue.
CREATE INDEX IF NOT EXISTS suspendo_queue_items_pending
    ON suspendo_queue_items (queue_name, item_id ASC)
    WHERE status = 'PENDING';

-- Active-slot index for per-queue maxConcurrency gating and lease-expiry adoption.
CREATE INDEX IF NOT EXISTS suspendo_queue_items_running
    ON suspendo_queue_items (queue_name)
    WHERE status = 'RUNNING';
