-- Suspendo journal schema, generated from suspendo-postgres migrations V1-V10 (a concatenation
-- of the library's db/V1__*..V10__* resources). The library ships the migrations as
-- classpath resources and never auto-migrates; this copy exists for the example's
-- docker-compose database and the smoke test. Regenerate it when the example's pin
-- moves: the examples CI builds every example against the library's main, so drift
-- fails there first.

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
    updated_at  timestamptz NOT NULL DEFAULT now(),
    fence       bigint      NOT NULL DEFAULT 0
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

-- Suspendo durable queue failure policy (design notes, D18; issue #106 — the
-- per-queue retry cap and the DEAD dead-letter state). Apply this migration
-- after V5__create_queue_items.sql before using QueueSpec(maxFailures > 0) or
-- QueueJournal.retryItem / deadLetterItem; the module ships it as a resource
-- and never auto-migrates.
--
-- attempts counts failed consumer executions on the ITEM row. The
-- deterministic workflow id `queue:<queueName>:<itemId>` never encodes the
-- attempt, so a retried item is the same workflow resuming from its journal.
--
-- The same clock contract as V5: updated_at and lease_until are owned
-- strictly by Postgres via now(); retryItem sets lease_until = now() + delay
-- as the re-claim gate for the PENDING row.

ALTER TABLE suspendo_queue_items
    ADD COLUMN attempts int NOT NULL DEFAULT 0;

-- Widen the status check with the terminal DEAD state.
ALTER TABLE suspendo_queue_items DROP CONSTRAINT suspendo_queue_items_status_check;
ALTER TABLE suspendo_queue_items
    ADD CONSTRAINT suspendo_queue_items_status_check
    CHECK (status IN ('PENDING', 'RUNNING', 'COMPLETED', 'FAILED', 'DEAD'));

-- Retried items re-enter PENDING with a fresh updated_at (retry time), so the
-- FIFO claim order becomes (updated_at, retried-last, item_id): fresh items
-- keep updated_at == enqueued_at == enqueue order, and a retried item never
-- jumps ahead of items enqueued before its failure — the attempts>0 arm
-- breaks same-timestamp ties in favor of fresh items.
DROP INDEX IF EXISTS suspendo_queue_items_pending;
CREATE INDEX IF NOT EXISTS suspendo_queue_items_pending
    ON suspendo_queue_items (queue_name, updated_at ASC, item_id ASC)
    WHERE status = 'PENDING';

-- Suspendo updates-with-result (design notes, D19 — the thinnest caller-awaits-result
-- layer over the D17 signal tables; issue #112). Apply this migration after
-- V4__create_signals.sql before using WorkflowContext.awaitUpdate / replyUpdate,
-- Suspendo.sendUpdate, or UpdateHandle.reply; the module ships it as a resource and
-- never auto-migrates.
--
-- An update row IS a signal row: the same suspendo_signals row (PENDING/CONSUMED
-- lifecycle, FIFO per name, same partial-unique idempotency index), consumed by the
-- same resolveOrRegisterWait transaction. V7 is additive on the D17 tables only:
--
-- 1. reply_payload / replied_at on suspendo_signal_waits — the durable answer
--    WorkflowContext.replyUpdate journals onto the resolved wait row (first reply
--    wins; replay returns the same reply per D2) and UpdateHandle.reply polls.
-- 2. expires_at on suspendo_signals — an update, unlike a signal, promises a reply
--    and must not sit PENDING forever. Once Postgres now() passes expires_at the
--    row is terminal: the claim and wakeup scans skip it (never dropped silently,
--    never consumed late). Signals written by sendSignal keep expires_at NULL and
--    are unaffected.

ALTER TABLE suspendo_signal_waits
    ADD COLUMN reply_payload jsonb NULL;

ALTER TABLE suspendo_signal_waits
    ADD COLUMN replied_at timestamptz NULL;

ALTER TABLE suspendo_signals
    ADD COLUMN expires_at timestamptz NULL;

-- Producer-side dedup/lookup index on the new column (NULL expires_at unaffected —
-- partial index mirrors the D17 pattern).
CREATE INDEX IF NOT EXISTS suspendo_signals_expires
    ON suspendo_signals (expires_at ASC)
    WHERE status = 'PENDING' AND expires_at IS NOT NULL;

-- Journal retention indexes (design notes, D20 — opt-in bounded deletion of
-- terminal-run history). Apply this migration after V1__create_step_journal.sql
-- and V4__create_signals.sql before using Suspendo.prune / Suspendo.countPrunable;
-- the module ships it as a resource and never auto-migrates.
--
-- The existing V1–V7 DDL does not serve the prune path: suspendo_workflows
-- carries only its primary key (no index touches `status` or `updated_at`, so
-- the prunable-candidate scan would be a full table scan), and suspendo_signals
-- has no `workflow_id` index at all (its PK is signal_id; the V4/V7 indexes are
-- partial on pending/idempotency/expires). Exactly two indexes are needed:
--
-- 1. Prunable-candidate scan for RetentionOps.countPrunable / prune (D20):
--    terminal rows are the long-term minority, so the partial index keeps
--    RUNNING rows out entirely; the scan orders by updated_at ASC (the
--    header's last verdict write is the retention age).
-- 2. Per-workflow delete of signal rows (both statuses) for a prunable run —
--    every other child delete is already served, because workflow_id prefixes
--    the primary keys of suspendo_step_journal, suspendo_timer_journal,
--    suspendo_side_effect_journal, and suspendo_signal_waits, and
--    suspendo_queue_items.workflow_id is UNIQUE.

CREATE INDEX IF NOT EXISTS suspendo_workflows_prunable
    ON suspendo_workflows (updated_at ASC)
    WHERE status IN ('COMPLETED', 'FAILED');

CREATE INDEX IF NOT EXISTS suspendo_signals_workflow
    ON suspendo_signals (workflow_id);

-- Suspendo outbound workflow events (design notes, D21 — journaled latest-value
-- publishes over one additive table). Apply this migration after
-- V1__create_step_journal.sql before using WorkflowContext.publishEvent or
-- Suspendo.pollEvent; the module ships it as a resource and never auto-migrates.
--
-- One row per (workflow_id, event_name): the PRIMARY KEY is the upsert target
-- (latest write wins — a re-published name overwrites payload and published_at
-- in one statement, so a replayed body refreshes its row instead of duplicating),
-- and workflow_id prefixing it makes the PK double as the retention-delete index
-- (D20's children deletes run by workflow_id — no V8-style companion index is
-- needed here, unlike suspendo_signals whose PK starts elsewhere).
--
-- Clock contract (D4/D5): published_at is owned strictly by Postgres — the
-- DEFAULT now() and the upsert both write it; the application never passes a
-- timestamp for it, and Suspendo.pollEvent's `after` bookmark only filters reads.
--
-- A row has no lifecycle: no consumption, no deadline, no first-reader-wins —
-- many readers poll one row until D20 retention prunes it with its run
-- (deleteRunChildren carries the table's one DELETE ... WHERE workflow_id = ?).
--
-- Payloads are stored as jsonb (D13): valid JSON, normalized by Postgres; a
-- published null value stays NULL.

CREATE TABLE IF NOT EXISTS suspendo_workflow_events (
    workflow_id  TEXT        NOT NULL,
    event_name   TEXT        NOT NULL,
    payload      jsonb       NULL,
    published_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workflow_id, event_name)
);

-- Suspendo queue controls (design notes, D22 — issue #167: enqueue-time priority,
-- DB-clock dispatch rate limits, and atomic bounded-depth rejection). Apply this
-- migration after V9__workflow_events.sql before using Suspendo.enqueue(priority),
-- QueueSpec(maxLaunchesPerSecond) or QueueJournal.enqueue(maxDepth) — the module
-- ships it as a resource and never auto-migrates.
--
-- The first queue migration that adds no table — two columns on the existing
-- suspendo_queue_items plus the index swap the V6 migration pioneered.
--
-- Clock contract (D4/D5/D18): claimed_at is owned strictly by Postgres via now()
-- and is written by the lease UPDATE on every launch (fresh claim, retry re-claim,
-- expired-lease adoption). It is never cleared: the trailing one-second launch
-- window counts the rows themselves, so the budget is global across workers on one
-- journal database and survives restarts.

ALTER TABLE suspendo_queue_items
    ADD COLUMN priority int NOT NULL DEFAULT 0;

ALTER TABLE suspendo_queue_items
    ADD COLUMN claimed_at timestamptz NULL;

-- Prioritized claim index: the D22 claim order (priority DESC, updated_at ASC,
-- item_id ASC) for prioritized queues, degenerating to the exact pre-D22
-- (updated_at, item_id) order when every row carries the default 0. Replaces the
-- V6 partial index by the same drop/recreate the failure policy used (the
-- fresh-before-retried tie-break lives only in the claim query's CASE arm and
-- needs no index term). The leading (queue_name, priority DESC) prefix also backs
-- the bounded-depth PENDING count.
DROP INDEX IF EXISTS suspendo_queue_items_pending;
CREATE INDEX IF NOT EXISTS suspendo_queue_items_pending
    ON suspendo_queue_items (queue_name, priority DESC, updated_at ASC, item_id ASC)
    WHERE status = 'PENDING';

-- Trailing-window index for the dispatch rate gate (D22): the launch count
-- `WHERE queue_name = ? AND claimed_at > now() - interval '1 second'` becomes a
-- bounded range scan instead of a full-queue scan.
CREATE INDEX IF NOT EXISTS suspendo_queue_items_claimed
    ON suspendo_queue_items (queue_name, claimed_at DESC)
    WHERE claimed_at IS NOT NULL;
