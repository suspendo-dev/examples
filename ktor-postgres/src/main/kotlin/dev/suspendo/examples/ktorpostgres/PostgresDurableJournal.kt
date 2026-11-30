package dev.suspendo.examples.ktorpostgres

import dev.suspendo.core.Journal
import dev.suspendo.core.TimerRecord
import dev.suspendo.core.TimerRef
import dev.suspendo.core.TimerStatus
import dev.suspendo.core.WorkflowId
import dev.suspendo.postgres.LeasePolicy
import dev.suspendo.postgres.PostgresJournal
import dev.suspendo.postgres.WorkerId
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import java.sql.ResultSet
import java.sql.Timestamp
import java.time.Instant
import javax.sql.DataSource
import kotlin.time.Duration

/**
 * The example's journal: the library's [PostgresJournal] (the step protocol,
 * D3) with the timer protocol (D4) implemented on top of the same database.
 *
 * `suspendo-postgres` does not implement timers yet — until it does, a
 * [dev.suspendo.core.WorkflowContext.delayUntil] call against a bare
 * `PostgresJournal` fails fast, because a `Journal` is the *full* protocol
 * (steps + durable sleeps) and every backend must implement both halves.
 * This bridge exists so the pitch workflow (`delayUntil("remind", 24h)`)
 * runs end-to-end on Postgres today; when the library ships Postgres timers,
 * this class is deleted and the app wires `PostgresJournal` directly.
 *
 * Engine semantics are untouched: the bridge is a plain storage adapter for
 * the public [dev.suspendo.core.TimerJournal] interface — the engine and
 * [dev.suspendo.core.TimerPoller] consume it exactly like any other backend.
 * Delivery stays at-least-once: [pollDueTimers] never mutates, the resumed
 * run consumes the timer via [markTimerFired].
 *
 * The [workerId] and [leaseDuration] pass through to the delegated
 * [PostgresJournal] unchanged, so an app can share one worker identity and
 * lease budget between this journal (execution) and the lease protocol calls
 * on `PostgresJournal` itself (`claimNext`, `renewWorkflowLease`).
 */
public class PostgresDurableJournal(
    private val dataSource: DataSource,
    workerId: WorkerId = WorkerId.random(),
    leaseDuration: Duration = LeasePolicy.DEFAULT_LEASE_DURATION,
) : Journal by PostgresJournal(dataSource, workerId, leaseDuration) {

    override suspend fun lookupTimer(ref: TimerRef): TimerRecord? = withContext(Dispatchers.IO) {
        dataSource.connection.use { connection ->
            connection.prepareStatement(SELECT_TIMER).use { statement ->
                statement.setString(1, ref.workflowId.value)
                statement.setString(2, ref.name)
                statement.executeQuery().use { rows ->
                    if (rows.next()) rows.toTimerRecord(ref) else null
                }
            }
        }
    }

    override suspend fun scheduleTimer(record: TimerRecord) {
        withContext(Dispatchers.IO) {
            dataSource.connection.use { connection ->
                connection.prepareStatement(SCHEDULE_TIMER).use { statement ->
                    statement.setString(1, record.ref.workflowId.value)
                    statement.setString(2, record.ref.name)
                    statement.setTimestamp(3, Timestamp.from(record.dueAt))
                    statement.executeUpdate()
                }
            }
        }
    }

    override suspend fun pollDueTimers(now: Instant): List<TimerRecord> = withContext(Dispatchers.IO) {
        dataSource.connection.use { connection ->
            connection.prepareStatement(POLL_DUE).use { statement ->
                statement.setTimestamp(1, Timestamp.from(now))
                statement.executeQuery().use { rows ->
                    buildList {
                        while (rows.next()) {
                            add(rows.toTimerRecord(TimerRef(WorkflowId(rows.getString("workflow_id")), rows.getString("timer_name"))))
                        }
                    }
                }
            }
        }
    }

    override suspend fun markTimerFired(ref: TimerRef) {
        withContext(Dispatchers.IO) {
            dataSource.connection.use { connection ->
                connection.prepareStatement(MARK_FIRED).use { statement ->
                    statement.setString(1, ref.workflowId.value)
                    statement.setString(2, ref.name)
                    statement.executeUpdate()
                }
            }
        }
    }

    private companion object {
        val SELECT_TIMER: String = """
            SELECT due_at, status FROM suspendo_timers
            WHERE workflow_id = ? AND timer_name = ?
        """.trimIndent()

        // The engine schedules a timer only after observing it absent, so the
        // upsert never overwrites a record it did not schedule.
        val SCHEDULE_TIMER: String = """
            INSERT INTO suspendo_timers (workflow_id, timer_name, due_at, status)
            VALUES (?, ?, ?, 'SCHEDULED')
            ON CONFLICT (workflow_id, timer_name) DO UPDATE
            SET due_at = EXCLUDED.due_at, status = 'SCHEDULED'
        """.trimIndent()

        val POLL_DUE: String = """
            SELECT workflow_id, timer_name, due_at, status FROM suspendo_timers
            WHERE status = 'SCHEDULED' AND due_at <= ?
            ORDER BY due_at, workflow_id, timer_name
        """.trimIndent()

        val MARK_FIRED: String = """
            UPDATE suspendo_timers SET status = 'FIRED'
            WHERE workflow_id = ? AND timer_name = ?
        """.trimIndent()
    }
}

/** Reads the timer row under the cursor as a [TimerRecord] for [ref]. */
private fun ResultSet.toTimerRecord(ref: TimerRef): TimerRecord = TimerRecord(
    ref = ref,
    dueAt = getTimestamp("due_at").toInstant(),
    status = TimerStatus.valueOf(getString("status")),
)
