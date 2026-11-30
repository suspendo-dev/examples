package dev.suspendo.examples.ktorpostgres

import dev.suspendo.core.Clock
import dev.suspendo.core.StepOutcome
import dev.suspendo.core.StepRef
import dev.suspendo.core.TimerPoller
import dev.suspendo.core.WorkflowId
import dev.suspendo.postgres.PostgresJournal
import dev.suspendo.postgres.WorkerId
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldNotBeBlank
import io.kotest.matchers.types.shouldBeInstanceOf
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.withTimeout
import org.testcontainers.containers.PostgreSQLContainer
import java.nio.file.Files
import java.nio.file.Paths
import java.sql.DriverManager
import java.util.concurrent.atomic.AtomicReference
import javax.sql.DataSource
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.toJavaDuration

/**
 * Smoke test of the example's real wiring: the library journal + the example
 * timer bridge + the engine + the poller, against a real Postgres
 * (Testcontainers), with the demo delays shrunk to milliseconds so the whole
 * durable-sleep cycle — yield, wake-up, resume past the sleep — runs in a
 * couple of seconds on the real clock.
 */
class OrderWorkflowSmokeTest : FunSpec({

    val postgres = PostgreSQLContainer<Nothing>("postgres:17-alpine").apply {
        withDatabaseName("suspendo")
        withUsername("suspendo")
        withPassword("suspendo")
    }

    val orderId = "smoke-1"
    val workflowId = WorkflowId(orderId)

    // Lazy: the container must start (and the DDL apply) before the wiring is
    // built — first access happens inside a test.
    val dataSource by lazy { journalDataSource(postgres.jdbcUrl, postgres.username, postgres.password) }
    val journal by lazy { PostgresDurableJournal(dataSource) }
    val runner by lazy { OrderWorkflowRunner(journal, remindDelay = 500.milliseconds, stepDelay = 10.milliseconds) }

    beforeSpec {
        postgres.start()
        applyDdl(postgres.jdbcUrl, postgres.username, postgres.password)
    }

    afterSpec {
        postgres.stop()
    }

    test("workflow yields at the durable sleep, skips completed steps on replay, completes after the timer fires") {
        // First invocation: fetch + charge run, the run yields at 'remind'.
        runner.run(orderId) shouldBe RunOutcome.Yielded

        val fetchPayload = completedPayload(journal, orderId, "fetch")
        val chargePayload = completedPayload(journal, orderId, "charge")
        journal.lookup(StepRef(workflowId, "notify")) shouldBe null // past the sleep — not reached yet

        // The timer poller is the wake-up side of the durable sleep.
        val resumedOutcome = AtomicReference<RunOutcome?>(null)
        val poller = TimerPoller(
            journal = journal,
            clock = Clock.system,
            scanInterval = 50.milliseconds.toJavaDuration(),
            resume = { timer -> resumedOutcome.set(runner.run(timer.ref.workflowId.value)) },
        )
        val pollerJob = poller.start(CoroutineScope(Dispatchers.IO + SupervisorJob()))

        withTimeout(15.seconds) {
            while (resumedOutcome.get() == null) delay(50.milliseconds)
        }
        resumedOutcome.get() shouldBe RunOutcome.Completed
        pollerJob.cancel()

        // Completed steps were skipped, not re-run: their journaled payloads
        // are byte-for-byte the ones recorded before the sleep, and 'notify'
        // is now recorded too.
        completedPayload(journal, orderId, "fetch") shouldBe fetchPayload
        completedPayload(journal, orderId, "charge") shouldBe chargePayload
        completedPayload(journal, orderId, "notify").shouldNotBeBlank()
    }

    test("a run orphaned mid-step is re-adopted via claimNext and replayed") {
        // Simulate a crash mid-'fetch': a RUNNING row whose 1ms lease has
        // already expired (the journal stamps lease_until = now + leaseDuration).
        val crashedWorker = PostgresJournal(dataSource, WorkerId.random(), leaseDuration = 1.milliseconds)
        val crashId = "smoke-crash"
        crashedWorker.markRunning(StepRef(WorkflowId(crashId), "fetch"))

        val claimed = checkNotNull(crashedWorker.claimNext()) { "expected the expired RUNNING row to be claimable" }
        claimed.workflowId shouldBe WorkflowId(crashId)
        claimed.stepName shouldBe "fetch"

        // Replaying the claimed run (the adoption worker's job) runs the
        // steps — 'fetch' had no completed payload — and yields at the sleep.
        runner.run(crashId) shouldBe RunOutcome.Yielded
        completedPayload(journal, crashId, "fetch").shouldNotBeBlank()
        completedPayload(journal, crashId, "charge").shouldNotBeBlank()

        // After the sleep's deadline passes, a replay continues past it.
        delay(600.milliseconds)
        runner.run(crashId) shouldBe RunOutcome.Completed
        completedPayload(journal, crashId, "notify").shouldNotBeBlank()
    }
})

/** Reads the completed payload of a step — fails the spec if it is not completed. */
private suspend fun completedPayload(journal: dev.suspendo.core.Journal, orderId: String, step: String): String {
    val outcome = journal.lookup(StepRef(WorkflowId(orderId), step))
    outcome.shouldBeInstanceOf<StepOutcome.Completed>()
    return outcome.payload.orEmpty()
}

/** Applies the example's DDL (db/init.sql) — the same file compose mounts into Postgres init. */
private fun applyDdl(jdbcUrl: String, user: String, password: String) {
    val initSql = Paths.get("db", "init.sql")
    check(Files.exists(initSql)) { "DDL script not found at ${initSql.toAbsolutePath()} (test working directory must be the module directory)" }
    DriverManager.getConnection(jdbcUrl, user, password).use { connection ->
        Files.readString(initSql)
            .lineSequence()
            .filterNot { it.trimStart().startsWith("--") } // strip comments: they may contain ';' too
            .joinToString("\n")
            .split(";")
            .map { it.trim() }
            .filter { it.isNotEmpty() }
            .forEach { statement ->
                connection.createStatement().use { it.execute(statement) }
            }
    }
}

/** A [DataSource] over the container — the same shape the app wires in Main.kt. */
private fun journalDataSource(jdbcUrl: String, user: String, password: String): DataSource =
    org.postgresql.ds.PGSimpleDataSource().apply {
        setURL(jdbcUrl)
        this.user = user
        this.password = password
    }
