package dev.suspendo.examples.approvalgate

import dev.suspendo.core.*
import dev.suspendo.postgres.PostgresJournal
import dev.suspendo.postgres.WorkerId
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldContain
import io.kotest.matchers.string.shouldNotBeBlank
import io.kotest.matchers.types.shouldBeInstanceOf
import kotlinx.coroutines.*
import org.postgresql.ds.PGSimpleDataSource
import org.testcontainers.containers.PostgreSQLContainer
import java.net.JarURLConnection
import java.sql.DriverManager
import java.util.concurrent.atomic.AtomicReference
import javax.sql.DataSource
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.toJavaDuration

class ApprovalWorkflowSmokeTest : FunSpec({

    val postgres = PostgreSQLContainer<Nothing>("postgres:17-alpine").apply {
        withDatabaseName("suspendo"); withUsername("suspendo"); withPassword("suspendo")
    }
    val dataSource by lazy { journalDataSource(postgres.jdbcUrl, postgres.username, postgres.password) }
    val journal by lazy { PostgresJournal(dataSource) }

    beforeSpec {
        postgres.start()
        applyDdl(postgres.jdbcUrl, postgres.username, postgres.password)
    }
    afterSpec { postgres.stop() }

    test("approve path: yields awaiting signal, wakes via SignalPoller, skips completed steps, rejects late signals") {
        val orderId = "smoke-approve"
        val wfId = WorkflowId(orderId)
        val runner = ApprovalWorkflowRunner(journal, approvalDeadline = 30.seconds, stepDelay = 10.milliseconds)

        runner.run(orderId) shouldBe RunOutcome.Yielded
        val fetchPayload = completedPayload(journal, orderId, "fetch")
        val chargePayload = completedPayload(journal, orderId, "charge")
        journal.lookup(StepRef(wfId, "notify")) shouldBe null
        journal.lookupSignalWait(SignalWaitRef(wfId, APPROVAL_SIGNAL_NAME))?.status shouldBe SignalWaitStatus.WAITING

        val accepted = Suspendo.sendSignal(journal, wfId, APPROVAL_SIGNAL_NAME, true, idempotencyKey = "req-1")
            .shouldBeInstanceOf<SendSignalResult.Accepted>()
        Suspendo.sendSignal(journal, wfId, APPROVAL_SIGNAL_NAME, true, idempotencyKey = "req-1") shouldBe
            SendSignalResult.Duplicate(accepted.signalId)

        awaitPollerResume(journal, runner) shouldBe RunOutcome.Completed
        completedPayload(journal, orderId, "fetch") shouldBe fetchPayload
        completedPayload(journal, orderId, "charge") shouldBe chargePayload
        completedPayload(journal, orderId, "notify") shouldContain "approved"
        journal.lookup(StepRef(wfId, "notifyRejection")) shouldBe null
        Suspendo.sendSignal(journal, wfId, APPROVAL_SIGNAL_NAME, true) shouldBe
            SendSignalResult.WorkflowAlreadyTerminal(wfId)
    }

    test("crash mid-await: fresh worker after restart still sees WAITING, approve completes the run") {
        val orderId = "smoke-crash-await"
        val wfId = WorkflowId(orderId)
        val worker1 = PostgresJournal(dataSource, WorkerId.random())
        ApprovalWorkflowRunner(worker1, approvalDeadline = 30.seconds, stepDelay = 10.milliseconds).run(orderId) shouldBe
            RunOutcome.Yielded
        val fetchPayload = completedPayload(worker1, orderId, "fetch")
        val chargePayload = completedPayload(worker1, orderId, "charge")

        // Simulate crash and cold restart with a new worker identity.
        val restartedJournal = PostgresJournal(dataSource, WorkerId.random())
        val restartedRunner = ApprovalWorkflowRunner(restartedJournal, approvalDeadline = 30.seconds, stepDelay = 10.milliseconds)
        restartedJournal.lookupSignalWait(SignalWaitRef(wfId, APPROVAL_SIGNAL_NAME))?.status shouldBe SignalWaitStatus.WAITING
        restartedRunner.run(orderId) shouldBe RunOutcome.Yielded

        Suspendo.sendSignal(restartedJournal, wfId, APPROVAL_SIGNAL_NAME, true).shouldBeInstanceOf<SendSignalResult.Accepted>()
        awaitPollerResume(restartedJournal, restartedRunner) shouldBe RunOutcome.Completed
        completedPayload(restartedJournal, orderId, "fetch") shouldBe fetchPayload
        completedPayload(restartedJournal, orderId, "charge") shouldBe chargePayload
        completedPayload(restartedJournal, orderId, "notify").shouldNotBeBlank()
    }

    test("deadline path: no approval before deadline wakes run into notifyRejection") {
        val orderId = "smoke-deadline"
        val wfId = WorkflowId(orderId)
        val runner = ApprovalWorkflowRunner(journal, approvalDeadline = 400.milliseconds, stepDelay = 10.milliseconds)

        runner.run(orderId) shouldBe RunOutcome.Yielded
        journal.lookupSignalWait(SignalWaitRef(wfId, APPROVAL_SIGNAL_NAME))?.status shouldBe SignalWaitStatus.WAITING

        awaitPollerResume(journal, runner) shouldBe RunOutcome.Completed
        journal.lookupSignalWait(SignalWaitRef(wfId, APPROVAL_SIGNAL_NAME))?.status shouldBe SignalWaitStatus.TIMED_OUT
        journal.lookup(StepRef(wfId, "notify")) shouldBe null
        completedPayload(journal, orderId, "notifyRejection") shouldContain "deadline"
    }
})

private suspend fun awaitPollerResume(journal: PostgresJournal, runner: ApprovalWorkflowRunner): RunOutcome {
    val resumed = AtomicReference<RunOutcome?>(null)
    val job = SignalPoller(journal, Clock.system, 50.milliseconds.toJavaDuration()) { wait ->
        resumed.set(runner.run(wait.ref.workflowId.value))
    }.start(CoroutineScope(Dispatchers.IO + SupervisorJob()))
    return try {
        withTimeout(15.seconds) { while (resumed.get() == null) delay(50.milliseconds) }
        checkNotNull(resumed.get())
    } finally { job.cancel() }
}

private suspend fun completedPayload(journal: PostgresJournal, orderId: String, step: String): String {
    val outcome = journal.lookup(StepRef(WorkflowId(orderId), step)).shouldBeInstanceOf<StepOutcome.Completed>()
    return outcome.payload.orEmpty()
}

/**
 * Applies the schema migrations shipped in the `suspendo-postgres` jar
 * (`db/V<i>__*.sql` — the library never auto-migrates; the consumer applies
 * them). The jar's `db/` directory entries are enumerated off the same
 * classpath the code under test resolves, so whatever version the build
 * resolves is exactly the schema applied — the released pin (V1–V10) and a
 * `-SNAPSHOT` main build (V1–V11) each get their own, and the applied schema
 * can never drift from the library under test.
 */
private fun applyDdl(jdbcUrl: String, user: String, password: String) {
    val migrations = classpathMigrations()
    check(migrations.isNotEmpty()) { "no db/V*.sql migrations found on the suspendo-postgres classpath" }
    DriverManager.getConnection(jdbcUrl, user, password).use { conn ->
        migrations.forEach { name ->
            val body = PostgresJournal::class.java.classLoader.getResourceAsStream(name)!!
                .bufferedReader().readLines()
                .filterNot { it.trimStart().startsWith("--") } // strip comments: they may contain ';' too
                .joinToString("\n")
            body.split(";").map { it.trim() }.filter { it.isNotEmpty() }
                .forEach { sql -> conn.createStatement().use { it.execute(sql) } }
        }
    }
}

/** The `db/V<i>__*.sql` resource names on the classpath, in version order. */
private fun classpathMigrations(): List<String> {
    val found = linkedSetOf<String>()
    val urls = PostgresJournal::class.java.classLoader.getResources("db")
    while (urls.hasMoreElements()) {
        val url = urls.nextElement()
        // The dependency resolves to a jar; `useCaches = false` gives us a
        // private JarFile handle we can (and must) close.
        if (url.protocol == "jar") {
            val connection = url.openConnection() as JarURLConnection
            connection.useCaches = false
            connection.jarFile.use { jar ->
                val entries = jar.entries()
                while (entries.hasMoreElements()) {
                    val name = entries.nextElement().name
                    if (name.matches(MIGRATION_PATH)) found += name
                }
            }
        }
    }
    return found.sortedBy { it.substringAfter('V').substringBefore("__").toInt() }
}

private val MIGRATION_PATH = Regex("db/V\\d+__.+\\.sql")

private fun journalDataSource(jdbcUrl: String, user: String, password: String): DataSource =
    PGSimpleDataSource().apply { setURL(jdbcUrl); this.user = user; this.password = password }
