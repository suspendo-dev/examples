package dev.suspendo.examples.updateroundtrip

import dev.suspendo.core.*
import dev.suspendo.postgres.PostgresJournal
import dev.suspendo.postgres.WorkerId
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldContain
import io.kotest.matchers.types.shouldBeInstanceOf
import kotlinx.coroutines.*
import org.postgresql.ds.PGSimpleDataSource
import org.testcontainers.containers.PostgreSQLContainer
import java.net.JarURLConnection
import java.sql.DriverManager
import java.time.Duration
import java.util.concurrent.atomic.AtomicReference
import javax.sql.DataSource
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.toJavaDuration

class UpdateRoundTripSmokeTest : FunSpec({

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

    test("round trip: sendUpdate → awaitUpdate consumed → replyUpdate journaled → UpdateHandle.reply resolves") {
        val orderId = "smoke-roundtrip"
        val wfId = WorkflowId(orderId)
        val runner = FraudWorkflowRunner(journal, fraudDeadline = 30.seconds, stepDelay = 10.milliseconds)

        runner.run(orderId) shouldBe RunOutcome.Yielded
        val assessmentPayload = completedPayload(journal, orderId, "risk-check")
        journal.lookup(StepRef(wfId, "ship")) shouldBe null
        journal.lookupSignalWait(SignalWaitRef(wfId, FRAUD_WAIT_NAME))?.status shouldBe SignalWaitStatus.WAITING

        val accepted = Suspendo.sendUpdate(
            journal, wfId, FRAUD_WAIT_NAME,
            FraudAnswer(approved = true, reviewer = "fraud-model-v2", reason = "clean history"),
        ).shouldBeInstanceOf<SendUpdateResult.Accepted>()

        awaitPollerResume(journal, runner) shouldBe RunOutcome.Completed
        // The workflow consumed the update, journaled its reply, and finished the ship branch.
        completedPayload(journal, orderId, "risk-check") shouldBe assessmentPayload
        completedPayload(journal, orderId, "ship") shouldContain "ship"
        journal.lookup(StepRef(wfId, "reject")) shouldBe null
        journal.lookupSignalWait(SignalWaitRef(wfId, FRAUD_WAIT_NAME))?.status shouldBe SignalWaitStatus.RESOLVED

        // The producer-side poll resolves from the durable reply row the workflow wrote.
        val decision = accepted.handle.reply<FraudDecision>(Duration.ofSeconds(5))
            .shouldBeInstanceOf<FraudDecision>()
        decision.approved shouldBe true
        decision.outcome shouldBe "ship"

        // After the terminal header, a late answer is rejected without an orphaned row.
        Suspendo.sendUpdate(journal, wfId, FRAUD_WAIT_NAME, FraudAnswer(false, "late", "too late")) shouldBe
            SendUpdateResult.WorkflowAlreadyTerminal(wfId)
    }

    test("kill mid-await: fresh worker after restart still sees WAITING, answer completes the run") {
        val orderId = "smoke-crash-await"
        val wfId = WorkflowId(orderId)
        val worker1 = PostgresJournal(dataSource, WorkerId.random())
        FraudWorkflowRunner(worker1, fraudDeadline = 30.seconds, stepDelay = 10.milliseconds).run(orderId) shouldBe
            RunOutcome.Yielded
        val assessmentPayload = completedPayload(worker1, orderId, "risk-check")

        // Simulate crash and cold restart with a new worker identity.
        val restartedJournal = PostgresJournal(dataSource, WorkerId.random())
        val restartedRunner = FraudWorkflowRunner(restartedJournal, fraudDeadline = 30.seconds, stepDelay = 10.milliseconds)
        restartedJournal.lookupSignalWait(SignalWaitRef(wfId, FRAUD_WAIT_NAME))?.status shouldBe SignalWaitStatus.WAITING
        restartedRunner.run(orderId) shouldBe RunOutcome.Yielded

        val accepted = Suspendo.sendUpdate(
            restartedJournal, wfId, FRAUD_WAIT_NAME,
            FraudAnswer(approved = true, reviewer = "human-reviewer", reason = "verified by phone"),
        ).shouldBeInstanceOf<SendUpdateResult.Accepted>()
        awaitPollerResume(restartedJournal, restartedRunner) shouldBe RunOutcome.Completed
        completedPayload(restartedJournal, orderId, "risk-check") shouldBe assessmentPayload
        completedPayload(restartedJournal, orderId, "ship") shouldContain "ship"
        accepted.handle.reply<FraudDecision>(Duration.ofSeconds(5))?.approved shouldBe true
    }

    test("deadline path: no answer before the deadline wakes the run into the reject branch") {
        val orderId = "smoke-deadline"
        val wfId = WorkflowId(orderId)
        val runner = FraudWorkflowRunner(journal, fraudDeadline = 400.milliseconds, stepDelay = 10.milliseconds)

        runner.run(orderId) shouldBe RunOutcome.Yielded
        journal.lookupSignalWait(SignalWaitRef(wfId, FRAUD_WAIT_NAME))?.status shouldBe SignalWaitStatus.WAITING

        awaitPollerResume(journal, runner) shouldBe RunOutcome.Completed
        journal.lookupSignalWait(SignalWaitRef(wfId, FRAUD_WAIT_NAME))?.status shouldBe SignalWaitStatus.TIMED_OUT
        journal.lookup(StepRef(wfId, "ship")) shouldBe null
        completedPayload(journal, orderId, "reject") shouldContain "deadline"

        // The run's header is terminal — even the first answer now gets WorkflowAlreadyTerminal.
        Suspendo.sendUpdate(journal, wfId, FRAUD_WAIT_NAME, FraudAnswer(true, "late", "after deadline")) shouldBe
            SendUpdateResult.WorkflowAlreadyTerminal(wfId)
    }

    test("dedup: the same Idempotency-Key returns Duplicate with the original update and the same reply") {
        val orderId = "smoke-dedup"
        val wfId = WorkflowId(orderId)
        val runner = FraudWorkflowRunner(journal, fraudDeadline = 30.seconds, stepDelay = 10.milliseconds)
        runner.run(orderId) shouldBe RunOutcome.Yielded

        val answer = FraudAnswer(approved = false, reviewer = "fraud-model-v2", reason = "stolen card pattern")
        val accepted = Suspendo.sendUpdate(journal, wfId, FRAUD_WAIT_NAME, answer, idempotencyKey = "answer-req-1")
            .shouldBeInstanceOf<SendUpdateResult.Accepted>()
        val duplicate = Suspendo.sendUpdate(journal, wfId, FRAUD_WAIT_NAME, answer, idempotencyKey = "answer-req-1")
            .shouldBeInstanceOf<SendUpdateResult.Duplicate>()
        duplicate.updateId shouldBe accepted.updateId

        awaitPollerResume(journal, runner) shouldBe RunOutcome.Completed
        completedPayload(journal, orderId, "reject") shouldContain "stolen card pattern"

        // Both callers read the same journaled reply from the original update row.
        val fromAccepted = accepted.handle.reply<FraudDecision>(Duration.ofSeconds(5)).shouldBeInstanceOf<FraudDecision>()
        val fromDuplicate = duplicate.handle.reply<FraudDecision>(Duration.ofSeconds(5)).shouldBeInstanceOf<FraudDecision>()
        fromAccepted shouldBe fromDuplicate
        fromAccepted.approved shouldBe false
        fromAccepted.outcome shouldBe "reject"

        // The terminal header check precedes dedup (D17 gate): a late re-send with the same key is rejected outright.
        Suspendo.sendUpdate(journal, wfId, FRAUD_WAIT_NAME, answer, idempotencyKey = "answer-req-1") shouldBe
            SendUpdateResult.WorkflowAlreadyTerminal(wfId)
    }
})

private suspend fun awaitPollerResume(journal: PostgresJournal, runner: FraudWorkflowRunner): RunOutcome {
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
