package dev.suspendo.examples.eventspipeline

import dev.suspendo.core.Suspendo
import dev.suspendo.core.StepStatus
import dev.suspendo.core.WorkflowEvent
import dev.suspendo.core.WorkflowId
import dev.suspendo.postgres.PostgresJournal
import dev.suspendo.postgres.WorkerId
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import io.kotest.matchers.types.shouldBeInstanceOf
import kotlinx.coroutines.*
import org.postgresql.ds.PGSimpleDataSource
import org.testcontainers.containers.PostgreSQLContainer
import java.net.JarURLConnection
import java.sql.DriverManager
import java.time.Instant
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import javax.sql.DataSource
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

class EventsPipelineSmokeTest : FunSpec({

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

    test("round trip: five stages publish progress 1..5 — poll returns the latest, then the result event") {
        val documentId = "smoke-pipeline"
        val runner = DocumentPipelineRunner(journal, stageDelay = 10.milliseconds)

        runner.run(documentId) shouldBe RunOutcome.Completed

        // The five publishes of one name collapsed onto one row — the poll answers
        // the latest value, not the first.
        val progress = Suspendo.pollEvent<Int>(journal, WorkflowId(documentId), PROGRESS_EVENT)
            .shouldBeInstanceOf<WorkflowEvent<Int>>()
        progress.payload shouldBe PIPELINE_STAGES.size
        progress.eventName shouldBe PROGRESS_EVENT

        val result = Suspendo.pollEvent<String>(journal, WorkflowId(documentId), RESULT_EVENT)
            .shouldBeInstanceOf<WorkflowEvent<String>>()
        result.payload shouldBe "https://docs.example.com/$documentId"
    }

    test("kill mid-run: a fresh worker adopts after lease expiry, skipped stages stay skipped, progress survives") {
        val documentId = "smoke-crash"
        val lease = 1.seconds
        val worker1 = PostgresJournal(dataSource, WorkerId.random(), lease)
        // A 1s stage body makes the crash point wide: after the two gates below, the
        // cancel lands inside the in-flight stage's delay even when the poller or the
        // database lags. (The old 250ms let the kill miss the body — it could land
        // after the run completed or between two stage writes, leaving the journal
        // with nothing RUNNING to claim, and the adoption loop then timed out in
        // silence — issue #39.)
        val runner1 = DocumentPipelineRunner(worker1, stageDelay = 1.seconds)
        val firstRun = launch(Dispatchers.IO) { runner1.run(documentId) }
        withTimeout(15.seconds) {
            while (Suspendo.pollEvent<Int>(worker1, WorkflowId(documentId), PROGRESS_EVENT)?.payload?.let { it >= 2 } != true) {
                delay(50.milliseconds)
            }
        }
        // Crash exactly mid-stage: progress 2 is only visible once stage 2 completed,
        // so the workflow's RUNNING row is the in-flight stage 3 — gate the kill on
        // that journaled state instead of racing the poller against the runner.
        withTimeout(15.seconds) {
            while (journaledRunningSteps(worker1, documentId) == 0) delay(20.milliseconds)
        }
        // Kill mid-run: the engine journals a cancelled step as unfinished (RUNNING),
        // never as a failure — the orphan the adoption below re-claims after the 1s lease.
        firstRun.cancelAndJoin()
        check(journaledRunningSteps(worker1, documentId) >= 1) {
            "crash landed outside a stage body — no RUNNING step left to adopt, adoption could never claim this run"
        }

        // Cold restart with a new worker identity: adoption re-claims the orphaned
        // stage once the lease expires, replays (completed stages skipped), finishes.
        val restartedJournal = PostgresJournal(dataSource, WorkerId.random(), lease)
        val restartedRunner = DocumentPipelineRunner(restartedJournal, stageDelay = 250.milliseconds)
        awaitAdoptionResume(restartedJournal, restartedRunner) shouldBe RunOutcome.Completed

        // The progress row survived the crash under the same id and ends at the latest value.
        Suspendo.pollEvent<Int>(restartedJournal, WorkflowId(documentId), PROGRESS_EVENT)?.payload shouldBe PIPELINE_STAGES.size
        Suspendo.pollEvent<String>(restartedJournal, WorkflowId(documentId), RESULT_EVENT)?.payload shouldBe
            "https://docs.example.com/$documentId"
    }

    test("after bookmark: poll(after = publishedAt) answers null until a newer publish lands") {
        val documentId = "smoke-bookmark"
        val runner = DocumentPipelineRunner(journal, stageDelay = 50.milliseconds)

        runner.run(documentId) shouldBe RunOutcome.Completed
        val first = Suspendo.pollEvent<Int>(journal, WorkflowId(documentId), PROGRESS_EVENT)
            .shouldBeInstanceOf<WorkflowEvent<Int>>()

        // Nothing newer than the bookmark: the single read answers null immediately.
        Suspendo.pollEvent<Int>(journal, WorkflowId(documentId), PROGRESS_EVENT, after = first.publishedAt) shouldBe null

        // A re-published name (replay refreshes the same row) is detected by the bookmark.
        runner.run(documentId) shouldBe RunOutcome.Completed
        val newer = Suspendo.pollEvent<Int>(journal, WorkflowId(documentId), PROGRESS_EVENT, after = first.publishedAt)
            .shouldBeInstanceOf<WorkflowEvent<Int>>()
        newer.publishedAt.isAfter(first.publishedAt) shouldBe true
        newer.payload shouldBe PIPELINE_STAGES.size
    }

    test("unknown name or unknown document: the poll answers null — the caller maps it to 404") {
        val documentId = "smoke-unknown"
        // Before any publish: null (the HTTP layer renders it as 404).
        Suspendo.pollEvent<Int>(journal, WorkflowId(documentId), PROGRESS_EVENT) shouldBe null

        val runner = DocumentPipelineRunner(journal, stageDelay = 10.milliseconds)
        runner.run(documentId) shouldBe RunOutcome.Completed
        // A started document, but a name never published under it: still null.
        Suspendo.pollEvent<String>(journal, WorkflowId(documentId), "no-such-event") shouldBe null
        // Sanity: the known names poll fine under the same id.
        Suspendo.pollEvent<Int>(journal, WorkflowId(documentId), PROGRESS_EVENT)?.payload shouldBe PIPELINE_STAGES.size
    }
})

/** The workflow's RUNNING step rows straight from the journal (0 until a stage is in flight). */
private suspend fun journaledRunningSteps(journal: PostgresJournal, documentId: String): Int =
    journal.runs().firstOrNull { it.workflowId == WorkflowId(documentId) }?.statusCounts?.get(StepStatus.RUNNING) ?: 0

/**
 * Runs the adoption loop like the app's worker until it replays the orphaned run to
 * completion. A replay failure is never swallowed silently: the first cause is kept,
 * and if adoption does not resume within the timeout it is rethrown as the failure's
 * root — a bare timeout would hide exactly the failure this test exists to catch.
 */
private suspend fun awaitAdoptionResume(journal: PostgresJournal, runner: DocumentPipelineRunner): RunOutcome {
    val resumed = AtomicReference<RunOutcome?>(null)
    val firstFailure = AtomicReference<Throwable?>(null)
    val failureCount = AtomicLong(0)
    val job = CoroutineScope(Dispatchers.IO + SupervisorJob()).launch {
        while (resumed.get() == null && isActive) {
            val claimed = journal.claimNext(journal.workerId, 1.seconds) ?: run { delay(100.milliseconds); continue }
            try {
                resumed.compareAndSet(null, runner.run(claimed.workflowId.value))
            } catch (cause: CancellationException) {
                throw cause
            } catch (cause: Exception) {
                firstFailure.compareAndSet(null, cause) // keep the first failure — it is the root cause
                failureCount.incrementAndGet()
                delay(100.milliseconds)
            }
        }
    }
    return try {
        withTimeout(60.seconds) { while (resumed.get() == null) delay(50.milliseconds); checkNotNull(resumed.get()) }
    } catch (cause: TimeoutCancellationException) {
        val recorded = firstFailure.get()
        if (recorded != null) {
            throw IllegalStateException(
                "adoption did not resume within 60s — replay failed ${failureCount.get()}x; first failure: $recorded",
                recorded,
            )
        }
        throw IllegalStateException(
            "adoption did not resume within 60s — claimNext never returned a claimable run " +
                "(no orphaned RUNNING step, or the run already reached a terminal verdict)",
            cause,
        )
    } finally { job.cancel() }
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
