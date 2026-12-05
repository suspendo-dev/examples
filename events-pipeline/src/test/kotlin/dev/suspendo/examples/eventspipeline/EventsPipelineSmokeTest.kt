package dev.suspendo.examples.eventspipeline

import dev.suspendo.core.Suspendo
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
import java.nio.file.Files
import java.nio.file.Paths
import java.sql.DriverManager
import java.time.Instant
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
        val runner1 = DocumentPipelineRunner(worker1, stageDelay = 250.milliseconds)
        val firstRun = launch(Dispatchers.IO) { runner1.run(documentId) }
        withTimeout(15.seconds) {
            while (Suspendo.pollEvent<Int>(worker1, WorkflowId(documentId), PROGRESS_EVENT)?.payload?.let { it >= 2 } != true) {
                delay(50.milliseconds)
            }
        }
        // Kill mid-run: the interrupted stage stays RUNNING under a 1s lease.
        firstRun.cancelAndJoin()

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

/** Runs the adoption loop like the app's worker until it replays the orphaned run to completion. */
private suspend fun awaitAdoptionResume(journal: PostgresJournal, runner: DocumentPipelineRunner): RunOutcome {
    val resumed = AtomicReference<RunOutcome?>(null)
    val job = CoroutineScope(Dispatchers.IO + SupervisorJob()).launch {
        while (resumed.get() == null && isActive) {
            val claimed = journal.claimNext(journal.workerId, 1.seconds) ?: run { delay(100.milliseconds); continue }
            try {
                resumed.compareAndSet(null, runner.run(claimed.workflowId.value))
            } catch (cause: CancellationException) {
                throw cause
            } catch (_: Exception) {
                delay(100.milliseconds)
            }
        }
    }
    return try {
        withTimeout(30.seconds) { while (resumed.get() == null) delay(50.milliseconds); checkNotNull(resumed.get()) }
    } finally { job.cancel() }
}

private fun applyDdl(jdbcUrl: String, user: String, password: String) {
    val initSql = Paths.get("db", "init.sql")
    check(Files.exists(initSql)) { "DDL script not found at ${initSql.toAbsolutePath()}" }
    DriverManager.getConnection(jdbcUrl, user, password).use { conn ->
        Files.readString(initSql).lineSequence()
            .filterNot { it.trimStart().startsWith("--") }
            .joinToString("\n").split(";").map { it.trim() }.filter { it.isNotEmpty() }
            .forEach { sql -> conn.createStatement().use { it.execute(sql) } }
    }
}

private fun journalDataSource(jdbcUrl: String, user: String, password: String): DataSource =
    PGSimpleDataSource().apply { setURL(jdbcUrl); this.user = user; this.password = password }
