package dev.suspendo.examples.queueworker

import dev.suspendo.core.EnqueueResult
import dev.suspendo.core.QueueItemStatus
import dev.suspendo.core.QueuePoller
import dev.suspendo.core.QueueSpec
import dev.suspendo.core.StepOutcome
import dev.suspendo.core.StepRef
import dev.suspendo.core.Suspendo
import dev.suspendo.core.queueWorkflowId
import dev.suspendo.postgres.PostgresJournal
import dev.suspendo.postgres.WorkerId
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.collections.shouldContainInOrder
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldContain
import io.kotest.matchers.types.shouldBeInstanceOf
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.Json
import org.postgresql.ds.PGSimpleDataSource
import org.testcontainers.containers.PostgreSQLContainer
import java.net.JarURLConnection
import java.sql.DriverManager
import java.time.Duration
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.toJavaDuration

/**
 * Smoke tests for the queue-worker example against `postgres:17-alpine` with
 * the schema migrations the `suspendo-postgres` jar ships (`db/V*.sql`,
 * enumerated and applied from the jar itself). Covers the three behaviors the
 * README demonstrates: end-to-end enqueue → consume, crash mid-item →
 * restart → completes exactly once, and deduplication-key re-enqueue
 * returning the same item. The D22 queue controls have their own spec in
 * [QueueControlsTest].
 */
/** Mirrors the app's payload encoding (the `JsonStepCodec` default). */
private val json = Json { encodeDefaults = true }

class JobQueueSmokeTest : FunSpec({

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

    test("enqueue → consume end-to-end: items drain FIFO as durable workflows and complete") {
        val accepted = listOf("j1", "j2", "j3").map { jobId ->
            Suspendo.enqueue(journal, JOBS_QUEUE_NAME, JobPayload(jobId, kind = "demo"), deduplicationKey = jobId)
                .shouldBeInstanceOf<EnqueueResult.Accepted>()
        }

        val poller = QueuePoller(
            journal = journal,
            queues = listOf(jobsQueueSpec(maxConcurrency = 2, jobDelay = 10.milliseconds)),
            workerId = "smoke-drain",
            scanInterval = 50.milliseconds.toJavaDuration(),
        )
        val scope = CoroutineScope(Dispatchers.IO + SupervisorJob())
        poller.start(scope)
        try {
            awaitQueueDrained(journal, JOBS_QUEUE_NAME, expected = 3, timeout = 15.seconds)
        } finally {
            scope.cancel()
        }

        // FIFO: ascending item ids carry ascending job ids, and every item's
        // consumer workflow journaled both steps.
        val completed = journal.listQueueItems(JOBS_QUEUE_NAME, QueueItemStatus.COMPLETED)
        completed.map { it.deduplicationKey } shouldContainInOrder listOf("j1", "j2", "j3")
        completed.forEach { item ->
            item.workflowId shouldBe queueWorkflowId(JOBS_QUEUE_NAME, item.itemId)
            journal.lookup(StepRef(item.workflowId, "work"))
                .shouldBeInstanceOf<StepOutcome.Completed>()
                .payload.orEmpty().shouldContain("\"jobId\"")
                .shouldContain(checkNotNull(item.deduplicationKey))
            journal.lookup(StepRef(item.workflowId, "report")).shouldBeInstanceOf<StepOutcome.Completed>()
        }
    }

    test("kill mid-item → restart → the item re-adopts, replays, and completes exactly once") {
        val jobId = "k1"
        val workExecutions = AtomicInteger(0)
        val spec = QueueSpec<Int>(
            name = "smoke-kill",
            maxConcurrency = 1,
        ) { _ ->
            // Step payloads are journaled into a jsonb column — every step
            // body returns a JSON-encoded @Serializable value (same as the app).
            step("work") {
                workExecutions.incrementAndGet()
                delay(2.seconds) // wide kill window: the cancel lands mid-work even on slow CI runners
                json.encodeToString(JobPayload(jobId, kind = "kill-test"))
            }
            step("report") { json.encodeToString(ReportResult(jobId, message = "reported")) }
        }

        val killedScope = CoroutineScope(Dispatchers.IO + SupervisorJob())
        val killer = QueuePoller(
            journal = journal,
            queues = listOf(spec),
            workerId = "smoke-kill-worker-1",
            leaseDuration = Duration.ofSeconds(4),
            scanInterval = 50.milliseconds.toJavaDuration(),
        )
        val enqueued = Suspendo.enqueue(journal, "smoke-kill", 1, deduplicationKey = jobId)
            .shouldBeInstanceOf<EnqueueResult.Accepted>()
        val workflowId = enqueued.workflowId
        killer.start(killedScope)
        try {
            withTimeout(10.seconds) {
                // Wait for the work BODY to be executing — not just the claim —
                // so the cancel always lands inside the simulated compute.
                while (journal.listQueueItems("smoke-kill").single().status != QueueItemStatus.RUNNING ||
                    workExecutions.get() == 0
                ) {
                    delay(20.milliseconds)
                }
            }
        } finally {
            killedScope.cancel() // the crash: mid-work cancellation, item stays leased RUNNING
        }
        // Killed mid-work, before the item could complete: the interrupted attempt ran exactly once.
        workExecutions.get() shouldBe 1
        journal.listQueueItems("smoke-kill").single().status shouldBe QueueItemStatus.RUNNING
        journal.lookup(StepRef(workflowId, "report")) shouldBe null

        // Restart on a fresh worker: once the abandoned lease expires, the
        // poller re-adopts the RUNNING item, replays `work` (the interrupted
        // attempt re-executes; nothing else does), and completes the item once.
        val restarted = QueuePoller(
            journal = PostgresJournal(dataSource, WorkerId.random()),
            queues = listOf(spec),
            workerId = "smoke-kill-worker-2",
            leaseDuration = Duration.ofSeconds(4),
            scanInterval = 50.milliseconds.toJavaDuration(),
        )
        val restartedScope = CoroutineScope(Dispatchers.IO + SupervisorJob())
        restarted.start(restartedScope)
        try {
            withTimeout(15.seconds) {
                while (journal.listQueueItems("smoke-kill").single().status != QueueItemStatus.COMPLETED) {
                    delay(20.milliseconds)
                }
            }
        } finally {
            restartedScope.cancel()
        }

        workExecutions.get() shouldBe 2 // replayed exactly once more — no duplicate execution storm
        journal.listQueueItems("smoke-kill").size shouldBe 1 // one item, not two
        journal.lookup(StepRef(workflowId, "work")).shouldBeInstanceOf<StepOutcome.Completed>()
        journal.lookup(StepRef(workflowId, "report")).shouldBeInstanceOf<StepOutcome.Completed>()

        // The completed item is terminal: a drained queue claims nothing more.
        restarted.pollOnce() shouldBe emptyList()
    }

    test("deduplicationKey re-enqueue returns the same item — before and after completion") {
        val payload = JobPayload(jobId = "d1", kind = "dedup-test")
        val first = Suspendo.enqueue(journal, "smoke-dedup", payload, deduplicationKey = "d1")
            .shouldBeInstanceOf<EnqueueResult.Accepted>()
        val again = Suspendo.enqueue(journal, "smoke-dedup", payload, deduplicationKey = "d1")
        again shouldBe EnqueueResult.Duplicate(first.itemId, first.workflowId)
        journal.listQueueItems("smoke-dedup").map { it.itemId } shouldBe listOf(first.itemId)

        // Consume the single item to COMPLETED…
        QueuePoller(
            journal = journal,
            queues = listOf(
                QueueSpec<JobPayload>("smoke-dedup", maxConcurrency = 1) { payload ->
                    step("work") { json.encodeToString(JobPayload(payload.jobId, payload.kind)) }
                },
            ),
            workerId = "smoke-dedup-worker",
            scanInterval = 50.milliseconds.toJavaDuration(),
        ).pollOnce()

        // …and re-enqueueing the same key still returns the same item — no
        // second workflow is inserted even though the item is COMPLETED.
        val afterCompletion = Suspendo.enqueue(journal, "smoke-dedup", payload, deduplicationKey = "d1")
        afterCompletion shouldBe EnqueueResult.Duplicate(first.itemId, first.workflowId)
        journal.listQueueItems("smoke-dedup").map { it.itemId } shouldBe listOf(first.itemId)
        journal.listQueueItems("smoke-dedup").single().status shouldBe QueueItemStatus.COMPLETED
    }
})

/** Polls until [queue] has [expected] COMPLETED items or [timeout] elapses. */
private suspend fun awaitQueueDrained(journal: PostgresJournal, queue: String, expected: Int, timeout: kotlin.time.Duration) {
    withTimeout(timeout) {
        while (journal.listQueueItems(queue, QueueItemStatus.COMPLETED).size < expected) {
            delay(20.milliseconds)
        }
    }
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
