package dev.suspendo.examples.queueworker

import dev.suspendo.core.EnqueueResult
import dev.suspendo.core.QueuePoller
import dev.suspendo.core.QueueSpec
import dev.suspendo.core.Suspendo
import dev.suspendo.postgres.PostgresJournal
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.longs.shouldBeGreaterThan
import io.kotest.matchers.shouldBe
import io.kotest.matchers.types.shouldBeInstanceOf
import kotlinx.coroutines.delay
import kotlinx.serialization.json.Json
import org.postgresql.ds.PGSimpleDataSource
import org.testcontainers.containers.PostgreSQLContainer
import java.net.JarURLConnection
import java.sql.DriverManager
import java.time.Duration
import java.time.Instant
import javax.sql.DataSource
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.toJavaDuration

/**
 * Queue-controls tests for the queue-worker example (D22) against
 * `postgres:17-alpine` with the schema migrations the `suspendo-postgres` jar
 * ships (`db/V*.sql`, enumerated and applied from the jar itself). Covers the
 * three controls the README demonstrates: per-item priority claim order
 * (higher first, equal stays FIFO), the bounded-depth `EnqueueResult.Refused`
 * (nothing persisted past the cap), and the `maxLaunchesPerSecond` dispatch
 * throttle (one launch per trailing one-second window, judged on the database
 * clock). Each test runs on its own queue name, so their PENDING backlogs
 * never mix.
 */
/** Mirrors the app's payload encoding (the `JsonStepCodec` default). */
private val json = Json { encodeDefaults = true }

/** Queue names of the controls tests — one per test, so they never interfere. */
private const val PRIORITY_QUEUE = "controls-priority"
private const val DEPTH_QUEUE = "controls-depth"
private const val RATE_QUEUE = "controls-rate"

/**
 * The app's one-step consumer shape bound to a controls-test queue name — the
 * app's own [jobsQueueSpec] is pinned to the `jobs` queue, and these tests
 * observe claim order and throttling, not the workflow's steps.
 */
private fun controlsQueueSpec(
    name: String,
    maxConcurrency: Int,
    maxLaunchesPerSecond: Int? = null,
): QueueSpec<JobPayload> = QueueSpec(
    name = name,
    maxConcurrency = maxConcurrency,
    maxLaunchesPerSecond = maxLaunchesPerSecond,
) { payload ->
    step("work") { json.encodeToString(JobPayload(payload.jobId, payload.kind)) }
}

class QueueControlsTest : FunSpec({

    val postgres = PostgreSQLContainer<Nothing>("postgres:17-alpine").apply {
        withDatabaseName("suspendo"); withUsername("suspendo"); withPassword("suspendo")
    }
    val dataSource by lazy { controlsDataSource(postgres.jdbcUrl, postgres.username, postgres.password) }
    val journal by lazy { PostgresJournal(dataSource) }

    beforeSpec {
        postgres.start()
        applyControlsDdl(postgres.jdbcUrl, postgres.username, postgres.password)
    }
    afterSpec { postgres.stop() }

    test("priority: a priority = 5 item claims ahead of earlier-enqueued priority 0 items") {
        val fifo = listOf("c1", "c2").map { jobId ->
            Suspendo.enqueue(journal, PRIORITY_QUEUE, JobPayload(jobId, kind = "controls"), deduplicationKey = jobId)
                .shouldBeInstanceOf<EnqueueResult.Accepted>()
        }
        // Enqueued last, dispatched first: the claim order's leading term is
        // priority DESC, with equal priorities falling back to FIFO.
        val vip = Suspendo.enqueue(
            journal,
            PRIORITY_QUEUE,
            JobPayload("vip", kind = "controls"),
            deduplicationKey = "vip",
            priority = 5,
        ).shouldBeInstanceOf<EnqueueResult.Accepted>()
        journal.getQueueItem(vip.itemId)?.priority shouldBe 5
        fifo.forEach { journal.getQueueItem(it.itemId)?.priority shouldBe 0 }

        val poller = QueuePoller(
            journal = journal,
            queues = listOf(controlsQueueSpec(PRIORITY_QUEUE, maxConcurrency = 1)),
            workerId = "controls-priority",
            scanInterval = 50.milliseconds.toJavaDuration(),
        )
        val claimOrder = buildList {
            repeat(3) { addAll(pollOnceClaimedKeys(poller)) }
        }
        claimOrder shouldBe listOf("vip", "c1", "c2")
    }

    test("maxDepth: the enqueue past the cap returns Refused and persists nothing") {
        Suspendo.enqueue(journal, DEPTH_QUEUE, JobPayload("d1", kind = "controls"), deduplicationKey = "d1", maxDepth = 2)
            .shouldBeInstanceOf<EnqueueResult.Accepted>()
        Suspendo.enqueue(journal, DEPTH_QUEUE, JobPayload("d2", kind = "controls"), deduplicationKey = "d2", maxDepth = 2)
            .shouldBeInstanceOf<EnqueueResult.Accepted>()
        journal.queueDepth(DEPTH_QUEUE) shouldBe 2

        // Depth cap reached: the third enqueue is refused under the per-queue
        // lock — typed outcome, no row inserted, no workflow to await.
        val refused = Suspendo.enqueue(journal, DEPTH_QUEUE, JobPayload("d3", kind = "controls"), deduplicationKey = "d3", maxDepth = 2)
        refused shouldBe EnqueueResult.Refused(queueName = DEPTH_QUEUE, maxDepth = 2, currentDepth = 2)

        journal.listQueueItems(DEPTH_QUEUE).map { it.deduplicationKey } shouldBe listOf("d1", "d2")
        journal.queueDepth(DEPTH_QUEUE) shouldBe 2
    }

    test("maxLaunchesPerSecond: claims throttle to one per trailing one-second window") {
        listOf("r1", "r2", "r3").forEach { jobId ->
            Suspendo.enqueue(journal, RATE_QUEUE, JobPayload(jobId, kind = "controls"), deduplicationKey = jobId)
                .shouldBeInstanceOf<EnqueueResult.Accepted>()
        }
        val poller = QueuePoller(
            journal = journal,
            queues = listOf(controlsQueueSpec(RATE_QUEUE, maxConcurrency = 3, maxLaunchesPerSecond = 1)),
            workerId = "controls-rate",
            scanInterval = 50.milliseconds.toJavaDuration(),
        )

        // First scan launches exactly one item — all three concurrency slots
        // sit free, the rate gate is what stops the second claim.
        pollOnceClaimedKeys(poller) shouldBe listOf("r1")

        // The immediate next scan runs inside item 1's trailing window: refused.
        pollOnceClaimedKeys(poller) shouldBe emptyList()

        // Once the window rolls over on the database clock, the next item claims
        // — and the scan after that is throttled again.
        delay(1100.milliseconds)
        pollOnceClaimedKeys(poller) shouldBe listOf("r2")
        pollOnceClaimedKeys(poller) shouldBe emptyList()

        // The persisted claimed_at instants carry the throttle: the two launches
        // sit at least a second apart on the database clock.
        val claimedAts: List<Instant> = journal.listQueueItems(RATE_QUEUE).mapNotNull { it.claimedAt }.sorted()
        claimedAts.size shouldBe 2
        Duration.between(claimedAts[0], claimedAts[1]).toMillis() shouldBeGreaterThan 900L
    }
})

/** One scan; the deduplication keys of the items it claimed, in claim order. */
private suspend fun pollOnceClaimedKeys(poller: QueuePoller): List<String> =
    poller.pollOnce().map { checkNotNull(it.deduplicationKey) }

/**
 * Applies the schema migrations shipped in the `suspendo-postgres` jar
 * (`db/V<i>__*.sql` — the library never auto-migrates; the consumer applies
 * them). The jar's `db/` directory entries are enumerated off the same
 * classpath the code under test resolves, so whatever version the build
 * resolves is exactly the schema applied — the released pin (V1–V10) and a
 * `-SNAPSHOT` main build (V1–V11) each get their own, and the applied schema
 * can never drift from the library under test.
 */
private fun applyControlsDdl(jdbcUrl: String, user: String, password: String) {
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

private fun controlsDataSource(jdbcUrl: String, user: String, password: String): DataSource =
    PGSimpleDataSource().apply { setURL(jdbcUrl); this.user = user; this.password = password }
