package dev.suspendo.examples.queueworker

import dev.suspendo.core.EnqueueResult
import dev.suspendo.core.QueuePoller
import dev.suspendo.core.StepOutcome
import dev.suspendo.core.StepRef
import dev.suspendo.core.Suspendo
import dev.suspendo.postgres.PostgresJournal
import dev.suspendo.postgres.WorkerId
import io.ktor.http.HttpStatusCode
import io.ktor.server.application.Application
import io.ktor.server.application.ApplicationStarted
import io.ktor.server.application.ApplicationStopping
import io.ktor.server.application.log
import io.ktor.server.engine.embeddedServer
import io.ktor.server.netty.Netty
import io.ktor.server.response.respondText
import io.ktor.server.routing.get
import io.ktor.server.routing.post
import io.ktor.server.routing.routing
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import org.postgresql.ds.PGSimpleDataSource
import org.slf4j.LoggerFactory
import kotlin.time.Duration
import kotlin.time.toJavaDuration

/**
 * All knobs of the demo, read from the environment once at startup.
 * Durations accept `kotlin.time` syntax: `30s`, `5s`, `500ms`.
 */
public data class AppConfig(
    public val dbUrl: String,
    public val dbUser: String,
    public val dbPassword: String,
    /** Simulated compute inside the `work` step — wide enough to kill the app mid-job. */
    public val jobDelay: Duration,
    /** Simulated compute for `kind = "fast"` jobs — short enough that the dispatch rate cap, not the compute, paces the launches. */
    public val fastJobDelay: Duration,
    /** How often the queue poller scans for claimable items. */
    public val pollInterval: Duration,
    /** How long a claimed item's lease is held before a crash orphan becomes re-adoptable (D5/D18). */
    public val leaseDuration: Duration,
    /** Cap on concurrently RUNNING items of the queue — the per-queue lease gate (D18). */
    public val maxConcurrency: Int,
    /** Cap on item launches per trailing one-second window — the D22 dispatch rate limit; `null` keeps dispatch unlimited. */
    public val maxLaunchesPerSecond: Int?,
    public val httpPort: Int,
) {
    public companion object {
        public fun fromEnv(env: Map<String, String> = System.getenv()): AppConfig = AppConfig(
            dbUrl = env.getOrElse("SUSPENDO_DB_URL") { "jdbc:postgresql://localhost:5432/suspendo" },
            dbUser = env.getOrElse("SUSPENDO_DB_USER") { "suspendo" },
            dbPassword = env.getOrElse("SUSPENDO_DB_PASSWORD") { "suspendo" },
            jobDelay = env.parseDuration("SUSPENDO_JOB_DELAY", default = "5s"),
            fastJobDelay = env.parseDuration("SUSPENDO_FAST_JOB_DELAY", default = "150ms"),
            pollInterval = env.parseDuration("SUSPENDO_POLL_INTERVAL", default = "1s"),
            leaseDuration = env.parseDuration("SUSPENDO_LEASE_DURATION", default = "30s"),
            maxConcurrency = env.getOrElse("SUSPENDO_MAX_CONCURRENCY") { "2" }.toInt(),
            maxLaunchesPerSecond = env["SUSPENDO_MAX_LAUNCHES_PER_SECOND"]?.trim()?.takeIf { it.isNotEmpty() }?.toInt(),
            httpPort = env.getOrElse("PORT") { "8080" }.toInt(),
        )

        private fun Map<String, String>.parseDuration(name: String, default: String): Duration =
            Duration.parse(getOrElse(name) { default })
    }
}

private fun postgresDataSource(config: AppConfig): PGSimpleDataSource = PGSimpleDataSource().apply {
    setURL(config.dbUrl)
    user = config.dbUser
    password = config.dbPassword
}

public fun main() {
    val config = AppConfig.fromEnv()
    val log = LoggerFactory.getLogger("queue-worker")
    log.info("connecting to {} as {}", config.dbUrl, config.dbUser)
    val journal = PostgresJournal(postgresDataSource(config), WorkerId.random(), config.leaseDuration)
    embeddedServer(Netty, port = config.httpPort) {
        queueWorkerModule(config, journal = journal)
    }.start(wait = true)
}

/**
 * One Ktor app, two roles: the HTTP producer (POST /jobs/{id} → `Suspendo.enqueue`
 * with the path id as the deduplication key) and the embedded consumer (a
 * [QueuePoller] draining the `jobs` queue in the background, executing every
 * claimed item as a durable workflow under `queue:jobs:<itemId>`).
 * GET /jobs/{id} reports the item's queue status and its workflow's journaled steps.
 *
 * The D22 queue controls surface on both sides: the producer knobs `?priority=`
 * (higher claims first) and `?maxDepth=` (a bounded-depth enqueue past the cap
 * comes back as the typed `EnqueueResult.Refused` — answered `429`, nothing
 * persisted), and the consumer's `maxLaunchesPerSecond` dispatch cap on the
 * queue [QueueSpec].
 */
public fun Application.queueWorkerModule(config: AppConfig, journal: PostgresJournal) {
    // Scope owned by the app: the queue poller and every consumer workflow it
    // executes. Cancelling it is safe by the journal protocol — a cancelled
    // workflow leaves its item RUNNING with a lease, so after a restart the
    // poller re-adopts it once the lease expires and the journal replays it.
    val workerScope = CoroutineScope(SupervisorJob() + CoroutineName("suspendo-queue-worker"))

    monitor.subscribe(ApplicationStopping) {
        log.info("server stopping — cancelling the queue poller (in-flight items stay leased, then re-adopt)")
        workerScope.cancel()
    }

    monitor.subscribe(ApplicationStarted) {
        val poller = QueuePoller(
            journal = journal,
            queues = listOf(
                jobsQueueSpec(
                    maxConcurrency = config.maxConcurrency,
                    jobDelay = config.jobDelay,
                    maxLaunchesPerSecond = config.maxLaunchesPerSecond,
                    fastJobDelay = config.fastJobDelay,
                ),
            ),
            workerId = "queue-worker-${journal.workerId.value}",
            leaseDuration = config.leaseDuration.toJavaDuration(),
            scanInterval = config.pollInterval.toJavaDuration(),
        )
        poller.start(workerScope)
        log.info(
            "queue poller started — queue '{}' maxConcurrency {}, maxLaunchesPerSecond {} (lease {}, scan {})",
            JOBS_QUEUE_NAME,
            config.maxConcurrency,
            config.maxLaunchesPerSecond ?: "unlimited",
            config.leaseDuration,
            config.pollInterval,
        )
    }

    routing {
        get("/health") {
            call.respondText("ok")
        }
        post("/jobs/{id}") {
            val id = checkNotNull(call.parameters["id"])
            val kind = call.request.queryParameters["kind"] ?: "demo"
            // D22 producer knobs, both optional: `?priority=` dispatches the item
            // ahead of lower-priority ones (higher wins, equal stays FIFO), and
            // `?maxDepth=` bounds the queue's PENDING depth — an enqueue past the
            // cap is refused before anything is persisted.
            val priority = call.request.queryParameters["priority"]?.toIntOrNull()
            val maxDepth = call.request.queryParameters["maxDepth"]?.toLongOrNull()
            if ((call.request.queryParameters.contains("priority") && priority == null) ||
                (call.request.queryParameters.contains("maxDepth") && maxDepth == null)
            ) {
                call.respondText(
                    "invalid ?priority / ?maxDepth — integers expected",
                    status = HttpStatusCode.BadRequest,
                )
                return@post
            }
            // The path id doubles as the deduplication key: re-POSTing the same
            // id never inserts a second item (D18 producer deduplication).
            when (
                val result = Suspendo.enqueue(
                    journal,
                    JOBS_QUEUE_NAME,
                    JobPayload(id, kind),
                    deduplicationKey = id,
                    priority = priority ?: 0,
                    maxDepth = maxDepth,
                )
            ) {
                is EnqueueResult.Accepted ->
                    call.respondText(
                        "Accepted(itemId=${result.itemId}, workflow=${result.workflowId.value}) " +
                            "— job '$id' enqueued, watch the logs",
                        status = HttpStatusCode.Accepted,
                    )
                is EnqueueResult.Duplicate ->
                    call.respondText(
                        "Duplicate(itemId=${result.itemId}, workflow=${result.workflowId.value}) " +
                            "— job '$id' was already enqueued; no second item was inserted",
                        status = HttpStatusCode.OK,
                    )
                is EnqueueResult.Refused -> {
                    log.warn(
                        "enqueue of job '{}' refused — queue '{}' holds {} PENDING items (maxDepth {}); no item persisted",
                        id,
                        result.queueName,
                        result.currentDepth,
                        result.maxDepth,
                    )
                    call.respondText(
                        "Refused(queueName=${result.queueName}, maxDepth=${result.maxDepth}, currentDepth=${result.currentDepth}) " +
                            "— enqueue refused: queue '${result.queueName}' is at its bounded depth; no item was persisted",
                        status = HttpStatusCode.TooManyRequests,
                    )
                }
            }
        }
        get("/jobs/{id}") {
            val id = checkNotNull(call.parameters["id"])
            val item = journal.listQueueItems(JOBS_QUEUE_NAME).firstOrNull { it.deduplicationKey == id }
            if (item == null) {
                call.respondText("no queue item for id '$id'", status = HttpStatusCode.NotFound)
            } else {
                val renderedSteps = StringBuilder()
                JOB_STEP_NAMES.forEachIndexed { index, name ->
                    if (index > 0) renderedSteps.append(' ')
                    renderedSteps.append(
                        when (journal.lookup(StepRef(item.workflowId, name))) {
                            is StepOutcome.Completed -> "$name=COMPLETED"
                            is StepOutcome.Failed -> "$name=FAILED"
                            null -> "$name=-" // no recorded outcome yet (not started, or still RUNNING)
                        },
                    )
                }
                call.respondText(
                    "job=$id item=${item.itemId} workflow=${item.workflowId.value} " +
                        "queueStatus=${item.status} steps: $renderedSteps",
                )
            }
        }
    }
}
