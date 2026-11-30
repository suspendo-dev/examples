package dev.suspendo.examples.ktorpostgres

import dev.suspendo.core.Clock
import dev.suspendo.core.Journal
import dev.suspendo.core.TimerPoller
import dev.suspendo.core.TimerRef
import dev.suspendo.core.TimerStatus
import dev.suspendo.core.WorkflowId
import dev.suspendo.ktor.Suspendo
import dev.suspendo.ktor.SuspendoDrainResultKey
import dev.suspendo.postgres.ClaimedRun
import dev.suspendo.postgres.PostgresJournal
import dev.suspendo.postgres.WorkerId
import io.ktor.http.HttpStatusCode
import io.ktor.server.application.Application
import io.ktor.server.application.ApplicationStarted
import io.ktor.server.application.ApplicationStopped
import io.ktor.server.application.ApplicationStopping
import io.ktor.server.application.install
import io.ktor.server.application.log
import io.ktor.server.engine.embeddedServer
import io.ktor.server.netty.Netty
import io.ktor.server.response.respondText
import io.ktor.server.routing.get
import io.ktor.server.routing.post
import io.ktor.server.routing.routing
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import org.postgresql.ds.PGSimpleDataSource
import org.slf4j.LoggerFactory
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import kotlin.time.toJavaDuration

/**
 * All knobs of the demo, read from the environment once at startup.
 * Durations accept `kotlin.time` syntax: `24h`, `5s`, `500ms`.
 */
public data class AppConfig(
    public val dbUrl: String,
    public val dbUser: String,
    public val dbPassword: String,
    /** The durable sleep in the demo workflow — 24h in code, shrink to `5s` for a quick run. */
    public val remindDelay: Duration,
    /** Simulated work per step — wide enough to `docker kill` the app mid-step. */
    public val stepDelay: Duration,
    /** How often the timer poller scans for due durable sleeps. */
    public val pollInterval: Duration,
    /** How long a step lease is held before an orphaned run can be re-adopted (D5). */
    public val leaseDuration: Duration,
    /** How often the adoption worker polls for orphaned runs. */
    public val adoptionInterval: Duration,
    /** Workflow started automatically on boot when the journal has no state for it. Blank disables. */
    public val demoOrderId: String?,
    public val httpPort: Int,
) {
    public companion object {
        public fun fromEnv(env: Map<String, String> = System.getenv()): AppConfig = AppConfig(
            dbUrl = env.getOrElse("SUSPENDO_DB_URL") { "jdbc:postgresql://localhost:5432/suspendo" },
            dbUser = env.getOrElse("SUSPENDO_DB_USER") { "suspendo" },
            dbPassword = env.getOrElse("SUSPENDO_DB_PASSWORD") { "suspendo" },
            remindDelay = env.parseDuration("SUSPENDO_REMIND_DELAY", default = "24h"),
            stepDelay = env.parseDuration("SUSPENDO_STEP_DELAY", default = "2s"),
            pollInterval = env.parseDuration("SUSPENDO_POLL_INTERVAL", default = "1s"),
            leaseDuration = env.parseDuration("SUSPENDO_LEASE_DURATION", default = "30s"),
            adoptionInterval = env.parseDuration("SUSPENDO_ADOPTION_INTERVAL", default = "1s"),
            demoOrderId = env.getOrElse("SUSPENDO_DEMO_ORDER_ID") { "demo-1" }.ifBlank { null },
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
    val log = LoggerFactory.getLogger("ktor-postgres")
    log.info("connecting to {} as {}", config.dbUrl, config.dbUser)
    val dataSource = postgresDataSource(config)
    val workerId = WorkerId.random()
    // One worker identity for both the lease protocol and workflow execution,
    // so leases taken by executed steps are owned (and renewed) by this worker.
    val journal = PostgresDurableJournal(dataSource, workerId, config.leaseDuration)
    val leaseJournal = PostgresJournal(dataSource, workerId, config.leaseDuration)
    val runner = OrderWorkflowRunner(journal, config.remindDelay, config.stepDelay)

    embeddedServer(Netty, port = config.httpPort) {
        orderServiceModule(config, executionJournal = journal, leaseJournal = leaseJournal, runner = runner)
    }.start(wait = true)
}

/**
 * Wires the Suspendo plugin (drain-aware worker lifecycle), the adoption
 * worker (lease-based recovery of runs orphaned by a crash, D5), the timer
 * poller (wake-up side of durable sleeps, D4), and the demo routes.
 *
 * Shutdown order is the story: workers stop pulling → adoption, poller and
 * in-flight invocations stop → server stop completes.
 */
public fun Application.orderServiceModule(
    config: AppConfig,
    executionJournal: Journal,
    leaseJournal: PostgresJournal,
    runner: OrderWorkflowRunner,
) {
    // Scope owned by the app: the adoption worker, the timer poller, and every
    // workflow invocation they start. Cancelling it is safe by the journal
    // protocol — a cancelled step is unfinished, not failed, so its lease
    // expires and a restart re-adopts the run.
    val demoScope = CoroutineScope(SupervisorJob() + CoroutineName("suspendo-demo"))

    monitor.subscribe(ApplicationStopping) {
        // Runs BEFORE the Suspendo drain below (subscription order): announce it.
        log.info("server stopping — Suspendo workers drain (stop pulling) first")
    }

    install(Suspendo) {
        journal = executionJournal
        workers = 4
        drainTimeout = 10.seconds
    }

    monitor.subscribe(ApplicationStopping) {
        // After the plugin's drain (installed first → its handler runs first):
        // workers have stopped pulling, the drain result is already recorded.
        demoScope.cancel()
        log.info(
            "adoption worker and timer poller stopped, in-flight invocations cancelled — workers drained: {}",
            attributes[SuspendoDrainResultKey],
        )
    }

    monitor.subscribe(ApplicationStopped) {
        log.info("server stopped")
    }

    monitor.subscribe(ApplicationStarted) {
        startAdoptionWorker(demoScope, config, leaseJournal, runner)

        val poller = TimerPoller(
            journal = executionJournal,
            clock = Clock.system,
            scanInterval = config.pollInterval.toJavaDuration(),
            resume = { timer ->
                demoScope.launch {
                    log.info(
                        "timer poller: '{}' due for workflow {} — resuming the run",
                        timer.ref.name,
                        timer.ref.workflowId,
                    )
                    runner.run(timer.ref.workflowId.value)
                }
            },
        )
        poller.start(demoScope)
        log.info("timer poller started (scan interval {})", config.pollInterval)

        config.demoOrderId?.let { demoOrder -> startDemoOrder(demoScope, config, executionJournal, runner, demoOrder) }
    }

    routing {
        get("/health") {
            call.respondText("ok")
        }
        post("/orders/{orderId}") {
            val orderId = checkNotNull(call.parameters["orderId"])
            demoScope.launch {
                runner.run(orderId)
            }
            call.respondText("workflow '$orderId' started — watch the logs", status = HttpStatusCode.Accepted)
        }
    }
}

/**
 * The lease-based recovery loop (design notes D5): claims one orphaned,
 * non-terminal run at a time with `FOR UPDATE SKIP LOCKED` via
 * [PostgresJournal.claimNext] and replays it with a bounded heartbeat —
 * the same shape as the library's [dev.suspendo.postgres.PostgresWorker].
 *
 * The example cannot use `PostgresWorker` as-is: it executes adopted runs
 * against a plain `PostgresJournal`, which does not implement timers yet, so
 * the pitch workflow's `delayUntil` would fail fast. Until Postgres timers
 * land upstream, this loop replays adopted runs through the timer-capable
 * [PostgresDurableJournal], using only public protocol APIs — and collapses
 * to `PostgresWorker(journal) { workflow }` once they ship.
 */
private fun Application.startAdoptionWorker(
    scope: CoroutineScope,
    config: AppConfig,
    leaseJournal: PostgresJournal,
    runner: OrderWorkflowRunner,
) {
    scope.launch {
        log.info("adoption worker {} started (lease {}, poll {})", leaseJournal.workerId, config.leaseDuration, config.adoptionInterval)
        while (isActive) {
            val claimed = leaseJournal.claimNext(leaseJournal.workerId, config.leaseDuration)
            if (claimed == null) {
                delay(config.adoptionInterval)
                continue
            }
            try {
                log.info(
                    "adopted workflow {} — step '{}' (attempt {}) re-executes, completed steps are skipped",
                    claimed.workflowId,
                    claimed.stepName,
                    claimed.attempt,
                )
                adoptAndRun(claimed, config, leaseJournal, runner)
            } catch (cause: CancellationException) {
                throw cause
            } catch (cause: Exception) {
                log.error(
                    "replaying adopted workflow {} failed — its lease expires and a later pass re-adopts it",
                    claimed.workflowId,
                    cause,
                )
                delay(config.adoptionInterval)
            }
        }
    }
}

/** Replays a claimed run with a lease heartbeat (same shape as `PostgresWorker.runWithHeartbeat`). */
private suspend fun adoptAndRun(
    claimed: ClaimedRun,
    config: AppConfig,
    leaseJournal: PostgresJournal,
    runner: OrderWorkflowRunner,
): Unit = coroutineScope {
    val heartbeat = launch {
        while (isActive) {
            delay(config.leaseDuration / 3)
            leaseJournal.renewWorkflowLease(claimed.workflowId, leaseJournal.workerId, config.leaseDuration)
        }
    }
    try {
        runner.run(claimed.workflowId.value)
    } finally {
        heartbeat.cancel()
    }
}

/** Starts the demo order unless the journal already owns its state. */
private fun Application.startDemoOrder(
    scope: CoroutineScope,
    config: AppConfig,
    journal: Journal,
    runner: OrderWorkflowRunner,
    demoOrder: String,
) {
    scope.launch {
        // A crash leaves the run in one of three journal states, each with
        // exactly one host-side way to resume it (public APIs):
        // - durable sleep still pending → the timer poller (already running)
        //   re-invokes when it comes due;
        // - a non-terminal step row → the adoption worker re-adopts it once
        //   the lease expires;
        // - no state at all → start it now (the demo's first run).
        val timer = journal.lookupTimer(TimerRef(WorkflowId(demoOrder), REMIND_TIMER_NAME))
        when {
            timer != null && timer.status == TimerStatus.SCHEDULED ->
                log.info(
                    "demo workflow '{}' is asleep at '{}' until {} — the timer poller resumes it",
                    demoOrder,
                    REMIND_TIMER_NAME,
                    timer.dueAt,
                )
            runner.hasJournalState(demoOrder) ->
                log.info("demo workflow '{}' has journal state — the adoption worker and timer poller own its recovery", demoOrder)
            else -> {
                log.info("starting demo workflow '{}' — no journal state, first run", demoOrder)
                runner.run(demoOrder)
            }
        }
    }
}
