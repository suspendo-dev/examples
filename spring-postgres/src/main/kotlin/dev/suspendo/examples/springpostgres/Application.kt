package dev.suspendo.examples.springpostgres

import dev.suspendo.core.Clock
import dev.suspendo.core.TimerPoller
import dev.suspendo.core.TimerRef
import dev.suspendo.core.TimerStatus
import dev.suspendo.core.WorkflowId
import dev.suspendo.postgres.ClaimedRun
import dev.suspendo.postgres.PostgresJournal
import dev.suspendo.postgres.WorkerId
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import org.slf4j.LoggerFactory
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.boot.runApplication
import org.springframework.context.SmartLifecycle
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.http.ResponseEntity
import org.springframework.stereotype.Component
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RestController
import java.util.concurrent.atomic.AtomicBoolean
import javax.sql.DataSource
import kotlin.time.Duration
import kotlin.time.toJavaDuration

@SpringBootApplication
@EnableConfigurationProperties(DemoProperties::class)
class SpringPostgresApplication

fun main(args: Array<String>) {
    runApplication<SpringPostgresApplication>(*args)
}

/** Demo-specific knobs bound from `demo.*` in `application.yml`. */
@ConfigurationProperties(prefix = "demo")
class DemoProperties {
    var remindDelay: String = "24h"
    var stepDelay: String = "2s"
    var pollInterval: String = "1s"
    var leaseDuration: String = "30s"
    var adoptionInterval: String = "1s"
    var orderId: String = "demo-1"

    fun remindDelayDuration(): Duration = Duration.parse(remindDelay)
    fun stepDelayDuration(): Duration = Duration.parse(stepDelay)
    fun pollIntervalDuration(): Duration = Duration.parse(pollInterval)
    fun leaseDurationValue(): Duration = Duration.parse(leaseDuration)
    fun adoptionIntervalDuration(): Duration = Duration.parse(adoptionInterval)
    fun demoOrderIdOrNull(): String? = orderId.ifBlank { null }
}

/**
 * Registers the `PostgresJournal` bean — `suspendo-spring-boot-starter` detects
 * it via `@ConditionalOnBean(Journal::class)` and automatically wires
 * `SuspendoSettings`, `SuspendoLifecycle`, `SuspendoHealth`, and
 * `SuspendoHealthIndicator` (`/actuator/health`).
 */
@Configuration(proxyBeanMethods = false)
class SuspendoConfig {
    @Bean
    fun postgresJournal(dataSource: DataSource, demo: DemoProperties): PostgresJournal =
        PostgresJournal(dataSource, WorkerId.random(), demo.leaseDurationValue())

    @Bean
    fun orderWorkflowRunner(journal: PostgresJournal, demo: DemoProperties): OrderWorkflowRunner =
        OrderWorkflowRunner(journal, demo.remindDelayDuration(), demo.stepDelayDuration())
}

/**
 * Runs the adoption worker (lease recovery, D5), the [TimerPoller] (durable
 * sleep wake-ups, D4), and the startup demo order. Sits at
 * `DEFAULT_PHASE - 512` so `SuspendoLifecycle` (`DEFAULT_PHASE`) drains first
 * on context close.
 */
@Component
class OrderDemoHost(
    private val journal: PostgresJournal,
    private val runner: OrderWorkflowRunner,
    private val demo: DemoProperties,
) : SmartLifecycle {
    private val log = LoggerFactory.getLogger(OrderDemoHost::class.java)
    private val running = AtomicBoolean(false)
    private var scope: CoroutineScope? = null

    override fun getPhase(): Int = SmartLifecycle.DEFAULT_PHASE - 512

    override fun isRunning(): Boolean = running.get()

    override fun start() {
        if (!running.compareAndSet(false, true)) return
        val demoScope = CoroutineScope(SupervisorJob() + CoroutineName("suspendo-demo"))
        scope = demoScope
        startAdoptionWorker(demoScope)
        startTimerPoller(demoScope)
        demo.demoOrderIdOrNull()?.let { startDemoOrder(demoScope, it) }
    }

    override fun stop() {
        if (!running.compareAndSet(true, false)) return
        scope?.cancel()
        scope = null
        log.info("adoption worker and timer poller stopped, in-flight invocations cancelled")
    }

    fun launchOrder(orderId: String) {
        scope?.launch { runner.run(orderId) }
    }

    private fun startAdoptionWorker(demoScope: CoroutineScope) {
        val lease = demo.leaseDurationValue()
        val interval = demo.adoptionIntervalDuration()
        demoScope.launch {
            log.info("adoption worker {} started (lease {}, poll {})", journal.workerId, lease, interval)
            while (isActive) {
                val claimed = journal.claimNext(journal.workerId, lease)
                if (claimed == null) {
                    delay(interval)
                    continue
                }
                try {
                    log.info(
                        "adopted workflow {} — step '{}' (attempt {}) re-executes, completed steps are skipped",
                        claimed.workflowId,
                        claimed.stepName,
                        claimed.attempt,
                    )
                    adoptAndRun(claimed, lease)
                } catch (cause: CancellationException) {
                    throw cause
                } catch (cause: Exception) {
                    log.error("replaying adopted workflow {} failed — lease expires for re-adoption", claimed.workflowId, cause)
                    delay(interval)
                }
            }
        }
    }

    private suspend fun adoptAndRun(claimed: ClaimedRun, lease: Duration): Unit = coroutineScope {
        val heartbeat = launch {
            while (isActive) {
                delay(lease / 3)
                journal.renewWorkflowLease(claimed.workflowId, journal.workerId, lease)
            }
        }
        try {
            runner.run(claimed.workflowId.value)
        } finally {
            heartbeat.cancel()
        }
    }

    private fun startTimerPoller(demoScope: CoroutineScope) {
        val interval = demo.pollIntervalDuration()
        val poller = TimerPoller(
            journal = journal,
            clock = Clock.system,
            scanInterval = interval.toJavaDuration(),
            resume = { timer ->
                demoScope.launch {
                    log.info("timer poller: '{}' due for workflow {} — resuming the run", timer.ref.name, timer.ref.workflowId)
                    runner.run(timer.ref.workflowId.value)
                }
            },
        )
        poller.start(demoScope)
        log.info("timer poller started (scan interval {})", interval)
    }

    private fun startDemoOrder(demoScope: CoroutineScope, demoOrder: String) {
        demoScope.launch {
            val timer = journal.lookupTimer(TimerRef(WorkflowId(demoOrder), REMIND_TIMER_NAME))
            when {
                timer != null && timer.status == TimerStatus.SCHEDULED ->
                    log.info("demo workflow '{}' is asleep at '{}' until {} — the timer poller resumes it", demoOrder, REMIND_TIMER_NAME, timer.dueAt)
                runner.hasJournalState(demoOrder) ->
                    log.info("demo workflow '{}' has journal state — the adoption worker and timer poller own its recovery", demoOrder)
                else -> {
                    log.info("starting demo workflow '{}' — no journal state, first run", demoOrder)
                    runner.run(demoOrder)
                }
            }
        }
    }
}

@RestController
class OrderController(private val host: OrderDemoHost) {
    @PostMapping("/orders/{orderId}")
    fun startOrder(@PathVariable orderId: String): ResponseEntity<String> {
        host.launchOrder(orderId)
        return ResponseEntity.accepted().body("workflow '$orderId' started — watch the logs")
    }
}
