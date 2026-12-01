package dev.suspendo.examples.springpostgres

import dev.suspendo.core.Clock
import dev.suspendo.core.Journal
import dev.suspendo.core.StepOutcome
import dev.suspendo.core.StepRef
import dev.suspendo.core.TimerPoller
import dev.suspendo.core.WorkflowId
import dev.suspendo.postgres.PostgresJournal
import dev.suspendo.postgres.WorkerId
import dev.suspendo.spring.boot.SuspendoHealthIndicator
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldNotBeBlank
import io.kotest.matchers.types.shouldBeInstanceOf
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.withTimeout
import org.postgresql.ds.PGSimpleDataSource
import org.springframework.boot.WebApplicationType
import org.springframework.boot.actuate.health.Status
import org.springframework.boot.builder.SpringApplicationBuilder
import org.testcontainers.containers.PostgreSQLContainer
import java.nio.file.Files
import java.nio.file.Paths
import java.sql.DriverManager
import java.util.concurrent.atomic.AtomicReference
import javax.sql.DataSource
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.toJavaDuration

class OrderWorkflowSmokeTest : FunSpec({

    val postgres = PostgreSQLContainer<Nothing>("postgres:17-alpine").apply {
        withDatabaseName("suspendo")
        withUsername("suspendo")
        withPassword("suspendo")
    }

    val dataSource by lazy { journalDataSource(postgres.jdbcUrl, postgres.username, postgres.password) }
    val journal by lazy { PostgresJournal(dataSource) }
    val runner by lazy { OrderWorkflowRunner(journal, remindDelay = 500.milliseconds, stepDelay = 10.milliseconds) }

    beforeSpec {
        postgres.start()
        applyDdl(postgres.jdbcUrl, postgres.username, postgres.password)
    }

    afterSpec {
        postgres.stop()
    }

    test("workflow yields at the durable sleep, skips completed steps on replay, completes after the timer fires") {
        val orderId = "smoke-1"
        val workflowId = WorkflowId(orderId)

        runner.run(orderId) shouldBe RunOutcome.Yielded
        val fetchPayload = completedPayload(journal, orderId, "fetch")
        val chargePayload = completedPayload(journal, orderId, "charge")
        journal.lookup(StepRef(workflowId, "notify")) shouldBe null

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

        completedPayload(journal, orderId, "fetch") shouldBe fetchPayload
        completedPayload(journal, orderId, "charge") shouldBe chargePayload
        completedPayload(journal, orderId, "notify").shouldNotBeBlank()
    }

    test("a run orphaned mid-step is re-adopted via claimNext and replayed") {
        val crashedWorker = PostgresJournal(dataSource, WorkerId.random(), leaseDuration = 1.milliseconds)
        val crashId = "smoke-crash"
        crashedWorker.markRunning(StepRef(WorkflowId(crashId), "fetch"))

        val claimed = checkNotNull(crashedWorker.claimNext()) { "expected the expired RUNNING row to be claimable" }
        claimed.workflowId shouldBe WorkflowId(crashId)
        claimed.stepName shouldBe "fetch"

        runner.run(crashId) shouldBe RunOutcome.Yielded
        completedPayload(journal, crashId, "fetch").shouldNotBeBlank()
        completedPayload(journal, crashId, "charge").shouldNotBeBlank()

        delay(600.milliseconds)
        runner.run(crashId) shouldBe RunOutcome.Completed
        completedPayload(journal, crashId, "notify").shouldNotBeBlank()
    }

    test("Spring Boot starter autoconfigures lifecycle and health indicator against Postgres") {
        SpringApplicationBuilder(SpringPostgresApplication::class.java)
            .web(WebApplicationType.NONE)
            .run(
                "--spring.datasource.url=${postgres.jdbcUrl}",
                "--spring.datasource.username=${postgres.username}",
                "--spring.datasource.password=${postgres.password}",
                "--demo.order-id=",
            )
            .use { context ->
                val indicator = context.getBean(SuspendoHealthIndicator::class.java)
                indicator.health().status shouldBe Status.UP
            }
    }
})

private suspend fun completedPayload(journal: Journal, orderId: String, step: String): String {
    val outcome = journal.lookup(StepRef(WorkflowId(orderId), step))
    outcome.shouldBeInstanceOf<StepOutcome.Completed>()
    return outcome.payload.orEmpty()
}

private fun applyDdl(jdbcUrl: String, user: String, password: String) {
    val initSql = Paths.get("db", "init.sql")
    check(Files.exists(initSql)) { "DDL script not found at ${initSql.toAbsolutePath()}" }
    DriverManager.getConnection(jdbcUrl, user, password).use { connection ->
        Files.readString(initSql)
            .lineSequence()
            .filterNot { it.trimStart().startsWith("--") }
            .joinToString("\n")
            .split(";")
            .map { it.trim() }
            .filter { it.isNotEmpty() }
            .forEach { statement -> connection.createStatement().use { it.execute(statement) } }
    }
}

private fun journalDataSource(jdbcUrl: String, user: String, password: String): DataSource =
    PGSimpleDataSource().apply {
        setURL(jdbcUrl)
        this.user = user
        this.password = password
    }
