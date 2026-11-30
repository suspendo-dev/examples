package dev.suspendo.examples.sqlitequickstart

import dev.suspendo.core.Clock
import dev.suspendo.core.StepOutcome
import dev.suspendo.core.StepRef
import dev.suspendo.core.TimerPoller
import dev.suspendo.core.WorkflowId
import dev.suspendo.sqlite.SqliteJournal
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import io.kotest.matchers.types.shouldBeInstanceOf
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.withTimeout
import java.nio.file.Files
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.toJavaDuration

class QuickstartWorkflowTest : FunSpec({

    test("retries flakyStep, yields at durable sleep, and resumes from disk after journal reopen") {
        val tempDir = Files.createTempDirectory("suspendo-sqlite-quickstart")
        val dbUrl = "jdbc:sqlite:${tempDir.resolve("suspendo.db").toAbsolutePath()}"
        val workflowId = WorkflowId("smoke-1")

        try {
            // First run: prepare completes, flakyStep fails once then succeeds via retry, yields at reminder.
            val (preparePayload, flakyPayload) = SqliteJournal(dbUrl).use { journal ->
                val workflow = QuickstartWorkflow(
                    journal = journal,
                    reminderDelay = 200.milliseconds,
                    stepDelay = Duration.ZERO,
                    retryBase = 10.milliseconds,
                )
                workflow.run(workflowId) shouldBe RunOutcome.Yielded
                workflow.flakyAttempts.get() shouldBe 2

                val prepared = journal.lookup(StepRef(workflowId, "prepare")).shouldBeInstanceOf<StepOutcome.Completed>()
                val flaky = journal.lookup(StepRef(workflowId, "flakyStep")).shouldBeInstanceOf<StepOutcome.Completed>()
                journal.lookup(StepRef(workflowId, "notify")) shouldBe null
                prepared.payload to flaky.payload
            }

            // Simulate a restart: fresh SqliteJournal on the same file, TimerPoller wakes the workflow.
            SqliteJournal(dbUrl).use { reopened ->
                val workflow = QuickstartWorkflow(
                    journal = reopened,
                    reminderDelay = 200.milliseconds,
                    stepDelay = Duration.ZERO,
                    retryBase = 10.milliseconds,
                )
                val resumed = CompletableDeferred<RunOutcome>()
                val poller = TimerPoller(
                    journal = reopened,
                    clock = Clock.system,
                    scanInterval = 25.milliseconds.toJavaDuration(),
                    resume = { timer -> resumed.complete(workflow.run(timer.ref.workflowId)) },
                ).start(this)

                withTimeout(5.seconds) { resumed.await() } shouldBe RunOutcome.Completed
                poller.cancel()

                // Completed steps were skipped on replay (flakyStep never re-ran) and payloads stayed intact.
                workflow.flakyAttempts.get() shouldBe 0
                reopened.lookup(StepRef(workflowId, "prepare"))
                    .shouldBeInstanceOf<StepOutcome.Completed>().payload shouldBe preparePayload
                reopened.lookup(StepRef(workflowId, "flakyStep"))
                    .shouldBeInstanceOf<StepOutcome.Completed>().payload shouldBe flakyPayload
                reopened.lookup(StepRef(workflowId, "notify"))
                    .shouldBeInstanceOf<StepOutcome.Completed>().payload shouldBe "notified:processed:prepared:smoke-1"

                // Replaying a completed workflow is a no-op.
                workflow.run(workflowId) shouldBe RunOutcome.Completed
                workflow.flakyAttempts.get() shouldBe 0
            }
        } finally {
            tempDir.toFile().deleteRecursively()
        }
    }
})
