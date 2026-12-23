package dev.fuxi.events

import dev.fuxi.events.domain.DeadLetterPort
import dev.fuxi.events.domain.FleetEventProcessor
import dev.fuxi.events.domain.ProcessOutcome
import dev.fuxi.events.domain.ProcessedEventPort
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import java.util.UUID

class FleetEventProcessorTest {
    @Test
    fun `processes new event once and ignores duplicate idempotency key`() {
        val processedPort = mockk<ProcessedEventPort>()
        val dlqPort = mockk<DeadLetterPort>(relaxed = true)
        val processor = FleetEventProcessor(processedPort, dlqPort)
        val eventId = UUID.randomUUID()

        every { processedPort.tryMarkProcessed("key-1", eventId, "corr-1") } returnsMany listOf(true, false)

        val first = processor.consume(eventId, "key-1", "corr-1", "{}") {}
        val second = processor.consume(eventId, "key-1", "corr-1", "{}") {}

        assertEquals(ProcessOutcome.Processed, first)
        assertEquals(ProcessOutcome.DuplicateIgnored, second)
        verify(exactly = 0) { dlqPort.save(any()) }
    }

    @Test
    fun `isolates handler failure into DLQ without throwing`() {
        val processedPort = mockk<ProcessedEventPort>()
        val dlqPort = mockk<DeadLetterPort>(relaxed = true)
        val processor = FleetEventProcessor(processedPort, dlqPort)
        val eventId = UUID.randomUUID()

        every { processedPort.tryMarkProcessed("key-fail", eventId, "corr-2") } returns true

        val outcome =
            processor.consume(eventId, "key-fail", "corr-2", "{}") {
                throw IllegalStateException("downstream unavailable")
            }

        assertEquals(ProcessOutcome.SentToDlq("downstream unavailable"), outcome)
        verify(exactly = 1) { dlqPort.save(match { it.reason == "downstream unavailable" && it.correlationId == "corr-2" }) }
    }
}
