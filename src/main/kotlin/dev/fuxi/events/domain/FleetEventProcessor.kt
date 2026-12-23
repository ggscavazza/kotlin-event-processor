package dev.fuxi.events.domain

import java.time.Instant
import java.util.UUID

/**
 * Pure domain processor with zero framework dependencies.
 * Guarantees idempotent execution and isolates persistent failures in the DLQ.
 */
class FleetEventProcessor(
    private val processedEventPort: ProcessedEventPort,
    private val deadLetterPort: DeadLetterPort,
) {
    fun consume(
        eventId: UUID,
        idempotencyKey: String,
        correlationId: String,
        payloadJson: String,
        attempts: Int = 1,
        handler: (String) -> Unit,
    ): ProcessOutcome {
        val claimed = processedEventPort.tryMarkProcessed(idempotencyKey, eventId, correlationId)
        if (!claimed) {
            return ProcessOutcome.DuplicateIgnored
        }
        return try {
            handler(payloadJson)
            ProcessOutcome.Processed
        } catch (e: Exception) {
            val reason = e.message ?: "Processing failure"
            deadLetterPort.save(
                DeadLetterRecord(
                    id = UUID.randomUUID(),
                    eventId = eventId,
                    idempotencyKey = idempotencyKey,
                    correlationId = correlationId,
                    payloadJson = payloadJson,
                    reason = reason,
                    attempts = attempts,
                    status = DlqStatus.OPEN,
                    createdAt = Instant.now(),
                ),
            )
            ProcessOutcome.SentToDlq(reason)
        }
    }
}
