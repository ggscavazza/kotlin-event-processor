package dev.fuxi.events.domain

import java.util.UUID

interface EventStorePort {
    fun saveEventAndOutbox(
        event: FleetEvent,
        topic: String,
    ): Boolean
}

interface OutboxPort {
    fun findPending(limit: Int = 50): List<OutboxRecord>

    fun markPublished(id: UUID)

    fun recordFailure(
        id: UUID,
        error: String,
        maxAttempts: Int,
    )

    fun enqueueReprocess(
        eventId: UUID,
        payloadJson: String,
        correlationId: String,
        topic: String,
    )
}

interface ProcessedEventPort {
    fun tryMarkProcessed(
        idempotencyKey: String,
        eventId: UUID,
        correlationId: String,
    ): Boolean
}

interface DeadLetterPort {
    fun save(record: DeadLetterRecord)

    fun findOpen(): List<DeadLetterRecord>

    fun findById(id: UUID): DeadLetterRecord?

    fun markReprocessed(id: UUID)
}

interface EventPublisherPort {
    fun publish(record: OutboxRecord)
}
