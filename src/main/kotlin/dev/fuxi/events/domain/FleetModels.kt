package dev.fuxi.events.domain

import java.time.Instant
import java.util.UUID

enum class EventType {
    STATUS_UPDATE,
    MAINTENANCE_ALERT,
    CRITICAL_FAULT,
}

enum class Severity {
    LOW,
    MEDIUM,
    HIGH,
    CRITICAL,
}

enum class OutboxStatus {
    PENDING,
    PUBLISHED,
    FAILED,
}

enum class DlqStatus {
    OPEN,
    REPROCESSED,
}

data class FleetEvent(
    val id: UUID,
    val vehicleId: String,
    val eventType: EventType,
    val severity: Severity,
    val payloadJson: String,
    val idempotencyKey: String,
    val correlationId: String,
    val createdAt: Instant = Instant.now(),
)

data class OutboxRecord(
    val id: UUID,
    val aggregateId: UUID,
    val topic: String,
    val payloadJson: String,
    val correlationId: String,
    val status: OutboxStatus = OutboxStatus.PENDING,
    val attempts: Int = 0,
    val lastError: String? = null,
)

data class DeadLetterRecord(
    val id: UUID,
    val eventId: UUID,
    val idempotencyKey: String,
    val correlationId: String,
    val payloadJson: String,
    val reason: String,
    val attempts: Int,
    val status: DlqStatus,
    val createdAt: Instant,
    val reprocessedAt: Instant? = null,
)

sealed interface ProcessOutcome {
    data object Processed : ProcessOutcome

    data object DuplicateIgnored : ProcessOutcome

    data class SentToDlq(
        val reason: String,
    ) : ProcessOutcome
}
