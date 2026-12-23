package dev.fuxi.events.adapter.out

import dev.fuxi.events.domain.DeadLetterPort
import dev.fuxi.events.domain.DeadLetterRecord
import dev.fuxi.events.domain.DlqStatus
import dev.fuxi.events.domain.EventStorePort
import dev.fuxi.events.domain.FleetEvent
import dev.fuxi.events.domain.OutboxPort
import dev.fuxi.events.domain.OutboxRecord
import dev.fuxi.events.domain.OutboxStatus
import dev.fuxi.events.domain.ProcessedEventPort
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.stereotype.Repository
import org.springframework.transaction.annotation.Transactional
import java.sql.Timestamp
import java.time.Instant
import java.util.UUID

@Repository
class JdbcEventAdapters(
    private val jdbc: JdbcTemplate,
) : EventStorePort,
    OutboxPort,
    ProcessedEventPort,
    DeadLetterPort {
    @Transactional
    override fun saveEventAndOutbox(
        event: FleetEvent,
        topic: String,
    ): Boolean {
        val inserted =
            jdbc.update(
                """
                INSERT INTO fleet_events (id, vehicle_id, event_type, severity, payload_json, idempotency_key, correlation_id)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (idempotency_key) DO NOTHING
                """.trimIndent(),
                event.id,
                event.vehicleId,
                event.eventType.name,
                event.severity.name,
                event.payloadJson,
                event.idempotencyKey,
                event.correlationId,
            )
        if (inserted == 0) {
            return false
        }
        jdbc.update(
            """
            INSERT INTO outbox_events (id, aggregate_id, topic, payload_json, correlation_id, status)
            VALUES (?, ?, ?, ?, ?, 'PENDING')
            """.trimIndent(),
            UUID.randomUUID(),
            event.id,
            topic,
            event.payloadJson,
            event.correlationId,
        )
        return true
    }

    override fun findPending(limit: Int): List<OutboxRecord> =
        jdbc.query(
            """
            SELECT id, aggregate_id, topic, payload_json, correlation_id, status, attempts, last_error
            FROM outbox_events
            WHERE status = 'PENDING'
            ORDER BY created_at ASC
            LIMIT ?
            """.trimIndent(),
            { rs, _ ->
                OutboxRecord(
                    id = rs.getObject("id", UUID::class.java),
                    aggregateId = rs.getObject("aggregate_id", UUID::class.java),
                    topic = rs.getString("topic"),
                    payloadJson = rs.getString("payload_json"),
                    correlationId = rs.getString("correlation_id"),
                    status = OutboxStatus.valueOf(rs.getString("status")),
                    attempts = rs.getInt("attempts"),
                    lastError = rs.getString("last_error"),
                )
            },
            limit,
        )

    override fun markPublished(id: UUID) {
        jdbc.update(
            "UPDATE outbox_events SET status = 'PUBLISHED', published_at = ? WHERE id = ?",
            Timestamp.from(Instant.now()),
            id,
        )
    }

    override fun recordFailure(
        id: UUID,
        error: String,
        maxAttempts: Int,
    ) {
        jdbc.update(
            """
            UPDATE outbox_events
            SET attempts = attempts + 1,
                last_error = ?,
                status = CASE WHEN attempts + 1 >= ? THEN 'FAILED' ELSE 'PENDING' END
            WHERE id = ?
            """.trimIndent(),
            error.take(500),
            maxAttempts,
            id,
        )
    }

    override fun enqueueReprocess(
        eventId: UUID,
        payloadJson: String,
        correlationId: String,
        topic: String,
    ) {
        jdbc.update(
            """
            INSERT INTO outbox_events (id, aggregate_id, topic, payload_json, correlation_id, status)
            VALUES (?, ?, ?, ?, ?, 'PENDING')
            """.trimIndent(),
            UUID.randomUUID(),
            eventId,
            topic,
            payloadJson,
            correlationId,
        )
    }

    override fun tryMarkProcessed(
        idempotencyKey: String,
        eventId: UUID,
        correlationId: String,
    ): Boolean {
        val inserted =
            jdbc.update(
                """
                INSERT INTO processed_events (idempotency_key, event_id, correlation_id)
                VALUES (?, ?, ?)
                ON CONFLICT (idempotency_key) DO NOTHING
                """.trimIndent(),
                idempotencyKey,
                eventId,
                correlationId,
            )
        return inserted > 0
    }

    override fun save(record: DeadLetterRecord) {
        jdbc.update(
            """
            INSERT INTO dead_letter_events (id, event_id, idempotency_key, correlation_id, payload_json, reason, attempts, status)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """.trimIndent(),
            record.id,
            record.eventId,
            record.idempotencyKey,
            record.correlationId,
            record.payloadJson,
            record.reason.take(500),
            record.attempts,
            record.status.name,
        )
    }

    override fun findOpen(): List<DeadLetterRecord> =
        jdbc.query(
            """
            SELECT id, event_id, idempotency_key, correlation_id, payload_json, reason, attempts, status, created_at, reprocessed_at
            FROM dead_letter_events
            WHERE status = 'OPEN'
            ORDER BY created_at DESC
            """.trimIndent(),
        ) { rs, _ -> mapDlq(rs) }

    override fun findById(id: UUID): DeadLetterRecord? =
        jdbc
            .query(
                """
                SELECT id, event_id, idempotency_key, correlation_id, payload_json, reason, attempts, status, created_at, reprocessed_at
                FROM dead_letter_events
                WHERE id = ?
                """.trimIndent(),
                { rs, _ -> mapDlq(rs) },
                id,
            ).firstOrNull()

    override fun markReprocessed(id: UUID) {
        jdbc.update(
            "UPDATE dead_letter_events SET status = 'REPROCESSED', reprocessed_at = ? WHERE id = ?",
            Timestamp.from(Instant.now()),
            id,
        )
    }

    private fun mapDlq(rs: java.sql.ResultSet): DeadLetterRecord =
        DeadLetterRecord(
            id = rs.getObject("id", UUID::class.java),
            eventId = rs.getObject("event_id", UUID::class.java),
            idempotencyKey = rs.getString("idempotency_key"),
            correlationId = rs.getString("correlation_id"),
            payloadJson = rs.getString("payload_json"),
            reason = rs.getString("reason"),
            attempts = rs.getInt("attempts"),
            status = DlqStatus.valueOf(rs.getString("status")),
            createdAt = rs.getTimestamp("created_at").toInstant(),
            reprocessedAt = rs.getTimestamp("reprocessed_at")?.toInstant(),
        )
}
