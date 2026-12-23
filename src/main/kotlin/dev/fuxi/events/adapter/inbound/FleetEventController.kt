package dev.fuxi.events.adapter.inbound

import com.fasterxml.jackson.databind.ObjectMapper
import dev.fuxi.events.domain.DeadLetterPort
import dev.fuxi.events.domain.DeadLetterRecord
import dev.fuxi.events.domain.EventStorePort
import dev.fuxi.events.domain.EventType
import dev.fuxi.events.domain.FleetEvent
import dev.fuxi.events.domain.OutboxPort
import dev.fuxi.events.domain.Severity
import io.micrometer.core.instrument.MeterRegistry
import jakarta.validation.Valid
import jakarta.validation.constraints.NotBlank
import org.slf4j.MDC
import org.springframework.beans.factory.annotation.Value
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController
import java.util.UUID

data class IngestEventRequest(
    @field:NotBlank val vehicleId: String,
    val eventType: EventType,
    val severity: Severity,
    @field:NotBlank val idempotencyKey: String,
    val details: Map<String, Any?> = emptyMap(),
)

data class IngestEventResponse(
    val eventId: UUID?,
    val correlationId: String,
    val status: String,
)

@RestController
@RequestMapping("/api/v1")
class FleetEventController(
    private val eventStore: EventStorePort,
    private val deadLetterPort: DeadLetterPort,
    private val outboxPort: OutboxPort,
    private val objectMapper: ObjectMapper,
    private val meterRegistry: MeterRegistry,
    @Value("\${app.rabbitmq.routing-key}") private val routingKey: String,
) {
    @PostMapping("/events")
    fun ingest(
        @Valid @RequestBody body: IngestEventRequest,
    ): ResponseEntity<IngestEventResponse> {
        val correlationId = MDC.get(CorrelationIdFilter.MDC_KEY) ?: UUID.randomUUID().toString()
        val event =
            FleetEvent(
                id = UUID.randomUUID(),
                vehicleId = body.vehicleId.trim(),
                eventType = body.eventType,
                severity = body.severity,
                payloadJson = objectMapper.writeValueAsString(body.details),
                idempotencyKey = body.idempotencyKey.trim(),
                correlationId = correlationId,
            )
        val stored = eventStore.saveEventAndOutbox(event, routingKey)
        meterRegistry.counter("fleet.events.ingested", "duplicate", (!stored).toString()).increment()
        return if (stored) {
            ResponseEntity.status(HttpStatus.ACCEPTED).body(IngestEventResponse(event.id, correlationId, "QUEUED"))
        } else {
            ResponseEntity.ok(IngestEventResponse(null, correlationId, "DUPLICATE_IGNORED"))
        }
    }

    @GetMapping("/dlq")
    fun listDlq(): List<DeadLetterRecord> = deadLetterPort.findOpen()

    @PostMapping("/dlq/{id}/reprocess")
    fun reprocess(
        @PathVariable id: UUID,
    ): ResponseEntity<Map<String, Any>> {
        val record = deadLetterPort.findById(id) ?: return ResponseEntity.notFound().build()
        outboxPort.enqueueReprocess(record.eventId, record.payloadJson, record.correlationId, routingKey)
        deadLetterPort.markReprocessed(id)
        meterRegistry.counter("fleet.dlq.reprocessed").increment()
        return ResponseEntity.accepted().body(mapOf("id" to id, "status" to "REQUEUED", "correlationId" to record.correlationId))
    }
}
