package dev.fuxi.events.adapter.inbound

import dev.fuxi.events.domain.EventPublisherPort
import dev.fuxi.events.domain.OutboxPort
import io.micrometer.core.instrument.MeterRegistry
import org.slf4j.LoggerFactory
import org.slf4j.MDC
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component

@Component
@ConditionalOnProperty(name = ["app.outbox.enabled"], havingValue = "true", matchIfMissing = true)
class OutboxRelayWorker(
    private val outboxPort: OutboxPort,
    private val publisher: EventPublisherPort,
    private val meterRegistry: MeterRegistry,
    @Value("\${app.outbox.max-attempts:3}") private val maxAttempts: Int,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    @Scheduled(fixedDelayString = "\${app.outbox.poll-interval-ms:2000}")
    fun relayPending() {
        val pending = outboxPort.findPending(limit = 50)
        pending.forEach { record ->
            MDC.put(CorrelationIdFilter.MDC_KEY, record.correlationId)
            try {
                publisher.publish(record)
                outboxPort.markPublished(record.id)
                meterRegistry.counter("fleet.outbox.published").increment()
            } catch (e: Exception) {
                val message = e.message ?: "Relay publish failed"
                outboxPort.recordFailure(record.id, message, maxAttempts)
                meterRegistry.counter("fleet.outbox.failed").increment()
                log.warn("Failed to relay outbox event {}: {}", record.id, message)
            } finally {
                MDC.remove(CorrelationIdFilter.MDC_KEY)
            }
        }
    }
}
