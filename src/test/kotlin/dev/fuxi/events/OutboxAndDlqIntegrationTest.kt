package dev.fuxi.events

import com.fasterxml.jackson.databind.ObjectMapper
import dev.fuxi.events.domain.DeadLetterPort
import dev.fuxi.events.domain.DeadLetterRecord
import dev.fuxi.events.domain.DlqStatus
import dev.fuxi.events.domain.OutboxPort
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.testcontainers.service.connection.ServiceConnection
import org.springframework.http.MediaType
import org.springframework.test.context.TestPropertySource
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.get
import org.springframework.test.web.servlet.post
import org.testcontainers.containers.PostgreSQLContainer
import java.time.Instant
import java.util.UUID

@SpringBootTest
@AutoConfigureMockMvc
@TestPropertySource(properties = ["app.outbox.enabled=false"])
class OutboxAndDlqIntegrationTest {
    @Autowired
    private lateinit var mockMvc: MockMvc

    @Autowired
    private lateinit var outboxPort: OutboxPort

    @Autowired
    private lateinit var dlqPort: DeadLetterPort

    @Autowired
    private lateinit var objectMapper: ObjectMapper

    @Test
    fun `ingests event into transactional outbox, deduplicates idempotency key, and propagates correlationId`() {
        val corrId = "corr-${UUID.randomUUID()}"
        val key = "idem-${UUID.randomUUID()}"
        val payload =
            objectMapper.writeValueAsString(
                mapOf(
                    "vehicleId" to "TRUCK-42",
                    "eventType" to "CRITICAL_FAULT",
                    "severity" to "HIGH",
                    "idempotencyKey" to key,
                    "details" to mapOf("engineTempC" to 108),
                ),
            )

        mockMvc
            .post("/api/v1/events") {
                header("X-Correlation-Id", corrId)
                contentType = MediaType.APPLICATION_JSON
                content = payload
            }.andExpect {
                status { isAccepted() }
                header { string("X-Correlation-Id", corrId) }
                jsonPath("$.status") { value("QUEUED") }
                jsonPath("$.correlationId") { value(corrId) }
            }

        mockMvc
            .post("/api/v1/events") {
                header("X-Correlation-Id", corrId)
                contentType = MediaType.APPLICATION_JSON
                content = payload
            }.andExpect {
                status { isOk() }
                jsonPath("$.status") { value("DUPLICATE_IGNORED") }
            }

        val pending = outboxPort.findPending(limit = 10)
        assertEquals(1, pending.count { it.correlationId == corrId })
    }

    @Test
    fun `inspects and reprocesses DLQ records back into outbox`() {
        val corrId = "dlq-corr-${UUID.randomUUID()}"
        val idemKey = "dlq-key-${UUID.randomUUID()}"
        val ingestBody =
            mockMvc
                .post("/api/v1/events") {
                    header("X-Correlation-Id", corrId)
                    contentType = MediaType.APPLICATION_JSON
                    content =
                        objectMapper.writeValueAsString(
                            mapOf(
                                "vehicleId" to "TRUCK-99",
                                "eventType" to "MAINTENANCE_ALERT",
                                "severity" to "MEDIUM",
                                "idempotencyKey" to idemKey,
                                "details" to mapOf("fault" to "sensor"),
                            ),
                        )
                }.andExpect { status { isAccepted() } }
                .andReturn()
                .response.contentAsString
        val eventId = UUID.fromString(objectMapper.readTree(ingestBody)["eventId"].asText())
        val dlqId = UUID.randomUUID()
        dlqPort.save(
            DeadLetterRecord(
                id = dlqId,
                eventId = eventId,
                idempotencyKey = idemKey,
                correlationId = corrId,
                payloadJson = """{"fault":"sensor"}""",
                reason = "simulated failure",
                attempts = 3,
                status = DlqStatus.OPEN,
                createdAt = Instant.now(),
            ),
        )

        mockMvc
            .get("/api/v1/dlq")
            .andExpect {
                status { isOk() }
                jsonPath("$[?(@.id == '$dlqId')]") { exists() }
            }

        mockMvc
            .post("/api/v1/dlq/$dlqId/reprocess")
            .andExpect {
                status { isAccepted() }
                jsonPath("$.status") { value("REQUEUED") }
                jsonPath("$.correlationId") { value(corrId) }
            }

        assertEquals(DlqStatus.REPROCESSED, dlqPort.findById(dlqId)?.status)
        assertEquals(2, outboxPort.findPending(limit = 20).count { it.correlationId == corrId })
    }

    companion object {
        @ServiceConnection
        @JvmStatic
        val postgres: PostgreSQLContainer<*> =
            PostgreSQLContainer("postgres:16-alpine").apply { start() }
    }
}
