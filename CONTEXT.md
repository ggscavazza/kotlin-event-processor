# Kotlin Event Processor

Resilient fleet event ingestion and asynchronous processing service following Hexagonal Architecture, Transactional Outbox, Idempotent Consumer, and Dead Letter Queue (DLQ) patterns.

## Language

**Fleet Event**:
An immutable operational event emitted for a vehicle (status update, maintenance alert, or criticality warning) carrying a unique `idempotencyKey` and `correlationId`.
_Avoid_: Message, log line

**Outbox Record**:
A durable database row written in the same transaction as the domain event so a relay worker can reliably publish it to RabbitMQ without dual-write data loss.
_Avoid_: Queue copy, pending log

**Processed Event**:
A database record keyed by `idempotencyKey` guaranteeing at-most-once side-effect execution across duplicate deliveries.
_Avoid_: Seen flag

**Dead Letter Record (DLQ)**:
A persisted failed event isolated after exhausting retry attempts, available for inspection and manual reprocessing.
_Avoid_: Error log, discarded event
