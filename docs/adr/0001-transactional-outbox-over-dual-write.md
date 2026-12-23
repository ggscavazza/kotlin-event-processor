# Transactional Outbox Over Direct Dual-Write to RabbitMQ

**Status**: accepted

We decided to persist incoming fleet events and an `outbox_events` row within a single PostgreSQL transaction, using a scheduled relay to publish pending rows to RabbitMQ. Publishing directly to the broker inside the HTTP handler creates a dual-write hazard where database commits and broker publishes can diverge during crashes or network partitions.
