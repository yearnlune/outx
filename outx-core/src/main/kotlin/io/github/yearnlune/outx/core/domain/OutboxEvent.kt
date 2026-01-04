package io.github.yearnlune.outx.core.domain

import java.time.Instant
import java.util.*

/**
 * Core domain model for Outbox pattern.
 * Represents an event that needs to be published to external message broker.
 *
 * This is a framework-agnostic domain model.
 * Persistence implementation (JPA, JDBC, etc.) should map to this model.
 */
data class OutboxEvent(
    /**
     * Database primary key (auto-generated). Null before persistence.
     */
    val id: Long?,

    /**
     * Unique event identifier (UUID)
     */
    val eventId: UUID,

    /**
     * Event type/name (e.g., "OrderCreated", "PaymentCompleted")
     */
    val eventType: String,

    /**
     * Aggregate type (e.g., "Order", "Payment")
     */
    val aggregateType: String,

    /**
     * Aggregate instance identifier
     */
    val aggregateId: String,

    /**
     * Service/application that produced this event
     */
    val producerService: String,

    /**
     * Event payload as JSON string
     */
    val payloadJson: String,

    /**
     * When the event occurred in the domain
     */
    val occurredAt: Instant,

    /**
     * Key for ordering guarantee.
     * Events with the same orderingKey will be published in order.
     * Defaults to aggregateId if not specified.
     */
    val orderingKey: String,

    /**
     * Current status of the event
     */
    val status: EventStatus = EventStatus.PENDING,

    /**
     * Dispatcher instance ID that currently owns this event (for claim-based locking)
     */
    val lockedBy: String? = null,

    /**
     * When the event was locked by a dispatcher
     */
    val lockedAt: Instant? = null,

    /**
     * Number of retry attempts made
     */
    val retryCount: Int = 0,

    /**
     * When the next retry attempt should be made
     */
    val nextAttemptAt: Instant? = null,

    /**
     * When the event was successfully sent
     */
    val sentAt: Instant? = null,

    /**
     * Error message from last failed attempt
     */
    val errorMessage: String? = null,

    /**
     * When this record was created
     */
    val createdAt: Instant = Instant.now(),

    /**
     * When this record was last updated
     */
    val updatedAt: Instant = Instant.now()
) {
    companion object {
        /**
         * Creates a new OutboxEvent with minimal required fields.
         * orderingKey defaults to aggregateId.
         */
        fun create(
            eventType: String,
            aggregateType: String,
            aggregateId: String,
            producerService: String,
            payloadJson: String,
            orderingKey: String? = null
        ): OutboxEvent {
            return OutboxEvent(
                id = null,
                eventId = UUID.randomUUID(),
                eventType = eventType,
                aggregateType = aggregateType,
                aggregateId = aggregateId,
                producerService = producerService,
                payloadJson = payloadJson,
                orderingKey = orderingKey ?: aggregateId,
                occurredAt = Instant.now()
            )
        }
    }
}
