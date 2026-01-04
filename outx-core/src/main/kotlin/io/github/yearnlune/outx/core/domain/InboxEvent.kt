package io.github.yearnlune.outx.core.domain

import java.time.Instant
import java.util.*

/**
 * Core domain model for Inbox pattern (idempotency).
 * Records processed events to prevent duplicate processing.
 *
 * UNIQUE constraint on (producerService, eventId) ensures idempotency.
 */
data class InboxEvent(
    /**
     * Database primary key (auto-generated). Null before persistence.
     */
    val id: Long?,

    /**
     * Producer service that sent this event
     */
    val producerService: String,

    /**
     * Event ID from the producer
     */
    val eventId: UUID,

    /**
     * Event type for debugging/monitoring
     */
    val eventType: String,

    /**
     * When this event was first processed
     */
    val processedAt: Instant = Instant.now(),

    /**
     * When this record was created
     */
    val createdAt: Instant = Instant.now()
) {
    companion object {
        /**
         * Creates a new InboxEvent record
         */
        fun create(
            producerService: String,
            eventId: UUID,
            eventType: String
        ): InboxEvent {
            return InboxEvent(
                id = null,
                producerService = producerService,
                eventId = eventId,
                eventType = eventType
            )
        }
    }
}
