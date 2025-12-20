package io.github.yearnlune.outx.core.port

import io.github.yearnlune.outx.core.domain.InboxEvent
import java.time.Instant
import java.util.UUID

/**
 * Port interface for Inbox event persistence.
 * Supports idempotent event processing using unique constraint on (producerService, eventId).
 */
interface InboxEventStore {
    /**
     * Attempts to save an inbox event.
     * Returns true if successfully saved (first time processing).
     * Returns false if duplicate (already processed).
     *
     * Implementation should handle unique constraint violation gracefully.
     */
    fun saveIfNotExists(event: InboxEvent): Boolean

    /**
     * Checks if an event has already been processed
     */
    fun exists(producerService: String, eventId: UUID): Boolean

    /**
     * Finds an inbox event
     */
    fun findByProducerAndEventId(producerService: String, eventId: UUID): InboxEvent?

    /**
     * Deletes old inbox records (for cleanup)
     */
    fun deleteOldRecords(olderThan: Instant): Int
}
