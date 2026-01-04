package io.github.yearnlune.outx.core.port

import io.github.yearnlune.outx.core.domain.EventStatus
import io.github.yearnlune.outx.core.domain.OutboxEvent
import java.time.Instant
import java.util.*

/**
 * Port interface for Outbox event persistence.
 * Implementation should handle database-specific operations.
 */
interface OutboxEventStore {
    /**
     * Saves a new outbox event
     */
    fun save(event: OutboxEvent): OutboxEvent

    /**
     * Finds an event by its ID
     */
    fun findById(id: Long): OutboxEvent?

    /**
     * Finds an event by its event ID (UUID)
     */
    fun findByEventId(eventId: UUID): OutboxEvent?

    /**
     * Claims events for processing using optimistic locking.
     * Returns events that were successfully claimed by this dispatcher.
     *
     * This implements the claim-based locking strategy:
     * - Only PENDING or FAILED events that are ready for retry
     * - Ordered by id (FIFO within same orderingKey)
     * - Only one event per orderingKey can be claimed at a time (ordering guarantee)
     *
     * @param dispatcherId unique identifier of the dispatcher instance
     * @param limit maximum number of events to claim
     * @param lockDuration how long the lock should be held
     * @return list of events successfully claimed
     */
    fun claimEvents(
        dispatcherId: String,
        limit: Int,
        lockDuration: java.time.Duration
    ): List<OutboxEvent>

    /**
     * Updates event status after processing attempt
     */
    fun updateStatus(
        id: Long,
        status: EventStatus,
        errorMessage: String? = null,
        retryCount: Int? = null,
        nextAttemptAt: Instant? = null,
        sentAt: Instant? = null
    ): OutboxEvent?

    /**
     * Releases lock on an event (sets lockedBy and lockedAt to null)
     */
    fun releaseLock(id: Long): OutboxEvent?

    /**
     * Finds events with expired locks that can be reclaimed
     */
    fun findExpiredLocks(olderThan: Instant): List<OutboxEvent>

    /**
     * Deletes old successfully sent events (for cleanup)
     */
    fun deleteOldSentEvents(olderThan: Instant): Int

    /**
     * Counts events by status
     */
    fun countByStatus(status: EventStatus): Long
}
