package io.github.yearnlune.outx.core.domain

/**
 * Outbox event status state machine:
 * PENDING → PROCESSING → SENT
 *            ↘ FAILED → (retry) → DEAD
 */
enum class EventStatus {
    /**
     * Event is waiting to be processed
     */
    PENDING,

    /**
     * Event is currently being processed by a dispatcher instance
     */
    PROCESSING,

    /**
     * Event has been successfully sent to the message broker
     */
    SENT,

    /**
     * Event processing failed and is waiting for retry
     */
    FAILED,

    /**
     * Event has exceeded max retry attempts and is marked as dead
     */
    DEAD
}
