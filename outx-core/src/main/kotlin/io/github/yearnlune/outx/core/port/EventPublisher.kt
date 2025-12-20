package io.github.yearnlune.outx.core.port

import io.github.yearnlune.outx.core.domain.OutboxEvent

/**
 * Port interface for publishing events to external message broker.
 * Implementation handles specific broker (SQS, Kafka, RabbitMQ, etc.)
 */
interface EventPublisher {
    /**
     * Publishes an event to the message broker.
     *
     * For FIFO queues (like SQS FIFO):
     * - MessageGroupId = event.orderingKey
     * - MessageDeduplicationId = event.eventId
     *
     * @param event the event to publish
     * @throws PublishException if publishing fails
     */
    fun publish(event: OutboxEvent)

    /**
     * Publishes multiple events in a batch (if supported by broker).
     * Falls back to individual publish if batch is not supported.
     *
     * @param events list of events to publish
     * @return list of events that failed to publish
     */
    fun publishBatch(events: List<OutboxEvent>): List<OutboxEvent> {
        return events.mapNotNull { event ->
            try {
                publish(event)
                null
            } catch (e: Exception) {
                event
            }
        }
    }
}

/**
 * Exception thrown when event publishing fails
 */
class PublishException(
    message: String,
    cause: Throwable? = null
) : RuntimeException(message, cause)
