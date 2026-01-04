package io.github.yearnlune.outx.core.dispatcher

import io.github.oshai.kotlinlogging.KotlinLogging
import io.github.yearnlune.outx.core.config.DispatcherConfig
import io.github.yearnlune.outx.core.domain.EventStatus
import io.github.yearnlune.outx.core.domain.OutboxEvent
import io.github.yearnlune.outx.core.port.EventPublisher
import io.github.yearnlune.outx.core.port.OutboxEventStore
import io.github.yearnlune.outx.core.port.PublishException
import java.time.Instant
import java.util.concurrent.atomic.AtomicBoolean

private val logger = KotlinLogging.logger {}

/**
 * Polls outbox table and publishes events to message broker.
 *
 * Key features:
 * - Claim-based locking for multi-instance safety
 * - orderingKey guarantee (enforced by OutboxEventStore)
 * - Exponential backoff retry
 * - Dead letter handling
 * - Lock expiration cleanup
 */
class OutboxEventDispatcher(
    private val eventStore: OutboxEventStore,
    private val eventPublisher: EventPublisher,
    private val config: DispatcherConfig = DispatcherConfig()
) {
    private val running = AtomicBoolean(false)
    private var pollingThread: Thread? = null
    private var cleanupThread: Thread? = null

    /**
     * Starts the dispatcher.
     * Begins polling for events and publishing them.
     */
    fun start() {
        if (running.compareAndSet(false, true)) {
            logger.info { "Starting OutboxEventDispatcher [${config.dispatcherId}]" }

            startPolling()
            startLockCleanup()

            logger.info { "OutboxEventDispatcher started successfully" }
        } else {
            logger.warn { "Dispatcher is already running" }
        }
    }

    /**
     * Stops the dispatcher gracefully
     */
    fun stop() {
        if (running.compareAndSet(true, false)) {
            logger.info { "Stopping OutboxEventDispatcher [${config.dispatcherId}]" }

            pollingThread?.interrupt()
            cleanupThread?.interrupt()

            pollingThread?.join(5000)
            cleanupThread?.join(5000)

            logger.info { "OutboxEventDispatcher stopped" }
        }
    }

    private fun startPolling() {
        pollingThread = Thread({
            while (running.get()) {
                try {
                    pollAndPublish()
                    Thread.sleep(config.pollingInterval.toMillis())
                } catch (_: InterruptedException) {
                    logger.debug { "Polling thread interrupted" }
                    break
                } catch (e: Exception) {
                    logger.error(e) { "Error during polling" }
                }
            }
        }, "outbox-dispatcher-polling-${config.dispatcherId}")

        pollingThread?.start()
    }

    private fun startLockCleanup() {
        cleanupThread = Thread({
            while (running.get()) {
                try {
                    cleanupExpiredLocks()
                    Thread.sleep(config.lockCleanupInterval.toMillis())
                } catch (_: InterruptedException) {
                    logger.debug { "Cleanup thread interrupted" }
                    break
                } catch (e: Exception) {
                    logger.error(e) { "Error during lock cleanup" }
                }
            }
        }, "outbox-lock-cleanup-${config.dispatcherId}")

        cleanupThread?.start()
    }

    /**
     * Main polling logic:
     * 1. Claim events from the store (with an ordering guarantee)
     * 2. Publish each event
     * 3. Update status based on a result
     */
    private fun pollAndPublish() {
        val events = eventStore.claimEvents(
            dispatcherId = config.dispatcherId,
            limit = config.batchSize,
            lockDuration = config.lockDuration
        )

        if (events.isEmpty()) {
            logger.trace { "No events to process" }
            return
        }

        logger.info { "Claimed ${events.size} events for processing" }

        events.forEach { event ->
            processEvent(event)
        }
    }

    /**
     * Process a single event:
     * - Try to publish
     * - On success: mark as SENT
     * - On failure: retry or mark as DEAD
     */
    private fun processEvent(event: OutboxEvent) {
        try {
            logger.debug { "Publishing event ${event.eventId} (${event.eventType})" }

            eventPublisher.publish(event)

            // Success
            eventStore.updateStatus(
                id = requirePersistedId(event),
                status = EventStatus.SENT,
                sentAt = Instant.now()
            )

            logger.info { "Successfully published event ${event.eventId}" }

        } catch (e: PublishException) {
            logger.error(e) { "Failed to publish event ${event.eventId}: ${e.message}" }
            handlePublishFailure(event, e)
        } catch (e: Exception) {
            logger.error(e) { "Unexpected error publishing event ${event.eventId}" }
            handlePublishFailure(event, e)
        }
    }

    /**
     * Handles publish failure with retry logic
     */
    private fun handlePublishFailure(event: OutboxEvent, error: Throwable) {
        val newRetryCount = event.retryCount + 1

        if (newRetryCount >= config.maxRetryAttempts) {
            // Max retries exceeded - mark as DEAD
            logger.warn { "Event ${event.eventId} exceeded max retries ($newRetryCount/${config.maxRetryAttempts}), marking as DEAD" }

            eventStore.updateStatus(
                id = requirePersistedId(event),
                status = EventStatus.DEAD,
                errorMessage = "Max retries exceeded: ${error.message}",
                retryCount = newRetryCount
            )
        } else {
            // Schedule retry with exponential backoff
            val retryDelay = config.calculateRetryDelay(newRetryCount)
            val nextAttempt = Instant.now().plus(retryDelay)

            logger.info { "Scheduling retry for event ${event.eventId} in $retryDelay (attempt $newRetryCount/${config.maxRetryAttempts})" }

            eventStore.updateStatus(
                id = requirePersistedId(event),
                status = EventStatus.FAILED,
                errorMessage = error.message,
                retryCount = newRetryCount,
                nextAttemptAt = nextAttempt
            )
        }
    }

    /**
     * Releases locks that have expired.
     * This handles cases where a dispatcher crashed while processing.
     */
    private fun cleanupExpiredLocks() {
        val lockExpiration = Instant.now().minus(config.lockDuration)
        val expiredEvents = eventStore.findExpiredLocks(lockExpiration)

        if (expiredEvents.isEmpty()) {
            logger.trace { "No expired locks found" }
            return
        }

        logger.warn { "Found ${expiredEvents.size} expired locks, releasing..." }

        expiredEvents.forEach { event ->
            try {
                eventStore.releaseLock(requirePersistedId(event))
                logger.info { "Released expired lock for event ${event.eventId} (was locked by ${event.lockedBy})" }
            } catch (e: Exception) {
                logger.error(e) { "Failed to release lock for event ${event.eventId}" }
            }
        }
    }

    /**
     * Returns current dispatcher status
     */
    fun isRunning(): Boolean = running.get()

    /**
     * Returns dispatcher ID
     */
    fun getDispatcherId(): String = config.dispatcherId

    private fun requirePersistedId(event: OutboxEvent): Long {
        return requireNotNull(event.id) { "OutboxEvent.id is null for persisted event ${event.eventId}" }
    }
}
