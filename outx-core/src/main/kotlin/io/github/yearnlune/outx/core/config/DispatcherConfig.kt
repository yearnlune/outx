package io.github.yearnlune.outx.core.config

import java.time.Duration

/**
 * Configuration for Outbox event dispatcher
 */
data class DispatcherConfig(
    /**
     * Unique identifier for this dispatcher instance
     * Default: hostname + UUID
     */
    val dispatcherId: String = generateDispatcherId(),

    /**
     * Polling interval for checking new events
     */
    val pollingInterval: Duration = Duration.ofSeconds(5),

    /**
     * Maximum number of events to claim per poll
     */
    val batchSize: Int = 10,

    /**
     * How long a dispatcher can hold a lock on an event
     */
    val lockDuration: Duration = Duration.ofMinutes(5),

    /**
     * Maximum number of retry attempts before marking as DEAD
     */
    val maxRetryAttempts: Int = 5,

    /**
     * Initial delay before first retry
     */
    val initialRetryDelay: Duration = Duration.ofSeconds(10),

    /**
     * Retry delay multiplier for exponential backoff
     */
    val retryBackoffMultiplier: Double = 2.0,

    /**
     * Maximum retry delay (cap for exponential backoff)
     */
    val maxRetryDelay: Duration = Duration.ofHours(1),

    /**
     * How often to check for and release expired locks
     */
    val lockCleanupInterval: Duration = Duration.ofMinutes(1)
) {
    companion object {
        private fun generateDispatcherId(): String {
            val hostname = try {
                java.net.InetAddress.getLocalHost().hostName
            } catch (e: Exception) {
                "unknown"
            }
            val uuid = java.util.UUID.randomUUID().toString().substring(0, 8)
            return "$hostname-$uuid"
        }
    }

    /**
     * Calculates next retry delay using exponential backoff
     */
    fun calculateRetryDelay(retryCount: Int): Duration {
        if (retryCount <= 0) return initialRetryDelay

        val delaySeconds = initialRetryDelay.seconds *
            Math.pow(retryBackoffMultiplier, retryCount.toDouble())

        val calculatedDelay = Duration.ofSeconds(delaySeconds.toLong())

        return if (calculatedDelay > maxRetryDelay) maxRetryDelay else calculatedDelay
    }
}
