package ru.quipy.common.utils

import kotlinx.coroutines.delay
import java.time.Duration
import java.util.concurrent.TimeUnit

class SlidingWindowRateLimiter(
    private val rate: Long,
    window: Duration,
) : RateLimiter {
    private val windowNanos = window.toNanos()
    private val starts = ArrayDeque<Long>()

    init {
        require(rate > 0 && windowNanos > 0)
    }

    override fun tick() = tryAcquire() == 0L

    suspend fun acquireBefore(deadline: Long): Boolean {
        while (true) {
            val remainingMillis = deadline - System.currentTimeMillis()
            if (remainingMillis <= 0) return false
            val waitNanos = tryAcquire()
            if (waitNanos == 0L) return true
            val waitMillis = TimeUnit.NANOSECONDS.toMillis(waitNanos - 1) + 1
            if (waitMillis >= remainingMillis) return false
            delay(waitMillis)
        }
    }

    @Synchronized
    private fun tryAcquire(): Long {
        val now = System.nanoTime()
        while (starts.isNotEmpty() && now - starts.first() >= windowNanos) {
            starts.removeFirst()
        }
        if (starts.size < rate) {
            starts.addLast(now)
            return 0
        }
        return windowNanos - (now - starts.first())
    }
}
