package ru.quipy.payments.logic

import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import ru.quipy.common.utils.LeakingBucketRateLimiter
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.time.Duration
import java.util.UUID
import java.util.concurrent.PriorityBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import kotlin.math.ceil

@Service
class OrderPayer(
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentService: PaymentService,
    paymentAccounts: List<PaymentExternalSystemAdapter>,
    meterRegistry: MeterRegistry,
) {
    companion object {
        private val logger = LoggerFactory.getLogger(OrderPayer::class.java)
    }

    private class PaymentTask(val deadline: Long, private val action: () -> Unit) : Runnable, Comparable<PaymentTask> {
        override fun run() = action()
        override fun compareTo(other: PaymentTask): Int = deadline.compareTo(other.deadline)
    }

    private val accountLimits = paymentAccounts.filter { it.isEnabled() }.map { it.limits() }.also {
        require(it.isNotEmpty()) { "At least one payment account must be enabled" }
    }
    private val averageTaskMillis = accountLimits.sumOf { it.averageProcessingTime.toMillis().coerceAtLeast(1L) }
    private val throughputPerSecond = accountLimits.minOf {
        minOf(it.rateLimitPerSec.toDouble(), it.parallelRequests * 1000.0 / it.averageProcessingTime.toMillis().coerceAtLeast(1L))
    }
    private val workerCount = (accountLimits.sumOf { it.parallelRequests } + ceil(throughputPerSecond * averageTaskMillis / 1000.0).toInt()).coerceAtLeast(1)
    private val inputRatePerSecond = accountLimits.minOf { it.rateLimitPerSec }
    private val inputRateLimiter = LeakingBucketRateLimiter(
        inputRatePerSecond.toLong(),
        Duration.ofSeconds(1),
        workerCount + inputRatePerSecond,
    )
    private val paymentExecutor = ThreadPoolExecutor(
        workerCount,
        workerCount,
        0L,
        TimeUnit.MILLISECONDS,
        PriorityBlockingQueue<Runnable>(workerCount),
        NamedThreadFactory("payment-submission-executor"),
        ThreadPoolExecutor.AbortPolicy(),
    )
    private val queueWait = Timer.builder("payment.executor.queue.wait")
        .publishPercentileHistogram()
        .register(meterRegistry)
    private val rejected = meterRegistry.counter("payment.executor.rejected")

    init {
        Gauge.builder("payment.executor.active", paymentExecutor) { it.activeCount.toDouble() }.register(meterRegistry)
        Gauge.builder("payment.executor.queued", paymentExecutor) { it.queue.size.toDouble() }.register(meterRegistry)
        logger.info("Payment executor started with {} workers for {}", workerCount, accountLimits.map { it.accountName })
    }

    @Synchronized
    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long {
        val createdAt = System.currentTimeMillis()
        val expectedWaitMillis = paymentExecutor.queue.size * 1000.0 / throughputPerSecond
        if (deadline - createdAt <= averageTaskMillis + expectedWaitMillis) {
            rejected.increment()
            throw PaymentQueueFullException(System.currentTimeMillis() + retryAfterMillis())
        }
        if (!inputRateLimiter.tick()) {
            rejected.increment()
            throw PaymentQueueFullException(System.currentTimeMillis() + retryAfterMillis())
        }

        try {
            paymentExecutor.execute(PaymentTask(deadline) {
                queueWait.record(System.currentTimeMillis() - createdAt, TimeUnit.MILLISECONDS)
                val createdEvent = paymentESService.create { it.create(paymentId, orderId, amount) }
                logger.trace("Payment ${createdEvent.paymentId} for order $orderId created.")
                paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline)
            })
        } catch (e: RuntimeException) {
            if (e is RejectedExecutionException) {
                rejected.increment()
                throw PaymentQueueFullException(System.currentTimeMillis() + retryAfterMillis())
            }
            throw e
        }
        return createdAt
    }

    private fun retryAfterMillis(): Long = accountLimits.maxOf { it.averageProcessingTime.toMillis() }.coerceAtLeast(1L)
}
