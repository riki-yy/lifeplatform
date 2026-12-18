package com.hmdp.mq;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class SeckillOutboxSettings {
    public static final String PENDING_KEY = "seckill:pending:messages";

    final int batchSize;
    final int maxInFlight;
    final long leaseMs;
    final long confirmTimeoutMs;
    private final int maxPendingMessages;

    public SeckillOutboxSettings(
            @Value("${seckill.outbox.scan-interval-ms:100}") long scanIntervalMs,
            @Value("${seckill.outbox.batch-size:32}") int batchSize,
            @Value("${seckill.outbox.max-in-flight:64}") int maxInFlight,
            @Value("${seckill.outbox.lease-time-ms:10000}") long leaseMs,
            @Value("${seckill.outbox.confirm-timeout-ms:3000}") long confirmTimeoutMs,
            @Value("${seckill.outbox.max-pending-messages:100000}") int maxPendingMessages) {
        if (scanIntervalMs < 1 || batchSize < 1 || maxInFlight < 1 || confirmTimeoutMs < 1
                || leaseMs <= confirmTimeoutMs || maxPendingMessages < 1) {
            throw new IllegalArgumentException("Invalid seckill outbox limits or lease");
        }
        this.batchSize = batchSize;
        this.maxInFlight = maxInFlight;
        this.leaseMs = leaseMs;
        this.confirmTimeoutMs = confirmTimeoutMs;
        this.maxPendingMessages = maxPendingMessages;
    }

    public int getMaxPendingMessages() {
        return maxPendingMessages;
    }
}
