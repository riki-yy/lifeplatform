package com.hmdp.mq;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.hmdp.benchmark.BenchmarkTimings;
import com.hmdp.dto.SeckillOrderMessage;
import com.hmdp.mq.SeckillOrderProducer.Attempt;
import com.hmdp.utils.RedisScriptLoader;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import org.springframework.beans.factory.annotation.Autowired;

import static com.hmdp.mq.SeckillOutboxSettings.PENDING_KEY;

@Slf4j
@Component
@EnableScheduling
@ConditionalOnProperty(prefix = "seckill.outbox", name = "enabled", havingValue = "true", matchIfMissing = true)
public class SeckillOutboxDispatcher {
    private static final DefaultRedisScript<List> CLAIM_SCRIPT =
            RedisScriptLoader.preload("seckill-claim.lua", List.class);
    private static final List<String> PENDING_KEYS = Collections.singletonList(PENDING_KEY);

    private final StringRedisTemplate redis;
    private final ObjectMapper mapper;
    private final SeckillOrderProducer producer;
    private final SeckillOutboxSettings settings;
    private final Set<Attempt> inFlight = ConcurrentHashMap.newKeySet();
    private final LongAdder claimed = new LongAdder();
    private final LongAdder attempts = new LongAdder();
    private final LongAdder acks = new LongAdder();
    private final LongAdder nacks = new LongAdder();
    private final LongAdder returns = new LongAdder();
    private final LongAdder sendErrors = new LongAdder();
    private final LongAdder timeouts = new LongAdder();
    private final LongAdder removed = new LongAdder();
    private final LongAdder cleanupErrors = new LongAdder();
    private final LongAdder invalid = new LongAdder();
    private long previousFailures;
    private int dueSamples;
    @Autowired(required = false)
    private BenchmarkTimings benchmark;

    public SeckillOutboxDispatcher(StringRedisTemplate redis, ObjectMapper mapper,
                                   SeckillOrderProducer producer, SeckillOutboxSettings settings) {
        this.redis = redis;
        this.mapper = mapper;
        this.producer = producer;
        this.settings = settings;
    }

    @Scheduled(fixedDelayString = "${seckill.outbox.scan-interval-ms:100}")
    public void dispatch() {
        if (benchmark == null) {
            dispatchBatch();
        } else {
            benchmark.dispatch(this::dispatchBatch);
        }
    }

    private void dispatchBatch() {
        expireConfirms();
        int limit = Math.min(settings.batchSize, settings.maxInFlight - inFlight.size());
        if (limit <= 0) {
            return;
        }
        long claimStarted = System.nanoTime();
        @SuppressWarnings("unchecked")
        List<String> messages = redis.execute(CLAIM_SCRIPT, PENDING_KEYS,
                Long.toString(settings.leaseMs), Integer.toString(limit));
        if (messages != null) {
            claimed.add(messages.size());
            long publishWindow = TimeUnit.MILLISECONDS.toNanos(settings.leaseMs - settings.confirmTimeoutMs);
            for (String originalJson : messages) {
                // A slow send can use up the lease margin of the rest of the batch.
                if (System.nanoTime() - claimStarted >= publishWindow) {
                    break;
                }
                send(originalJson);
            }
        }
    }

    private void send(String originalJson) {
        SeckillOrderMessage message;
        try {
            message = mapper.readValue(originalJson, SeckillOrderMessage.class);
            if (message == null || message.getMessageId() == null || message.getMessageId().isEmpty()
                    || message.getOrderId() == null || message.getOrderId() <= 0
                    || message.getVoucherId() == null || message.getUserId() == null) {
                throw new IllegalArgumentException("Missing or invalid order fields");
            }
        } catch (IOException | IllegalArgumentException e) {
            invalid.increment();
            log.debug("秒杀待投递消息无法解析", e);
            return;
        }
        Attempt attempt = producer.newAttempt(message, originalJson, this::confirmed);
        inFlight.add(attempt);
        attempts.increment();
        try {
            producer.sendSeckillOrderMessage(message, attempt);
        } catch (RuntimeException e) {
            sendErrors.increment();
            inFlight.remove(attempt);
            log.debug("秒杀消息发送异常 messageId={} attemptId={}", attempt.messageId, attempt.getId(), e);
        }
    }

    private void confirmed(Attempt attempt, boolean ack, String cause) {
        try {
            boolean returned = attempt.getReturnedMessage() != null;
            if (returned) {
                returns.increment();
            }
            if (!ack) {
                nacks.increment();
                log.debug("秒杀消息 NACK messageId={} attemptId={} cause={}",
                        attempt.messageId, attempt.getId(), cause);
            } else if (!returned) {
                acks.increment();
                try {
                    Long count = redis.opsForZSet().remove(PENDING_KEY, attempt.originalJson);
                    if (count != null) {
                        removed.add(count);
                    }
                } catch (RuntimeException e) {
                    cleanupErrors.increment();
                    log.debug("秒杀暂存消息清理失败 messageId={}", attempt.messageId, e);
                }
            }
        } finally {
            inFlight.remove(attempt);
        }
    }

    private void expireConfirms() {
        long now = System.nanoTime();
        long timeout = TimeUnit.MILLISECONDS.toNanos(settings.confirmTimeoutMs);
        for (Attempt attempt : inFlight) {
            if (now - attempt.startedAt >= timeout && inFlight.remove(attempt)) {
                timeouts.increment();
                log.debug("秒杀消息确认超时 messageId={} attemptId={}", attempt.messageId, attempt.getId());
            }
        }
    }

    public Map<String, Long> snapshot() {
        Long now = redis.execute((RedisCallback<Long>) connection -> connection.time());
        Map<String, Long> values = new LinkedHashMap<>();
        values.put("pending", redis.opsForZSet().size(PENDING_KEY));
        values.put("due", redis.opsForZSet().count(PENDING_KEY, Double.NEGATIVE_INFINITY, now));
        values.put("inFlight", (long) inFlight.size());
        values.put("claimed", claimed.sum());
        values.put("attempts", attempts.sum());
        values.put("ack", acks.sum());
        values.put("nack", nacks.sum());
        values.put("returned", returns.sum());
        values.put("sendErrors", sendErrors.sum());
        values.put("timeouts", timeouts.sum());
        values.put("removed", removed.sum());
        values.put("cleanupErrors", cleanupErrors.sum());
        values.put("invalid", invalid.sum());
        return values;
    }

    @Scheduled(fixedDelay = 10000, initialDelay = 10000)
    public void report() {
        Map<String, Long> values = snapshot();
        long failures = nacks.sum() + returns.sum() + sendErrors.sum() + timeouts.sum()
                + cleanupErrors.sum() + invalid.sum();
        dueSamples = values.get("due") > 0 ? dueSamples + 1 : 0;
        if (dueSamples >= 3 || failures > previousFailures) {
            log.warn("秒杀待投递消息有失败或持续积压 {}", values);
        } else if (values.get("pending") > 0 || values.get("attempts") > 0) {
            log.info("秒杀消息投递指标 {}", values);
        }
        previousFailures = failures;
    }
}
