package com.hmdp.benchmark;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConnectionFactory;
import io.lettuce.core.RedisClient;
import io.lettuce.core.metrics.CommandLatencyCollector;
import io.lettuce.core.resource.ClientResources;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.autoconfigure.amqp.RabbitProperties;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

@RestController
@Profile("seckill-bench")
@ConditionalOnProperty(name = "benchmark.root-cause", havingValue = "true")
@RequestMapping("/voucher-order/bench")
public class RootCauseProbe {
    private final LettuceConnectionFactory redis;
    private final CachingConnectionFactory rabbit;
    private final RabbitProperties properties;
    private final RabbitTemplate template;
    private final LongAdder created = new LongAdder();
    private final LongAdder closed = new LongAdder();
    private final AtomicInteger open = new AtomicInteger();
    private final AtomicInteger peak = new AtomicInteger();
    private final AtomicInteger pendingPeak = new AtomicInteger();
    private final LongAdder channelMaxErrors = new LongAdder();
    private final LongAdder sendErrors = new LongAdder();
    private final LongAdder confirms = new LongAdder();
    private final LongAdder nacks = new LongAdder();
    private final Map<CorrelationData, Long> pending = new ConcurrentHashMap<>();
    private volatile String firstChannelMax;
    private volatile String lastChannelMax;
    private final BenchmarkTimings.Histogram confirmLatency = new BenchmarkTimings.Histogram();

    public RootCauseProbe(LettuceConnectionFactory redis, CachingConnectionFactory rabbit,
                          RabbitProperties properties, RabbitTemplate template) {
        this.redis = redis;
        this.rabbit = rabbit;
        this.properties = properties;
        this.template = template;
        rabbit.addChannelListener(this::channelCreated);
    }

    private void channelCreated(Channel channel, boolean transactional) {
        created.increment();
        peak.accumulateAndGet(open.incrementAndGet(), Math::max);
        channel.addShutdownListener(signal -> {
            closed.increment();
            open.decrementAndGet();
        });
    }

    public void begin(CorrelationData data) {
        pending.put(data, System.nanoTime());
        pendingPeak.accumulateAndGet(pending.size(), Math::max);
        data.getFuture().addCallback(confirm -> {
            Long start = pending.remove(data);
            if (start != null) {
                confirmLatency.record(System.nanoTime() - start);
                confirms.increment();
                if (!confirm.isAck()) {
                    nacks.increment();
                }
            }
        }, error -> pending.remove(data));
    }

    public void failed(CorrelationData data, Exception error) {
        if (data != null) {
            pending.remove(data);
        }
        sendErrors.increment();
        if (error.getMessage() != null && error.getMessage().contains("channelMax")) {
            channelMaxErrors.increment();
            lastChannelMax = Instant.now().toString();
            if (firstChannelMax == null) {
                firstChannelMax = lastChannelMax;
            }
        }
    }

    @GetMapping("/root-rabbit")
    public Map<String, Object> rabbit() {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("springRabbitVersion", RabbitTemplate.class.getPackage().getImplementationVersion());
        result.put("javaClientVersion", ConnectionFactory.class.getPackage().getImplementationVersion());
        result.put("cache", rabbit.getCacheProperties());
        result.put("cacheMode", rabbit.getCacheMode().name());
        result.put("channelCacheSize", rabbit.getChannelCacheSize());
        result.put("checkoutTimeout", properties.getCache().getChannel().getCheckoutTimeout());
        result.put("templateUsesPublisherConnection", template.isUsePublisherConnection());
        result.put("opensObserved", created.sum());
        result.put("closesObserved", closed.sum());
        result.put("openObserved", open.get());
        result.put("openPeak", peak.get());
        result.put("pending", pending.size());
        result.put("pendingPeak", pendingPeak.get());
        result.put("confirmCount", confirms.sum());
        result.put("nacks", nacks.sum());
        result.put("confirmLatency", confirmLatency.snapshot());
        result.put("sendErrors", sendErrors.sum());
        result.put("channelMaxErrors", channelMaxErrors.sum());
        result.put("firstChannelMax", firstChannelMax);
        result.put("lastChannelMax", lastChannelMax);
        return result;
    }

    @GetMapping("/root-redis")
    public Map<String, Object> redis() {
        ClientResources resources = redis.getRequiredNativeClient().getResources();
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("springDataVersion", LettuceConnectionFactory.class.getPackage().getImplementationVersion());
        result.put("lettuceVersion", RedisClient.class.getPackage().getImplementationVersion());
        result.put("netty", io.netty.util.Version.identify().toString());
        result.put("shareNativeConnection", redis.getShareNativeConnection());
        result.put("clientConfiguration", redis.getClientConfiguration().getClass().getName());
        result.put("ioThreads", resources.ioThreadPoolSize());
        result.put("computationThreads", resources.computationThreadPoolSize());
        result.put("latencyEnabled", resources.commandLatencyRecorder().isEnabled());
        Map<String, Object> metrics = new LinkedHashMap<>();
        if (resources.commandLatencyRecorder() instanceof CommandLatencyCollector) {
            ((CommandLatencyCollector) resources.commandLatencyRecorder()).retrieveMetrics()
                    .forEach((id, value) -> metrics.put(id.toString(), value));
        }
        result.put("metrics", metrics);
        return result;
    }
}
