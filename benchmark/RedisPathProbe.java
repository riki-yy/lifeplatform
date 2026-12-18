import com.fasterxml.jackson.databind.ObjectMapper;
import io.lettuce.core.metrics.CommandLatencyCollector;
import io.lettuce.core.metrics.DefaultCommandLatencyCollectorOptions;
import io.lettuce.core.resource.ClientResources;
import io.lettuce.core.resource.DefaultClientResources;
import org.HdrHistogram.Histogram;
import org.HdrHistogram.Recorder;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.connection.lettuce.LettucePoolingClientConfiguration;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.util.StreamUtils;

import java.io.InputStream;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class RedisPathProbe {
    private static final String VOUCHER = "9000000098";
    private static final String STOCK = "seckill:stock:" + VOUCHER;
    private static final String BUYERS = "seckill:order:" + VOUCHER;
    private static final String COUNTER = "seckill:bench:standalone-counter";
    private static final String OUTBOX = "seckill:bench:standalone-outbox";
    private static final AtomicLong users = new AtomicLong();
    private static final ObjectMapper JSON = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        String host = args[0];
        int port = Integer.parseInt(args[1]);
        if (!(host.equals("127.0.0.1") && (port == 16379 || port == 16380)
                || host.equals("redis") && port == 6379)) {
            throw new IllegalArgumentException("Use the isolated benchmark Redis endpoints");
        }
        int duration = Integer.parseInt(args[2]);
        int repeats = Integer.parseInt(args[3]);
        ((ch.qos.logback.classic.Logger) org.slf4j.LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME))
                .setLevel(ch.qos.logback.classic.Level.WARN);
        ClientResources resources = DefaultClientResources.builder()
                .commandLatencyCollectorOptions(DefaultCommandLatencyCollectorOptions.builder()
                        .enable().targetUnit(TimeUnit.MICROSECONDS)
                        .targetPercentiles(new double[]{50, 95, 99}).resetLatenciesAfterEvent(true).build())
                .build();
        GenericObjectPoolConfig<?> pool = new GenericObjectPoolConfig<>();
        pool.setMaxTotal(200);
        pool.setMaxIdle(100);
        pool.setMinIdle(50);
        pool.setTimeBetweenEvictionRunsMillis(10000);
        LettuceConnectionFactory factory = new LettuceConnectionFactory(new RedisStandaloneConfiguration(host, port),
                LettucePoolingClientConfiguration.builder().clientResources(resources).poolConfig(pool).build());
        factory.afterPropertiesSet();
        StringRedisTemplate redis = new StringRedisTemplate(factory);
        TimedScript lua = new TimedScript();
        ClassPathResource script = new ClassPathResource("seckill.lua");
        lua.setLocation(script);
        lua.setResultType(Long.class);
        TimedScript staticLua = new TimedScript();
        try (InputStream input = script.getInputStream()) {
            staticLua.setScriptText(StreamUtils.copyToString(input, StandardCharsets.UTF_8));
        }
        staticLua.setResultType(Long.class);
        if (!lua.getSha1().equals(staticLua.getSha1())) throw new IllegalStateException("Script content differs");
        boolean outbox = args.length > 5 && args[5].equals("outbox");

        Map<String, Object> settings = new LinkedHashMap<>();
        settings.put("type", "settings");
        settings.put("host", host);
        settings.put("port", port);
        settings.put("os", System.getProperty("os.name"));
        settings.put("java", System.getProperty("java.runtime.version"));
        settings.put("processors", Runtime.getRuntime().availableProcessors());
        settings.put("ioThreads", resources.ioThreadPoolSize());
        settings.put("latencyEnabled", resources.commandLatencyRecorder().isEnabled());
        settings.put("sharedConnection", factory.getShareNativeConnection());
        settings.put("outbox", outbox);
        settings.put("sha1", lua.getSha1());
        settings.put("redisVersion", redis.execute((RedisCallback<String>) c -> c.info("server")
                .getProperty("redis_version")));
        System.out.println(JSON.writeValueAsString(settings));
        try {
            redis.delete(java.util.Arrays.asList(STOCK, BUYERS, COUNTER, OUTBOX));
            redis.opsForValue().set(STOCK, "100000000");
            CommandLatencyCollector latency = (CommandLatencyCollector) resources.commandLatencyRecorder();
            int[] workerCounts = args.length > 4 ? java.util.Arrays.stream(args[4].split(","))
                    .mapToInt(Integer::parseInt).toArray() : new int[]{1, 4, 16, 32, 64, 96, 128};
            for (int concurrency : workerCounts) {
                for (int repeat = 1; repeat <= repeats; repeat++) {
                    String[] commands = outbox ? new String[]{"LUA", "LUA_TEXT"} :
                            new String[]{"GET", "INCR", "LUA", "LUA_TEXT"};
                    for (String command : commands) {
                        if (command.startsWith("LUA")) redis.delete(BUYERS);
                        if (outbox) redis.delete(OUTBOX);
                        Runnable operation = () -> {
                            switch (command) {
                                case "GET":
                                    if (redis.opsForValue().get(STOCK) == null) throw new IllegalStateException("Missing stock");
                                    break;
                                case "INCR":
                                    redis.opsForValue().increment(COUNTER);
                                    break;
                                default:
                                    DefaultRedisScript<Long> selected = command.equals("LUA") ? lua : staticLua;
                                    String user = Long.toString(users.incrementAndGet());
                                    Long result = outbox ? redis.execute(selected, Collections.singletonList(OUTBOX),
                                            VOUCHER, user, "{\"orderId\":" + user + ",\"userId\":" + user
                                                    + ",\"voucherId\":" + VOUCHER + "}", "100000") :
                                            redis.execute(selected, Collections.singletonList(OUTBOX),
                                                    VOUCHER, user, "0", "1000000", "benchmark");
                                    if (!Long.valueOf(0L).equals(result)) {
                                        throw new IllegalStateException("Lua rejected an isolated buyer with code " + result);
                                    }
                            }
                        };
                        run(operation, concurrency, 1);
                        if (outbox) {
                            redis.delete(java.util.Arrays.asList(BUYERS, OUTBOX));
                        }
                        latency.retrieveMetrics();
                        TimedScript selected = command.equals("LUA") ? lua : staticLua;
                        selected.shaLatency.getIntervalHistogram();
                        Object before = redis.execute((RedisCallback<Object>) c -> c.info("commandstats"));
                        Object cpuBefore = redis.execute((RedisCallback<Object>) c -> c.info("cpu"));
                        Map<String, Object> result = run(operation, concurrency, duration);
                        result.put("type", "round");
                        result.put("command", command);
                        result.put("concurrency", concurrency);
                        result.put("repeat", repeat);
                        if (command.startsWith("LUA")) {
                            Histogram sha = selected.shaLatency.getIntervalHistogram();
                            result.put("sha1Count", sha.getTotalCount());
                            result.put("sha1MeanMs", sha.getMean() / 1e6);
                            result.put("sha1P95Ms", sha.getValueAtPercentile(95) / 1e6);
                        }
                        Map<String, Object> measurements = new LinkedHashMap<>();
                        latency.retrieveMetrics().forEach((id, m) -> measurements.put(id.toString(), m));
                        result.put("lettuce", measurements);
                        result.put("serverBefore", before);
                        result.put("serverAfter", redis.execute((RedisCallback<Object>) c -> c.info("commandstats")));
                        result.put("cpuBefore", cpuBefore);
                        result.put("cpuAfter", redis.execute((RedisCallback<Object>) c -> c.info("cpu")));
                        System.out.println(JSON.writeValueAsString(result));
                    }
                }
            }
        } finally {
            redis.delete(java.util.Arrays.asList(STOCK, BUYERS, COUNTER, OUTBOX));
            factory.destroy();
            resources.shutdown().get(5, TimeUnit.SECONDS);
        }
    }

    private static class TimedScript extends DefaultRedisScript<Long> {
        private final Recorder shaLatency = new Recorder(3);

        @Override
        public String getSha1() {
            long start = System.nanoTime();
            try {
                return super.getSha1();
            } finally {
                shaLatency.recordValue(System.nanoTime() - start);
            }
        }
    }

    private static Map<String, Object> run(Runnable operation, int workers, int seconds) throws Exception {
        Recorder recorder = new Recorder(3);
        ExecutorService executor = Executors.newFixedThreadPool(workers, task -> new Thread(task, "lua-probe-worker"));
        CountDownLatch ready = new CountDownLatch(workers);
        CountDownLatch start = new CountDownLatch(1);
        AtomicReference<Throwable> error = new AtomicReference<>();
        AtomicLong deadline = new AtomicLong();
        for (int i = 0; i < workers; i++) {
            executor.submit(() -> {
                ready.countDown();
                try {
                    start.await();
                    while (error.get() == null && System.nanoTime() < deadline.get()) {
                        long now = System.nanoTime();
                        operation.run();
                        recorder.recordValue(System.nanoTime() - now);
                    }
                } catch (Exception failure) {
                    error.compareAndSet(null, failure);
                }
            });
        }
        ready.await();
        com.sun.management.OperatingSystemMXBean os = ManagementFactory.getPlatformMXBean(
                com.sun.management.OperatingSystemMXBean.class);
        long cpuStart = os.getProcessCpuTime();
        Instant startedAt = Instant.now();
        long began = System.nanoTime();
        deadline.set(began + TimeUnit.SECONDS.toNanos(seconds));
        start.countDown();
        executor.shutdown();
        if (!executor.awaitTermination(seconds + 10L, TimeUnit.SECONDS)) {
            executor.shutdownNow();
            throw new IllegalStateException("Redis probe timed out");
        }
        if (error.get() != null) throw new IllegalStateException(error.get());
        double elapsed = (System.nanoTime() - began) / 1e9;
        Histogram histogram = recorder.getIntervalHistogram();
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("seconds", elapsed);
        result.put("startedAt", startedAt.toString());
        result.put("requests", histogram.getTotalCount());
        result.put("qps", histogram.getTotalCount() / elapsed);
        result.put("jvmCpuCores", (os.getProcessCpuTime() - cpuStart) / (elapsed * 1e9));
        result.put("systemCpuFraction", os.getSystemCpuLoad());
        result.put("meanMs", histogram.getMean() / 1e6);
        for (int percentile : new int[]{50, 95, 99}) {
            result.put("p" + percentile + "Ms", histogram.getValueAtPercentile(percentile) / 1e6);
        }
        return result;
    }
}
