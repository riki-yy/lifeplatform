package com.hmdp.benchmark;

import com.hmdp.config.RabbitMQConfig;
import com.hmdp.dto.Result;
import com.hmdp.dto.SeckillOrderMessage;
import com.hmdp.dto.UserDTO;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.hmdp.mq.SeckillOutboxDispatcher;
import com.hmdp.mq.SeckillOutboxSettings;
import org.springframework.beans.factory.ObjectProvider;
import com.hmdp.service.impl.VoucherOrderServiceImpl;
import com.hmdp.utils.UserHolder;
import io.lettuce.core.api.async.RedisServerAsyncCommands;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.context.annotation.Profile;
import org.springframework.core.env.Environment;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.util.StringUtils;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import javax.management.MBeanServer;
import javax.management.ObjectName;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@RestController
@Profile("seckill-bench")
@RequestMapping("/voucher-order/bench")
public class SeckillBenchmark {
    private static final long VOUCHER = 9000000001L;
    private static final String STOCK = "seckill:stock:" + VOUCHER;
    private static final String BUYERS = "seckill:order:" + VOUCHER;
    private final VoucherOrderServiceImpl orders;
    private final BenchmarkTimings timings;
    private final RabbitListenerEndpointRegistry listeners;
    private final AmqpAdmin admin;
    private final JdbcTemplate jdbc;
    private final StringRedisTemplate redis;
    private final ObjectProvider<SeckillOutboxDispatcher> dispatcher;
    private final ObjectMapper mapper;
    private final SeckillOutboxSettings settings;
    private volatile boolean ready;
    private volatile PreparedRound prepared;
    private String stagedGroup;

    public SeckillBenchmark(VoucherOrderServiceImpl orders, BenchmarkTimings timings,
                            RabbitListenerEndpointRegistry listeners, AmqpAdmin admin,
                            JdbcTemplate jdbc, StringRedisTemplate redis, Environment env,
                            ObjectProvider<SeckillOutboxDispatcher> dispatcher,
                            ObjectMapper mapper, SeckillOutboxSettings settings) {
        if (!"127.0.0.1".equals(env.getProperty("server.address"))
                || !"127.0.0.1".equals(env.getProperty("spring.redis.host"))
                || !"16379".equals(env.getProperty("spring.redis.port"))
                || StringUtils.hasText(env.getProperty("spring.redis.url"))
                || !"127.0.0.1".equals(env.getProperty("spring.rabbitmq.host"))
                || !"15673".equals(env.getProperty("spring.rabbitmq.port"))
                || StringUtils.hasText(env.getProperty("spring.rabbitmq.addresses"))
                || !"hmdp_bench".equals(env.getProperty("spring.rabbitmq.virtual-host"))
                || !env.getRequiredProperty("spring.datasource.url").startsWith(
                        "jdbc:mysql://127.0.0.1:13306/hmdp_bench?")) {
            throw new IllegalStateException("Use the isolated benchmark endpoints");
        }
        this.orders = orders;
        this.timings = timings;
        this.listeners = listeners;
        this.admin = admin;
        this.jdbc = jdbc;
        this.redis = redis;
        this.dispatcher = dispatcher;
        this.mapper = mapper;
        this.settings = settings;
    }

    public void bindUser(long voucherId, String user) {
        long start = timings.detailStart();
        if (!ready || voucherId != VOUCHER || user == null || !user.matches("[1-9][0-9]{0,11}")) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Benchmark round or identity missing");
        }
        UserDTO dto = new UserDTO();
        dto.setUserDTO(Long.parseLong(user), "hh", "hhh");
        UserHolder.saveUser(dto);
        timings.detail("bind", start);
    }

    private static class PreparedRound {
        final long first;
        final String[] json;
        final int[] idStart;
        final int[] idEnd;

        PreparedRound(long first, int count) {
            this.first = first;
            json = new String[count];
            idStart = new int[count];
            idEnd = new int[count];
        }
    }

    @PostMapping("/stage-config")
    public synchronized Map<String, Integer> stageConfig(@RequestParam String group, @RequestParam int stock,
                                                        @RequestParam long first, @RequestParam int count,
                                                        @RequestParam boolean detailed) throws JsonProcessingException {
        if (!group.matches("[A-F]") || count < 1 || count > 30000 || stock < count || first < 1
                || first > 999999900000L || count > settings.getMaxPendingMessages() / 2) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid staged round budget");
        }
        timings.pauseDispatch(true);
        reset("F".equals(group), stock);
        timings.setDetailed(detailed);
        if ("B".equals(group) || "C".equals(group)) {
            PreparedRound round = new PreparedRound(first, count);
            for (int i = 0; i < count; i++) {
                long id = first + i;
                String prefix = "\"orderId\":" + id;
                String json = mapper.writeValueAsString(new SeckillOrderMessage(id, id, VOUCHER, UUID.randomUUID().toString()));
                int start = json.indexOf(prefix);
                if (start < 0) {
                    throw new IllegalStateException("Unexpected order JSON representation");
                }
                round.json[i] = json;
                round.idEnd[i] = start + prefix.length();
                round.idStart[i] = round.idEnd[i] - Long.toString(id).length();
            }
            prepared = round;
        }
        timings.pauseDispatch(!"F".equals(group));
        stagedGroup = group;
        return java.util.Collections.singletonMap("maxPending", settings.getMaxPendingMessages());
    }

    @PostMapping("/stage/{group:[ABCD]}/{id}")
    public Result stagedRequest(@PathVariable String group, @PathVariable Long id,
                                @RequestHeader("X-Benchmark-User") String user) {
        bindUser(id, user);
        if ("A".equals(group)) {
            return Result.ok(0L);
        }
        if ("D".equals(group)) {
            return orders.seckillVoucher(id);
        }
        PreparedRound round = prepared;
        long index = UserHolder.getUser().getId() - (round == null ? 0 : round.first);
        if (round == null || index < 0 || index >= round.json.length) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "No prepared order for benchmark user");
        }
        int offset = (int) index;
        return orders.benchmarkPreparedSeckill(id, round.first + index, round.json[offset],
                "C".equals(group) ? round.idStart[offset] : -1, round.idEnd[offset]);
    }

    @PostMapping("/stage-resume")
    public synchronized void resumeStage() {
        if (!"E".equals(stagedGroup)) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Only E is drained after the measurement");
        }
        stagedGroup = null;
        listeners.getListenerContainers().forEach(container -> container.start());
        timings.pauseDispatch(false);
    }

    @PostMapping("/stage-measure")
    public void measureStage() {
        timings.reset();
    }

    @PostMapping("/stage-verify")
    public synchronized Map<String, Object> verifyStage(@RequestParam String group, @RequestParam long first,
                                                         @RequestParam int count, @RequestParam int stock)
            throws JsonProcessingException {
        if (!group.matches("[BCDE]") || !group.equals(stagedGroup) || count < 1 || count > 30000) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        }
        Set<String> messages = redis.opsForZSet().range(SeckillOutboxSettings.PENDING_KEY, 0, count);
        Long buyers = redis.opsForSet().size(BUYERS);
        String remaining = redis.opsForValue().get(STOCK);
        Set<Long> users = new HashSet<>();
        Set<Long> orders = new HashSet<>();
        Set<UUID> messageIds = new HashSet<>();
        if (!Integer.toString(stock - count).equals(remaining) || buyers == null || buyers != count
                || messages == null || messages.size() != count) {
            throw new IllegalStateException("Staged inventory, buyer or message count mismatch");
        }
        for (String json : messages) {
            SeckillOrderMessage message = mapper.readValue(json, SeckillOrderMessage.class);
            if (message.getVoucherId() != VOUCHER || message.getUserId() < first
                    || message.getUserId() >= first + count || !users.add(message.getUserId())
                    || message.getOrderId() <= 0 || !orders.add(message.getOrderId())
                    || !messageIds.add(UUID.fromString(message.getMessageId()))
                    || ("B".equals(group) && !message.getOrderId().equals(message.getUserId()))) {
                throw new IllegalStateException("Invalid or duplicate staged message");
            }
        }
        byte[] buyersKey = BUYERS.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        if (!Boolean.TRUE.equals(redis.execute((RedisCallback<Boolean>) connection -> {
            connection.openPipeline();
            for (long user = first; user < first + count; user++) {
                connection.sIsMember(buyersKey,
                        Long.toString(user).getBytes(java.nio.charset.StandardCharsets.UTF_8));
            }
            List<Object> membership = connection.closePipeline();
            return membership.size() == count && membership.stream().allMatch(Boolean.TRUE::equals);
        }))) {
            throw new IllegalStateException("Staged users missing from buyer set");
        }
        Long mysqlOrders = jdbc.queryForObject(
                "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id = ?", Long.class, VOUCHER);
        if (!Long.valueOf(0).equals(mysqlOrders)) {
            throw new IllegalStateException("Orders were consumed during paused acquisition");
        }
        if (!"E".equals(group)) {
            redis.delete(SeckillOutboxSettings.PENDING_KEY);
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("stock", remaining);
        result.put("buyers", buyers);
        result.put("uniqueUsers", users.size());
        result.put("uniqueOrders", orders.size());
        result.put("uniqueMessageIds", messageIds.size());
        result.put("mysqlOrders", mysqlOrders);
        return result;
    }

    @GetMapping("/stage-final")
    public Map<String, Object> stageFinal() {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("redisStock", redis.opsForValue().get(STOCK));
        result.put("buyers", redis.opsForSet().size(BUYERS));
        result.put("mysql", jdbc.queryForMap("SELECT s.stock, COUNT(o.id) AS orders, "
                + "COUNT(DISTINCT o.user_id) AS uniqueUsers FROM tb_seckill_voucher s "
                + "LEFT JOIN tb_voucher_order o ON s.voucher_id=o.voucher_id WHERE s.voucher_id=? GROUP BY s.stock", VOUCHER));
        result.put("main", queueProperties());
        result.put("dead", admin.getQueueProperties("seckill.dlx.queue"));
        return result;
    }

    @PostMapping("/{group:[ABCDGI]}/{id}")
    public Result request(@PathVariable String group, @PathVariable long id,
                          @RequestHeader("X-Benchmark-User") String user) {
        bindUser(id, user);
        if ("A".equals(group)) {
            return Result.ok(0L);
        }
        if ("G".equals(group) || "I".equals(group)) {
            long start = System.nanoTime();
            if ("G".equals(group)) {
                redis.opsForValue().get(STOCK);
            } else {
                redis.opsForValue().increment("seckill:bench:diagnostic-counter");
            }
            timings.record("redisSimple", start);
            return Result.ok(0L);
        }
        return orders.benchmarkSeckill(id, !"B".equals(group), "D".equals(group));
    }

    @PostMapping("/reset")
    public synchronized void reset(@RequestParam boolean consume, @RequestParam int stock) {
        if (stock < 0 || stock > 5_000_000) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid stock");
        }
        if (redis.opsForZSet().size(SeckillOutboxSettings.PENDING_KEY) > 0) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Drain the outbox before resetting benchmark data");
        }
        ready = false;
        prepared = null;
        stagedGroup = null;
        listeners.getListenerContainers().forEach(container -> container.stop());
        admin.purgeQueue(RabbitMQConfig.SECKILL_QUEUE, false);
        admin.purgeQueue("seckill.dlx.queue", false);
        if (!Integer.valueOf(0).equals(queueProperties().get("QUEUE_MESSAGE_COUNT"))) {
            throw new IllegalStateException("Benchmark queue still has ready messages");
        }
        redis.delete(Arrays.asList(STOCK, BUYERS));
        for (String prefix : Arrays.asList("mq:message:id:", "seckill:order:info:")) {
            List<byte[]> keys = redis.execute((RedisCallback<List<byte[]>>) connection -> {
                List<byte[]> matched = new ArrayList<>();
                try (Cursor<byte[]> cursor = connection.scan(ScanOptions.scanOptions()
                        .match(prefix + "*").count(1000).build())) {
                    cursor.forEachRemaining(matched::add);
                }
                return matched;
            });
            for (int start = 0; start < keys.size(); start += 1000) {
                byte[][] batch = keys.subList(start, Math.min(start + 1000, keys.size())).toArray(new byte[0][]);
                redis.execute((RedisCallback<Long>) connection -> connection.unlink(batch));
            }
        }
        jdbc.update("DELETE FROM tb_voucher_order WHERE voucher_id = ?", VOUCHER);
        jdbc.update("DELETE FROM tb_seckill_voucher WHERE voucher_id = ?", VOUCHER);
        timings.reset();
        if (stock > 0) {
            jdbc.update("INSERT INTO tb_seckill_voucher (voucher_id, stock, begin_time, end_time) "
                    + "VALUES (?, ?, NOW(), DATE_ADD(NOW(), INTERVAL 1 DAY))", VOUCHER, stock);
            redis.opsForValue().set(STOCK, Integer.toString(stock));
            if (consume) {
                listeners.getListenerContainers().forEach(container -> container.start());
            }
            ready = true;
        }
    }

    @GetMapping("/outbox")
    public Map<String, Long> outbox() {
        SeckillOutboxDispatcher task = dispatcher.getIfAvailable();
        return task == null ? java.util.Collections.singletonMap("pending",
                redis.opsForZSet().size(SeckillOutboxSettings.PENDING_KEY)) : task.snapshot();
    }

    @GetMapping("/timings")
    public Map<String, Object> timings() {
        return timings.snapshot();
    }

    private Properties queueProperties() {
        Properties properties = admin.getQueueProperties(RabbitMQConfig.SECKILL_QUEUE);
        if (properties == null) {
            throw new IllegalStateException("Benchmark queue is unavailable");
        }
        return properties;
    }

    @GetMapping("/resources")
    public Map<String, Object> resources() throws Exception {
        Map<String, Object> result = new LinkedHashMap<>();
        com.sun.management.OperatingSystemMXBean os = ManagementFactory.getPlatformMXBean(
                com.sun.management.OperatingSystemMXBean.class);
        result.put("systemCpuFraction", os.getSystemCpuLoad());
        result.put("jvmCpuFraction", os.getProcessCpuLoad());
        result.put("jvmCpuNs", os.getProcessCpuTime());
        result.put("freePhysicalBytes", os.getFreePhysicalMemorySize());
        result.put("heapBytes", ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed());
        Map<String, Long> gc = new LinkedHashMap<>();
        ManagementFactory.getGarbageCollectorMXBeans().forEach(bean -> {
            gc.put(bean.getName() + " count", bean.getCollectionCount());
            gc.put(bean.getName() + " ms", bean.getCollectionTime());
        });
        result.put("gc", gc);
        Map<String, Object> tomcat = new LinkedHashMap<>();
        MBeanServer jmx = ManagementFactory.getPlatformMBeanServer();
        for (ObjectName name : jmx.queryNames(new ObjectName("*:type=ThreadPool,*"), null)) {
            Map<String, Object> pool = new LinkedHashMap<>();
            for (String metric : Arrays.asList("currentThreadsBusy", "currentThreadCount", "maxThreads")) {
                pool.put(metric, jmx.getAttribute(name, metric));
            }
            tomcat.put(name.toString(), pool.get("currentThreadsBusy"));
            result.put("tomcatPool", pool);
        }
        result.put("tomcatBusyThreads", tomcat);
        result.put("rabbitQueuePassive", queueProperties());
        for (String section : Arrays.asList("cpu", "memory", "clients", "commandstats")) {
            result.put("redis_" + section, redis.execute((RedisCallback<Object>) connection ->
                    connection.info(section)));
        }
        result.put("redisSlowlogLen", redis.execute((RedisCallback<Object>) connection -> {
            RedisServerAsyncCommands<?, ?> commands = (RedisServerAsyncCommands<?, ?>) connection.getNativeConnection();
            try {
                return commands.slowlogLen().get(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            } catch (ExecutionException | TimeoutException e) {
                throw new IllegalStateException(e);
            }
        }));
        result.put("mysql", jdbc.queryForList("SHOW GLOBAL STATUS WHERE Variable_name IN "
                + "('Threads_connected','Threads_running','Innodb_row_lock_waits','Innodb_row_lock_time')"));
        result.put("ordersInMysql", jdbc.queryForObject(
                "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id = ?", Long.class, VOUCHER));
        return result;
    }
}
