import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordedFrame;
import jdk.jfr.consumer.RecordedThread;
import jdk.jfr.consumer.RecordingFile;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class SecondStageJfr {
    private record Window(String key, Instant start, Instant end) {
        boolean includes(Instant timestamp) {
            return !timestamp.isBefore(start) && !timestamp.isAfter(end);
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            throw new IllegalArgumentException("Usage: SecondStageJfr recording.jfr rounds.ndjson");
        }
        ObjectMapper mapper = new ObjectMapper();
        List<Window> windows = new ArrayList<>();
        for (String line : Files.readAllLines(Path.of(args[1]))) {
            JsonNode row = mapper.readTree(line);
            if ("round".equals(row.path("type").asText()) && row.path("repeat").asInt() > 0) {
                windows.add(new Window(row.get("key").asText(), Instant.ofEpochMilli(row.get("startAt").asLong()),
                        Instant.ofEpochMilli(row.get("end").asLong())));
            }
        }
        Map<String, Map<String, Aggregate>> totals = new LinkedHashMap<>();
        windows.forEach(window -> totals.put(window.key(), new LinkedHashMap<>()));
        try (RecordingFile file = new RecordingFile(Path.of(args[0]))) {
            while (file.hasMoreEvents()) {
                RecordedEvent event = file.readEvent();
                String name = event.getEventType().getName();
                boolean sample = name.equals("jdk.ExecutionSample") || name.equals("jdk.NativeMethodSample");
                if (!sample && !List.of("jdk.ThreadPark", "jdk.JavaMonitorEnter", "jdk.SocketRead",
                        "jdk.SocketWrite", "jdk.GarbageCollection", "jdk.GCPhasePause").contains(name)) {
                    continue;
                }
                Window window = windows.stream().filter(w -> w.includes(event.getStartTime())).findFirst().orElse(null);
                if (window == null) continue;
                RecordedThread thread = sample ? event.getThread("sampledThread") : event.getThread();
                String nameOnThread = thread == null ? null
                        : thread.getJavaName() == null ? thread.getOSName() : thread.getJavaName();
                String label = threadLabel(nameOnThread == null ? "unknown" : nameOnThread);
                List<String> stack = event.getStackTrace() == null ? List.of()
                        : event.getStackTrace().getFrames().stream().map(SecondStageJfr::method).toList();
                String site = name.substring(4) + " / " + label + " / " + classify(stack);
                totals.get(window.key()).computeIfAbsent(site, key -> new Aggregate())
                        .add(event.getDuration().toNanos() / 1e6);
            }
        }
        System.out.println(mapper.writerWithDefaultPrettyPrinter().writeValueAsString(totals));
    }

    private static String method(RecordedFrame frame) {
        return frame.getMethod().getType().getName() + "." + frame.getMethod().getName();
    }

    private static String threadLabel(String name) {
        if (name.contains("http-nio") && name.contains("-exec-")) return "Tomcat";
        if (name.contains("lettuce")) return "Lettuce";
        if (name.contains("redisson")) return "Redisson";
        if (name.contains("scheduling")) return "Scheduler";
        if (name.contains("rabbit") || name.contains("AMQP") || name.contains("Container")) return "RabbitMQ";
        return name;
    }

    private static String classify(List<String> stack) {
        if (contains(stack, "DefaultRedisScript.getSha1")) return "SHA";
        if (contains(stack, "LettuceConnection.await") || contains(stack, "LettuceFutures.awaitOrCancel")) {
            if (contains(stack, "RedisIdWorker.nextId")) return "Lettuce future INCR";
            if (contains(stack, "DefaultScriptExecutor")) return "Lettuce future script";
            return "Lettuce future other";
        }
        if (contains(stack, "UUID.randomUUID")) return "UUID";
        if (contains(stack, "SeckillOrderConsumer")) return "Consumer";
        if (contains(stack, "SeckillOutboxDispatcher")) return "Dispatcher";
        if (contains(stack, "ObjectMapper.writeValueAsString")) return "Message JSON";
        if (contains(stack, "AbstractJackson2HttpMessageConverter.writeInternal")) return "Response JSON";
        if (contains(stack, "RedisIdWorker.nextId")) return "ID";
        if (contains(stack, "DefaultScriptExecutor")) return "Lua client";
        return stack.isEmpty() ? "" : stack.get(0);
    }

    private static boolean contains(List<String> stack, String term) {
        return stack.stream().anyMatch(frame -> frame.contains(term));
    }

    public static class Aggregate {
        public long count;
        public double totalMs;
        public double maxMs;

        void add(double ms) {
            count++;
            totalMs += ms;
            maxMs = Math.max(maxMs, ms);
        }
    }
}
