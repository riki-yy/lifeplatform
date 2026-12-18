import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordedFrame;
import jdk.jfr.consumer.RecordingFile;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class RedisJfrSummary {
    private record Window(String group, int concurrency, Instant start, Instant end) {}

    public static void main(String[] args) throws Exception {
        ObjectMapper json = new ObjectMapper();
        List<Window> windows = new ArrayList<>();
        Instant burstStart = null;
        for (String line : Files.readAllLines(Path.of(args[1]))) {
            if (!line.startsWith("{")) continue;
            JsonNode row = json.readTree(line);
            if (row.path("type").asText().equals("start")) burstStart = Instant.parse(row.path("at").asText());
            if (!row.path("type").asText().equals("round")) continue;
            if (row.path("repeat").asInt() <= 0) continue;
            long elapsed = (long) (row.path("seconds").asDouble() * 1e9);
            Instant start = row.has("startedAt") ? Instant.parse(row.path("startedAt").asText()) : burstStart;
            if (start == null) start = Instant.parse(row.path("at").asText()).minusNanos(elapsed);
            windows.add(new Window(row.path("group").asText(row.path("command").asText()), row.path("concurrency").asInt(),
                    start, start.plusNanos(elapsed)));
        }
        Map<String, Map<String, Number>> totals = new LinkedHashMap<>();
        try (RecordingFile file = new RecordingFile(Path.of(args[0]))) {
            while (file.hasMoreEvents()) {
                RecordedEvent event = file.readEvent();
                String kind = event.getEventType().getName();
                if (!kind.equals("jdk.JavaMonitorEnter") && !kind.equals("jdk.ThreadPark")) continue;
                if (event.getThread() == null || event.getStackTrace() == null) continue;
                String thread = event.getThread().getJavaName();
                if (!thread.contains("18081-exec-") && !thread.equals("lua-probe-worker")) continue;
                Window match = null;
                for (Window window : windows) {
                    Instant start = event.getStartTime();
                    if (!start.isBefore(window.start()) && !start.isAfter(window.end())) {
                        match = window;
                        break;
                    }
                }
                if (match == null) continue;
                List<RecordedFrame> stack = event.getStackTrace().getFrames();
                String site;
                if (has(stack, "DefaultRedisScript", "getSha1")) site = "script SHA monitor";
                else if (has(stack, "LettuceConnection", "await")) site = "Lettuce future";
                else continue;
                String key = match.group() + ":" + match.concurrency() + ":" + site;
                Map<String, Number> sum = totals.computeIfAbsent(key, k -> new LinkedHashMap<>());
                double ms = event.getDuration().toNanos() / 1e6;
                sum.put("count", sum.getOrDefault("count", 0).intValue() + 1);
                sum.put("totalMs", sum.getOrDefault("totalMs", 0).doubleValue() + ms);
                sum.put("maxMs", Math.max(sum.getOrDefault("maxMs", 0).doubleValue(), ms));
            }
        }
        System.out.println(json.writerWithDefaultPrettyPrinter().writeValueAsString(totals));
    }

    private static boolean has(List<RecordedFrame> stack, String owner, String method) {
        return stack.stream().anyMatch(frame -> frame.getMethod().getType().getName().endsWith("." + owner)
                && frame.getMethod().getName().equals(method));
    }
}
