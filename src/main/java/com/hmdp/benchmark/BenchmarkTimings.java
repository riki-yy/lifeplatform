package com.hmdp.benchmark;

import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import javax.servlet.FilterChain;
import javax.servlet.ServletException;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;
import java.util.regex.Pattern;

@Component
@Profile("seckill-bench")
public class BenchmarkTimings extends OncePerRequestFilter {
    static final String FILTER_START = BenchmarkTimings.class.getName() + ".start";
    private static final Pattern BENCH_PATH = Pattern.compile("/voucher-order/(seckill|bench/(stage/)?[ABCDGI])/[0-9]+");
    private volatile Map<String, Histogram> stages = newStages();
    private volatile boolean detailed;
    private boolean paused;

    private static Map<String, Histogram> newStages() {
        Map<String, Histogram> result = new LinkedHashMap<>();
        for (String stage : new String[]{"id", "lua", "publish", "http", "redisSimple",
                "uuid", "message", "json", "template", "bind", "service",
                "webBeforeHandler", "webHandler", "webResponseWrite"}) {
            result.put(stage, new Histogram());
        }
        return result;
    }

    public void reset() {
        stages = newStages();
    }

    public void record(String stage, long start) {
        stages.get(stage).record(System.nanoTime() - start);
    }

    public long detailStart() {
        return detailed ? System.nanoTime() : 0;
    }

    public void detail(String stage, long start) {
        if (start != 0) {
            record(stage, start);
        }
    }

    void setDetailed(boolean detailed) {
        this.detailed = detailed;
    }

    synchronized void pauseDispatch(boolean paused) {
        this.paused = paused;
    }

    public synchronized void dispatch(Runnable task) {
        if (!paused) {
            task.run();
        }
    }

    public Map<String, Object> snapshot() {
        Map<String, Object> result = new LinkedHashMap<>();
        stages.forEach((stage, histogram) -> result.put(stage, histogram.snapshot()));
        return result;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String path = request.getServletPath();
        if (!BENCH_PATH.matcher(path).matches()) {
            chain.doFilter(request, response);
            return;
        }
        long start = System.nanoTime();
        if (detailed) {
            request.setAttribute(FILTER_START, start);
        }
        try {
            chain.doFilter(request, response);
        } finally {
            record("http", start);
        }
    }

    static class Histogram {
        private static final int BUCKETS_PER_POWER = 16;
        private final LongAdder[] buckets = new LongAdder[64 * BUCKETS_PER_POWER];
        private final LongAdder totalNanos = new LongAdder();

        Histogram() {
            for (int i = 0; i < buckets.length; i++) {
                buckets[i] = new LongAdder();
            }
        }

        void record(long nanos) {
            long value = Math.max(16, nanos);
            int power = 63 - Long.numberOfLeadingZeros(value);
            int bucket = (int) (value >>> (power - 4)) - BUCKETS_PER_POWER;
            buckets[power * BUCKETS_PER_POWER + bucket].increment();
            totalNanos.add(nanos);
        }

        Map<String, Number> snapshot() {
            long[] counts = new long[buckets.length];
            long count = 0;
            for (int i = 0; i < counts.length; i++) {
                counts[i] = buckets[i].sum();
                count += counts[i];
            }
            Map<String, Number> result = new LinkedHashMap<>();
            result.put("count", count);
            if (count != 0) {
                result.put("meanMs", totalNanos.sum() / (count * 1e6));
                result.put("p50Ms", percentile(counts, count, 0.50));
                result.put("p95Ms", percentile(counts, count, 0.95));
                result.put("p99Ms", percentile(counts, count, 0.99));
            }
            return result;
        }

        private double percentile(long[] counts, long count, double fraction) {
            long rank = (long) Math.ceil(count * fraction);
            for (int i = 4 * BUCKETS_PER_POWER; i < counts.length; i++) {
                rank -= counts[i];
                if (rank <= 0) {
                    return Math.scalb((double) (i % BUCKETS_PER_POWER + BUCKETS_PER_POWER + 1),
                            i / BUCKETS_PER_POWER - 4) / 1e6;
                }
            }
            throw new IllegalStateException("Empty histogram");
        }
    }
}
