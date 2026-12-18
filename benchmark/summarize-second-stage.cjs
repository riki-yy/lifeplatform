const fs = require('node:fs');

const [clientPath, matrixPath, ...extra] = process.argv.slice(2);
const read = path => fs.readFileSync(path, 'utf8').trim().split(/\r?\n/).map(JSON.parse);
const median = numbers => {
    const sorted = numbers.filter(Number.isFinite).sort((a, b) => a - b);
    const mid = Math.floor(sorted.length / 2);
    return sorted.length ? sorted.length % 2 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2 : null;
};
const maximum = numbers => Math.max(...numbers.filter(Number.isFinite));
const minimum = numbers => Math.min(...numbers.filter(Number.isFinite));
const failures = row => row.clients.flatMap(client => Object.entries(client.failures))
    .reduce((sum, [reason, count]) => ({ ...sum, [reason]: (sum[reason] ?? 0) + count }), {});
const metric = (sample, command, field) => Number(
    sample.runtime.redis_commandstats['cmdstat_' + command]?.match(new RegExp('(?:^|,)' + field + '=(\\d+)'))?.[1] ?? 0);
const delta = (before, after, command, field) => metric(after, command, field) - metric(before, command, field);
const redisCpu = sample => Number(sample.runtime.redis_cpu.used_cpu_user_main_thread)
    + Number(sample.runtime.redis_cpu.used_cpu_sys_main_thread);

function enrich(records) {
    const starts = new Map(records.filter(row => row.type === 'start').map(row => [row.key, row.before]));
    return records.filter(row => row.type === 'round' && row.repeat > 0).map(row => {
        const before = starts.get(row.key);
        const after = row.after;
        const samples = records.filter(s => s.key === row.key && s.type === 'during').map(s => s.sample);
        const drain = records.filter(s => s.key === row.key && s.type === 'drain').map(s => s.sample);
        const containers = records.filter(s => s.key === row.key && s.type === 'container-sample');
        const active = [...samples, after];
        const all = [before, ...active, ...drain];
        const verified = records.filter(s => s.key === row.key && s.type.startsWith('verified-'));
        const stats = Object.fromEntries(['evalsha', 'eval', 'incr'].map(command => {
            const calls = delta(before, after, command, 'calls');
            return [command, { calls, failed: delta(before, after, command, 'failed_calls'),
                meanUsec: calls ? delta(before, after, command, 'usec') / calls : null }];
        }));
        const time = (after.at - before.at) / 1000;
        const bins = {};
        for (const client of row.clients) {
            for (const [slot, values] of Object.entries(client.seconds)) {
                const target = (bins[slot] ??= { accepted: 0, requests: 0 });
                target.accepted += values.accepted;
                target.requests += values.requests;
            }
        }
        const milestones = {};
        for (const [name, select] of Object.entries({
            claimed: sample => sample.outbox.claimed - before.outbox.claimed,
            attempts: sample => sample.outbox.attempts - before.outbox.attempts,
            ack: sample => sample.outbox.ack - before.outbox.ack,
            mysql: sample => sample.runtime.ordersInMysql
        })) {
            const sample = [...active, ...drain].find(s => select(s) >= row.accepted);
            if (sample) milestones[name] = (sample.at - row.startAt) / 1000;
        }
        return {
            ...row, before: undefined, after: undefined,
            failures: failures(row), bins, verified, milestones, containers, samplesDuring: samples.length,
            maxElu: maximum(row.clients.map(c => c.elu)), clientCores: row.clients.reduce((sum, c) => sum + c.cpuCores, 0),
            jvmCoresWindow: (after.runtime.jvmCpuNs - before.runtime.jvmCpuNs) / (time * 1e9),
            redisMainCoresWindow: (redisCpu(after) - redisCpu(before)) / time,
            redisCpuSeconds: redisCpu(after) - redisCpu(before),
            measurementBoundarySeconds: time,
            maxHostCpu: maximum(active.map(s => s.runtime.systemCpuFraction)),
            maxHeapMiB: maximum(active.map(s => s.runtime.heapBytes / 1024 ** 2)),
            minHostMiB: minimum(all.map(s => s.hostFree / 1024 ** 2)),
            busyThreads: maximum(active.map(s => s.runtime.tomcatPool?.currentThreadsBusy)),
            maxRedisClients: maximum(all.map(s => +s.runtime.redis_clients?.connected_clients)),
            maxRedisMiB: maximum(all.map(s => s.runtime.redis_memory.used_memory / 1024 ** 2)),
            gc: Object.fromEntries(Object.entries(after.runtime.gc).map(([k, v]) => [k, v - before.runtime.gc[k]])),
            redisSlowlogDelta: after.runtime.redisSlowlogLen - before.runtime.redisSlowlogLen,
            stats,
            outboxPeak: maximum(all.map(s => s.outbox.pending)),
            readyPeak: maximum(all.map(s => s.rabbit.queue.ready)),
            unackedPeak: maximum(all.map(s => s.rabbit.queue.unacked)),
            channelPeak: maximum(all.map(s => s.rabbit.connections.reduce((sum, c) => sum + c.channels, 0))),
            outboxAtHttpEnd: after.outbox.pending, mysqlAtHttpEnd: after.runtime.ordersInMysql,
            mysql: after.runtime.mysql
        };
    });
}

function aggregate(rounds, groupKey) {
    const groups = new Map();
    for (const row of rounds) {
        const key = groupKey(row);
        if (!groups.has(key)) groups.set(key, []);
        groups.get(key).push(row);
    }
    return [...groups].map(([key, rows]) => ({
        key, repeats: rows.length,
        requests: rows.reduce((s, row) => s + row.requests, 0),
        accepted: rows.reduce((s, row) => s + row.accepted, 0),
        qps: median(rows.map(row => row.qps)),
        acceptedQps: median(rows.map(row => row.acceptedQps)),
        range: [minimum(rows.map(row => row.acceptedQps)), maximum(rows.map(row => row.acceptedQps))],
        window: median(rows.map(row => row.seconds)),
        p50: median(rows.map(row => row.latency.p50)), p95: median(rows.map(row => row.latency.p95)),
        p99: median(rows.map(row => row.latency.p99)), max: maximum(rows.map(row => row.latency.max)),
        maxElu: median(rows.map(row => row.maxElu)), cpuClient: median(rows.map(row => row.clientCores)),
        cpuJvm: median(rows.map(row => row.jvmCoresWindow)), cpuHost: median(rows.map(row => row.maxHostCpu)),
        memMin: minimum(rows.map(row => row.minHostMiB)), tomcat: maximum(rows.map(row => row.busyThreads))
    }));
}

const client = enrich(read(clientPath));
const matrix = enrich(matrixPath.split(';').flatMap(read));
console.log(JSON.stringify({
    client: aggregate(client, row => row.processes),
    matrix: aggregate(matrix, row => row.group + ':' + row.concurrency),
    clientRounds: client, matrixRounds: matrix,
    extra: Object.fromEntries(extra.map(path => [path, enrich(read(path))]))
}, null, 2));
