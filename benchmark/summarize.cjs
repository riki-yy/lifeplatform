const fs = require('node:fs');

const input = process.argv[2];
if (!input) throw new Error('Usage: node benchmark/summarize.cjs <results.ndjson>');
const records = fs.readFileSync(input, 'utf8').trim().split(/\r?\n/).map(line => JSON.parse(line));
const rounds = records.filter(record => record.type === 'round' && record.requests && !record.stopped);
const settings = records.find(record => record.type === 'settings');
if (settings) {
    const expected = settings.repeats * settings.groups.length * settings.concurrency.length;
    const stopped = records.filter(record => record.type === 'round' && record.stopped).length;
    console.log('有效轮次 ' + rounds.length + '/' + expected + '，提前停止 ' + stopped + ' 轮。\n');
}
const byCase = new Map();
for (const round of rounds) {
    const key = round.concurrency + ' ' + round.group;
    if (!byCase.has(key)) byCase.set(key, []);
    byCase.get(key).push(round);
}

function median(values) {
    const sorted = [...values].sort((a, b) => a - b);
    const middle = Math.floor(sorted.length / 2);
    return sorted.length % 2 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2;
}

function metric(rows, field, precision = 2) {
    return median(rows.map(round => round[field])).toFixed(precision);
}

console.log('| 组 | 并发 | 轮数 | 请求数合计 | 失败数 | 总 QPS | 成功受理/s | 成功率 | 平均 ms | P95 ms | P99 ms | QPS 范围 |');
console.log('|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|');
for (const rows of byCase.values()) {
    const { group, concurrency } = rows[0];
    const qps = rows.map(round => round.qps);
    const count = rows.reduce((total, round) => total + round.requests, 0);
    const successes = rows.reduce((total, round) => total + round.succeeded, 0);
    const range = Math.min(...qps).toFixed(0) + '–' + Math.max(...qps).toFixed(0);
    const success = (100 * successes / count).toFixed(2) + '%';
    console.log('|', [group, concurrency, rows.length, count, count - successes, metric(rows, 'qps', 0),
        metric(rows, 'acceptedPerSecond', 0), success, metric(rows, 'meanMs'),
        metric(rows, 'p95Ms'), metric(rows, 'p99Ms'), range].join(' | '), '|');
}

console.log('\n| E 组并发 | 阶段 | 样本数合计 | 平均 ms | P50 ms | P95 ms | P99 ms |');
console.log('|---:|---|---:|---:|---:|---:|---:|');
for (const rows of byCase.values()) {
    if (rows[0].group !== 'E') continue;
    for (const [stage, first] of Object.entries(rows[0].timings)) {
        if (!first.count) continue;
        const stats = rows.map(round => round.timings[stage]);
        const count = stats.reduce((total, row) => total + row.count, 0);
        console.log('|', [rows[0].concurrency, stage, count, ...['meanMs', 'p50Ms', 'p95Ms', 'p99Ms']
            .map(field => metric(stats, field))].join(' | '), '|');
    }
}

function samples(round) {
    const sameRound = records.filter(row => row.type === 'resources' && row.group === round.group &&
        row.concurrency === round.concurrency && row.repeat === round.repeat);
    const before = sameRound.findIndex(row => row.phase === 'before');
    const after = sameRound.findIndex(row => row.phase === 'after');
    return before >= 0 && after > before ? sameRound.slice(before, after + 1) : [];
}

function peak(values, digits = 0) {
    const available = values.filter(Number.isFinite);
    return available.length ? Math.max(...available).toFixed(digits) : '—';
}

console.log('\n| 组 | 并发 | 客户端 CPU 核数中位 | 事件循环利用率中位 | Tomcat 忙线程峰值 | 队列就绪峰值 | MySQL 订单数峰值 | Redis 慢查询条数峰值 |');
console.log('|---|---:|---:|---:|---:|---:|---:|---:|');
for (const rows of byCase.values()) {
    const points = rows.flatMap(samples);
    console.log('|', [rows[0].group, rows[0].concurrency, metric(rows, 'clientCpuCores'),
        metric(rows, 'eventLoopUtilization'),
        peak(points.flatMap(row => Object.values(row.system.tomcatBusyThreads))),
        peak(points.map(row => row.system.rabbitQueuePassive?.QUEUE_MESSAGE_COUNT)),
        peak(points.map(row => row.system.ordersInMysql)),
        peak(points.map(row => row.system.redisSlowlogLen))].join(' | '), '|');
}
