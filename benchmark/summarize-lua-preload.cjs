const fs = require('node:fs');

function read(path) {
    return fs.readFileSync(path, 'utf8').trim().split(/\r?\n/).filter(line => line.startsWith('{')).map(JSON.parse);
}

function median(values) {
    return values.sort((a, b) => a - b)[Math.floor(values.length / 2)];
}

function delta(first, last, name) {
    return last.outbox[name] - first.outbox[name];
}

function tps(row, name) {
    const first = row.samples[0];
    const last = row.samples.at(-1);
    const count = name === 'mysql' ? sample => sample.runtime.ordersInMysql - first.runtime.ordersInMysql :
        sample => delta(first, sample, name);
    const completed = row.samples.slice(1).find(sample => count(sample) === count(last));
    return count(last) / completed.elapsed;
}

function summary(path) {
    const rows = read(path).filter(row => row.type === 'round' && row.repeat > 0);
    const values = new Map();
    for (const concurrency of [32, 64, 96, 128, 256]) {
        const group = rows.filter(row => row.concurrency === concurrency);
        if (group.length === 3) values.set(concurrency, group);
    }
    return values;
}

const [beforePath, afterPath] = process.argv.slice(2);
const before = summary(beforePath);
const after = summary(afterPath);
const metric = (rows, read, digits = 0) => median(rows.map(read)).toFixed(digits);
console.log('| 并发 | 总 QPS A / B | 受理 QPS A / B | 变化 | HTTP P50 A / B | HTTP P95 A / B | HTTP P99 A / B | Lua P95 A / B | 失败 A / B |');
console.log('|---:|---:|---:|---:|---:|---:|---:|---:|---:|');
for (const [n, a] of before) {
    const b = after.get(n);
    if (!b) continue;
    const pair = (read, digits) => metric(a, read, digits) + ' / ' + metric(b, read, digits);
    const failures = r => r.reduce((total, row) => total + row.requests - row.succeeded, 0);
    const change = (median(b.map(r => r.acceptedPerSecond)) / median(a.map(r => r.acceptedPerSecond)) - 1) * 100;
    console.log('| ' + [n, pair(r => r.qps, 0), pair(r => r.acceptedPerSecond, 0), change.toFixed(1) + '%',
        pair(r => r.p50Ms, 2), pair(r => r.p95Ms, 2), pair(r => r.p99Ms, 2), pair(r => r.timings.lua.p95Ms, 2),
        failures(a) + ' / ' + failures(b)].join(' | ') + ' |');
}
console.log('\n| 并发 | 认领 TPS A / B | 投递 TPS A / B | Confirm ACK TPS A / B | 落库 TPS A / B | ZSet 峰值 A / B | Rabbit 就绪峰值 A / B |');
console.log('|---:|---:|---:|---:|---:|---:|---:|');
for (const [n, a] of before) {
    const b = after.get(n);
    if (!b) continue;
    const rate = name => metric(a, r => tps(r, name), 1) + ' / ' + metric(b, r => tps(r, name), 1);
    const peak = get => Math.max(...a.flatMap(r => r.samples.map(get))) + ' / ' +
        Math.max(...b.flatMap(r => r.samples.map(get)));
    console.log('| ' + [n, rate('claimed'), rate('attempts'), rate('ack'), rate('mysql'),
        peak(s => s.outbox.pending), peak(s => s.runtime.rabbitQueuePassive.QUEUE_MESSAGE_COUNT)].join(' | ') + ' |');
}
