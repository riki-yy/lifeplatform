const http = require('node:http');
const fs = require('node:fs');
const os = require('node:os');
const { execFile } = require('node:child_process');
const { promisify } = require('node:util');
const { performance, monitorEventLoopDelay } = require('node:perf_hooks');

const exec = promisify(execFile);
const seconds = Number(process.env.BENCH_SECONDS ?? 30);
const repeats = Number(process.env.BENCH_REPEATS ?? 3);
const warmup = Number(process.env.BENCH_WARMUP ?? 10);
const concurrency = (process.env.BENCH_CONCURRENCY ?? '32,64,96,128,256').split(',').map(Number);
const groups = (process.env.BENCH_GROUPS ?? 'ABCDE').split('');
const output = process.env.BENCH_OUTPUT ?? 'target/seckill-bench.ndjson';
const dockerStats = process.env.BENCH_DOCKER_STATS === '1';
const rootCause = process.env.BENCH_ROOT_CAUSE === '1';
const app = 'http://127.0.0.1:18081/voucher-order';
const broker = 'http://127.0.0.1:15674/api';
const brokerAuth = 'Basic ' + Buffer.from('benchmark:benchmark').toString('base64');
const messageLimit = 140000;
const voucher = 9000000001;
const stock = 2000000;
const control = new http.Agent({ keepAlive: true });
let nextUser = 1;

function log(record) {
    fs.appendFileSync(output, JSON.stringify({ at: new Date().toISOString(), ...record }) + '\n');
}

function request(url, method, agent, headers = {}) {
    return new Promise((resolve, reject) => {
        const req = http.request(url, { method, agent, headers }, response => {
            response.setEncoding('utf8');
            let body = '';
            response.on('data', chunk => { body += chunk; });
            response.on('error', reject);
            response.on('end', () => resolve({ status: response.statusCode, body }));
        });
        req.on('error', reject);
        req.setTimeout(5000, () => req.destroy(new Error('request timeout')));
        req.end();
    });
}

async function controlRequest(url, method = 'GET', headers) {
    let response;
    try {
        response = await request(url, method, control, headers);
    } catch (error) {
        // Management servers can close an idle keep-alive socket between samples.
        if (method !== 'GET' || error.code !== 'ECONNRESET') {
            throw new Error(method + ' ' + url + ': ' + error.message, { cause: error });
        }
        try {
            response = await request(url, method, false, headers);
        } catch (retryError) {
            throw new Error(method + ' ' + url + ': ' + retryError.message, { cause: retryError });
        }
    }
    const { status, body } = response;
    if (status < 200 || status >= 300) throw new Error(url + ' returned HTTP ' + status + ' ' + body);
    return body ? JSON.parse(body) : null;
}

function management(path) {
    return controlRequest(broker + path, 'GET', { Authorization: brokerAuth });
}

async function reset(group, inventory = stock) {
    const deadline = Date.now() + 600000;
    let outbox = await controlRequest(app + '/bench/outbox');
    while (outbox.pending > 0 && Date.now() < deadline) {
        await new Promise(resolve => setTimeout(resolve, 250));
        outbox = await controlRequest(app + '/bench/outbox');
    }
    if (outbox.pending !== 0) throw new Error('Timed out draining the outbox before reset');
    const result = await controlRequest(app + '/bench/reset?consume=' + (group === 'E') + '&stock=' + inventory, 'POST');
    if (result?.success === false) throw new Error('Round reset failed: ' + result.errorMsg);
}

async function brokerSample() {
    const [queue, nodes, connections] = await Promise.all([
        management('/queues/hmdp_bench/seckill.queue'), management('/nodes'), management('/connections')
    ]);
    return {
        queue: {
            messages: queue.messages, ready: queue.messages_ready, unacked: queue.messages_unacknowledged,
            bytes: queue.message_bytes, consumers: queue.consumers, stats: queue.message_stats
        },
        nodes: nodes.map(node => ({
            memUsed: node.mem_used, memLimit: node.mem_limit, memAlarm: node.mem_alarm,
            diskFree: node.disk_free, diskLimit: node.disk_free_limit, diskAlarm: node.disk_free_alarm
        })),
        connections: connections.map(conn => ({
            state: conn.state, channels: conn.channels, channelMax: conn.channel_max
        }))
    };
}

async function watch(context) {
    const mq = await brokerSample();
    const system = await controlRequest(app + '/bench/resources');
    if (system.success === false) throw new Error('Resource sample failed: ' + system.errorMsg);
    const queue = system.rabbitQueuePassive;
    if (queue.QUEUE_CONSUMER_COUNT !== (context.group === 'E' ? 1 : 0)) {
        throw new Error('Unexpected benchmark consumer count: ' + queue.QUEUE_CONSUMER_COUNT);
    }
    if (queue.QUEUE_MESSAGE_COUNT >= messageLimit || mq.nodes.some(node =>
        node.memAlarm || node.diskAlarm || node.memUsed >= 0.85 * node.memLimit ||
        node.diskFree < Math.max(1073741824, 2 * node.diskLimit))) {
        log({ ...context, type: 'safety-stop', mq });
        throw new Error('RabbitMQ queue, memory or disk limit reached');
    }
    const containers = dockerStats ? (await exec('docker', [
        'stats', '--no-stream', '--format', '{{json .}}',
        'hmdp-seckill-bench-redis-1', 'hmdp-seckill-bench-mysql-1', 'hmdp-seckill-bench-rabbitmq-1'
    ], { timeout: 5000 })).stdout.trim().split(/\r?\n/).map(line => JSON.parse(line)) : undefined;
    log({ ...context, type: 'resources', phase: context.phase ?? (context.type === 'warmup' ? 'warmup' : 'during'),
        mq, system, outbox: await controlRequest(app + "/bench/outbox"), containers });
}

async function load(group, workers, duration, context, partition) {
    const agent = new http.Agent({ keepAlive: true, maxSockets: workers, maxFreeSockets: workers });
    const delay = monitorEventLoopDelay({ resolution: 10 });
    delay.enable();
    const latencies = [];
    const failures = {};
    const url = app + (group === 'E' ? '/seckill/' : '/bench/' + group + '/') + voucher;
    const limit = partition?.limit ?? ('DE'.includes(group) ? messageLimit : stock);
    let started = 0;
    let succeeded = 0;
    let monitorError;
    let pending;
    let probePending;
    const cpu = process.cpuUsage();
    const loop = performance.eventLoopUtilization();
    const start = performance.now();
    const deadline = start + duration * 1000;
    const timer = partition ? null : setInterval(() => {
        if (!pending && !monitorError) {
            pending = watch(context).catch(error => { monitorError = error; }).finally(() => { pending = null; });
        }
    }, 2500);
    const rabbitTimer = rootCause && 'DE'.includes(group) && context.type === 'round' ? setInterval(() => {
        if (!probePending && !monitorError) {
            probePending = rootSample(context, 'during').catch(error => { monitorError = error; })
                .finally(() => { probePending = null; });
        }
    }, 500) : null;
    try {
        await Promise.all(Array.from({ length: workers }, async () => {
            while (!monitorError && performance.now() < deadline && started < limit) {
                const sentAt = performance.now();
                started++;
                try {
                    const { status, body } = await request(url, 'POST', agent, {
                        'X-Benchmark-User': String(partition ? partition.firstUser + started - 1 : nextUser++),
                        'Content-Length': '0'
                    });
                    if (status !== 200) throw new Error('HTTP ' + status);
                    const result = JSON.parse(body);
                    if (result.success !== true) throw new Error(result.errorMsg ?? 'business failure');
                    succeeded++;
                } catch (error) {
                    failures[error.message] = (failures[error.message] ?? 0) + 1;
                } finally {
                    latencies.push(performance.now() - sentAt);
                }
            }
        }));
    } finally {
        clearInterval(timer);
        clearInterval(rabbitTimer);
        agent.destroy();
        delay.disable();
    }
    const elapsed = (performance.now() - start) / 1000;
    const usedCpu = process.cpuUsage(cpu);
    const eventLoop = performance.eventLoopUtilization(loop).utilization;
    if (pending) await pending;
    if (probePending) await probePending;
    const sum = latencies.reduce((total, latency) => total + latency, 0);
    latencies.sort((a, b) => a - b);
    const pct = p => latencies[Math.ceil(p * started) - 1];
    const result = {
        ...context, seconds: elapsed, requests: started, succeeded, failures,
        qps: started / elapsed, acceptedPerSecond: succeeded / elapsed, successRate: succeeded / started,
        meanMs: sum / started, p50Ms: pct(0.5), p95Ms: pct(0.95), p99Ms: pct(0.99),
        clientCpuCores: (usedCpu.user + usedCpu.system) / 1e6 / elapsed,
        eventLoopUtilization: eventLoop, eventLoopDelayP99Ms: delay.percentile(99) / 1e6,
        stopped: monitorError?.message ?? (started >= limit ? 'request cap' : undefined)
    };
    if (context.type === 'warmup' && (result.stopped || result.successRate < 0.99)) log(result);
    return result;
}

async function rootSample(context, phase) {
    const rabbit = 'DE'.includes(context.group);
    const diagnostic = await controlRequest(app + '/bench/root-' + (rabbit ? 'rabbit' : 'redis'));
    if (typeof diagnostic !== 'object' || !diagnostic || diagnostic.success === false) {
        throw new Error('Root cause probe unavailable');
    }
    log({ ...context, type: rabbit ? 'rabbit-probe' : 'redis-probe', phase, diagnostic });
}

async function probe() {
    await reset('E', 1);
    const url = app + '/seckill/' + voucher;
    const call = user => controlRequest(url, 'POST', { 'X-Benchmark-User': String(user), 'Content-Length': '0' });
    const first = await call(nextUser++);
    const soldOut = await call(nextUser++);
    for (let attempt = 0; attempt < 20; attempt++) {
        const state = await controlRequest(app + '/bench/resources');
        if (state.success === false) throw new Error('Resource probe failed: ' + state.errorMsg);
        if (state.ordersInMysql === 1 && first.success && soldOut.success === false &&
            soldOut.errorMsg === '库存不足') {
            log({ type: 'smoke', accepted: first.success, soldOut, ordersInMysql: state.ordersInMysql });
            await reset('E', 2);
            const user = nextUser++;
            const accepted = await call(user);
            const duplicate = await call(user);
            if (!accepted.success || duplicate.success || duplicate.errorMsg !== '不能重复下单') {
                throw new Error('Duplicate buyer check failed');
            }
            log({ type: 'smoke-duplicate', accepted: accepted.success, duplicate });
            return;
        }
        await new Promise(resolve => setTimeout(resolve, 500));
    }
    throw new Error('E smoke failed: acceptance, sold-out check or MySQL insertion');
}

async function main() {
    if (![seconds, warmup, repeats, ...concurrency].every(n => Number.isFinite(n) && n > 0) ||
        !Number.isInteger(repeats) || !concurrency.every(Number.isInteger) || !groups.every(g => 'ABCDEGI'.includes(g))) {
        throw new Error('Invalid benchmark settings');
    }
    fs.closeSync(fs.openSync(output, 'wx'));
    log({ type: 'settings', seconds, repeats, warmup, concurrency, groups, stock, messageLimit,
        dockerStats, rootCause, node: process.version, os: os.release(), cpus: os.cpus().length });
    try {
        await probe();
        // Exercise the complete path before the first measurement.
        await reset('E');
        const initialWarmup = await load('E', Math.min(32, concurrency[0]), warmup, { type: 'warmup', group: 'E' });
        if (initialWarmup.stopped || initialWarmup.successRate < 0.99) throw new Error('Initial warmup failed');
        for (const workers of concurrency) {
            for (let repeat = 1; repeat <= repeats; repeat++) {
                for (const group of groups) {
                    const context = { group, concurrency: workers, repeat };
                    await reset(group);
                    const warmed = await load(group, workers, Math.min(warmup, 3), { type: 'warmup', ...context });
                    if (warmed.stopped || warmed.successRate < 0.99) throw new Error('Round warmup failed');
                    await reset(group);
                    await watch({ type: 'resources', phase: 'before', ...context });
                    if (rootCause) await rootSample(context, 'before');
                    const result = await load(group, workers, seconds, { type: 'round', ...context });
                    result.timings = await controlRequest(app + '/bench/timings');
                    log(result);
                    console.log(group, workers, repeat, result.qps.toFixed(0), result.succeeded, result.stopped ?? '');
                    if (result.stopped) throw new Error(result.stopped);
                    await watch({ phase: 'after', ...context });
                    if (rootCause) await rootSample(context, 'after');
                }
            }
        }
        await probe();
    } finally {
        await reset('D', 0);
    }
}

if (require.main === module) {
    main().catch(error => {
        console.error(error);
        process.exitCode = 1;
    }).finally(() => control.destroy());
}

module.exports = { load, reset, watch, log, messageLimit, stock, control, request, controlRequest, brokerSample, management };
