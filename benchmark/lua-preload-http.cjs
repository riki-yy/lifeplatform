const assert = require('node:assert/strict');
const fs = require('node:fs');
const http = require('node:http');
const { execFile, spawn } = require('node:child_process');
const { once } = require('node:events');
const { promisify } = require('node:util');
const { setTimeout: pause } = require('node:timers/promises');
const { performance, monitorEventLoopDelay } = require('node:perf_hooks');
const { request, controlRequest, brokerSample, reset, control } = require('./run.cjs');

const exec = promisify(execFile);
const compose = ['compose', '-p', 'hmdp-reliable-it', '-f', 'benchmark/compose.yaml'];
const app = 'http://127.0.0.1:18081/voucher-order';
const voucher = '9000000001';
const groups = [32, 64, 96, 128, 256];
const count = 512;
const initialStock = count * 2;
const [output, ...javaArgs] = process.argv.slice(2);
let user = 80000000;

function log(row) {
    fs.appendFileSync(output + '.ndjson', JSON.stringify({ at: new Date().toISOString(), ...row }) + '\n');
}

async function readContainer(...args) {
    return (await exec('docker', [...compose, 'exec', '-T', ...args], { timeout: 12000 })).stdout.trim();
}

async function snapshot() {
    const outbox = await controlRequest(app + '/bench/outbox');
    const runtime = await controlRequest(app + '/bench/resources');
    assert.notEqual(runtime.success, false);
    assert.ok(outbox.pending <= count, 'Outbox exceeded burst budget');
    return { outbox, runtime };
}

async function verify(accepted, samples) {
    const state = samples.at(-1);
    const expectedStock = initialStock - accepted;
    const redis = await readContainer('redis', 'redis-cli', '--raw', 'EVAL',
        "return {redis.call('GET',KEYS[1]),redis.call('SCARD',KEYS[2]),redis.call('ZCARD',KEYS[3])}", '3',
        'seckill:stock:' + voucher, 'seckill:order:' + voucher, 'seckill:pending:messages');
    const mysql = await readContainer('-e', 'MYSQL_PWD=benchmark', 'mysql', 'mysql', '-uroot',
        '--batch', '--skip-column-names', 'hmdp_bench', '-e',
        `SELECT stock, (SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=${voucher}),
          (SELECT COUNT(*)-COUNT(DISTINCT user_id) FROM tb_voucher_order WHERE voucher_id=${voucher})
          FROM tb_seckill_voucher WHERE voucher_id=${voucher}`);
    const queueCounts = await readContainer('rabbitmq', 'rabbitmqctl', 'list_queues', '--no-table-headers',
        '-p', 'hmdp_bench', 'name', 'messages_ready', 'messages_unacknowledged');
    const queues = Object.fromEntries(queueCounts.split(/\r?\n/).map(line => line.split(/\s+/))
        .filter(data => data.length === 3 && data[0].startsWith('seckill.'))
        .map(([queue, ready, unacked]) => [queue, [Number(ready), Number(unacked)]]));
    const verification = { redis: redis.split(/\s+/).map(Number), mysql: mysql.split(/\s+/).map(Number),
        passiveReady: state.runtime.rabbitQueuePassive.QUEUE_MESSAGE_COUNT, queues,
        confirms: state.outbox.ack - samples[0].outbox.ack };
    assert.deepEqual(verification.redis, [expectedStock, accepted, 0]);
    assert.deepEqual(verification.mysql, [expectedStock, accepted, 0]);
    assert.equal(verification.passiveReady, 0);
    assert.deepEqual(queues['seckill.queue'], [0, 0]);
    assert.deepEqual(queues['seckill.dlx.queue'], [0, 0]);
    assert.equal(verification.confirms, accepted);
    return verification;
}

async function burst(concurrency, repeat) {
    await reset('E', initialStock);
    let before = await snapshot();
    for (let attempts = 0; before.runtime.freePhysicalBytes < 128 * 1024 ** 2 && attempts < 20; attempts++) {
        await pause(1000);
        before = await snapshot();
    }
    assert.ok(before.runtime.freePhysicalBytes >= 128 * 1024 ** 2, 'Host memory below experiment bound before burst');
    const broker = await brokerSample();
    assert.ok(broker.nodes.every(node => !node.memAlarm && !node.diskAlarm &&
        node.memUsed < .85 * node.memLimit && node.diskFree >= Math.max(1024 ** 3, 2 * node.diskLimit)));
    const samples = [{ elapsed: 0, ...before }];
    const agent = new http.Agent({ keepAlive: true, maxSockets: concurrency });
    const latencies = [];
    const failures = {};
    let next = 0;
    let accepted = 0;
    const cpu = process.cpuUsage();
    const loop = performance.eventLoopUtilization();
    const delay = monitorEventLoopDelay({ resolution: 10 });
    delay.enable();
    const start = performance.now();
    log({ type: 'start', concurrency, repeat });
    try {
        await Promise.all(Array.from({ length: concurrency }, async () => {
            while (next++ < count) {
                const sent = performance.now();
                try {
                    const response = await request(app + '/seckill/' + voucher, 'POST', agent,
                        { 'X-Benchmark-User': String(user++), 'Content-Length': '0' });
                    assert.equal(response.status, 200);
                    const result = JSON.parse(response.body);
                    if (result.success) accepted++;
                    else throw new Error(result.errorMsg ?? 'unknown response');
                } catch (error) {
                    failures[error.message] = (failures[error.message] ?? 0) + 1;
                } finally {
                    latencies.push(performance.now() - sent);
                }
            }
        }));
    } finally {
        agent.destroy();
        delay.disable();
    }
    const httpSeconds = (performance.now() - start) / 1000;
    const usedCpu = process.cpuUsage(cpu);
    const client = { cores: (usedCpu.user + usedCpu.system) / 1e6 / httpSeconds,
        utilization: performance.eventLoopUtilization(loop).utilization, eventLoopP99Ms: delay.percentile(99) / 1e6 };
    assert.equal(latencies.length, count);
    const timings = await controlRequest(app + '/bench/timings');
    const expire = Date.now() + 45000;
    let finished = false;
    do {
        const state = await snapshot();
        const elapsed = (performance.now() - start) / 1000;
        samples.push({ elapsed, ...state });
        finished = state.outbox.pending === 0 && state.runtime.ordersInMysql === accepted &&
            state.runtime.rabbitQueuePassive.QUEUE_MESSAGE_COUNT === 0;
        if (!finished) await pause(225);
    } while (!finished && Date.now() < expire);
    latencies.sort((a, b) => a - b);
    const percentile = p => latencies[Math.ceil(p * count) - 1];
    log({ type: 'round', group: 'E', concurrency, repeat, requests: count, succeeded: accepted, failures,
        successRate: accepted / count, qps: count / httpSeconds, acceptedPerSecond: accepted / httpSeconds,
        seconds: httpSeconds, p50Ms: percentile(.50), p95Ms: percentile(.95), p99Ms: percentile(.99),
        timings, client, finished, samples });
    assert.ok(finished, 'Timed out draining the accepted orders');
    const verification = await verify(accepted, samples);
    log({ type: 'verified', concurrency, repeat, ...verification });
    assert.equal(accepted, count, JSON.stringify(failures));
    console.log(output, concurrency, repeat, Math.round(accepted / httpSeconds),
        'drain', samples.at(-1).elapsed.toFixed(2));
}

async function main() {
    assert.ok(output && javaArgs.length);
    fs.closeSync(fs.openSync(output + '.ndjson', 'wx'));
    const file = fs.openSync(output + '.log', 'wx');
    const child = spawn('java', ['-Xms96m', '-Xmx256m', '-XX:ActiveProcessorCount=4',
        '-Djava.io.tmpdir=target', '-XX:FlightRecorderOptions=repository=target,stackdepth=48',
        '-XX:StartFlightRecording=settings=profile,maxsize=64m,jdk.JavaMonitorEnter#threshold=1ms',
        ...javaArgs, '--spring.profiles.active=seckill-bench'],
    { stdio: ['ignore', file, file], windowsHide: true });
    fs.closeSync(file);
    const closed = once(child, 'exit');
    try {
        let ready = false;
        for (let i = 0; i < 60 && child.exitCode === null; i++) {
            try { ready = (await controlRequest(app + '/bench/outbox')).pending === 0; } catch {}
            if (ready) break;
            await pause(500);
        }
        assert.ok(ready, 'Isolated application did not become ready');
        log({ type: 'settings', count, initialStock, groups, repeats: 3, javaArgs });
        for (let i = 0; i < 3; i++) await burst(64, -i - 1);
        for (const concurrency of groups) await burst(concurrency, 0);
        for (let repeat = 1; repeat <= 3; repeat++) {
            for (const concurrency of groups) await burst(concurrency, repeat);
        }
        await reset('E', 0);
    } finally {
        if (child.exitCode === null && child.signalCode === null) {
            try {
                await exec('jcmd', [String(child.pid), 'JFR.dump', 'filename=' + output + '.jfr'], { timeout: 15000 });
            } finally {
                child.kill();
                await closed;
            }
        }
    }
}
main().catch(error => { console.error(error); process.exitCode = 1; }).finally(() => control.destroy());
