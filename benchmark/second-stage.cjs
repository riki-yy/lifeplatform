const assert = require('node:assert/strict');
const fs = require('node:fs');
const http = require('node:http');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');
const { fork, spawn, execFile } = require('node:child_process');
const { once } = require('node:events');
const { promisify } = require('node:util');
const { setTimeout: pause } = require('node:timers/promises');
const { performance } = require('node:perf_hooks');
const { request, controlRequest, brokerSample, management, control } = require('./run.cjs');

const exec = promisify(execFile);
const base = 'http://127.0.0.1:18081/voucher-order';
const voucher = '9000000001';
const mib = 1024 ** 2;
const memoryFloor = Number(process.env.SECOND_MEMORY_MIB ?? 160) * mib;
const [output, mode = 'matrix', jar = 'target/hm-dianping-0.0.1-SNAPSHOT.jar'] = process.argv.slice(2);
const stages = process.env.SECOND_GROUPS ?? 'ABCDEF';
const levels = (process.env.SECOND_LEVELS ?? '32,64,96,128,256,512').split(',').map(Number);
const budgets = Number(process.env.SECOND_REQUESTS ?? 3072);
const repetitions = Number(process.env.SECOND_REPEATS ?? 3);
const workers = Number(process.env.SECOND_PROCESSES ?? 4);
let firstUser = 1000000 + Math.floor(Math.random() * 100000000);

function log(row) {
    fs.appendFileSync(output + '.ndjson', JSON.stringify({ at: new Date().toISOString(), ...row }) + '\n');
}

function get(path) {
    return controlRequest(base + '/bench/' + path);
}

function post(path, params = {}) {
    return controlRequest(base + '/bench/' + path + '?' + new URLSearchParams(params), 'POST');
}

function summary(values) {
    if (!values.length) return {};
    values.sort((a, b) => a - b);
    const p = f => values[Math.ceil(values.length * f) - 1];
    return { p50: p(.5), p95: p(.95), p99: p(.99), max: values.at(-1) };
}

async function runClient({ group, connections, first, count, startAt, duration, rate, offset, slots }) {
    const appPath = 'EF'.includes(group) ? '/seckill/' : '/bench/stage/' + group + '/';
    const shared = warmed.length ? null : new http.Agent({ keepAlive: true, maxSockets: connections });
    const agents = warmed.length ? warmed : Array(connections).fill(shared);
    warmed = [];
    const latencies = [];
    const seconds = {};
    const failures = {};
    let accepted = 0;
    let httpOk = 0;
    let started = 0;
    let failureCount = 0;
    let lastCompletion = 0;
    await pause(Math.max(0, startAt - Date.now()));
    const cpu = process.cpuUsage();
    const loop = performance.eventLoopUtilization();
    const before = performance.now();
    try {
        await Promise.all(agents.map(async agent => {
            while (!stopped && failureCount < 8 && started < count && (!duration || Date.now() < startAt + duration)) {
                const index = started++;
                if (rate) await pause(Math.max(0, startAt + (index * slots + offset) * 1000 / rate - Date.now()));
                if (stopped) break;
                const sent = performance.now();
                let success = false;
                try {
                    const res = await request(base + appPath + voucher, 'POST', agent,
                        { 'X-Benchmark-User': String(first + index), 'Content-Length': '0' });
                    if (res.status !== 200) throw new Error('HTTP ' + res.status);
                    httpOk++;
                    const body = JSON.parse(res.body);
                    if (!body.success) throw new Error(body.errorMsg ?? 'business failure');
                    accepted++;
                    success = true;
                } catch (error) {
                    failureCount++;
                    const reason = error.code ?? error.message;
                    failures[reason] = (failures[reason] ?? 0) + 1;
                } finally {
                    const now = performance.now();
                    lastCompletion = Date.now();
                    latencies.push(now - sent);
                    const slot = Math.max(0, Math.floor((lastCompletion - startAt) / 1000));
                    const bin = (seconds[slot] ??= { requests: 0, accepted: 0 });
                    bin.requests++;
                    if (success) bin.accepted++;
                }
            }
        }));
    } finally {
        new Set(agents).forEach(agent => agent.destroy());
    }
    const elapsed = (performance.now() - before) / 1000;
    const used = process.cpuUsage(cpu);
    return { first, connections, requests: latencies.length, httpOk, accepted, failures, lastCompletion,
        latencies, seconds, elapsed, cpuCores: (used.user + used.system) / 1e6 / elapsed,
        elu: performance.eventLoopUtilization(loop).utilization };
}

let stopped = false;
let warmed = [];

async function warmSockets({ connections, first }) {
    assert.equal(warmed.length, 0);
    try {
        for (let index = 0; index < connections; index += 4) {
            await Promise.all(Array.from({ length: Math.min(connections - index, 4) }, async (_, i) => {
                const agent = new http.Agent({ keepAlive: true, maxSockets: 1 });
                warmed.push(agent);
                const headers = { 'X-Benchmark-User': String(first + index + i), 'Content-Length': '0' };
                const url = base + '/bench/stage/A/' + voucher;
                let res;
                for (let attempt = 0; ; attempt++) {
                    try {
                        res = await request(url, 'POST', agent, headers);
                        break;
                    } catch (error) {
                        if (attempt === 3 || !['EADDRINUSE', 'ECONNREFUSED', 'ECONNRESET'].includes(error.code)) {
                            throw error;
                        }
                        await pause(30 + attempt * 50 + i * 10);
                    }
                }
                assert.equal(res.status, 200);
                assert.equal(JSON.parse(res.body).success, true);
            }));
            await pause(12);
        }
        return { warmed: warmed.length };
    } catch (error) {
        warmed.forEach(agent => agent.destroy());
        warmed = [];
        throw error;
    }
}

if (process.send) {
    process.on('message', data => {
        if (data.abort) {
            stopped = true;
            return;
        }
        stopped = false;
        const result = data.warm ? warmSockets(data) : runClient(data);
        result.then(value => process.send(value), error => process.send({ error: error.message }));
    });
    process.send({ ready: true });
} else {
    main().catch(error => { console.error(error); process.exitCode = 1; }).finally(() => control.destroy());
}

function answer(child, timeout = 60000) {
    return new Promise((resolve, reject) => {
        const timer = setTimeout(() => finish(new Error('Worker timed out')), timeout);
        const exit = () => finish(new Error('Worker exited'));
        const reply = value => finish(value.error ? new Error(value.error) : null, value);
        function finish(error, value) {
            clearTimeout(timer);
            child.off('exit', exit);
            child.off('error', finish);
            child.off('message', reply);
            if (error) reject(error);
            else resolve(value);
        }
        child.once('exit', exit);
        child.once('error', finish);
        child.once('message', reply);
    });
}

async function resource() {
    const [runtime, outbox, rabbit] = await Promise.all([get('resources'), get('outbox'), brokerSample()]);
    assert.equal(runtime.success, undefined);
    return { at: Date.now(), runtime, outbox, rabbit, hostFree: os.freemem() };
}

async function containerStats() {
    const project = 'hmdp-reliable-it';
    const names = ['redis', 'rabbitmq', 'mysql'].map(service => project + '-' + service + '-1');
    const { stdout } = await exec('docker', ['stats', '--no-stream', '--format', '{{json .}}', ...names],
        { timeout: 7000, windowsHide: true });
    return stdout.trim().split(/\r?\n/).map(JSON.parse);
}

function checkAppPort() {
    return new Promise((resolve, reject) => {
        const socket = net.createConnection({ host: '127.0.0.1', port: 18081 });
        socket.setTimeout(1000, () => socket.destroy(new Error('Benchmark app port probe timed out')));
        socket.once('error', error => error.code === 'ECONNREFUSED' ? resolve() : reject(error));
        socket.once('connect', () => {
            socket.destroy();
            reject(new Error('Benchmark app port 18081 is already occupied'));
        });
    });
}

function protect(sample, maxPending) {
    assert.ok(sample.hostFree >= memoryFloor, 'Host available memory below safety floor: ' + sample.hostFree);
    assert.ok(sample.outbox.pending < Math.min(30000, maxPending * .65), 'ZSet safety budget exceeded');
    assert.ok(sample.rabbit.queue.messages < 25000, 'RabbitMQ safety budget exceeded');
    assert.ok(sample.rabbit.nodes.length && sample.rabbit.nodes.every(n =>
        !n.memAlarm && !n.diskAlarm && n.memUsed < .85 * n.memLimit &&
        n.diskFree > Math.max(mib * 1024, n.diskLimit * 2)), 'RabbitMQ resource threshold');
}

async function settle(before, accepted, stock, maxPending, row) {
    const start = Date.now();
    let current;
    do {
        current = await resource();
        protect(current, maxPending);
        log({ type: 'drain', key: row.key, sample: current });
        if (current.outbox.pending === 0 && current.outbox.inFlight === 0 &&
                current.runtime.ordersInMysql === accepted && current.rabbit.queue.ready === 0 &&
                current.rabbit.queue.unacked === 0) break;
        assert.ok(Date.now() - start < Math.max(60000, accepted * 28), 'Drain timeout');
        await pause(accepted > 4096 ? 2000 : 1000);
    } while (true);
    const final = await get('stage-final');
    const dead = await management('/queues/hmdp_bench/seckill.dlx.queue');
    const delta = Object.fromEntries(['claimed','attempts','ack','nack','returned','sendErrors','timeouts',
        'removed','cleanupErrors','invalid'].map(k => [k, current.outbox[k] - before.outbox[k]]));
    log({ type: 'verified-orders', key: row.key, final, delta, dead: dead.messages,
        unacked: current.rabbit.queue.unacked, elapsed: (current.at - row.startAt) / 1000 });
    assert.equal(+final.redisStock, stock - accepted);
    assert.equal(final.buyers, accepted);
    assert.deepEqual(final.mysql, { stock: stock - accepted, orders: accepted, uniqueUsers: accepted });
    assert.equal(final.main.QUEUE_MESSAGE_COUNT, 0);
    assert.equal(final.dead.QUEUE_MESSAGE_COUNT, 0);
    assert.equal(dead.messages, 0);
    assert.equal(delta.ack, accepted);
    assert.equal(delta.removed, accepted);
}

async function round(clients, { group, concurrency, repeat, processes = workers, count = budgets,
    duration = 0, rate = 0, detailed = false }) {
    const first = firstUser;
    firstUser += count + concurrency;
    const stock = count * 2;
    const key = [group, concurrency, repeat, processes, count, duration, rate, detailed].join(':');
    const startedRow = { key, group, concurrency, repeat, processes, count, duration, rate, detailed };
    const { maxPending } = await post('stage-config', { group, stock, first,
        count: group === 'A' ? Math.min(count, 30000) : count, detailed });
    const share = i => Math.floor((i + 1) * concurrency / processes) - Math.floor(i * concurrency / processes);
    if (mode !== 'client') {
        await Promise.all(clients.slice(0, processes).map((child, i) => {
            const ready = answer(child);
            child.send({ warm: true, connections: share(i), first: first + count + Math.floor(i * concurrency / processes) });
            return ready;
        }));
        await post('stage-measure');
    }
    const before = await resource();
    protect(before, maxPending);
    if (mode === 'lettuce') await get('root-redis');
    const startAt = Date.now() + 350;
    log({ type: 'start', ...startedRow, first, startAt, stock, maxPending, before });
    let loading = true;
    let safety;
    const sampler = (async () => {
        while (loading) {
            await pause(500);
            if (!loading) break;
            try {
                const sample = await resource();
                log({ type: 'during', key, sample });
                protect(sample, maxPending);
            } catch (error) {
                safety = error.message;
                clients.slice(0, processes).forEach(child => child.send({ abort: true }));
                break;
            }
        }
    })();
    const componentSampler = process.env.SECOND_DOCKER_STATS !== '0' && mode === 'sustained'
        ? (async () => {
            while (loading) {
                try {
                    log({ type: 'container-sample', key, stats: await containerStats() });
                } catch (error) {
                    log({ type: 'container-sample-unavailable', key, error: error.message });
                    break;
                }
                if (loading) await pause(2000);
            }
        })() : Promise.resolve();
    let details;
    let after;
    try {
        details = await Promise.all(clients.slice(0, processes).map((child, i) => {
            const begin = Math.floor(i * count / processes);
            const amount = Math.floor((i + 1) * count / processes) - begin;
            const connections = share(i);
            const reply = answer(child);
            child.send({ group, connections, first: first + begin, count: amount, startAt,
                duration, rate, offset: i, slots: processes });
            return reply;
        }));
        loading = false;
        after = await resource();
    } finally {
        loading = false;
        await Promise.all([sampler, componentSampler]);
    }
    const end = Math.max(...details.map(detail => detail.lastCompletion));
    const seconds = (end - startAt) / 1000;
    const sum = field => details.reduce((total, detail) => total + detail[field], 0);
    const requests = sum('requests');
    const accepted = sum('accepted');
    const row = { type: 'round', ...startedRow, startAt, end, seconds, requests, accepted, httpOk: sum('httpOk'),
        qps: requests / seconds, acceptedQps: accepted / seconds, latency: summary(details.flatMap(d => d.latencies)),
        clients: details.map(({ latencies, ...data }) => data), safety,
        after, timings: await get('timings') };
    log(row);
    if (mode === 'lettuce') log({ type: 'lettuce', key, value: await get('root-redis') });
    console.log(key, Math.round(row.acceptedQps), row.latency.p95?.toFixed(2), accepted + '/' + requests);
    if ('BCDE'.includes(group) && !safety && accepted === count) {
        const staged = await post('stage-verify', { group, first, count, stock });
        log({ type: 'verified-staged', key, staged });
    }
    if ('EF'.includes(group)) {
        if (group === 'E') await post('stage-resume');
        await settle(before, accepted, stock, maxPending, row);
    }
    assert.equal(safety, undefined);
    if (mode === 'client') {
        assert.ok(accepted / requests >= .99, 'Calibration error rate exceeded 1%');
    } else {
        assert.equal(accepted, requests);
    }
    if (!duration && !rate) assert.equal(requests, count);
}

async function main() {
    assert.ok(output && ['client', 'matrix', 'sustained', 'profile', 'lettuce', 'capacity', 'pilot'].includes(mode));
    assert.ok(workers >= 1 && workers <= 8 && levels.every(c => c >= workers && c <= 1024));
    assert.ok(budgets > 0 && budgets <= 30000 && repetitions >= 1);
    await checkAppPort();
    fs.closeSync(fs.openSync(output + '.ndjson', 'wx'));
    const file = fs.openSync(output + '.log', 'wx');
    const jfr = mode === 'profile' || process.env.SECOND_JFR === '1';
    const javaArgs = ['-Xms96m', '-Xmx256m', '-XX:ActiveProcessorCount=4', '-Djava.io.tmpdir=target'];
    if (jfr) javaArgs.push('-XX:FlightRecorderOptions=repository=target,stackdepth=64',
        '-XX:StartFlightRecording=settings=profile,maxsize=96m,jdk.JavaMonitorEnter#threshold=1ms,jdk.ThreadPark#threshold=1ms');
    let launch = ['-jar', jar];
    if (mode === 'lettuce') {
        const libraryPath = process.env.SECOND_LETTUCE_LIB;
        const libraries = libraryPath && ['HdrHistogram-2.1.12.jar', 'LatencyUtils-2.0.3.jar']
            .map(file => path.resolve(libraryPath, file));
        assert.ok(libraries?.every(file => fs.existsSync(file)),
            'Point SECOND_LETTUCE_LIB to a directory containing both Lettuce metrics JARs');
        launch = ['-Dloader.path=' + libraries.join(','), '-cp', jar, 'org.springframework.boot.loader.PropertiesLauncher'];
    }
    const child = spawn('java', [...javaArgs, ...launch, '--spring.profiles.active=seckill-bench',
        ...(['profile', 'lettuce'].includes(mode) ? ['--benchmark.root-cause=true',
            '--benchmark.stage-web-timings=true'] : [])],
    { windowsHide: true, stdio: ['ignore', file, file] });
    const closed = once(child, 'exit');
    fs.closeSync(file);
    const clients = [];
    try {
        let ready = false;
        for (let i = 0; i < 90 && child.exitCode === null; i++) {
            try { ready = (await get('outbox')).pending === 0; } catch {}
            if (ready) break;
            await pause(500);
        }
        assert.ok(ready, 'Isolated app not ready, or pre-existing outbox backlog');
        log({ type: 'settings', mode, levels, stages, workers, budgets, repetitions, javaArgs,
            node: process.version, os: os.release(), cpus: os.cpus().length, model: os.cpus()[0].model,
            memory: os.totalmem(), memoryFloor });
        const processOptions = mode === 'client' ? (process.env.SECOND_CLIENT_COUNTS ?? '1,2,4').split(',').map(Number) : [workers];
        for (let i = 0; i < Math.max(...processOptions); i++) clients.push(fork(__filename, [], { windowsHide: true }));
        await Promise.all(clients.map(child => answer(child)));
        const run = options => round(clients, options);
        if (mode === 'client') {
            for (const processes of processOptions) {
                await run({ group: 'A', concurrency: 96, repeat: 0, processes, count: 100000, duration: 1400 });
            }
            for (let repeat = 1; repeat <= repetitions; repeat++) {
                const order = repeat % 2 ? processOptions : [...processOptions].reverse();
                for (const processes of order) {
                    await run({ group: 'A', concurrency: 96, repeat, processes, count: 100000, duration: 2400 });
                }
            }
        } else if (mode === 'pilot') {
            for (const group of stages) await run({ group, concurrency: levels[0], repeat: 0, count: budgets });
        } else if (mode === 'matrix') {
            await run({ group: 'F', concurrency: 64, repeat: 0, count: 1024 });
            await run({ group: 'D', concurrency: 96, repeat: 0, count: 8192 });
            for (const concurrency of levels) {
                for (let repeat = 1; repeat <= repetitions; repeat++) {
                    for (const group of (repeat % 2 ? stages : [...stages].reverse())) {
                        await run({ group, concurrency, repeat });
                    }
                }
            }
        } else if (mode === 'sustained') {
            await run({ group: 'F', concurrency: 96, repeat: 0, count: 1024 });
            await run({ group: 'F', concurrency: 96, repeat: 1, count: 600, rate: 30 });
            await run({ group: 'F', concurrency: 96, repeat: 2, count: 1200, rate: 80 });
            await run({ group: 'F', concurrency: 96, repeat: 3, count: 6000, rate: 400 });
        } else if (mode === 'capacity') {
            await run({ group: 'F', concurrency: 96, repeat: 0, count: 2048 });
            const concurrency = Number(process.env.SECOND_CAPACITY_CONCURRENCY ?? 128);
            assert.ok(Number.isInteger(concurrency) && concurrency >= 8 && concurrency <= 1024);
            for (const processes of [4, 8]) {
                await run({ group: 'F', concurrency, repeat: 1, processes, count: budgets });
            }
        } else if (mode === 'lettuce') {
            await run({ group: 'D', concurrency: 96, repeat: 0, count: 4096, detailed: true });
            for (const group of 'BCD') await run({ group, concurrency: 96, repeat: 1, count: 12288, detailed: true });
        } else {
            await run({ group: 'F', concurrency: 96, repeat: 0, count: 1024, detailed: true });
            for (const detailed of [false, true]) {
                await run({ group: 'D', concurrency: 96, repeat: 1, count: 8192, detailed });
                await run({ group: 'F', concurrency: 96, repeat: 1, count: 2048, detailed });
                log({ type: 'lettuce', detailed, value: await get('root-redis') });
                log({ type: 'channel', detailed, value: await get('root-rabbit') });
            }
        }
        await post('reset', { consume: false, stock: 0 });
    } finally {
        clients.forEach(worker => worker.kill());
        if (child.exitCode === null && child.signalCode === null) {
            try {
                if (jfr) await exec('jcmd', [String(child.pid), 'JFR.dump', 'filename=' + output + '.jfr'],
                    { timeout: 15000 });
            } finally {
                child.kill();
                await closed;
            }
        }
    }
}
