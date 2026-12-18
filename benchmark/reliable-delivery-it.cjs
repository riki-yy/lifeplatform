const assert = require('node:assert/strict');
const fs = require('node:fs');
const { execFile, spawn } = require('node:child_process');
const { promisify } = require('node:util');
const { setTimeout: pause } = require('node:timers/promises');
const { once } = require('node:events');
const { createHash } = require('node:crypto');

const exec = promisify(execFile);
const composeArgs = ['compose', '-p', 'hmdp-reliable-it', '-f', 'benchmark/compose.yaml'];
const app = 'http://127.0.0.1:18081/voucher-order';
const broker = 'http://127.0.0.1:15674/api';
const voucher = '9000000001';
const pending = 'seckill:pending:messages';
const stock = 'seckill:stock:' + voucher;
const buyers = 'seckill:order:' + voucher;
const key = 'seckill.order';
const exchange = 'seckill.exchange';
const queue = 'seckill.queue';
const claim = fs.readFileSync('src/main/resources/seckill-claim.lua', 'utf8');
const performanceOnly = process.argv[2] === '--performance';
const log = process.env.RELIABLE_IT_OUTPUT ?? (performanceOnly ? 'target/reliable-capacity.ndjson' : 'target/reliable-delivery-it.ndjson');
const appLogPrefix = process.env.RELIABLE_IT_APP_LOG_PREFIX ?? (performanceOnly ? 'target/reliable-capacity-app-' : 'target/reliable-app-');
let processHandle;
let user = 95000100;
let run = 0;

async function compose(...args) {
    const { stdout } = await exec('docker', [...composeArgs, ...args], { timeout: 60000 });
    return stdout.trimEnd();
}
const redis = (...args) => compose('exec', '-T', 'redis', 'redis-cli', '--raw', ...args);
const sql = query => compose('exec', '-T', '-e', 'MYSQL_PWD=benchmark', 'mysql', 'mysql',
    '-uroot', '--batch', '--skip-column-names', 'hmdp_bench', '-e', query);
const request = async (url, options) => {
    const response = await fetch(url, { signal: AbortSignal.timeout(8000), ...options });
    const body = await response.text();
    assert.ok(response.ok, url + ': ' + response.status + ' ' + body);
    return body ? JSON.parse(body) : null;
};
const management = (path, method = 'GET', body) => request(broker + path, {
    method,
    body: body === undefined ? undefined : JSON.stringify(body),
    headers: { Authorization: 'Basic ' + Buffer.from('benchmark:benchmark').toString('base64'),
        'Content-Type': 'application/json' }
});
const queueState = name => management('/queues/hmdp_bench/' + name);
const metrics = () => request(app + '/bench/outbox');
const order = id => request(app + '/seckill/' + voucher, {
    method: 'POST', headers: { 'X-Benchmark-User': String(id) }
});
async function reset(quantity) {
    const result = await request(app + '/bench/reset?consume=true&stock=' + quantity, { method: 'POST' });
    assert.notEqual(result?.success, false, JSON.stringify(result));
    return true;
}
const record = (name, data = {}) => {
    const line = JSON.stringify({ name, ...data });
    fs.appendFileSync(log, line + '\n');
    console.log(line);
};

async function waitFor(label, action, timeout = 25000) {
    const deadline = Date.now() + timeout;
    let result;
    let lastError;
    while (Date.now() < deadline) {
        try {
            result = await action();
            if (result) return result;
        } catch (error) {
            lastError = error;
        }
        await pause(150);
    }
    throw new Error('Timed out waiting for ' + label, { cause: lastError });
}

async function start(...options) {
    const fd = fs.openSync(appLogPrefix + (++run) + '.log', 'w');
    try {
        processHandle = spawn('java', ['-Xms128m', '-Xmx384m', '-XX:ActiveProcessorCount=4', '-jar',
            'target/hm-dianping-0.0.1-SNAPSHOT.jar', '--spring.profiles.active=seckill-bench',
            '--seckill.outbox.lease-time-ms=6000', '--seckill.outbox.confirm-timeout-ms=2000',
            '--spring.rabbitmq.connection-timeout=1500', ...options],
            { stdio: ['ignore', fd, fd], windowsHide: true });
    } finally {
        fs.closeSync(fd);
    }
    await waitFor('application to start', metrics);
}

async function crash() {
    if (processHandle && processHandle.exitCode === null && processHandle.signalCode === null) {
        const done = once(processHandle, 'exit');
        processHandle.kill('SIGKILL');
        await done;
    }
}

async function database() {
    return (await sql('SELECT CONCAT(stock,":",(SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=' +
        voucher + ')) FROM tb_seckill_voucher WHERE voucher_id=' + voucher)).split(':').map(Number);
}
async function storedMessage() {
    const raw = await redis('ZRANGE', pending, '0', '0');
    assert.ok(raw);
    return raw;
}
async function consistent(remaining, orders) {
    await waitFor('outbox and MySQL to converge', async () => {
        if ((await metrics()).pending !== 0) return false;
        const db = await database();
        return db[0] === remaining && db[1] === orders;
    }, 60000);
    assert.equal(await redis('GET', stock), String(remaining));
    await waitFor('RabbitMQ manual ACK and empty DLQ', async () => {
        const [main, dlq] = await Promise.all([queueState(queue), queueState('seckill.dlx.queue')]);
        return main.messages === 0 && dlq.messages === 0;
    });
}

async function beforeClaimAndCapacity() {
    await start('--seckill.outbox.enabled=false', '--seckill.outbox.max-pending-messages=1');
    await reset(2);
    const firstUser = user++;
    const first = await order(firstUser);
    assert.ok(first.success && first.data > 0);
    const raw = await storedMessage();
    assert.ok(JSON.parse(raw).messageId);
    assert.equal(JSON.parse(raw).userId, firstUser);
    assert.equal(JSON.parse(raw).orderId, first.data);
    assert.equal(await redis('TTL', pending), '-1');
    assert.equal(await redis('GET', stock), '1');
    assert.equal(await redis('SISMEMBER', buyers, String(firstUser)), '1');
    assert.equal((await order(firstUser)).errorMsg, '不能重复下单');
    const next = user++;
    assert.equal((await order(next)).errorMsg, '系统繁忙，请稍后重试');
    assert.equal(await redis('GET', stock), '1');
    assert.equal(await redis('SISMEMBER', buyers, String(next)), '0');
    await crash();
    await compose('restart', 'redis');
    await waitFor('AOF replay', async () => await redis('PING') === 'PONG');
    assert.equal(await storedMessage(), raw);
    await start();
    await consistent(1, 1);
    await reset(1);
    assert.equal((await order(next)).success, true);
    assert.equal((await order(user++)).errorMsg, '库存不足');
    await consistent(0, 1);
    record('http-stock-duplicate-capacity-before-claim-redis-restart', { firstUser, pending: 0, mysqlOrders: 1 });
}

async function claimedButUnsent() {
    await crash();
    await start('--seckill.outbox.enabled=false');
    await reset(1);
    assert.equal((await order(user++)).success, true);
    const raw = await storedMessage();
    const workers = await Promise.all([redis('EVAL', claim, '1', pending, '3000', '1'),
        redis('EVAL', claim, '1', pending, '3000', '1')]);
    assert.deepEqual(workers.sort(), ['', raw].sort());
    assert.equal(await redis('EVAL', claim, '1', pending, '3000', '1'), '');
    await waitFor('lease to expire', async () =>
        await redis('EVAL', claim, '1', pending, '600', '1') === raw, 8000);
    await crash();
    await start();
    await consistent(0, 1);
    assert.equal(await redis('EVAL', claim, '1', pending, '3000', '1'), '');
    record('parallel-claim-lease-and-restart-before-send', { claims: 1, pending: 0, mysqlOrders: 1 });
}

async function brokerDown() {
    await reset(1);
    const before = await metrics();
    await compose('stop', 'rabbitmq');
    try {
        const id = user++;
        assert.equal((await order(id)).success, true);
        await waitFor('failed send', async () => (await metrics()).sendErrors > before.sendErrors);
        assert.equal(await redis('GET', stock), '0');
        assert.equal(await redis('SISMEMBER', buyers, String(id)), '1');
        assert.equal((await metrics()).pending, 1);
        assert.deepEqual(await database(), [1, 0]);
    } finally {
        await compose('start', 'rabbitmq');
    }
    await consistent(0, 1);
    record('broker-unavailable-and-recovery', await metrics());
}

async function unroutable() {
    await reset(1);
    const path = '/bindings/hmdp_bench/e/' + exchange + '/q/' + queue;
    const binding = (await management(path)).find(entry => entry.routing_key === key);
    assert.ok(binding);
    const before = await metrics();
    try {
        await management(path + '/' + encodeURIComponent(binding.properties_key), 'DELETE');
        assert.equal((await order(user++)).success, true);
        await waitFor('publisher return', async () => (await metrics()).returned > before.returned);
        const after = await metrics();
        assert.equal(after.ack, before.ack);
        assert.equal(after.nack, before.nack);
        assert.equal(after.pending, 1);
        assert.deepEqual(await database(), [1, 0]);
        record('publisher-return-retained', after);
    } finally {
        await management(path, 'POST', { routing_key: key, arguments: {} });
    }
    await consistent(0, 1);
    record('publisher-return-recovery', await metrics());
}

async function publishedBeforeCleanup() {
    await reset(2);
    const before = await metrics();
    assert.equal(await redis('ACL', 'SETUSER', 'default', '-zrem'), 'OK');
    let raw;
    try {
        assert.equal((await order(user++)).success, true);
        await waitFor('routed ACK and failed Redis cleanup', async () =>
            (await metrics()).cleanupErrors > before.cleanupErrors);
        await waitFor('first durable order', async () => (await database())[1] === 1);
        raw = await storedMessage();
        record('ack-cleanup-failed-before-crash', await metrics());
        await crash();
    } finally {
        assert.equal(await redis('ACL', 'SETUSER', 'default', '+zrem'), 'OK');
    }
    assert.equal(await storedMessage(), raw);
    await start();
    await consistent(1, 1);

    // Re-publish the same logical message using a deliberately different raw JSON representation.
    const object = JSON.parse(raw);
    const id = raw.match(/"orderId"\s*:\s*(\d+)/)[1];
    const reordered = '{ "messageId": "' + object.messageId + '", "voucherId": ' + object.voucherId +
        ', "userId": ' + object.userId + ', "orderId": ' + id + ' }';
    assert.equal(await redis('ZADD', pending, '0', reordered), '1');
    await consistent(1, 1);
    record('restart-after-publish-duplicate-delivery-exact-raw-removal', await metrics());
}

async function channelExhaustion() {
    await crash();
    await start('--benchmark.force-channel-exhaustion=true', '--benchmark.root-cause=true',
        '--spring.rabbitmq.listener.simple.auto-startup=false');
    await waitFor('one-channel benchmark preparation', () => reset(1));
    await waitFor('consumer holding the only channel', async () => (await queueState(queue)).consumers === 1);
    const probe = () => request(app + '/bench/root-rabbit');
    const before = await probe();
    assert.equal((await order(user++)).success, true);
    await waitFor('channelMax exception', async () => (await probe()).channelMaxErrors > before.channelMaxErrors);
    assert.equal((await metrics()).pending, 1);
    assert.equal(await redis('GET', stock), '0');
    assert.deepEqual(await database(), [1, 0]);
    record('one-channel-budget-exhausted', { channelMaxErrors: (await probe()).channelMaxErrors, ...await metrics() });
    await crash();
    await start();
    await consistent(0, 1);
    record('channel-recovery', await metrics());
}

async function performanceCheck() {
    const initialStock = 500;
    const count = 160;
    await reset(initialStock);
    const before = await metrics();
    const latencies = [];
    const samples = [];
    let next = 0;
    let accepted = 0;
    let finished = false;
    const startTime = performance.now();
    const observe = async () => {
        while (!finished) {
            const [outbox, downstream] = await Promise.all([metrics(), request(app + '/bench/resources')]);
            assert.notEqual(downstream.success, false);
            samples.push({ seconds: (performance.now() - startTime) / 1000,
                pending: outbox.pending, rabbitReady: downstream.rabbitQueuePassive.QUEUE_MESSAGE_COUNT,
                mysqlOrders: downstream.ordersInMysql, attempts: outbox.attempts - before.attempts,
                acks: outbox.ack - before.ack });
            await pause(75);
        }
    };
    const observation = observe();
    observation.catch(() => {});
    let httpSeconds;
    try {
        await Promise.all(Array.from({ length: 8 }, async () => {
            while (next++ < count) {
                const started = performance.now();
                const result = await order(user++);
                if (result.success) accepted++;
                latencies.push(performance.now() - started);
            }
        }));
        httpSeconds = (performance.now() - startTime) / 1000;
        assert.equal(accepted, count);
        await consistent(initialStock - accepted, accepted);
    } finally {
        finished = true;
        await observation;
    }
    const fullSeconds = (performance.now() - startTime) / 1000;
    const after = await metrics();
    const duplicateRows = Number(await sql('SELECT COUNT(*) - COUNT(DISTINCT user_id) FROM tb_voucher_order WHERE voucher_id=' + voucher));
    assert.equal(duplicateRows, 0);
    assert.equal(Number(await redis('SCARD', buyers)), accepted);
    assert.equal(after.ack - before.ack, accepted);
    latencies.sort((a, b) => a - b);
    const percentile = p => latencies[Math.ceil(latencies.length * p) - 1];
    record('baseline-capacity', { count, accepted, httpSeconds, fullSeconds, totalQps: count / httpSeconds,
        acceptedQps: accepted / httpSeconds, p50: percentile(.50), p95: percentile(.95), p99: percentile(.99),
        attemptTps: (after.attempts - before.attempts) / fullSeconds, confirmTps: (after.ack - before.ack) / fullSeconds,
        insertTps: accepted / fullSeconds, failures: after.sendErrors - before.sendErrors,
        timeouts: after.timeouts - before.timeouts, retries: after.attempts - before.attempts - accepted,
        finals: after, samples, duplicateRows, mysql: await database() });
}

async function scriptCacheFallback() {
    await crash();
    await start();
    await reset(1);
    const redisPort = await compose('port', 'redis', '6379');
    assert.equal(redisPort, '127.0.0.1:16379', 'The script-cache test requires the dedicated Redis port');
    const sha = path => createHash('sha1').update(fs.readFileSync(path)).digest('hex');
    const hashes = [sha('src/main/resources/seckill.lua'), sha('src/main/resources/seckill-claim.lua')];
    const info = () => redis('INFO', 'commandstats');
    const stat = (summary, command, field) => {
        const row = summary.split(/\r?\n/).find(line => line.startsWith('cmdstat_' + command + ':'));
        return Number(new RegExp('(?:[:,])' + field + '=(\\d+)').exec(row ?? '')?.[1] ?? 0);
    };
    const before = await info();
    assert.equal(await redis('SCRIPT', 'FLUSH', 'SYNC'), 'OK');
    assert.equal((await order(user++)).success, true);
    await consistent(0, 1);
    assert.equal(await redis('SCRIPT', 'EXISTS', ...hashes), '1\n1');
    const after = await info();
    const evalCalls = stat(after, 'eval', 'calls') - stat(before, 'eval', 'calls');
    const evalShaFailures = stat(after, 'evalsha', 'failed_calls') - stat(before, 'evalsha', 'failed_calls');
    assert.ok(evalCalls >= 2 && evalShaFailures >= 2, JSON.stringify({ evalCalls, evalShaFailures }));
    record('script-cache-fallback', { hashes, evalCalls, evalShaFailures, mysql: await database() });
}

async function main() {
    await compose('ps', '-q', 'redis', 'rabbitmq', 'mysql');
    assert.equal(await redis('CONFIG', 'GET', 'appendonly'), 'appendonly\nyes');
    assert.equal(await redis('ZCARD', pending), '0', 'Use a drained isolated test outbox');
    fs.writeFileSync(log, '');
    try {
        if (performanceOnly) {
            await start();
        } else {
            await beforeClaimAndCapacity();
            await claimedButUnsent();
            await brokerDown();
            await unroutable();
            await publishedBeforeCleanup();
            await channelExhaustion();
        }
        await performanceCheck();
        if (!performanceOnly) await scriptCacheFallback();
    } finally {
        await crash();
    }
}
main().catch(error => { console.error(error); process.exitCode = 1; });
