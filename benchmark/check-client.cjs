const fs = require('node:fs');
const { fork } = require('node:child_process');
const output = process.env.BENCH_CLIENT_OUTPUT ?? 'target/seckill-client-check-' + Date.now() + '.ndjson';
process.env.BENCH_OUTPUT = output;
const { load, reset, watch, log, messageLimit, stock, control } = require('./run.cjs');

const concurrency = 96;
const seconds = 6;

if (process.send) {
    process.on('message', async ({ group, workers, duration, firstUser, limit, startAt }) => {
        try {
            await new Promise(resolve => setTimeout(resolve, Math.max(0, startAt - Date.now())));
            process.send(await load(group, workers, duration, { group, workers }, { firstUser, limit }));
        } catch (error) {
            process.send({ error: error.message });
        }
    });
    process.send({ ready: true });
} else {
    main().catch(error => {
        console.error(error);
        process.exitCode = 1;
    }).finally(() => control.destroy());
}

function receive(child) {
    return new Promise((resolve, reject) => {
        const timer = setTimeout(() => done(new Error('Load client timed out')), 30000);
        const stopped = () => done(new Error('Load client exited early'));
        const reply = result => done(result.error ? new Error(result.error) : null, result);
        function done(error, result) {
            clearTimeout(timer);
            child.off('message', reply);
            child.off('exit', stopped);
            child.off('error', done);
            if (error) reject(error);
            else resolve(result);
        }
        child.once('message', reply);
        child.once('exit', stopped);
        child.once('error', done);
    });
}

async function main() {
    fs.closeSync(fs.openSync(output, 'wx'));
    console.log(output);
    try {
        for (let repeat = 1; repeat <= 3; repeat++) {
            for (const group of ['A', 'B', 'E']) {
                for (const processes of (repeat === 2 ? [2, 1] : [1, 2])) {
                    const children = Array.from({ length: processes }, () => fork(__filename));
                    try {
                        await Promise.all(children.map(receive));
                        const run = duration => {
                            const startAt = Date.now() + 100;
                            return Promise.all(children.map((child, index) => {
                                const answer = receive(child);
                                const limit = Math.floor((group === 'E' ? messageLimit : stock) / processes);
                                child.send({ group, workers: concurrency / processes, duration, limit, startAt,
                                    firstUser: 1 + index * stock });
                                return answer;
                            }));
                        };
                        await reset(group);
                        await run(2);
                        await reset(group);
                        const context = { type: 'client-probe', group, concurrency, repeat, processes };
                        await watch({ ...context, phase: 'before' });
                        const details = await run(seconds);
                        const elapsed = Math.max(...details.map(client => client.seconds));
                        const accepted = details.reduce((total, client) => total + client.succeeded, 0);
                        const requests = details.reduce((total, client) => total + client.requests, 0);
                        log({ ...context, seconds: elapsed, qps: requests / elapsed,
                            acceptedPerSecond: accepted / elapsed, requests, accepted, details });
                        console.log(group, repeat, processes, Math.round(requests / elapsed),
                            Math.round(accepted / elapsed));
                        if (details.some(client => client.stopped || client.successRate < 0.99)) {
                            throw new Error('Client check did not complete cleanly');
                        }
                        await watch({ ...context, phase: 'after' });
                    } finally {
                        children.forEach(child => child.kill());
                    }
                }
            }
        }
    } finally {
        await reset('D', 0);
    }
}
