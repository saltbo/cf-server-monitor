import assert from 'node:assert/strict';
import test from 'node:test';
import { build } from 'esbuild';
import { Miniflare } from 'miniflare';

const SERVER_ID = 'server-1';
const API_SECRET = 'test-secret';

async function startWorker(t) {
  const { outputFiles } = await build({
    stdin: {
      contents: `
        import { MetricsBroadcaster } from './src/durable/MetricsBroadcaster.js';
        import { initDatabase } from './src/database/schema.js';
        export { MetricsBroadcaster };
        export default {
          async fetch(request, env) {
            if (new URL(request.url).pathname === '/init') {
              await initDatabase(env.DB);
              return new Response('OK');
            }
            return env.METRICS_BROADCASTER.getByName('global').fetch(request);
          }
        };
      `,
      resolveDir: process.cwd()
    },
    bundle: true,
    format: 'esm',
    external: ['cloudflare:*', 'node:*'],
    write: false
  });
  const miniflare = new Miniflare({
    name: 'monitor',
    modules: true,
    script: outputFiles[0].text,
    compatibilityDate: '2024-12-01',
    compatibilityFlags: ['nodejs_compat'],
    d1Databases: { DB: 'agent-ws-hibernation-test' },
    durableObjects: { METRICS_BROADCASTER: { className: 'MetricsBroadcaster', useSQLite: true } },
    bindings: { API_SECRET }
  });
  t.after(() => miniflare.dispose());

  await miniflare.dispatchFetch('http://monitor/init');
  const db = await miniflare.getD1Database('DB');
  await db.prepare('INSERT INTO servers (id, name, history_partition_id) VALUES (?, ?, 1)').bind(SERVER_ID, 'one').run();
  await db.prepare("INSERT OR REPLACE INTO settings (key, value) VALUES ('site_options', ?)").bind(JSON.stringify({
    jwt_secret: 'x'.repeat(32),
    wss_report_enabled: 'true',
    wss_report_hours: Array.from({ length: 24 }, (_, hour) => hour)
  })).run();

  return {
    db,
    fetch: (path, init) => miniflare.dispatchFetch(`http://monitor${path}`, init),
    hibernate: () => miniflare.unsafeEvictDurableObject('monitor', 'MetricsBroadcaster', {
      name: 'global',
      webSockets: 'hibernate'
    })
  };
}

async function connectAgent(worker) {
  const response = await worker.fetch('/update', { headers: { Upgrade: 'websocket' } });
  const ws = response.webSocket;
  const frames = [];
  const waiting = [];
  ws.addEventListener('message', event => {
    const frame = JSON.parse(event.data);
    if (waiting.length > 0) waiting.shift()(frame);
    else frames.push(frame);
  });
  ws.accept();
  const nextFrame = () => frames.length > 0
    ? Promise.resolve(frames.shift())
    : new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error('no frame from the Durable Object')), 5000);
        waiting.push(frame => {
          clearTimeout(timer);
          resolve(frame);
        });
      });
  assert.equal((await nextFrame()).type, 'hello');
  return {
    close: () => ws.close(1000, 'done'),
    report(ts, cpu, credentials = {}) {
      ws.send(JSON.stringify({ ...credentials, samples: [{ ts, metrics: { cpu, ram_total: 100, ram_used: 10 } }] }));
      return nextFrame();
    }
  };
}

test('Agent WSS session, history schedule and alert window survive hibernation', async t => {
  const worker = await startWorker(t);
  const agent = await connectAgent(worker);
  const now = Date.now();

  const first = await agent.report(now - 60_000, 95, { id: SERVER_ID, secret: API_SECRET });
  assert.equal(first.type, 'ack');
  assert.equal(first.persisted, true);

  await worker.hibernate();

  // 不再携带 id / secret：会话身份只能来自 attachment。
  const second = await agent.report(now, 97);
  assert.equal(second.type, 'ack');
  assert.equal(second.persisted, false);
  const { count } = await worker.db.prepare('SELECT COUNT(*) AS count FROM metrics_history').first();
  assert.equal(count, 1);

  await worker.hibernate();

  const health = await (await worker.fetch('/health')).json();
  assert.equal(health.agentSockets, 1);

  const evaluation = await (await worker.fetch('/evaluate-resource-alerts', {
    method: 'POST',
    body: JSON.stringify({
      rules: [{ ruleId: 'cpu', serverIds: [SERVER_ID], mode: 'average', windowMinutes: 5, thresholds: { cpuPercent: 80 } }]
    })
  })).json();
  assert.equal(evaluation.results[0].alerts.length, 1);
  assert.equal(evaluation.results[0].alerts[0].metrics[0].avg, 96);
});

test('closing the Agent WSS removes it from the Durable Object', async t => {
  const worker = await startWorker(t);
  const agent = await connectAgent(worker);
  agent.close();

  let agentSockets = 1;
  for (let attempt = 0; attempt < 50 && agentSockets > 0; attempt++) {
    ({ agentSockets } = await (await worker.fetch('/health')).json());
  }
  assert.equal(agentSockets, 0);
});
