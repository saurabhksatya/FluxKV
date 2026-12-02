import http from 'k6/http';
import exec from 'k6/execution';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const mode = __ENV.SCENARIO || 'mixed';
const fixture = __ENV.FIXTURE;
const token = __ENV.FIXTURE_TOKEN;
if (!fixture || !token) throw new Error('Start the local fixture with go run ./loadtest/fixture serve ' + mode);

const workloads = {
  mixed: { executor: 'per-vu-iterations', vus: 6, iterations: 8 },
  hot: { executor: 'shared-iterations', vus: 1, iterations: 1 },
  late: { executor: 'shared-iterations', vus: 1, iterations: 1 },
  partition: { executor: 'shared-iterations', vus: 1, iterations: 1 },
  write: { executor: 'constant-vus', vus: Number(__ENV.VUS || 10), duration: __ENV.DURATION || '30s' },
};
if (!Object.hasOwn(workloads, mode)) throw new Error('Unknown scenario: ' + mode);
const completed = new Counter('completed_iterations');
const duration = new Trend('flux_command_duration', true);
const required = mode === 'mixed' ? 48 : 1;

export const options = {
  scenarios: { [mode]: workloads[mode] },
  thresholds: { checks: ['rate==1'], completed_iterations: ['count>=' + required] },
};

function verify(name, condition, detail = '') {
  if (!check(condition, { [name]: value => value })) {
    exec.test.abort(name + (detail ? ': ' + detail : ''));
  }
}

async function call(action, node, args = []) {
  const res = await http.asyncRequest('POST', fixture + '/' + action, JSON.stringify({ node, args }), {
    headers: { Authorization: 'Bearer ' + token, 'Content-Type': 'application/json' },
    tags: { name: action === 'command' ? args[0] : action },
    timeout: '15s',
  });
  if (res.status !== (action === 'command' ? 200 : 204)) {
    exec.test.abort(action + ' on node ' + node + ' failed: ' + res.status + ' ' + res.body);
  }
  if (action === 'command') {
    duration.add(res.timings.duration, { command: args[0] });
    return res.json();
  }
}

async function expect(node, wanted, ...args) {
  const actual = await call('command', node, args);
  verify(args[0] + ' reply matches', actual === wanted, JSON.stringify({ node, wanted, actual }));
}

async function field(node, key) {
  const info = await call('command', node, ['INFO']);
  const line = info.split('\r\n').find(line => line.startsWith(key + ':'));
  return line && line.slice(key.length + 1);
}

async function until(label, probe) {
  const deadline = Date.now() + 15000;
  do {
    const value = await probe();
    if (value !== undefined && value !== false) return value;
    sleep(0.05);
  } while (Date.now() < deadline);
  exec.test.abort('Timed out waiting for ' + label);
}

function leader(nodes) {
  return until('shard 0 leader', async () => {
    for (const node of nodes) {
      if (await field(node, 'leader_shard_ids') === '[0]') return node;
    }
    return false;
  });
}

async function mixed() {
  const node = (__VU + __ITER) % 3;
  const key = 'mixed/' + __VU + '/' + __ITER;
  const value = key + '\r\n\u0000';
  await expect(node, '+OK', 'SET', key, value);
  await expect((node + 1) % 3, '$' + value, 'GET', key);
  await expect(node, '+OK', 'SET', key + '/empty', '');
  await expect((node + 2) % 3, '$', 'GET', key + '/empty');
  await expect((node + 2) % 3, ':2', 'DEL', key, key + '/empty', key);
  await expect(node, '$-1', 'GET', key);
}

async function hot() {
  const clients = Array.from({ length: 12 }, (_, i) => i);
  await Promise.all(clients.map(async i => {
    await expect(i % 3, '+OK', 'SET', 'hot', String(i));
    const reply = await call('command', (i + 1) % 3, ['GET', 'hot']);
    verify('hot read sees a complete written value', clients.some(n => reply === '$' + n), reply);
  }));
  const replies = await Promise.all(clients.map(i => call('command', i % 3, ['DEL', 'hot'])));
  verify('exactly one concurrent delete succeeds', replies.filter(r => r === ':1').length === 1 &&
    replies.filter(r => r === ':0').length === clients.length - 1, JSON.stringify(replies));
}

async function late() {
  const initial = 120; // Past the 100-entry snapshot threshold.
  for (let i = 0; i < initial; i++) await expect(i % 2, '+OK', 'SET', String(i), 'before');
  await call('start', 2);
  for (let i = 0; i < 12; i++) {
    await expect(i % 2, ':1', 'DEL', String(i));
    await expect(i % 2, '+OK', 'SET', String(initial + i), 'during');
  }
  await expect(0, '+OK', 'SET', 'complete', 'yes');
  await until('late replica to apply final write', async () => await field(2, 'total_keys') === String(initial + 1));
  for (const node of [0, 1, 2]) await call('stop', node);
  for (const node of [2, 1]) await call('start', node);
  await expect(2, '$yes', 'GET', 'complete');
  for (let i = 0; i < initial + 12; i++) {
    await expect(2, i < 12 ? '$-1' : i < initial ? '$before' : '$during', 'GET', String(i));
  }
}

async function partition() {
  await expect(0, '+OK', 'SET', 'baseline', 'committed');
  const old = await leader([0, 1, 2]);
  const majority = [(old + 1) % 3, (old + 2) % 3];
  await call('isolate', old);
  const minority = [['GET', 'baseline'], ['SET', 'minority', 'isolated']].map(async args => {
    const reply = await call('command', old, args);
    verify('isolated node rejects ' + args[0], /^-(TRYAGAIN|CLUSTERDOWN) /.test(reply), reply);
  });
  const writes = Array.from({ length: 24 }, (_, i) => i);
  await leader(majority);
  await Promise.all([...minority, ...writes.map(i => expect(majority[i % 2], '+OK', 'SET', String(i), 'majority'))]);
  await call('heal', old);
  await until('original leader to catch up', async () => await field(old, 'follower_shard_ids') === '[0]' &&
    await field(old, 'total_keys') === String(writes.length + 1));
  await call('stop', await leader(majority));
  await expect(old, '$committed', 'GET', 'baseline');
  for (const i of writes) await expect(old, '$majority', 'GET', String(i));
  await expect(old, '$-1', 'GET', 'minority');
}

export default async function () {
  try {
    switch (mode) {
      case 'mixed': await mixed(); break;
      case 'hot': await hot(); break;
      case 'late': await late(); break;
      case 'partition': await partition(); break;
      case 'write': await expect(__VU % 3, '+OK', 'SET', 'write/' + __VU + '/' + __ITER, 'value'); break;
    }
    completed.add(1);
  } catch (err) {
    exec.test.abort(String(err));
  }
}
