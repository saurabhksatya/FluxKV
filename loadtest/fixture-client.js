import { check } from 'k6';
import exec from 'k6/execution';
import http from 'k6/http';
import { Trend } from 'k6/metrics';
import { setTimeout } from 'k6/timers';

const fixtureURL = (__ENV.FIXTURE || '').replace(/\/+$/, '');
const fixtureToken = __ENV.FIXTURE_TOKEN;
const commandDuration = new Trend('flux_command_duration', true);

export function validateFixture(scenario) {
  if (!fixtureURL || !fixtureToken) {
    throw new Error(`Missing fixture URL or token. Run go run ./loadtest/fixture ${scenario}`);
  }
}

export function verify(name, passed, detail) {
  if (!check(passed, { [name]: value => value })) {
    exec.test.abort(`${name}: ${JSON.stringify(detail)}`);
  }
}

async function request(action, node, args, expectedStatus) {
  const name = action === 'command' ? args[0] : action;
  const res = await http.asyncRequest('POST', `${fixtureURL}/${action}`, JSON.stringify({ node, args }), {
    headers: { Authorization: `Bearer ${fixtureToken}`, 'Content-Type': 'application/json' },
    tags: { name },
    timeout: '15s',
  });
  if (res.status !== expectedStatus) {
    throw new Error(`${name} on node ${node} failed (${res.status}): ${res.error || res.body}`);
  }
  return res;
}

export async function control(action, node) {
  await request(action, node, [], 204);
}

export async function command(node, ...args) {
  const res = await request('command', node, args, 200);
  commandDuration.add(res.timings.duration, { command: args[0] });
  return res.json();
}

export async function expectReply(node, expected, ...args) {
  const actual = await command(node, ...args);
  verify(`${args[0]} reply matches`, actual === expected, { node, key: args[1], expected, actual });
}

export async function info(node) {
  const reply = await command(node, 'INFO');
  if (typeof reply !== 'string' || !reply.startsWith('$')) {
    throw new Error(`INFO on node ${node} returned ${JSON.stringify(reply)}`);
  }
  const fields = {};
  for (const line of reply.split('\r\n')) {
    const separator = line.indexOf(':');
    if (separator > 0) fields[line.slice(0, separator)] = line.slice(separator + 1);
  }
  return fields;
}

export async function waitFor(label, probe) {
  const deadline = Date.now() + 15000;
  do {
    const result = await probe();
    if (result !== undefined) return result;
    const remaining = deadline - Date.now();
    if (remaining <= 0) break;
    await new Promise(resolve => setTimeout(resolve, Math.min(50, remaining)));
  } while (Date.now() < deadline);
  throw new Error(`Timed out waiting for ${label}`);
}

export function waitForLeader(nodes) {
  return waitFor('shard 0 leader', async () => {
    const stats = await Promise.all(nodes.map(info));
    const index = stats.findIndex(node => node.leader_shard_ids === '[0]');
    return nodes[index];
  });
}
