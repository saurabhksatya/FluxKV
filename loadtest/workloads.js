import { check } from 'k6';
import exec from 'k6/execution';
import { command, control, expectReply, info, verify, waitFor, waitForLeader } from './fixture-client.js';

const nodes = [0, 1, 2];
const unavailable = /^-(TRYAGAIN|CLUSTERDOWN) /;
let loggedWriteFailure = false;

async function expectRecoveredValue(node, key, expected) {
  const actual = await waitFor(`GET ${key} on node ${node} after recovery`, async () => {
    const reply = await command(node, 'GET', key);
    if (!unavailable.test(reply)) return reply;
  });
  verify('GET reply matches', actual === expected, { node, key, expected, actual });
}

export async function mixed() {
  const vu = exec.vu.idInTest;
  const iteration = exec.vu.iterationInScenario;
  const node = (vu + iteration) % nodes.length;
  const next = (node + 1) % nodes.length;
  const other = (node + 2) % nodes.length;
  const key = `mixed/${vu}/${iteration}`;
  const emptyKey = `${key}/empty`;
  const value = `${key}\r\n\u0000`;

  await expectReply(node, '+OK', 'SET', key, value);
  await expectReply(next, `$${value}`, 'GET', key);
  await expectReply(node, '+OK', 'SET', emptyKey, '');
  await expectReply(other, '$', 'GET', emptyKey);
  await expectReply(other, ':2', 'DEL', key, emptyKey, key);
  await expectReply(node, '$-1', 'GET', key);
}

export async function hot() {
  const values = Array.from({ length: 12 }, (_, i) => String(i));
  const expectedReads = new Set(values.map(value => `$${value}`));
  await Promise.all(values.map(async (value, i) => {
    await expectReply(nodes[i % nodes.length], '+OK', 'SET', 'hot', value);
    const reply = await command(nodes[(i + 1) % nodes.length], 'GET', 'hot');
    verify('hot read sees a complete written value', expectedReads.has(reply), reply);
  }));

  const replies = await Promise.all(values.map((_, i) => command(nodes[i % nodes.length], 'DEL', 'hot')));
  verify('exactly one concurrent delete succeeds', replies.filter(reply => reply === ':1').length === 1 &&
    replies.filter(reply => reply === ':0').length === values.length - 1, replies);
}

export async function late() {
  const initialKeys = 120; // Past the 100-entry snapshot threshold.
  const replacedKeys = 12;
  const lateNode = 2;

  for (let i = 0; i < initialKeys; i++) await expectReply(i % 2, '+OK', 'SET', String(i), 'before');
  await control('start', lateNode);
  for (let i = 0; i < replacedKeys; i++) {
    await expectReply(i % 2, ':1', 'DEL', String(i));
    await expectReply(i % 2, '+OK', 'SET', String(initialKeys + i), 'during');
  }
  await expectReply(0, '+OK', 'SET', 'complete', 'yes');
  await waitFor('late replica to apply final write', async () => {
    if ((await info(lateNode)).total_keys === String(initialKeys + 1)) return true;
  });

  for (const node of nodes) await control('stop', node);
  for (const node of [lateNode, 1]) await control('start', node);
  await expectRecoveredValue(lateNode, 'complete', '$yes');
  for (let i = 0; i < initialKeys + replacedKeys; i++) {
    const expected = i < replacedKeys ? '$-1' : i < initialKeys ? '$before' : '$during';
    await expectRecoveredValue(lateNode, String(i), expected);
  }
}

async function rejectMinorityCommand(node, ...args) {
  const reply = await command(node, ...args);
  verify(`isolated node rejects ${args[0]}`, unavailable.test(reply), reply);
}

export async function partition() {
  await expectReply(0, '+OK', 'SET', 'baseline', 'committed');
  const oldLeader = await waitForLeader(nodes);
  const majority = nodes.filter(node => node !== oldLeader);
  const keys = Array.from({ length: 24 }, (_, i) => String(i));
  await control('isolate', oldLeader);

  await Promise.all([
    rejectMinorityCommand(oldLeader, 'GET', 'baseline'),
    rejectMinorityCommand(oldLeader, 'SET', 'minority', 'isolated'),
    (async () => {
      await waitForLeader(majority);
      await Promise.all(keys.map((key, i) => expectReply(majority[i % majority.length], '+OK', 'SET', key, 'majority')));
    })(),
  ]);

  await control('heal', oldLeader);
  await waitFor('original leader to catch up', async () => {
    const stats = await info(oldLeader);
    if (stats.total_keys === String(keys.length + 1)) return true;
  });

  const recoveredLeader = await waitForLeader(nodes);
  await control('stop', recoveredLeader);
  const survivor = await waitForLeader(nodes.filter(node => node !== recoveredLeader));
  await expectRecoveredValue(survivor, 'baseline', '$committed');
  for (const key of keys) await expectRecoveredValue(survivor, key, '$majority');
  await expectRecoveredValue(survivor, 'minority', '$-1');
}

export async function write() {
  const vu = exec.vu.idInTest;
  const iteration = exec.vu.iterationInScenario;
  const node = nodes[vu % nodes.length];
  const key = `write/${vu}/${iteration}`;
  const reply = await command(node, 'SET', key, 'value');
  const passed = check(reply, { 'SET reply matches': value => value === '+OK' });
  if (!passed && !loggedWriteFailure) {
    console.error(`SET ${key} on node ${node} returned ${JSON.stringify(reply)}`);
    loggedWriteFailure = true;
  }
  return passed;
}
