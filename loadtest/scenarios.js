import exec from 'k6/execution';
import { Counter } from 'k6/metrics';
import { validateFixture } from './fixture-client.js';
import { hot, late, mixed, partition, write } from './workloads.js';

const mode = __ENV.SCENARIO || 'mixed';
const once = { executor: 'shared-iterations', vus: 1, iterations: 1 };
const scenarios = {
  mixed: { executor: 'per-vu-iterations', vus: 6, iterations: 8 },
  hot: once,
  late: once,
  partition: once,
  write: { executor: 'constant-vus', vus: 10, duration: '30s' },
};
const workloads = { mixed, hot, late, partition, write };

if (!Object.hasOwn(scenarios, mode)) {
  throw new Error(`Unknown SCENARIO ${mode}. Choose ${Object.keys(scenarios).join(', ')}`);
}
validateFixture(mode);

const scenario = scenarios[mode];
if (mode === 'write') {
  scenario.vus = Number(__ENV.VUS || scenario.vus);
  scenario.duration = __ENV.DURATION || scenario.duration;
  if (!Number.isSafeInteger(scenario.vus) || scenario.vus < 1) {
    throw new Error('VUS must be a positive integer');
  }
}

const completed = new Counter('completed_iterations');
const required = mode === 'mixed' ? scenario.vus * scenario.iterations : 1;

export const options = {
  scenarios: { [mode]: scenario },
  thresholds: { checks: ['rate==1'], completed_iterations: [`count>=${required}`] },
};

export default async function () {
  try {
    const passed = await workloads[mode]();
    if (passed !== false) completed.add(1);
  } catch (err) {
    exec.test.abort(String(err));
  }
}
