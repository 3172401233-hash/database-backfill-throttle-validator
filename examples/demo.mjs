// 依次运行四个示例场景并打印中文文本报告。
// 运行：node examples/demo.mjs  （或 npm run demo）

import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

import { planBackfill, formatTextReport } from '../src/backfill-limiter.js';

const here = dirname(fileURLToPath(import.meta.url));
const scenarios = [
  'lag-spike.json',
  'window-short.json',
  'failover.json',
  'jitter-duplicate.json',
];

for (const name of scenarios) {
  const input = JSON.parse(readFileSync(join(here, name), 'utf8'));
  const report = planBackfill(input);
  console.log(formatTextReport(report));
  console.log('');
  console.log(`[demo] ${name} -> feasible=${report.summary.feasible}, ` +
    `rounds=${report.summary.roundsScheduled}, peakRisk=${report.summary.peakRisk}, ` +
    `overLimit=${report.summary.overLimitCount}, recoveryActions=${report.recoveryPlan.length}`);
  console.log('\n' + '='.repeat(72) + '\n');
}
