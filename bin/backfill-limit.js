#!/usr/bin/env node
// 命令行入口：读取 JSON 输入（文件或 stdin），输出限流规划报告。
// 用法：
//   node bin/backfill-limit.js --input examples/lag-spike.json
//   cat examples/failover.json | node bin/backfill-limit.js --text
//   node bin/backfill-limit.js examples/window-short.json --strict

import { readFileSync } from 'node:fs';
import { planBackfill, formatTextReport } from '../src/backfill-limiter.js';

const HELP = `backfill-limit — 在线回填限流器（离线规划，不连接数据库）

用法:
  node bin/backfill-limit.js [--input <file>] [--text] [--strict] [-h|--help]
  cat input.json | node bin/backfill-limit.js [--text]

参数:
  -i, --input <path>   JSON 输入文件；缺省时从 stdin 读取
  -t, --text           输出中文文本报告（默认输出 JSON）
      --strict         当计划不可行（窗口不足/预算耗尽）时以退出码 1 结束
  -h, --help           显示帮助

输入字段:
  batch: { size, totalBatches }   固定批次行数与批次数（或 totalRows）
  writeRate: <rows/s>             主库回填写入速率上限
  replicationLag: <seconds>       当前复制延迟
  ioBudget: { maxIOPS, ioPerRow, totalIO }  I/O 速率/总量预算（可选）
  deadline: { remainingSeconds } 或 ISO 时间字符串 / "30m" 等时长
  failureEvents: [ { type, atRound, ... } ]
    type: lag_spike | failover | duplicate | error
  jitter: { enabled, seed, amplitude }（可选，默认开启 ±10%）
  replicaDrainRate: <rows/s>       副本排空速率假设（可选，默认 writeRate*0.9）
`;

function parseArgs(argv) {
  const options = { input: null, text: false, strict: false, help: false };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === '-h' || arg === '--help') {
      options.help = true;
    } else if (arg === '--text' || arg === '-t') {
      options.text = true;
    } else if (arg === '--strict') {
      options.strict = true;
    } else if (arg === '--input' || arg === '-i') {
      options.input = argv[i + 1];
      i += 1;
    } else if (arg.startsWith('--input=')) {
      options.input = arg.slice('--input='.length);
    } else if (!arg.startsWith('-')) {
      options.input = arg;
    }
  }
  return options;
}

function readInput(options) {
  if (options.input) {
    return JSON.parse(readFileSync(options.input, 'utf8'));
  }
  return JSON.parse(readFileSync(0, 'utf8'));
}

function main() {
  const options = parseArgs(process.argv.slice(2));
  if (options.help) {
    process.stdout.write(HELP);
    return 0;
  }

  let rawInput;
  try {
    rawInput = readInput(options);
  } catch (error) {
    process.stderr.write(`读取/解析输入失败: ${error.message}\n`);
    return 2;
  }

  let report;
  try {
    report = planBackfill(rawInput);
  } catch (error) {
    process.stderr.write(`规划失败: ${error.stack ?? error.message}\n`);
    return 2;
  }

  if (options.text) {
    process.stdout.write(`${formatTextReport(report)}\n`);
  } else {
    process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
  }

  if (options.strict && !report.summary.feasible) {
    return 1;
  }
  return 0;
}

process.exitCode = main();
