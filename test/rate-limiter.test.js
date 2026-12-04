import { describe, test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { existsSync, readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

import {
  planBackfill,
  IdempotencyLedger,
  computePauseSeconds,
  riskLevel,
  mulberry32,
  applyJitter,
  normalizeInput,
  formatTextReport,
} from '../src/backfill-limiter.js';

const here = dirname(fileURLToPath(import.meta.url));
const root = join(here, '..');
const binPath = join(root, 'bin', 'backfill-limit.js');

const LAG_SPIKE_INPUT = {
  batch: { size: 1000, totalBatches: 8 },
  writeRate: 2000,
  replicationLag: 1.0,
  ioBudget: { maxIOPS: 2000, ioPerRow: 1 },
  deadline: { remainingSeconds: 600 },
  jitter: { enabled: false },
  replicaDrainRate: 1800,
  failureEvents: [{ type: 'lag_spike', atRound: 3, lagSeconds: 28 }],
};

const WINDOW_SHORT_INPUT = {
  batch: { size: 500, totalBatches: 10 },
  writeRate: 120,
  replicationLag: 1.0,
  ioBudget: { maxIOPS: 120, ioPerRow: 1 },
  deadline: { remainingSeconds: 20 },
  jitter: { enabled: false },
  replicaDrainRate: 100,
  failureEvents: [],
};

const FAILOVER_INPUT = {
  batch: { size: 1000, totalBatches: 6 },
  writeRate: 2000,
  replicationLag: 1.0,
  ioBudget: { maxIOPS: 4000, ioPerRow: 1 },
  deadline: { remainingSeconds: 300 },
  jitter: { enabled: false },
  replicaDrainRate: 1800,
  failureEvents: [{ type: 'failover', atRound: 2, downtimeSeconds: 15, lagSecondsAfter: 10 }],
};

const DUPLICATE_INPUT = {
  batch: { size: 1000, totalBatches: 4 },
  writeRate: 2000,
  replicationLag: 1.0,
  ioBudget: { maxIOPS: 2000 },
  deadline: { remainingSeconds: 300 },
  jitter: { enabled: false },
  replicaDrainRate: 1800,
  failureEvents: [{ type: 'duplicate', atRound: 3, batchId: 'B-0001' }],
};

function roundByEvent(report, type) {
  return report.rounds.find((round) => round.events.some((event) => event.type === type));
}

function assertLedgerIntegrity(report, expectedRows) {
  const keys = report.ledger.commits.map((commit) => commit.key);
  assert.equal(new Set(keys).size, keys.length, '幂等键必须唯一，不能重复 commit');
  const rows = report.ledger.commits.reduce((sum, commit) => sum + commit.rows, 0);
  assert.equal(rows, expectedRows, '账本提交行数必须等于总工作量');
  assert.equal(report.ledger.commits.length, report.rounds.length, '每个执行轮次恰好一条 commit');
}

describe('纯函数与输入规范化', () => {
  test('computePauseSeconds 按延迟队列公式给出追赶暂停', () => {
    const pause = computePauseSeconds({
      lagSeconds: 1,
      batchSize: 1000,
      writeRate: 2000,
      drainRate: 1800,
      targetLagSeconds: 1,
    });
    assert.ok(Math.abs(pause - (1000 / 1800 - 1000 / 2000)) < 1e-12);

    const spikePause = computePauseSeconds({
      lagSeconds: 28,
      batchSize: 250,
      writeRate: 2000,
      drainRate: 1800,
      targetLagSeconds: 1,
    });
    assert.ok(spikePause > 27, '28s 延迟需要约 27s 暂停追赶');

    const zero = computePauseSeconds({
      lagSeconds: 0,
      batchSize: 1,
      writeRate: 1000,
      drainRate: 1000,
      targetLagSeconds: 5,
    });
    assert.equal(zero, 0, '目标延迟高于“当前+批次”延迟时不需要暂停');
  });

  test('riskLevel 按阈值分级', () => {
    assert.equal(riskLevel(0), 'low');
    assert.equal(riskLevel(3), 'medium');
    assert.equal(riskLevel(5), 'high');
    assert.equal(riskLevel(14.9), 'high');
    assert.equal(riskLevel(15), 'critical');
    assert.equal(riskLevel(99), 'critical');
  });

  test('mulberry32 与 jitter 采样确定性且有界', () => {
    const a = mulberry32(42);
    const b = mulberry32(42);
    const seqA = Array.from({ length: 20 }, () => a());
    const seqB = Array.from({ length: 20 }, () => b());
    assert.deepEqual(seqA, seqB);
    const random = mulberry32(7);
    for (let i = 0; i < 500; i += 1) {
      const observed = applyJitter(10, random, 0.2);
      assert.ok(observed >= 8 - 1e-9 && observed <= 12 + 1e-9);
    }
  });

  test('normalizeInput 支持时长字符串与默认值', () => {
    const normalized = normalizeInput({ deadline: '30m', batch: 500, writeRate: 100 });
    assert.equal(normalized.deadlineSeconds, 1800);
    assert.equal(normalized.batch.size, 500);
    assert.equal(normalized.batch.totalRows, 500);
    assert.equal(normalized.jitter.enabled, true);
    assert.ok(normalized.replicaDrainRate > 0);
  });
});

describe('场景一：复制延迟突增', () => {
  test('突增触发 critical 降速、长暂停、拆分批次并恢复', () => {
    const report = planBackfill(LAG_SPIKE_INPUT);

    assert.equal(report.meta.databaseConnected, false);
    assert.equal(report.meta.offlinePlanner, true);
    assert.equal(report.summary.feasible, true);
    assert.equal(report.summary.rowsWritten, 8000);
    assert.equal(report.summary.completionPercent, 100);

    const spike = roundByEvent(report, 'lag_spike');
    assert.ok(spike, '必须记录 lag_spike 事件轮次');
    assert.equal(spike.index, 3);
    assert.equal(spike.lagObservedSeconds, 28);
    assert.equal(spike.risk, 'critical');
    assert.equal(spike.requestedBatchSize, 1000);
    assert.equal(spike.batchSize, 250, 'critical AIMD ×0.25 后 batch 缩到 250 行');
    assert.equal(spike.throttleFactor, 0.25);
    assert.ok(spike.pauseMs >= 27000, `暂停应约 27s，实际 ${spike.pauseMs}ms`);
    assert.ok(spike.pauseMs > report.rounds[2].pauseMs * 5, '突增轮暂停必须显著大于健康轮');
    assert.ok(spike.guards.includes('lag_critical'));

    const recoveryRound = report.rounds[spike.index + 1];
    assert.ok(recoveryRound.lagObservedSeconds < 5, '暂停追赶后下一轮延迟应回到告警阈值以下');
    assert.ok(recoveryRound.pauseMs < spike.pauseMs, '恢复轮暂停应短于突增轮');

    const over = report.overLimitBatches.find(
      (item) => item.kind === 'replication_lag' && item.roundIndex === spike.index,
    );
    assert.ok(over, '必须输出 replication_lag 超限批次');
    assert.equal(over.requestedSize, 1000);
    assert.equal(over.allowedSize, 250);
    assert.equal(over.action, 'split_batch_and_backoff');

    assert.equal(report.replicaRisk.peakLevel, 'critical');
    assert.equal(report.replicaRisk.maxObservedLagSeconds, 28);

    const lagPlan = report.recoveryPlan.find((action) => action.category === 'lag_spike');
    assert.ok(lagPlan, '恢复计划必须包含延迟突增处置');
    assert.equal(lagPlan.priority, 'P0');
    assert.ok(lagPlan.steps.some((step) => step.includes('AIMD')));
    assert.ok(lagPlan.steps.some((step) => step.includes('27014') || step.includes('27')));

    assertLedgerIntegrity(report, 8000);
    for (const round of report.rounds) {
      assert.ok(Number.isInteger(round.batchSize) && round.batchSize > 0);
      assert.ok(round.batchSize <= round.requestedBatchSize);
      assert.ok(round.pauseMs >= 0);
      assert.ok(Number.isFinite(round.lagObservedSeconds));
    }
  });

  test('同一种子/输入两次规划的轮次决策完全一致（确定性）', () => {
    const first = planBackfill(LAG_SPIKE_INPUT);
    const second = planBackfill(LAG_SPIKE_INPUT);
    const pick = (report) =>
      report.rounds.map((round) => [
        round.index,
        round.idempotencyKey,
        round.batchSize,
        round.pauseMs,
        round.throttleFactor,
        round.lagObservedSeconds,
      ]);
    assert.deepEqual(pick(first), pick(second));
  });
});

describe('场景二：迁移窗口不足', () => {
  test('检测 deadline 缺口、输出窗口外超限批次与扩窗/提预算恢复计划', () => {
    const report = planBackfill(WINDOW_SHORT_INPUT);

    assert.equal(report.summary.feasible, false);
    assert.equal(report.deadline.feasible, false);
    assert.ok(report.deadline.shortfallSeconds >= 29.9, `缺口应约 30s，实际 ${report.deadline.shortfallSeconds}`);
    assert.equal(report.deadline.deadlineSeconds, 20);
    assert.equal(report.deadline.requiredRowsPerSecond, 250);
    assert.equal(report.deadline.availableRateRowsPerSecond, 120);
    assert.ok(report.deadline.rateHeadroomRowsPerSecond < 0, '按 deadline 要求的速率超过速率上限');
    assert.equal(report.deadline.firstViolationRound, 4);

    const windowOver = report.overLimitBatches.filter((item) => item.kind === 'deadline_window');
    assert.equal(windowOver.length, 6, '第 5~10 轮共 6 个窗口外批次');
    for (const item of windowOver) {
      assert.ok(item.overrunSeconds > 0);
      assert.ok(item.elapsedSeconds > 20);
      assert.equal(item.action, 'flag_outside_migration_window');
    }
    assert.ok(report.rounds[3].elapsedSeconds <= 20 + 1e-6, '第 4 轮应恰好落在窗口内');

    const windowPlan = report.recoveryPlan.find((action) => action.category === 'deadline_window');
    assert.ok(windowPlan, '恢复计划必须包含窗口不足处置');
    assert.equal(windowPlan.priority, 'P0');
    const text = windowPlan.steps.join('\n');
    assert.ok(text.includes('延长'), '应建议延长迁移窗口');
    assert.ok(text.includes('250'), '应给出所需速率 250 行/s');
    assert.ok(text.includes('分期'), '应给出分期续跑选项');

    // 规划器仍给出完整安全调度并明确标记冲突，而不是偷偷突破延迟保护
    assert.equal(report.summary.rowsWritten, 5000);
    assert.equal(report.replicaRisk.peakLevel, 'low');
    const textReport = formatTextReport(report);
    assert.ok(textReport.includes('可行=否'));
    assert.ok(textReport.includes('窗口缺口'));
  });
});

describe('场景三：主从切换', () => {
  test('切换冷却、在途批次幂等重放且账本只提交一次', () => {
    const report = planBackfill(FAILOVER_INPUT);

    assert.equal(report.summary.feasible, true);
    assert.equal(report.summary.failoverCount, 1);
    assert.equal(report.failovers.length, 1);
    assert.equal(report.failovers[0].roundIndex, 2);
    assert.equal(report.failovers[0].downtimeSeconds, 15);
    assert.equal(report.failovers[0].replayedKey, 'B-0003#c1');

    const foRound = roundByEvent(report, 'failover');
    assert.ok(foRound);
    assert.equal(foRound.index, 2);
    assert.equal(foRound.status, 'replayed_after_failover');
    assert.equal(foRound.replayed, true);
    assert.equal(foRound.ledger.replayed, true);
    assert.equal(foRound.events[0].downtimeSeconds, 15);
    assert.ok(foRound.pauseMs > 8000, '切换后 lag=10s 触发告警，应有约 9s 追赶暂停');
    assert.ok(foRound.batchSize < foRound.requestedBatchSize, '切换后必须降速拆分');
    assert.ok(report.summary.elapsedSeconds > 15, '模拟耗时必须包含 15s 切换冷却');

    const replay = report.duplicateHandling.find((item) => item.outcome === 'replayed_idempotently');
    assert.ok(replay, '必须记录幂等重放');
    assert.equal(replay.key, 'B-0003#c1');

    const replayCommits = report.ledger.commits.filter((commit) => commit.key === 'B-0003#c1');
    assert.equal(replayCommits.length, 1, '重放后同一幂等键只能有一条 commit');
    assert.equal(replayCommits[0].replayed, true);
    assert.equal(report.ledger.interruptions.length, 1);
    assert.equal(report.ledger.reclaims.length, 1);
    assertLedgerIntegrity(report, 6000);

    const foPlan = report.recoveryPlan.find((action) => action.category === 'failover');
    assert.ok(foPlan, '恢复计划必须包含主从切换处置');
    assert.ok(foPlan.steps.some((step) => step.includes('B-0003#c1')));
    assert.ok(foPlan.steps.some((step) => step.includes('幂等')));
    assert.ok(foPlan.steps.some((step) => step.includes('checkpoint') || step.includes('账本')));

    for (let i = 1; i < report.rounds.length; i += 1) {
      assert.ok(
        report.rounds[i].elapsedSeconds >= report.rounds[i - 1].elapsedSeconds - 1e-9,
        '模拟时间必须单调递增',
      );
    }
  });
});

describe('重复执行与抖动', () => {
  test('已提交批次的重复投递被幂等账本跳过', () => {
    const report = planBackfill(DUPLICATE_INPUT);

    assert.equal(report.duplicateHandling.length, 1);
    assert.equal(report.duplicateHandling[0].outcome, 'skipped_committed');
    assert.equal(report.duplicateHandling[0].key, 'B-0001#c1');
    assert.equal(report.duplicateHandling[0].roundIndex, 3);
    assert.equal(report.ledger.duplicateSkips.length, 1);

    assert.equal(report.rounds.length, 4, '重复事件是旁路投递，不应增加调度轮次');
    assert.ok(report.rounds.every((round) => round.status === 'executed'));
    assert.ok(
      report.rounds.every((round) => round.batchSize === 1000 && round.requestedBatchSize === 1000),
      '健康轮必须保持输入的固定 batch 大小',
    );
    assert.deepEqual(
      report.ledger.commits.map((commit) => commit.key),
      ['B-0001#c1', 'B-0002#c1', 'B-0003#c1', 'B-0004#c1'],
    );
    assertLedgerIntegrity(report, 4000);

    const dupPlan = report.recoveryPlan.find((action) => action.category === 'duplicate');
    assert.ok(dupPlan);
    assert.ok(dupPlan.steps.some((step) => step.includes('B-0001#c1')));
  });

  test('IdempotencyLedger 认领/中断/重领/提交语义正确', () => {
    const ledger = new IdempotencyLedger();
    assert.equal(ledger.claim('k1', { rows: 10 }).status, 'claimed');
    assert.equal(ledger.claim('k1').status, 'reclaimed');
    assert.equal(ledger.markInterrupted('k1'), true);
    ledger.commit('k1', { rows: 10 });
    assert.equal(ledger.has('k1'), true);
    assert.equal(ledger.claim('k1').status, 'already_committed');
    assert.equal(ledger.findCommitByBatchId('B-0001'), null, '无关联 batchId 时返回 null');

    const ledger2 = new IdempotencyLedger();
    ledger2.claim('B-0009#c1', { batchId: 'B-0009' });
    ledger2.commit('B-0009#c1', { batchId: 'B-0009' });
    assert.equal(ledger2.findCommitByBatchId('B-0009').key, 'B-0009#c1');
  });

  test('抖动开启时结果确定、有界且不同种子产生不同观测', () => {
    const withJitter = (seed) =>
      planBackfill({
        ...LAG_SPIKE_INPUT,
        jitter: { enabled: true, seed, amplitude: 0.2 },
      });
    const runA = withJitter(101);
    const runB = withJitter(101);
    const runC = withJitter(202);

    assert.deepEqual(
      runA.rounds.map((round) => round.lagObservedSeconds),
      runB.rounds.map((round) => round.lagObservedSeconds),
      '相同种子的抖动序列必须可复现',
    );
    assert.notDeepEqual(
      runA.rounds.map((round) => round.lagObservedSeconds),
      runC.rounds.map((round) => round.lagObservedSeconds),
      '不同种子应产生不同抖动观测',
    );

    for (const report of [runA, runC]) {
      assert.equal(report.summary.rowsWritten, 8000);
      for (const round of report.rounds) {
        assert.ok(Number.isFinite(round.lagObservedSeconds) && round.lagObservedSeconds >= 0);
        assert.ok(round.batchSize >= 1);
      }
      assert.ok(report.replicaRisk.peakLevel === 'high' || report.replicaRisk.peakLevel === 'critical');
    }
  });
});

describe('I/O 预算约束', () => {
  test('maxIOPS 比 writeRate 更紧时，速率上限取 I/O 预算并标记 guard', () => {
    const report = planBackfill({
      batch: { size: 1000, totalBatches: 2 },
      writeRate: 5000,
      replicationLag: 0,
      ioBudget: { maxIOPS: 1000, ioPerRow: 1 },
      deadline: { remainingSeconds: 600 },
      jitter: { enabled: false },
      replicaDrainRate: 4500,
      failureEvents: [],
    });

    assert.equal(report.summary.rateCapRowsPerSecond, 1000);
    assert.ok(report.rounds.every((round) => round.writeRateRowsPerSecond === 1000));
    assert.ok(report.rounds.every((round) => round.guards.includes('io_rate_cap')));
    assert.equal(report.summary.rowsWritten, 2000);
    assert.equal(report.summary.feasible, true);
  });

  test('totalIO 总量预算耗尽时停止规划并输出 io_budget 超限与恢复计划', () => {
    const report = planBackfill({
      batch: { size: 1000, totalBatches: 5 },
      writeRate: 1000,
      replicationLag: 0,
      ioBudget: { maxIOPS: 10000, ioPerRow: 1, totalIO: 2500 },
      deadline: { remainingSeconds: 600 },
      jitter: { enabled: false },
      replicaDrainRate: 900,
      failureEvents: [],
    });

    assert.equal(report.summary.feasible, false);
    assert.equal(report.summary.stopReason, 'io_budget_exhausted');
    assert.equal(report.summary.rowsWritten, 2500);
    assert.ok(report.overLimitBatches.some((item) => item.kind === 'io_budget'));
    assert.ok(report.rounds.some((round) => round.status === 'budget_exhausted'));
    assert.ok(report.recoveryPlan.some((action) => action.category === 'io_budget'));
    const commitKeys = report.ledger.commits.map((commit) => commit.key);
    assert.equal(new Set(commitKeys).size, commitKeys.length);
    assert.equal(report.ledger.commits.reduce((sum, commit) => sum + commit.rows, 0), 2500);
  });
});

describe('CLI 与文档', () => {
  test('CLI 输出可解析 JSON 且包含关键结果', () => {
    const stdout = execFileSync(process.execPath, [binPath, '--input', join(root, 'examples', 'lag-spike.json')], {
      encoding: 'utf8',
    });
    const report = JSON.parse(stdout);
    assert.equal(report.meta.databaseConnected, false);
    assert.equal(report.summary.totalRows, 8000);
    assert.ok(report.overLimitBatches.some((item) => item.kind === 'replication_lag'));
    assert.ok(report.recoveryPlan.length >= 2);
  });

  test('CLI --text 与 --strict 对窗口不足场景返回退出码 1', () => {
    const text = execFileSync(
      process.execPath,
      [binPath, join(root, 'examples', 'window-short.json'), '--text'],
      { encoding: 'utf8' },
    );
    assert.ok(text.includes('在线回填限流器规划报告'));
    assert.ok(text.includes('可行=否'));

    assert.throws(
      () =>
        execFileSync(process.execPath, [binPath, '--input', join(root, 'examples', 'window-short.json'), '--strict'], {
          encoding: 'utf8',
        }),
      (error) => error.status === 1,
    );
  });

  test('CLI --help 可用', () => {
    const help = execFileSync(process.execPath, [binPath, '--help'], { encoding: 'utf8' });
    assert.ok(help.includes('backfill-limit'));
    assert.ok(help.includes('failureEvents'));
  });

  test('README 明确说明不连接数据库并给出测试命令', () => {
    const readmePath = join(root, 'README.md');
    assert.ok(existsSync(readmePath));
    const readme = readFileSync(readmePath, 'utf8');
    assert.ok(readme.includes('不连接数据库') || readme.includes('不连接任何数据库'));
    assert.ok(readme.includes('node --test'));
  });
});
