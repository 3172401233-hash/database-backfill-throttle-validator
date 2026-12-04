// 在线回填限流器（离线规划 + 确定性仿真）。
//
// 本模块只根据输入参数计算每轮 batch 大小与暂停时间，模拟复制延迟演化、
// 延迟抖动、主从切换和重复执行；不连接任何数据库、复制拓扑或真实执行器。

export const SCHEMA_VERSION = '1.0.0';

export const RISK_LEVELS = ['low', 'medium', 'high', 'critical'];

export const DEFAULT_THRESHOLDS = Object.freeze({
  // 复制延迟阈值（秒）
  warnLagSeconds: 5,
  criticalLagSeconds: 15,
  targetLagSeconds: 1,
  recoverLagSeconds: 2,
  // 连续多少轮观测健康后才允许 AIMD 提速（抗抖动/迟滞）
  healthyStreakRequired: 2,
  // 单轮 chunk 行数下限与暂停上下限（秒）
  minBatchRows: 50,
  minPauseSeconds: 0.2,
  maxPauseSeconds: 60,
  // AIMD 乘性下降 / 加性上升
  decreaseFactorWarn: 0.5,
  decreaseFactorCritical: 0.25,
  increaseStep: 0.15,
  minFactor: 0.1,
  initialFactor: 1,
  // 主从切换后的保守慢启动因子
  failoverStartFactor: 0.3,
  // 默认延迟抖动幅度（±10%）
  jitterAmplitude: 0.1,
});

const EPS = 1e-9;

const r1 = (value) => Math.round(value * 10) / 10;
const r2 = (value) => Math.round(value * 100) / 100;
const r3 = (value) => Math.round(value * 1000) / 1000;
const clamp = (value, min, max) => Math.min(max, Math.max(min, value));

function positiveInt(value, fallback) {
  const num = Number(value);
  if (Number.isInteger(num) && num > 0) return num;
  return fallback;
}

function positiveNumber(value, fallback) {
  const num = Number(value);
  return Number.isFinite(num) && num > 0 ? num : fallback;
}

function nonNegativeNumber(value, fallback = 0) {
  const num = Number(value);
  return Number.isFinite(num) && num >= 0 ? num : fallback;
}

/** 确定性伪随机数生成器，保证同一 seed 的抖动序列可复现。 */
export function mulberry32(seed) {
  let state = seed >>> 0;
  return function nextRandom() {
    state |= 0;
    state = (state + 0x6d2b79f5) | 0;
    let t = Math.imul(state ^ (state >>> 15), 1 | state);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

/** 对真实延迟施加乘性抖动，返回观测到的延迟（秒，非负）。 */
export function applyJitter(lagSeconds, random, amplitude) {
  if (!Number.isFinite(amplitude) || amplitude <= 0) return Math.max(0, lagSeconds);
  const factor = 1 + (random() * 2 - 1) * amplitude;
  return Math.max(0, lagSeconds * factor);
}

/** 按延迟阈值给出风险等级。 */
export function riskLevel(lagSeconds, thresholds = DEFAULT_THRESHOLDS) {
  if (lagSeconds >= thresholds.criticalLagSeconds) return 'critical';
  if (lagSeconds >= thresholds.warnLagSeconds) return 'high';
  if (lagSeconds >= thresholds.recoverLagSeconds) return 'medium';
  return 'low';
}

const RISK_RANK = { low: 0, medium: 1, high: 2, critical: 3 };

function higherRisk(a, b) {
  return RISK_RANK[a] >= RISK_RANK[b] ? a : b;
}

/**
 * 计算让复制延迟回到目标值所需的暂停秒数。
 *
 * 延迟以“落后秒数”计：副本以 drainRate 行/秒持续应用，一轮写入 n 行、
 * 写入耗时 w = n / writeRate，整个周期（写入 + 暂停 p）副本都在追赶：
 *   L_end = max(0, L_start + n / drainRate - w - p)
 * 令 L_end = targetLag，解得 p = L_start + n/drainRate - n/writeRate - targetLag。
 */
export function computePauseSeconds({
  lagSeconds,
  batchSize,
  writeRate,
  drainRate,
  targetLagSeconds = DEFAULT_THRESHOLDS.targetLagSeconds,
}) {
  const needed =
    lagSeconds +
    batchSize / drainRate -
    batchSize / writeRate -
    targetLagSeconds;
  return Math.max(0, needed);
}

/**
 * 幂等账本：以 batchId + chunk（或显式 key）为幂等键。
 * 真实执行器应把同一 key 映射到主键区间的 upsert / 唯一约束。
 */
export class IdempotencyLedger {
  constructor() {
    this.commits = new Map();
    this.inFlight = new Map();
    this.duplicateSkips = [];
    this.reclaims = [];
    this.interruptions = [];
  }

  claim(key, meta = {}) {
    if (this.commits.has(key)) {
      return { status: 'already_committed', commit: this.commits.get(key) };
    }
    if (this.inFlight.has(key)) {
      const previous = this.inFlight.get(key);
      this.reclaims.push({ key, roundIndex: meta.roundIndex ?? null, at: new Date(0).toISOString() });
      this.inFlight.set(key, { ...previous, ...meta, reclaimed: true });
      return { status: 'reclaimed', previous };
    }
    this.inFlight.set(key, { ...meta, claimed: true });
    return { status: 'claimed' };
  }

  markInterrupted(key) {
    const record = this.inFlight.get(key);
    if (record) {
      record.interrupted = true;
      this.interruptions.push({ key, roundIndex: record.roundIndex ?? null });
      return true;
    }
    return false;
  }

  commit(key, meta = {}) {
    const record = { key, ...(this.inFlight.get(key) ?? {}), ...meta, committed: true };
    this.inFlight.delete(key);
    this.commits.set(key, record);
    return record;
  }

  has(key) {
    return this.commits.has(key);
  }

  findCommitByBatchId(batchId) {
    for (const commit of this.commits.values()) {
      if (commit.batchId === batchId || String(commit.key).startsWith(`${batchId}#`)) {
        return commit;
      }
    }
    return null;
  }

  toReport() {
    return {
      committedKeyCount: this.commits.size,
      commits: [...this.commits.values()].map((commit) => ({
        key: commit.key,
        batchId: commit.batchId,
        chunkIndex: commit.chunkIndex,
        roundIndex: commit.roundIndex,
        startRow: commit.startRow,
        endRow: commit.endRow,
        rows: commit.rows,
        replayed: Boolean(commit.replayed),
      })),
      duplicateSkips: this.duplicateSkips.map((entry) => ({ ...entry })),
      reclaims: this.reclaims.map((entry) => ({ ...entry })),
      interruptions: this.interruptions.map((entry) => ({ ...entry })),
    };
  }
}

const EVENT_TYPE_ALIASES = {
  lag_spike: 'lag_spike',
  'lag-spike': 'lag_spike',
  spike: 'lag_spike',
  lag_surge: 'lag_spike',
  lag_surge_event: 'lag_spike',
  failover: 'failover',
  switchover: 'failover',
  primary_switch: 'failover',
  'primary-switch': 'failover',
  master_switch: 'failover',
  'master-switch': 'failover',
  duplicate: 'duplicate',
  duplicate_execution: 'duplicate',
  'duplicate-execution': 'duplicate',
  duplicate_delivery: 'duplicate',
  'duplicate-delivery': 'duplicate',
  redelivery: 'duplicate',
  error: 'error',
  failure: 'error',
  transient_error: 'error',
};

function parseDurationSeconds(text) {
  const match = /^\s*(\d+(?:\.\d+)?)\s*(s|sec|secs|second|seconds|m|min|mins|minute|minutes|h|hr|hrs|hour|hours)?\s*$/i.exec(
    String(text),
  );
  if (!match) return null;
  const value = Number(match[1]);
  const unit = (match[2] || 's').toLowerCase();
  let multiplier = 1;
  if (unit.startsWith('m')) multiplier = 60;
  else if (unit.startsWith('h')) multiplier = 3600;
  return value * multiplier;
}

function normalizeDeadline(deadline, nowMs) {
  if (deadline == null) return { deadlineSeconds: 3600, mode: 'default' };
  if (typeof deadline === 'number' && Number.isFinite(deadline)) {
    return { deadlineSeconds: Math.max(0, deadline), mode: 'remaining' };
  }
  if (typeof deadline === 'string') {
    const parsed = Date.parse(deadline);
    if (!Number.isNaN(parsed)) {
      return { deadlineSeconds: Math.max(0, (parsed - nowMs) / 1000), mode: 'absolute', at: deadline };
    }
    const duration = parseDurationSeconds(deadline);
    if (duration != null) return { deadlineSeconds: Math.max(0, duration), mode: 'remaining' };
  }
  if (typeof deadline === 'object') {
    if (typeof deadline.remainingSeconds === 'number') {
      return { deadlineSeconds: Math.max(0, deadline.remainingSeconds), mode: 'remaining' };
    }
    if (typeof deadline.seconds === 'number') {
      return { deadlineSeconds: Math.max(0, deadline.seconds), mode: 'remaining' };
    }
    const absolute = deadline.at ?? deadline.deadlineAt ?? deadline.iso;
    if (typeof absolute === 'string') {
      const parsed = Date.parse(absolute);
      if (!Number.isNaN(parsed)) {
        return { deadlineSeconds: Math.max(0, (parsed - nowMs) / 1000), mode: 'absolute', at: absolute };
      }
    }
    if (typeof absolute === 'number') {
      return { deadlineSeconds: Math.max(0, (absolute - nowMs) / 1000), mode: 'absolute' };
    }
  }
  return { deadlineSeconds: 3600, mode: 'default' };
}

function normalizeEvent(rawEvent) {
  const event = rawEvent ?? {};
  const type = EVENT_TYPE_ALIASES[String(event.type ?? 'unknown').toLowerCase()] ?? 'error';
  const normalized = { type };
  if (Number.isInteger(event.atRound) && event.atRound >= 0) normalized.atRound = event.atRound;
  if (typeof event.atSeconds === 'number' && Number.isFinite(event.atSeconds)) {
    normalized.atSeconds = Math.max(0, event.atSeconds);
  }
  for (const field of [
    'lagSeconds',
    'deltaSeconds',
    'downtimeSeconds',
    'lagSecondsAfter',
    'batchId',
    'key',
    'message',
    'backoffSeconds',
  ]) {
    if (event[field] !== undefined && event[field] !== null) normalized[field] = event[field];
  }
  if (event.downtimeMs != null && normalized.downtimeSeconds == null) {
    normalized.downtimeSeconds = Number(event.downtimeMs) / 1000;
  }
  return normalized;
}

/** 规范化并补全输入；保留用户提供的六个核心输入字段语义。 */
export function normalizeInput(rawInput = {}) {
  const raw = rawInput ?? {};
  const nowMs = typeof raw.now === 'number' ? raw.now : Date.now();

  const rawBatch = raw.batch ?? {};
  const batch =
    typeof rawBatch === 'number'
      ? { size: positiveInt(rawBatch, 1000), totalRows: rawBatch * positiveInt(raw.totalBatches, 1) }
      : {
          size: positiveInt(rawBatch.size ?? rawBatch.batchSize ?? raw.batchSize, 1000),
          totalRows: positiveInt(
            rawBatch.totalRows ?? rawBatch.rows ?? raw.totalRows,
            positiveInt(rawBatch.totalBatches ?? rawBatch.batches ?? rawBatch.count ?? raw.totalBatches, 1) *
              positiveInt(rawBatch.size ?? rawBatch.batchSize ?? raw.batchSize, 1000),
          ),
        };

  const writeRate = positiveNumber(raw.writeRate ?? raw.writeRateRowsPerSecond ?? raw.maxWriteRate, 1000);
  const initialLagSeconds = nonNegativeNumber(raw.replicationLag ?? raw.lagSeconds ?? raw.initialLagSeconds, 0);

  const rawIo = raw.ioBudget ?? {};
  const ioBudget =
    typeof rawIo === 'number'
      ? { maxIOPS: rawIo, ioPerRow: 1, totalIO: null }
      : {
          maxIOPS:
            rawIo.maxIOPS ?? rawIo.maxIops ?? rawIo.iops ?? rawIo.rateRowsPerSecond ?? null,
          ioPerRow: positiveNumber(rawIo.ioPerRow ?? rawIo.unitsPerRow, 1),
          totalIO: rawIo.totalIO ?? rawIo.total ?? rawIo.budget ?? null,
        };
  if (ioBudget.maxIOPS != null) ioBudget.maxIOPS = positiveNumber(ioBudget.maxIOPS, writeRate);
  if (ioBudget.totalIO != null) ioBudget.totalIO = nonNegativeNumber(ioBudget.totalIO, 0);

  const deadline = normalizeDeadline(raw.deadline ?? raw.deadlineSeconds, nowMs);
  if (typeof raw.deadlineSeconds === 'number' && raw.deadline == null) {
    deadline.deadlineSeconds = Math.max(0, raw.deadlineSeconds);
    deadline.mode = 'remaining';
  }

  const thresholds = { ...DEFAULT_THRESHOLDS, ...(raw.tuning ?? {}) };

  const rawJitter = raw.jitter === undefined ? { enabled: true } : raw.jitter;
  const jitter =
    rawJitter === false
      ? { enabled: false, seed: 20261205, amplitude: 0 }
      : {
          enabled: rawJitter.enabled !== false,
          seed: Number.isInteger(rawJitter.seed) ? rawJitter.seed : 20261205,
          amplitude:
            typeof rawJitter.amplitude === 'number'
              ? rawJitter.amplitude
              : thresholds.jitterAmplitude,
        };

  const replicaDrainRate = positiveNumber(
    raw.replicaDrainRate ?? raw.drainRate ?? thresholds.replicaDrainRate,
    writeRate * 0.9,
  );

  const failureEvents = (Array.isArray(raw.failureEvents) ? raw.failureEvents : []).map(normalizeEvent);

  return {
    batch: {
      size: batch.size,
      totalRows: batch.totalRows,
      nominalBatchCount: Math.ceil(batch.totalRows / batch.size),
    },
    writeRate,
    replicationLag: initialLagSeconds,
    ioBudget,
    deadlineSeconds: deadline.deadlineSeconds,
    deadlineMode: deadline.mode,
    deadlineAt: deadline.at ?? null,
    thresholds,
    jitter,
    replicaDrainRate,
    failureEvents,
    now: nowMs,
    offline: true,
  };
}

function buildRecoveryPlan(ctx) {
  const {
    cfg,
    rounds,
    overLimitBatches,
    duplicateHandling,
    failoverRecords,
    deadlineReport,
    stopReason,
  } = ctx;
  const t = cfg.thresholds;
  const plan = [];
  let sequence = 0;
  const nextId = (prefix) => `${prefix}-${String(++sequence).padStart(2, '0')}`;

  const lagEntries = overLimitBatches.filter((entry) => entry.kind === 'replication_lag');
  const throttleEntries = overLimitBatches.filter(
    (entry) => entry.kind === 'replication_lag' || entry.kind === 'throttled_batch',
  );
  const lagRounds = [...new Set(lagEntries.map((entry) => entry.roundIndex))].sort((a, b) => a - b);
  if (lagRounds.length > 0) {
    const peakLag = Math.max(...rounds.map((round) => round.lagObservedSeconds), cfg.replicationLag);
    const maxPause = Math.max(...rounds.map((round) => round.pauseMs), 0);
    plan.push({
      id: nextId('REC-LAG'),
      priority: 'P0',
      category: 'lag_spike',
      title: '复制延迟突增：降速拆分 + 暂停追赶',
      trigger: `第 ${lagRounds.join('、')} 轮触发延迟保护，观测峰值约 ${r2(peakLag)}s（critical 阈值 ${t.criticalLagSeconds}s）`,
      relatedRounds: lagRounds,
      steps: [
        `立即把超限 nominal batch 按节流因子拆成更小 chunk（延迟保护及恢复阶段共 ${throttleEntries.length} 条批次拆分记录），单轮 batchSize 不得超过控制器输出值。`,
        `按延迟队列公式计算暂停：本轮最长暂停约 ${maxPause}ms，暂停期间不发起新写入，让副本持续追赶。`,
        `下一轮观测延迟降到 ${t.targetLagSeconds}s 附近、且连续 ${t.healthyStreakRequired} 轮低于 ${t.recoverLagSeconds}s 后，才按 AIMD 每轮 +${t.increaseStep} 缓慢提速。`,
        `抖动场景以观测值与 EMA 的保守值决策，禁止因单次抖动回落就恢复原固定 batch 速率。`,
        `若延迟持续 ≥ ${t.criticalLagSeconds}s 或暂停触及 ${t.maxPauseSeconds}s 上限仍不收敛，停止回填并检查复制线程、磁盘 I/O 与大事务。`,
      ],
    });
  }

  if (failoverRecords.length > 0) {
    const failover = failoverRecords[0];
    const replayKeys = failoverRecords.map((record) => record.replayedKey).filter(Boolean);
    plan.push({
      id: nextId('REC-FO'),
      priority: 'P0',
      category: 'failover',
      title: '主从切换：冻结调度 + 幂等重放在途批次',
      trigger: `第 ${failover.roundIndex} 轮发生主从切换，冷却 ${r2(failover.downtimeSeconds)}s`,
      relatedRounds: failoverRecords.map((record) => record.roundIndex),
      steps: [
        `在 ${r2(failover.downtimeSeconds)}s 切换窗口内冻结回填调度，等待新主/新从拓扑与复制位点稳定（本工具不连接数据库，需运维/DBA 在真实环境确认）。`,
        `以幂等账本和 checkpoint 为准，对在途 key${replayKeys.length ? `（${replayKeys.join('、')}）` : ''} 使用相同 batchId/chunk 重放；执行器侧用主键区间 upsert 或唯一约束保证不重复落库。`,
        `切换后节流因子重置为 ${t.failoverStartFactor} 保守慢启动，重新采样复制延迟基线，再按 AIMD 逐步恢复。`,
        '切换完成后对账：每个幂等 key 仅 commit 一次，已提交行数与游标一致，丢弃任何不确定状态的旧连接写入。',
      ],
    });
  }

  const skippedDuplicates = duplicateHandling.filter((item) => item.outcome === 'skipped_committed');
  const replayed = duplicateHandling.filter((item) => item.outcome === 'replayed_idempotently');
  if (skippedDuplicates.length > 0 || replayed.length > 0) {
    plan.push({
      id: nextId('REC-DUP'),
      priority: 'P1',
      category: 'duplicate',
      title: '重复执行：幂等键去重与对账',
      trigger: `检测到 ${skippedDuplicates.length} 次已提交重复投递、${replayed.length} 次故障后幂等重放`,
      relatedRounds: [...new Set(duplicateHandling.map((item) => item.roundIndex))].sort((a, b) => a - b),
      steps: [
        `外部重复投递命中已提交 key（${skippedDuplicates.map((item) => item.key).filter(Boolean).join('、') || '见账本'}）时直接跳过，不重复写入、不推进游标。`,
        '所有调度重试必须复用同一幂等键（batchId + chunk 或主键区间 [startRow,endRow)），禁止重试时重新切分导致键漂移。',
        '数据库侧对回填主键建唯一约束或使用 INSERT ... ON CONFLICT/ON DUPLICATE KEY UPDATE；作业侧持久化 checkpoint 与账本。',
        '恢复后按账本 commits 汇总行数并与目标总量核对，差异为 0 才宣告回填完成。',
      ],
    });
  }

  if (!deadlineReport.feasible) {
    const options = [];
    options.push(
      `安全限速计划预计耗时 ${r2(deadlineReport.elapsedSeconds)}s，deadline 为 ${r2(deadlineReport.deadlineSeconds)}s，缺口约 ${r2(deadlineReport.shortfallSeconds)}s（首个窗口外轮次：${deadlineReport.firstViolationRound ?? '未标记'}）。`,
    );
    plan.push({
      id: nextId('REC-WIN'),
      priority: 'P0',
      category: 'deadline_window',
      title: '迁移窗口不足：扩窗 / 提预算 / 分期续跑',
      trigger: '安全限速下无法在 deadline 内完成全部批次',
      relatedRounds: overLimitBatches
        .filter((entry) => entry.kind === 'deadline_window')
        .map((entry) => entry.roundIndex),
      steps: [
        `选项 A（推荐，保护副本）：将迁移窗口至少延长 ${r2(deadlineReport.shortfallSeconds)}s，并预留 20% 余量（约 ${r2(deadlineReport.shortfallSeconds * 1.2)}s），保持延迟阈值与暂停策略不变。`,
        `选项 B（需副本健康）：总工作量 ${cfg.batch.totalRows} 行 / ${r2(deadlineReport.deadlineSeconds)}s 要求平均 ≥ ${r2(deadlineReport.requiredRowsPerSecond)} 行/s；当前速率上限仅 ${r2(deadlineReport.availableRateRowsPerSecond)} 行/s，可在延迟低于 ${t.warnLagSeconds}s 时上调 writeRate 与 ioBudget 至该值以上并密切观测 lag。`,
        '选项 C（分期迁移）：在 checkpoint 处暂停，剩余批次移入下一窗口；恢复时从游标继续，幂等跳过已提交 chunk。',
        '禁止为赶 deadline 关闭延迟保护、取消暂停或让单轮 batch 超过控制器允许值。',
      ],
    });
  }

  if (stopReason === 'io_budget_exhausted') {
    plan.push({
      id: nextId('REC-IO'),
      priority: 'P0',
      category: 'io_budget',
      title: 'I/O 预算耗尽：补充预算或分批续跑',
      trigger: `累计 I/O 达到预算上限 ${cfg.ioBudget.totalIO}`,
      relatedRounds: rounds.filter((round) => round.status === 'budget_exhausted').map((round) => round.index),
      steps: [
        '停止继续发起回填写入，保留当前 checkpoint 与幂等账本。',
        '申请追加 I/O 预算或降低 ioPerRow 单位消耗（例如合并写入、调整批量）。',
        '预算恢复后从游标续跑，已提交 key 自动跳过。',
      ],
    });
  }

  plan.push({
    id: nextId('REC-BASE'),
    priority: 'P2',
    category: 'baseline',
    title: '常规运行与可观测性',
    trigger: '每轮调度的通用护栏',
    relatedRounds: [],
    steps: [
      '每轮持久化 round 决策（batchSize、pauseMs、factor、lag 观测值）与 checkpoint，便于审计和重放。',
      '将本规划器输出交给离线执行器按轮执行；本仓库代码不连接数据库，真实库连接、复制指标采集需由执行器/监控系统接入。',
      '把 replicationLag、IOPS、writeRate、deadline 作为滚动输入重新调用本规划器，形成闭环。',
    ],
  });

  return plan;
}

/**
 * 运行回填限流规划。
 * @param {object} rawInput 见 README「输入」一节。
 * @returns {object} 完整计划报告（rounds / overLimitBatches / replicaRisk / recoveryPlan ...）
 */
export function planBackfill(rawInput = {}) {
  const cfg = normalizeInput(rawInput);
  const t = cfg.thresholds;
  const random = cfg.jitter.enabled ? mulberry32(cfg.jitter.seed) : null;
  const ledger = new IdempotencyLedger();

  const eventsAtRound = new Map();
  const timedEvents = [];
  for (const event of cfg.failureEvents) {
    if (Number.isInteger(event.atRound)) {
      if (!eventsAtRound.has(event.atRound)) eventsAtRound.set(event.atRound, []);
      eventsAtRound.get(event.atRound).push(event);
    } else if (typeof event.atSeconds === 'number') {
      timedEvents.push(event);
    }
  }
  timedEvents.sort((a, b) => a.atSeconds - b.atSeconds);
  let timedEventPointer = 0;

  const rateCap = Math.min(
    cfg.writeRate,
    cfg.ioBudget.maxIOPS == null ? Number.POSITIVE_INFINITY : cfg.ioBudget.maxIOPS / cfg.ioBudget.ioPerRow,
  );

  const rounds = [];
  const overLimitBatches = [];
  const duplicateHandling = [];
  const failoverRecords = [];
  const riskTimeline = [];
  const chunkCounters = new Map();

  let cursor = 0;
  let clock = 0; // 模拟时间（秒），含写入、暂停与故障冷却
  let lag = cfg.replicationLag; // 环境真实延迟（秒）
  let lagEma = cfg.replicationLag;
  let factor = t.initialFactor;
  let healthyStreak = 0;
  let ioUsed = 0;
  let maxObservedLag = cfg.replicationLag;
  let peakRisk = riskLevel(cfg.replicationLag, t);
  let stopReason = null;
  let overLimitSeq = 0;

  const addOverLimit = (entry) => {
    overLimitSeq += 1;
    overLimitBatches.push({ id: `OL-${String(overLimitSeq).padStart(3, '0')}`, ...entry });
  };

  const resolveBatchKey = (batchId) => {
    const commit = ledger.findCommitByBatchId(batchId);
    return commit ? commit.key : null;
  };

  for (let roundIndex = 0; cursor < cfg.batch.totalRows; roundIndex += 1) {
    const appliedEvents = [];
    const roundEvents = [...(eventsAtRound.get(roundIndex) ?? [])];
    while (
      timedEventPointer < timedEvents.length &&
      timedEvents[timedEventPointer].atSeconds <= clock + EPS
    ) {
      roundEvents.push(timedEvents[timedEventPointer]);
      timedEventPointer += 1;
    }

    // ---- 故障事件注入（决策前生效） ----
    let errorBackoffSeconds = 0;
    for (const event of roundEvents) {
      if (event.type === 'lag_spike') {
        const before = lag;
        lag =
          event.lagSeconds != null
            ? Math.max(0, event.lagSeconds)
            : Math.max(0, lag + (event.deltaSeconds ?? 10));
        appliedEvents.push({
          type: 'lag_spike',
          lagBeforeSeconds: r3(before),
          lagAfterSeconds: r3(lag),
          ...(event.message ? { message: event.message } : {}),
        });
      } else if (event.type === 'failover') {
        const downtime = event.downtimeSeconds ?? 30;
        clock += downtime;
        const record = {
          roundIndex,
          type: 'failover',
          downtimeSeconds: r3(downtime),
          clockAfterSeconds: r3(clock),
          lagSecondsAfter: event.lagSecondsAfter ?? null,
          inFlightKey: null,
          replayedKey: null,
        };
        failoverRecords.push(record);
        factor = Math.min(factor, t.failoverStartFactor);
        healthyStreak = 0;
        if (event.lagSecondsAfter != null) lag = Math.max(0, event.lagSecondsAfter);
        appliedEvents.push({
          type: 'failover',
          downtimeSeconds: r3(downtime),
          ...(event.lagSecondsAfter != null ? { lagSecondsAfter: event.lagSecondsAfter } : {}),
          ...(event.message ? { message: event.message } : {}),
        });
      } else if (event.type === 'duplicate') {
        const targetKey = event.key ?? resolveBatchKey(event.batchId);
        const commit = targetKey ? ledger.commits.get(targetKey) : null;
        const outcome = commit ? 'skipped_committed' : 'unresolved';
        const record = {
          roundIndex,
          type: 'duplicate',
          batchId: event.batchId ?? commit?.batchId ?? null,
          key: targetKey,
          outcome,
          detail: commit ? '重复投递命中已提交幂等键，跳过写入' : '未找到已提交键，需人工确认',
        };
        duplicateHandling.push(record);
        if (commit) {
          ledger.duplicateSkips.push({ key: targetKey, roundIndex });
        }
        appliedEvents.push({ type: 'duplicate', outcome, key: targetKey, batchId: record.batchId });
      } else if (event.type === 'error') {
        errorBackoffSeconds += event.backoffSeconds ?? 2;
        appliedEvents.push({
          type: 'error',
          backoffSeconds: event.backoffSeconds ?? 2,
          ...(event.message ? { message: event.message } : {}),
        });
      }
    }

    // ---- 延迟观测（含抖动）与平滑 ----
    const observedLag = random ? applyJitter(lag, random, cfg.jitter.amplitude) : lag;
    lagEma = lagEma * 0.5 + observedLag * 0.5;
    const pauseLag = Math.max(observedLag, lagEma); // 暂停决策取保守值
    const risk = riskLevel(observedLag, t);
    peakRisk = higherRisk(peakRisk, risk);
    maxObservedLag = Math.max(maxObservedLag, observedLag);

    // ---- AIMD 反馈控制 ----
    const guards = [];
    if (observedLag >= t.criticalLagSeconds) {
      factor = Math.max(t.minFactor, factor * t.decreaseFactorCritical);
      healthyStreak = 0;
      guards.push('lag_critical');
    } else if (observedLag >= t.warnLagSeconds) {
      factor = Math.max(t.minFactor, factor * t.decreaseFactorWarn);
      healthyStreak = 0;
      guards.push('lag_warning');
    } else if (observedLag <= t.recoverLagSeconds) {
      healthyStreak += 1;
      if (healthyStreak >= t.healthyStreakRequired) {
        factor = Math.min(1, factor + t.increaseStep);
      }
    }
    if (cfg.ioBudget.maxIOPS != null && cfg.ioBudget.maxIOPS / cfg.ioBudget.ioPerRow < cfg.writeRate) {
      guards.push('io_rate_cap');
    }

    // ---- 本轮 batch 身份与请求大小 ----
    const nominalIndex = Math.floor(cursor / cfg.batch.size);
    const nominalBatchId = `B-${String(nominalIndex + 1).padStart(4, '0')}`;
    const offsetInBatch = cursor - nominalIndex * cfg.batch.size;
    const requestedSize = Math.min(cfg.batch.size - offsetInBatch, cfg.batch.totalRows - cursor);
    const chunkNo = (chunkCounters.get(nominalBatchId) ?? 0) + 1;
    chunkCounters.set(nominalBatchId, chunkNo);
    const idempotencyKey = `${nominalBatchId}#c${chunkNo}`;
    const cursorBefore = cursor;

    // ---- 批次大小决策：因子缩放 + 下限/上限 + I/O 总量预算 ----
    let batchSize = clamp(Math.round(requestedSize * factor), t.minBatchRows, requestedSize);
    let ioBudgetShrink = false;
    if (cfg.ioBudget.totalIO != null) {
      const remainingIO = cfg.ioBudget.totalIO - ioUsed;
      const maxRowsByIO = Math.floor(remainingIO / cfg.ioBudget.ioPerRow);
      if (batchSize > maxRowsByIO) {
        batchSize = Math.max(0, maxRowsByIO);
        ioBudgetShrink = true;
      }
      if (batchSize < t.minBatchRows) {
        stopReason = 'io_budget_exhausted';
        addOverLimit({
          roundIndex,
          kind: 'io_budget',
          severity: 'critical',
          batchId: nominalBatchId,
          key: idempotencyKey,
          requestedSize,
          allowedSize: 0,
          limit: cfg.ioBudget.totalIO,
          observedLagSeconds: r2(observedLag),
          action: 'stop_and_request_more_io_budget',
          detail: `I/O 预算剩余 ${r2(remainingIO)} 单位，不足最小 chunk ${t.minBatchRows} 行`,
        });
        rounds.push({
          index: roundIndex,
          batchId: nominalBatchId,
          chunkIndex: chunkNo,
          idempotencyKey,
          startRow: cursorBefore,
          endRow: cursorBefore,
          requestedBatchSize: requestedSize,
          batchSize: 0,
          throttleFactor: r4(factor),
          writeRateRowsPerSecond: r2(rateCap),
          writeSeconds: 0,
          pacingPauseSeconds: 0,
          backoffSeconds: 0,
          pauseSeconds: 0,
          pauseMs: 0,
          cycleSeconds: 0,
          elapsedSeconds: r3(clock),
          lagObservedSeconds: r3(observedLag),
          lagSmoothedSeconds: r3(lagEma),
          lagAfterSeconds: r3(lag),
          risk,
          guards: [...guards, 'io_budget_exhausted'],
          events: appliedEvents,
          status: 'budget_exhausted',
          replayed: false,
          withinDeadline: clock <= cfg.deadlineSeconds + EPS,
          ledger: { key: idempotencyKey, claim: 'not_claimed', committed: false, replayed: false },
          actions: ['I/O 预算耗尽，本轮不发起写入并终止规划'],
        });
        riskTimeline.push({ roundIndex, lagSeconds: r3(observedLag), level: risk });
        break;
      }
    }

    const writeSeconds = batchSize / rateCap;
    const pauseNeeded = computePauseSeconds({
      lagSeconds: pauseLag,
      batchSize,
      writeRate: rateCap,
      drainRate: cfg.replicaDrainRate,
      targetLagSeconds: t.targetLagSeconds,
    });
    const pacingPauseSeconds = clamp(Math.max(t.minPauseSeconds, pauseNeeded), 0, t.maxPauseSeconds);
    const pauseCapped = pauseNeeded > t.maxPauseSeconds;
    const pauseSeconds = pacingPauseSeconds + errorBackoffSeconds;
    const cycleSeconds = writeSeconds + pauseSeconds;

    // ---- 幂等认领（重复执行检测） ----
    const claim = ledger.claim(idempotencyKey, {
      roundIndex,
      batchId: nominalBatchId,
      chunkIndex: chunkNo,
      startRow: cursorBefore,
      endRow: cursorBefore + batchSize,
      rows: batchSize,
    });
    if (claim.status === 'already_committed') {
      duplicateHandling.push({
        roundIndex,
        type: 'duplicate',
        batchId: nominalBatchId,
        key: idempotencyKey,
        outcome: 'skipped_committed',
        detail: '轮次键已提交，规划器跳过该轮',
      });
      ledger.duplicateSkips.push({ key: idempotencyKey, roundIndex });
      rounds.push(buildRoundRecord({
        roundIndex, nominalBatchId, chunkNo, idempotencyKey, cursorBefore, requestedSize,
        batchSize: 0, factor, rateCap, writeSeconds: 0, pacingPauseSeconds: 0, errorBackoffSeconds,
        pauseSeconds: 0, cycleSeconds: 0, clock, observedLag, lagEma, lag, risk, guards,
        appliedEvents, status: 'skipped_duplicate', replayed: false, claimStatus: claim.status,
        actions: ['幂等键已提交，跳过重复轮次'],
      }));
      riskTimeline.push({ roundIndex, lagSeconds: r3(observedLag), level: risk });
      continue;
    }

    // ---- 主从切换：在途批次中断后用同一 key 幂等重放 ----
    let replayed = false;
    let status = 'executed';
    const failoverEvent = appliedEvents.find((event) => event.type === 'failover');
    if (failoverEvent) {
      ledger.markInterrupted(idempotencyKey);
      const reclaim = ledger.claim(idempotencyKey, {
        roundIndex,
        batchId: nominalBatchId,
        chunkIndex: chunkNo,
        startRow: cursorBefore,
        endRow: cursorBefore + batchSize,
        rows: batchSize,
      });
      if (reclaim.status === 'reclaimed') {
        replayed = true;
        status = 'replayed_after_failover';
        const record = failoverRecords.find((item) => item.roundIndex === roundIndex);
        if (record) {
          record.inFlightKey = idempotencyKey;
          record.replayedKey = idempotencyKey;
        }
        duplicateHandling.push({
          roundIndex,
          type: 'failover_replay',
          batchId: nominalBatchId,
          key: idempotencyKey,
          outcome: 'replayed_idempotently',
          detail: '切换中断在途批次，使用同一幂等键重放并只提交一次',
        });
      }
    }

    // ---- 推进模拟时钟、复制延迟队列与游标 ----
    clock += cycleSeconds;
    lag = Math.max(
      0,
      lag + batchSize / cfg.replicaDrainRate - writeSeconds - pauseSeconds,
    );
    ioUsed += batchSize * cfg.ioBudget.ioPerRow;
    cursor += batchSize;
    ledger.commit(idempotencyKey, {
      roundIndex,
      batchId: nominalBatchId,
      chunkIndex: chunkNo,
      startRow: cursorBefore,
      endRow: cursor,
      rows: batchSize,
      replayed,
      pauseMs: Math.round(pauseSeconds * 1000),
    });

    const withinDeadline = clock <= cfg.deadlineSeconds + EPS;
    const actions = [];
    if (guards.includes('lag_critical')) {
      actions.push(`延迟 critical：batch 缩至 ${batchSize} 行，暂停 ${Math.round(pauseSeconds * 1000)}ms`);
    } else if (guards.includes('lag_warning')) {
      actions.push(`延迟告警：batch 缩至 ${batchSize} 行，暂停 ${Math.round(pauseSeconds * 1000)}ms`);
    } else {
      actions.push(`健康轮：batch ${batchSize} 行，暂停 ${Math.round(pauseSeconds * 1000)}ms`);
    }
    if (replayed) actions.push('主从切换后幂等重放在途批次');
    if (errorBackoffSeconds > 0) actions.push(`故障退避额外 ${r2(errorBackoffSeconds)}s`);
    if (!withinDeadline) actions.push('本轮结束时间超出 deadline，计入窗口外批次');

    // ---- 超限批次输出 ----
    if (batchSize < requestedSize) {
      const lagDriven = guards.includes('lag_critical') || guards.includes('lag_warning');
      addOverLimit({
        roundIndex,
        kind: lagDriven ? 'replication_lag' : ioBudgetShrink ? 'io_budget' : 'throttled_batch',
        severity: risk,
        batchId: nominalBatchId,
        key: idempotencyKey,
        requestedSize,
        allowedSize: batchSize,
        limit: lagDriven ? (risk === 'critical' ? t.criticalLagSeconds : t.warnLagSeconds) : null,
        observedLagSeconds: r2(observedLag),
        pauseMs: Math.round(pauseSeconds * 1000),
        action: 'split_batch_and_backoff',
        detail: `名义请求 ${requestedSize} 行，控制器允许 ${batchSize} 行（factor=${r4(factor)}）`,
      });
    }
    if (pauseCapped) {
      addOverLimit({
        roundIndex,
        kind: 'replica_pause_cap',
        severity: 'high',
        batchId: nominalBatchId,
        key: idempotencyKey,
        requestedSize: batchSize,
        allowedSize: batchSize,
        limit: t.maxPauseSeconds,
        observedLagSeconds: r2(observedLag),
        pauseMs: Math.round(pacingPauseSeconds * 1000),
        action: 'pause_capped_monitor_replica',
        detail: `理论追赶暂停 ${r2(pauseNeeded)}s 超过上限 ${t.maxPauseSeconds}s，延迟可能无法本轮收敛`,
      });
    }
    if (!withinDeadline) {
      addOverLimit({
        roundIndex,
        kind: 'deadline_window',
        severity: 'high',
        batchId: nominalBatchId,
        key: idempotencyKey,
        requestedSize,
        allowedSize: batchSize,
        limit: cfg.deadlineSeconds,
        observedLagSeconds: r2(observedLag),
        pauseMs: Math.round(pauseSeconds * 1000),
        elapsedSeconds: r3(clock),
        overrunSeconds: r3(clock - cfg.deadlineSeconds),
        action: 'flag_outside_migration_window',
        detail: `本轮预计结束于 ${r2(clock)}s，超出 deadline ${r2(cfg.deadlineSeconds)}s`,
      });
    }

    rounds.push(buildRoundRecord({
      roundIndex, nominalBatchId, chunkNo, idempotencyKey, cursorBefore, requestedSize,
      batchSize, factor, rateCap, writeSeconds, pacingPauseSeconds, errorBackoffSeconds,
      pauseSeconds, cycleSeconds, clock, observedLag, lagEma, lag, risk, guards,
      appliedEvents, status, replayed, claimStatus: claim.status, withinDeadline, actions,
    }));
    riskTimeline.push({ roundIndex, lagSeconds: r3(observedLag), level: risk });
  }

  const elapsedSeconds = r3(clock);
  const feasible =
    stopReason === null && cursor >= cfg.batch.totalRows && clock <= cfg.deadlineSeconds + EPS;
  const deadlineReport = {
    mode: cfg.deadlineMode,
    deadlineSeconds: r3(cfg.deadlineSeconds),
    elapsedSeconds,
    slackSeconds: r3(cfg.deadlineSeconds - clock),
    shortfallSeconds: r3(Math.max(0, clock - cfg.deadlineSeconds)),
    feasible,
    totalRows: cfg.batch.totalRows,
    requiredRowsPerSecond: r2(cfg.batch.totalRows / Math.max(cfg.deadlineSeconds, EPS)),
    availableRateRowsPerSecond: r2(rateCap),
    rateHeadroomRowsPerSecond: r2(rateCap - cfg.batch.totalRows / Math.max(cfg.deadlineSeconds, EPS)),
    firstViolationRound: overLimitBatches.find((entry) => entry.kind === 'deadline_window')?.roundIndex ?? null,
    stopReason,
  };

  const fullNominalBatches = Math.floor(cursor / cfg.batch.size);
  const partialNominal = cursor > fullNominalBatches * cfg.batch.size ? 1 : 0;
  const nominalBatchesCompleted = Math.min(
    cfg.batch.nominalBatchCount,
    fullNominalBatches + partialNominal,
  );

  const maxCycleEndLag = rounds.reduce((max, round) => Math.max(max, round.lagAfterSeconds), cfg.replicationLag);
  const deadlineEntries = overLimitBatches.filter((entry) => entry.kind === 'deadline_window');
  const recoveryPlan = buildRecoveryPlan({
    cfg, rounds, overLimitBatches, duplicateHandling, failoverRecords, deadlineReport, stopReason,
  });

  const assessmentParts = [];
  assessmentParts.push(`峰值观测延迟 ${r2(maxObservedLag)}s，风险等级 ${peakRisk}`);
  if (peakRisk === 'critical') {
    assessmentParts.push('出现超过 critical 阈值的延迟突增，控制器已乘性降速并插入追赶暂停');
  } else if (peakRisk === 'high') {
    assessmentParts.push('延迟进入告警区，控制器已降速');
  } else {
    assessmentParts.push('延迟整体可控');
  }
  if (deadlineEntries.length > 0) {
    assessmentParts.push(`${deadlineEntries.length} 个轮次超出迁移窗口，需按恢复计划扩窗/提预算/分期`);
  }
  if (failoverRecords.length > 0) assessmentParts.push('发生主从切换，已安排冷却与幂等重放');
  if (duplicateHandling.some((item) => item.outcome === 'skipped_committed')) {
    assessmentParts.push('重复执行已由幂等账本拦截');
  }

  return {
    meta: {
      schemaVersion: SCHEMA_VERSION,
      generatedAt: new Date(cfg.now).toISOString(),
      nodeVersion: process.version,
      offlinePlanner: true,
      databaseConnected: false,
      note: '离线规划/仿真结果，不连接数据库；真实执行需执行器落地幂等与监控。',
    },
    input: {
      batch: cfg.batch,
      writeRate: cfg.writeRate,
      replicationLag: cfg.replicationLag,
      ioBudget: cfg.ioBudget,
      deadlineSeconds: cfg.deadlineSeconds,
      deadlineMode: cfg.deadlineMode,
      replicaDrainRate: cfg.replicaDrainRate,
      jitter: cfg.jitter,
      thresholds: t,
      failureEventCount: cfg.failureEvents.length,
      failureEvents: cfg.failureEvents.map((event) => ({ ...event })),
    },
    summary: {
      totalRows: cfg.batch.totalRows,
      nominalBatchSize: cfg.batch.size,
      nominalBatchCount: cfg.batch.nominalBatchCount,
      nominalBatchesCompleted,
      roundsScheduled: rounds.length,
      rowsWritten: cursor,
      remainingRows: Math.max(0, cfg.batch.totalRows - cursor),
      completionPercent: r1((cursor / cfg.batch.totalRows) * 100),
      elapsedSeconds,
      deadlineSeconds: r3(cfg.deadlineSeconds),
      feasible,
      stopReason,
      rateCapRowsPerSecond: r2(rateCap),
      maxObservedLagSeconds: r2(maxObservedLag),
      maxCycleEndLagSeconds: r2(maxCycleEndLag),
      peakRisk,
      overLimitCount: overLimitBatches.length,
      duplicateEventCount: duplicateHandling.length,
      failoverCount: failoverRecords.length,
    },
    rounds,
    overLimitBatches,
    replicaRisk: {
      thresholds: {
        warnLagSeconds: t.warnLagSeconds,
        criticalLagSeconds: t.criticalLagSeconds,
        targetLagSeconds: t.targetLagSeconds,
        recoverLagSeconds: t.recoverLagSeconds,
      },
      maxObservedLagSeconds: r2(maxObservedLag),
      maxCycleEndLagSeconds: r2(maxCycleEndLag),
      peakLevel: peakRisk,
      jitter: cfg.jitter,
      timeline: riskTimeline,
      assessment: assessmentParts.join('；') + '。',
    },
    duplicateHandling,
    failovers: failoverRecords.map((record) => ({ ...record })),
    deadline: deadlineReport,
    recoveryPlan,
    ledger: ledger.toReport(),
  };
}

function r4(value) {
  return Math.round(value * 10000) / 10000;
}

function buildRoundRecord(params) {
  const {
    roundIndex, nominalBatchId, chunkNo, idempotencyKey, cursorBefore, requestedSize,
    batchSize, factor, rateCap, writeSeconds, pacingPauseSeconds, errorBackoffSeconds,
    pauseSeconds, cycleSeconds, clock, observedLag, lagEma, lag, risk, guards,
    appliedEvents, status, replayed, claimStatus, withinDeadline, actions,
  } = params;
  return {
    index: roundIndex,
    batchId: nominalBatchId,
    chunkIndex: chunkNo,
    idempotencyKey,
    startRow: cursorBefore,
    endRow: cursorBefore + batchSize,
    requestedBatchSize: requestedSize,
    batchSize,
    throttleFactor: r4(factor),
    writeRateRowsPerSecond: r2(rateCap),
    writeSeconds: r3(writeSeconds),
    pacingPauseSeconds: r3(pacingPauseSeconds),
    backoffSeconds: r3(errorBackoffSeconds),
    pauseSeconds: r3(pauseSeconds),
    pauseMs: Math.round(pauseSeconds * 1000),
    cycleSeconds: r3(cycleSeconds),
    elapsedSeconds: r3(clock),
    lagObservedSeconds: r3(observedLag),
    lagSmoothedSeconds: r3(lagEma),
    lagAfterSeconds: r3(lag),
    risk,
    guards,
    events: appliedEvents,
    status,
    replayed: Boolean(replayed),
    withinDeadline: withinDeadline ?? clock <= 0,
    ledger: { key: idempotencyKey, claim: claimStatus ?? 'claimed', committed: status !== 'skipped_duplicate', replayed: Boolean(replayed) },
    actions: actions ?? [],
  };
}

/** 生成面向终端阅读的中文文本报告。 */
export function formatTextReport(report) {
  const lines = [];
  const s = report.summary;
  lines.push('================ 在线回填限流器规划报告 ================');
  lines.push(`离线规划（不连接数据库）  schema=${report.meta.schemaVersion}  node=${report.meta.nodeVersion}`);
  lines.push('');
  lines.push('--- 输入摘要 ---');
  lines.push(
    `batch=${report.input.batch.size} 行/固定批次，共 ${report.input.batch.nominalBatchCount} 个名义批次（${report.input.batch.totalRows} 行）`,
  );
  lines.push(
    `writeRate≤${report.input.writeRate} 行/s；ioBudget=${JSON.stringify(report.input.ioBudget)}；` +
      `初始 lag=${report.input.replicationLag}s；deadline=${report.deadline.deadlineSeconds}s（${report.deadline.mode}）；` +
      `副本排空速率假设=${report.input.replicaDrainRate} 行/s；jitter=${report.input.jitter.enabled ? `on(seed=${report.input.jitter.seed},±${report.input.jitter.amplitude * 100}%)` : 'off'}`,
  );
  const eventSummary = (report.input.failureEvents ?? [])
    .map((event) => `${event.type}${Number.isInteger(event.atRound) ? `@round${event.atRound}` : event.atSeconds != null ? `@${event.atSeconds}s` : ''}`)
    .join(', ');
  lines.push(`故障事件 ${report.input.failureEventCount} 个${eventSummary ? `：${eventSummary}` : '：无'}`);
  lines.push('');
  lines.push('--- 结论摘要 ---');
  lines.push(
    `可行=${s.feasible ? '是' : '否'}；完成 ${s.rowsWritten}/${s.totalRows} 行（${s.completionPercent}%），` +
      `轮次 ${s.roundsScheduled}，模拟耗时 ${s.elapsedSeconds}s / 窗口 ${s.deadlineSeconds}s`,
  );
  lines.push(
    `峰值延迟 ${s.maxObservedLagSeconds}s，副本风险=${s.peakRisk}；超限记录 ${s.overLimitCount}；` +
      `重复处理 ${s.duplicateEventCount}；主从切换 ${s.failoverCount}`,
  );
  if (!s.feasible) {
    lines.push(
      `窗口缺口约 ${report.deadline.shortfallSeconds}s；要求平均 ${report.deadline.requiredRowsPerSecond} 行/s，` +
        `当前上限 ${report.deadline.availableRateRowsPerSecond} 行/s`,
    );
  }
  lines.push('');
  lines.push('--- 每轮决策（round | batch#chunk | size | pause | lag 观测→结束 | risk | status） ---');
  for (const round of report.rounds) {
    const eventTags = round.events.map((event) => event.type).join(',');
    lines.push(
      `#${String(round.index).padStart(2, '0')} ${round.idempotencyKey.padEnd(12)} ` +
        `size=${String(round.batchSize).padStart(5)}/${String(round.requestedBatchSize).padStart(5)} ` +
        `pause=${String(round.pauseMs).padStart(7)}ms ` +
        `lag=${round.lagObservedSeconds}→${round.lagAfterSeconds}s ` +
        `${round.risk.padEnd(8)} ${round.status}${eventTags ? ` [${eventTags}]` : ''}`,
    );
  }
  lines.push('');
  lines.push(`--- 副本风险 ---`);
  lines.push(report.replicaRisk.assessment);
  lines.push('');
  lines.push(`--- 超限批次（${report.overLimitBatches.length}） ---`);
  if (report.overLimitBatches.length === 0) lines.push('无超限批次。');
  for (const item of report.overLimitBatches) {
    lines.push(
      `[${item.id}] round#${item.roundIndex} ${item.kind} ${item.batchId} key=${item.key} ` +
        `请求=${item.requestedSize} 允许=${item.allowedSize}${item.observedLagSeconds != null ? ` lag=${item.observedLagSeconds}s` : ''} ` +
        `动作=${item.action}`,
    );
    if (item.detail) lines.push(`    └ ${item.detail}`);
  }
  lines.push('');
  lines.push(`--- 重复/切换处理 ---`);
  if (report.duplicateHandling.length === 0 && report.failovers.length === 0) {
    lines.push('无重复执行或主从切换事件。');
  }
  for (const item of report.duplicateHandling) {
    lines.push(`- round#${item.roundIndex} ${item.outcome} key=${item.key ?? '(未解析)'} ${item.detail ?? ''}`);
  }
  for (const item of report.failovers) {
    lines.push(
      `- failover round#${item.roundIndex} 冷却=${item.downtimeSeconds}s 在途=${item.inFlightKey ?? '-'} 重放=${item.replayedKey ?? '-'}`,
    );
  }
  lines.push('');
  lines.push(`--- 恢复计划（${report.recoveryPlan.length} 项） ---`);
  for (const action of report.recoveryPlan) {
    lines.push(`[${action.priority}] ${action.id} ${action.title}`);
    lines.push(`    触发：${action.trigger}`);
    action.steps.forEach((step, index) => lines.push(`    ${index + 1}. ${step}`));
  }
  lines.push('======================================================');
  return lines.join('\n');
}

export default {
  SCHEMA_VERSION,
  DEFAULT_THRESHOLDS,
  IdempotencyLedger,
  mulberry32,
  applyJitter,
  riskLevel,
  computePauseSeconds,
  normalizeInput,
  planBackfill,
  formatTextReport,
};
