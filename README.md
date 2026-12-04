# database-backfill-throttle-validator

在线回填限流器：输入 batch、写入速率、复制延迟、I/O 预算、deadline 和故障事件，
计算**每轮 batch 大小与暂停时间**，输出**超限批次、副本风险和恢复计划**。

> **本项目是离线规划 / 确定性仿真工具，不连接数据库、不连接复制拓扑、不执行真实 SQL。**
> 所有“执行”都是基于输入参数的计算与状态模拟；真实落地由外部执行器按报告调度并接入监控。

运行环境：Node.js `>= 24.16.0`（开发与验证版本 `v24.16.0`），**零第三方依赖**，ESM。

## 为什么需要它

在线回填按固定 batch 推进。复制延迟突然升高时：

- 继续按原速率写入 → 只读副本持续落后，延迟可能击穿告警/临界阈值；
- 把速率压得过低 → 回填耗时超过迁移 deadline，错过切换窗口。

本工具用反馈控制在“副本安全”和“迁移窗口”之间给出可审计、可复现的逐轮方案，
并在安全限速仍无法满足 deadline 时量化缺口、给出扩窗 / 提预算 / 分期续跑的恢复计划，
而不是静默牺牲副本安全。

## 能力概览

- 每轮决策：`batchSize`、`pauseMs`、`writeRateRowsPerSecond`、`throttleFactor`、延迟观测/预测、风险等级。
- AIMD 反馈控制：延迟告警乘性降速、恢复后加性提速，配合连续健康轮次迟滞抗抖动。
- 复制延迟队列模型：按副本排空速率解析“追赶暂停”时长。
- 延迟抖动：确定性种子 PRNG（可复现）+ 乘性抖动，暂停决策取观测值与 EMA 的保守值。
- 故障事件处理：
  - `lag_spike` 延迟突增：注入延迟 → critical 降速、拆分 batch、长暂停追赶；
  - `failover` 主从切换：切换冷却、节流重置慢启动、在途批次用同一幂等键重放；
  - `duplicate` 重复执行：幂等账本命中已提交键即跳过；
  - `error` 瞬时故障：额外退避暂停。
- 幂等账本 `IdempotencyLedger`：`claim / markInterrupted / claim(reclaimed) / commit`，键为 `B-xxxx#cN`。
- 三类核心输出：
  - `overLimitBatches`：`replication_lag`、`throttled_batch`、`deadline_window`、`io_budget`、`replica_pause_cap`；
  - `replicaRisk`：阈值、峰值、逐轮时间线与文字评估；
  - `recoveryPlan`：P0/P1/P2 分级、带具体数字与关联轮次的操作步骤。
- CLI 支持 JSON / 中文文本输出、stdin、`--strict` 不可行退出码；附带 4 个示例场景。

## 快速开始

```bash
# 运行全部测试（用户要求的验证命令）
node --test

# 或
npm test

# 运行四个示例场景并打印中文报告
npm run demo

# JSON 规划报告
node bin/backfill-limit.js --input examples/lag-spike.json

# 中文文本报告；也支持位置参数
node bin/backfill-limit.js examples/window-short.json --text

# 从 stdin 读取
cat examples/failover.json | node bin/backfill-limit.js --text

# 窗口不足 / 预算耗尽时以退出码 1 结束（便于 CI 卡点）
node bin/backfill-limit.js --input examples/window-short.json --strict

# 帮助
node bin/backfill-limit.js --help
```

## 输入 Schema

顶层 JSON 对象，六个核心输入对应题目要求：

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `batch` | `{ size, totalBatches }` 或数字 | 固定批次行数 `size` 与批次数；也可用 `{ size, totalRows }` 直接给总行数 |
| `writeRate` | `number` | 主库回填写入速率上限，单位 行/秒 |
| `replicationLag` | `number` | 当前复制延迟，单位秒 |
| `ioBudget` | `{ maxIOPS, ioPerRow, totalIO }` | `maxIOPS` 为 I/O 速率预算（换算成行/s 上限）；`totalIO` 为可选总量预算，耗尽即停止 |
| `deadline` | `{ remainingSeconds }` / 数字 / ISO 时间字符串 / `"30m"` 时长 | 迁移截止窗口 |
| `failureEvents` | `Event[]` | 故障事件列表，可为空数组 |

可选调优字段：

| 字段 | 默认 | 说明 |
| --- | --- | --- |
| `jitter` | `{ enabled: true, seed: 20261205, amplitude: 0.1 }` | 延迟抖动开关、种子、幅度（±比例）；设 `false` 关闭 |
| `replicaDrainRate` | `writeRate * 0.9` | 副本每秒可应用行数，用于延迟队列仿真 |
| `tuning` | 见 `DEFAULT_THRESHOLDS` | 阈值与 AIMD 参数（`warnLagSeconds=5`、`criticalLagSeconds=15`、`targetLagSeconds=1` 等） |
| `now` | `Date.now()` | 绝对 deadline 计算基准（毫秒），测试可固定 |

故障事件：

```json
[
  { "type": "lag_spike", "atRound": 3, "lagSeconds": 28 },
  { "type": "failover", "atRound": 2, "downtimeSeconds": 15, "lagSecondsAfter": 10 },
  { "type": "duplicate", "atRound": 4, "batchId": "B-0002" },
  { "type": "error", "atRound": 5, "backoffSeconds": 2, "message": "连接闪断" }
]
```

- `type` 支持别名：`lag-spike/spike`、`switchover/primary_switch/master_switch`、`duplicate_execution/redelivery` 等。
- 时序定位：`atRound` 为轮次下标（从 0 开始）；也支持 `atSeconds` 按模拟时间触发。
- `duplicate` 可用 `batchId`（名义批次，自动解析其已提交的 `key`）或显式 `key`。

## 输出结构

`planBackfill(input)` 与 CLI JSON 输出的主要字段：

- `meta`：版本、Node 版本、`offlinePlanner: true`、`databaseConnected: false`。
- `summary`：总行数、名义批次/完成数、轮次数、已写行数、完成百分比、模拟耗时、
  `feasible`、速率上限、峰值延迟、峰值风险、各类计数。
- `rounds[]`：每轮的 `idempotencyKey`、`batchId`/`chunkIndex`、`requestedBatchSize`/`batchSize`、
  `throttleFactor`、`writeRateRowsPerSecond`、`writeSeconds`、`pauseMs`/`pauseSeconds`、
  `elapsedSeconds`、`lagObservedSeconds`/`lagSmoothedSeconds`/`lagAfterSeconds`、
  `risk`、`guards`、`events`、`status`（`executed` / `replayed_after_failover` / `skipped_duplicate` / `budget_exhausted`）、`ledger`、`actions`。
- `overLimitBatches[]`：超限批次记录（含请求/允许大小、阈值、观测延迟、暂停、动作与原因）。
- `replicaRisk`：阈值、峰值、`timeline[]` 与中文评估。
- `duplicateHandling[]`：重复跳过 / 故障重放记录及结果。
- `failovers[]`：切换轮次、冷却时长、在途键与重放键。
- `deadline`：窗口、耗时、`shortfallSeconds`、`requiredRowsPerSecond`、`availableRateRowsPerSecond`、
  `rateHeadroomRowsPerSecond`、`firstViolationRound`、`feasible`。
- `recoveryPlan[]`：`{ id, priority, category, title, trigger, relatedRounds, steps[] }`。
- `ledger`：`commits[]`（每键一条）、`duplicateSkips[]`、`reclaims[]`、`interruptions[]`。

## 算法要点

1. **延迟队列模型**：副本以 `drainRate` 行/s 持续追赶。一轮写入 `n` 行、写入耗时 `w = n / r`
   （`r = min(writeRate, ioBudget.maxIOPS / ioPerRow)`），暂停 `p` 秒后：
   `L_end = max(0, L_start + n/drainRate - w - p)`。令 `L_end = targetLag`，
   解得 `p = L_start + n/drainRate - n/r - targetLag`，再经 `[minPause, maxPause]` 截断。
2. **AIMD 控制**：观测延迟 ≥ `criticalLagSeconds` → 因子 ×0.25；≥ `warnLagSeconds` → ×0.5；
   ≤ `recoverLagSeconds` 且连续 `healthyStreakRequired`（默认 2）轮 → 因子 +0.15（封顶 1）。
   因子作用于当前名义批次的剩余行数，得到本轮 chunk；批次被拆成多个 chunk 时共享 `batchId`
   （`B-0004`）并递增 `chunkIndex`（`#c1`、`#c2` …），键稳定可重放。
3. **抖动处理**：`mulberry32(seed)` 产生确定性序列，观测延迟 = 真实延迟 × (1 ± amplitude)；
   阈值判定用观测值（安全优先），暂停时长用 `max(观测, EMA)` 防止抖动导致暂停不足。
4. **故障与幂等**：切换时增加冷却时钟、因子重置为 `failoverStartFactor`；在途 key 经历
   `claimed → interrupted → reclaimed → committed`，重放复用同一 key，账本保证唯一 commit；
   外部重复投递命中已提交 key 直接跳过且不推进游标。
5. **Deadline 平衡**：规划器始终给出完整的安全调度，然后比较累计模拟耗时与 deadline；
   越界轮次进入 `overLimitBatches(kind=deadline_window)`，并计算缺口秒数与
   `totalRows / deadline` 的所需平均速率。恢复计划给出三个选项：
   A. 延长窗口（缺口 + 20% 余量，推荐）；B. 延迟健康时上调 `writeRate`/`ioBudget` 至所需速率；
   C. 在 checkpoint 分期续跑。明确禁止为赶窗口关闭延迟保护。

## 测试覆盖

`test/rate-limiter.test.js` 使用 Node 内置 `node:test` + `node:assert/strict`，共 17 个用例，
三个必测场景均有独立端到端断言：

- **延迟突增** `examples/lag-spike.json` 同构输入：第 3 轮注入 28s 延迟 → `critical`，
  batch 1000→250、暂停约 27014ms（健康轮仅 200ms），下一轮延迟回到 1s；
  输出 `replication_lag` 超限批次、`critical` 风险与 lag 恢复计划；账本行数=8000 且键唯一；
  同输入两次规划轮次决策完全一致。
- **窗口不足** `examples/window-short.json`：120 行/s 对 20s 窗口、5000 行；
  `feasible=false`、缺口约 30s、所需速率 250 > 上限 120；6 个 `deadline_window` 批次；
  恢复计划包含延长窗口、提升速率到 250 行/s、分期续跑。
- **主从切换** `examples/failover.json` 同构输入：15s 冷却、第 2 轮 `B-0003#c1`
  中断后幂等重放、该键仅一条 commit 且 `replayed=true`、记录 1 次 interruption/reclaim；
  恢复计划包含切换冷却与幂等重放步骤；时间单调。
- 额外覆盖：重复投递跳过（`B-0001#c1`）、账本状态机语义、抖动确定性/有界/异种子差异、
  I/O 预算（`maxIOPS` 收紧速率上限、`totalIO` 耗尽停止）、
  `computePauseSeconds`/`riskLevel`/时长解析、CLI JSON/文本/`--strict` 退出码/`--help`、README 约定。

运行：

```bash
node --test
```

## 目录结构

```
bin/backfill-limit.js          # CLI 入口（JSON / 文本 / stdin / --strict）
src/backfill-limiter.js        # 核心：输入规范化、控制器、延迟仿真、幂等账本、报告与文本格式化
examples/lag-spike.json         # 场景：复制延迟突增
examples/window-short.json      # 场景：迁移窗口不足
examples/failover.json          # 场景：主从切换 + 重复投递
examples/jitter-duplicate.json  # 场景：抖动 + 突增 + 重复
examples/demo.mjs               # 批量运行示例并打印报告
test/rate-limiter.test.js       # node:test 测试套件
```

## 接入真实环境的边界

本仓库刻意不包含数据库驱动或连接配置。真实落地时建议：

1. 外部执行器读取报告 `rounds`，按 `idempotencyKey` 对应的主键区间执行
   `INSERT ... ON CONFLICT/ON DUPLICATE KEY UPDATE`（或等价 upsert）。
2. 监控系统采集真实 `replicationLag`、IOPS、写入速率，作为下一轮 `planBackfill` 的滚动输入形成闭环。
3. 持久化 `ledger` 与 checkpoint（游标），使进程重启、主从切换、重复调度都能安全续跑。
4. 恢复计划中的运维动作（确认拓扑、延长窗口、追加 I/O 预算）由运维/DBA 在真实系统执行。

## License

MIT
