/**
 * 端到端演示 / 验收命令：`npm run demo`
 *
 * 本脚本会以【独立子进程】方式启动：
 *   1 个发布目标（18721，独立数据目录）
 *   1 个队列服务（18720，独立数据目录，租约 TTL=3s）
 *   若干独立工作进程（普通工人 / exit-first 故障工人 / freeze-first 冻结工人）
 * 然后用 HTTP 接口驱动四个场景并逐项断言：
 *   S1 并行构建：同渠道 3 作业由 3 个工作进程并行，构建区间重叠
 *   S2 租约换手：工人领取后进程退出；旧租约的迟到交付被队列 409 拒绝；
 *                租约到期后其他进程接手并完成激活
 *   S3 回执丢失：目标激活落盘后自杀；重启目标后队列通过查询找回回执并确认；
 *                再重启队列，已持久化结果仍可查、后续版本继续发布、履历不重复
 *   S4 渠道背压：backlog 额度=2；队首冻结时两份后继结果先被接收并填满额度，
 *                新作业暂停领取、其他渠道照常；超时队首被接手交付；解除积压后
 *                严格按受理顺序 bl-2 > bl-3 > bl-1 > bl-4 逐版激活
 *
 * 正常运行演示内部计时约 21s、`npm run demo` 墙钟约 24s（含 tsc 构建；依赖安装时间另计），
 * 脚本内置 75s 硬预算兜底。
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { mkdirSync, openSync, readFileSync, rmSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { jsonRequest } from '../core/http-client.js';
import { sleep } from '../core/store.js';
import type { ActivationRecord, BuildInput, JobRecord } from '../core/types.js';

const DEMO_START = Date.now();
const elapsedSec = (): string => ((Date.now() - DEMO_START) / 1000).toFixed(1);
const say = (msg: string): void => console.log(`[t+${elapsedSec().padStart(5)}s] ${msg}`);

const here = dirname(fileURLToPath(import.meta.url)); // dist/scripts
const distRoot = resolve(here, '..'); // dist
const repoRoot = resolve(distRoot, '..'); // 仓库根
const fixtureDir = join(repoRoot, 'fixtures');
const root = process.env.DEMO_ROOT ? resolve(process.env.DEMO_ROOT) : join(process.cwd(), '.runtime', 'demo');
const logDir = join(root, 'logs');

rmSync(root, { recursive: true, force: true });
mkdirSync(logDir, { recursive: true });

const QUEUE_PORT = Number(process.env.DEMO_QUEUE_PORT ?? 18720);
const TARGET_PORT = Number(process.env.DEMO_TARGET_PORT ?? 18721);
const QUEUE_URL = `http://127.0.0.1:${QUEUE_PORT}`;
const TARGET_URL = `http://127.0.0.1:${TARGET_PORT}`;
const NODE_BIN = process.execPath;

// ---------- 子进程管理 ----------

interface ProcHandle {
  name: string;
  child: ChildProcess;
  logFile: string;
  exited: Promise<{ code: number | null; signal: NodeJS.Signals | null }>;
}

const handles: ProcHandle[] = [];

function startProc(name: string, scriptRel: string, envExtra: Record<string, string>): ProcHandle {
  const logFile = join(logDir, `${name}.log`);
  const fd = openSync(logFile, 'a');
  const child = spawn(NODE_BIN, [join(distRoot, scriptRel)], {
    cwd: repoRoot,
    env: { ...process.env, ...envExtra },
    stdio: ['ignore', fd, fd],
  });
  const exited = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((resolveP) => {
    child.on('exit', (code, signal) => resolveP({ code, signal }));
  });
  const handle: ProcHandle = { name, child, logFile, exited };
  handles.push(handle);
  say(`▶ 启动进程 ${name} pid=${child.pid}（日志 ${logFile}）`);
  return handle;
}

function startTarget(): ProcHandle {
  return startProc('target', join('target', 'main.js'), {
    TARGET_PORT: String(TARGET_PORT),
    HOST: '127.0.0.1',
    DATA_DIR: join(root, 'target'),
  });
}

function startQueue(): ProcHandle {
  return startProc('queue', join('queue', 'main.js'), {
    QUEUE_PORT: String(QUEUE_PORT),
    HOST: '127.0.0.1',
    DATA_DIR: join(root, 'queue'),
    TARGET_URL: TARGET_URL,
    LEASE_TTL_MS: '3000',
    ACTIVATION_TICK_MS: '250',
    DEFAULT_MAX_UNCONFIRMED: '8',
  });
}

function startWorker(id: string, extra: Record<string, string> = {}): ProcHandle {
  return startProc(`worker-${id}`, join('worker', 'main.js'), {
    QUEUE_URL: QUEUE_URL,
    WORKER_ID: id,
    WORKER_CONCURRENCY: '1',
    POLL_INTERVAL_MS: '120',
    HEARTBEAT_INTERVAL_MS: '700',
    ...extra,
  });
}

function killAllChildren(): void {
  for (const h of handles) {
    try {
      h.child.kill('SIGKILL');
    } catch {
      /* 已退出 */
    }
  }
}

async function stopHandle(h: ProcHandle, graceMs = 1000): Promise<void> {
  try {
    h.child.kill('SIGTERM');
  } catch {
    return;
  }
  const exited = await Promise.race([h.exited.then(() => true), sleep(graceMs).then(() => false)]);
  if (!exited) {
    try {
      h.child.kill('SIGKILL');
    } catch {
      /* ignore */
    }
    await h.exited.catch(() => undefined);
  }
}

async function waitExit(h: ProcHandle, timeoutMs: number, label: string): Promise<{ code: number | null; signal: NodeJS.Signals | null }> {
  const result = await Promise.race([h.exited, sleep(timeoutMs).then(() => null)]);
  if (!result) throw new Error(`${label} 在 ${timeoutMs}ms 内没有退出`);
  return result;
}

// ---------- HTTP / 断言工具 ----------

interface Check {
  name: string;
  ok: boolean;
  detail: string;
}
const checks: Check[] = [];
let failedChecks = 0;

function check(name: string, ok: boolean, detail = ''): void {
  checks.push({ name, ok, detail });
  if (!ok) failedChecks += 1;
  console.log(`  ${ok ? '✅' : '❌'} ${name}${detail ? `  〔${detail}〕` : ''}`);
}

async function waitHealth(url: string, timeoutMs: number, label: string): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  let last = '';
  while (Date.now() < deadline) {
    try {
      const r = await jsonRequest<{ ok: boolean }>(`${url}/health`, { timeoutMs: 1500 });
      if (r.ok) return;
    } catch (err) {
      last = (err as Error).message;
    }
    await sleep(120);
  }
  throw new Error(`等待 ${label} 健康检查超时 (${timeoutMs}ms)：${last}`);
}

async function getJob(id: string): Promise<JobRecord> {
  const r = await jsonRequest<{ ok: boolean; job?: JobRecord }>(`${QUEUE_URL}/jobs/${encodeURIComponent(id)}`, {
    timeoutMs: 5000,
  });
  if (!r.ok || !r.data.job) throw new Error(`查询作业 ${id} 失败 HTTP ${r.status}`);
  return r.data.job;
}

async function waitJob(
  id: string,
  predicate: (job: JobRecord) => boolean,
  timeoutMs: number,
  label: string,
): Promise<JobRecord> {
  const deadline = Date.now() + timeoutMs;
  let last: JobRecord | undefined;
  while (Date.now() < deadline) {
    last = await getJob(id);
    if (predicate(last)) return last;
    await sleep(150);
  }
  throw new Error(
    `等待作业 ${id} [${label}] 超时 ${timeoutMs}ms；最后状态=${last?.status} attempt=${last?.attempt} ` +
      `activationError=${last?.activationError?.message ?? '-'}`,
  );
}

async function waitFor(predicate: () => Promise<boolean>, timeoutMs: number, label: string): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await sleep(150);
  }
  throw new Error(`等待条件 [${label}] 超时 ${timeoutMs}ms`);
}

async function submitFixture(file: string): Promise<string> {
  const input = JSON.parse(readFileSync(join(fixtureDir, file), 'utf8')) as BuildInput;
  const r = await jsonRequest<{ ok: boolean; jobId?: string; error?: string }>(`${QUEUE_URL}/jobs`, {
    method: 'POST',
    body: input,
    timeoutMs: 10_000,
  });
  if (!r.ok || !r.data.jobId) throw new Error(`提交夹具 ${file} 失败 HTTP ${r.status} ${JSON.stringify(r.data)}`);
  say(`提交夹具 ${file} → ${r.data.jobId}（${input.channel}@${input.version}）`);
  return r.data.jobId;
}

interface ChannelStat {
  channel: string;
  quota: number;
  unconfirmed: number;
  claimPaused: boolean;
  queued: number;
  leased: number;
  activated: number;
  failed: number;
}

async function channelStat(channel: string): Promise<ChannelStat> {
  const r = await jsonRequest<{ channels: ChannelStat[] }>(`${QUEUE_URL}/admin/channels`, { timeoutMs: 5000 });
  const stat = r.data.channels.find((c) => c.channel === channel);
  if (!stat) throw new Error(`缺少渠道统计 ${channel}`);
  return stat;
}

async function targetHistory(channel: string): Promise<ActivationRecord[]> {
  const r = await jsonRequest<{ history: ActivationRecord[] }>(
    `${TARGET_URL}/channels/${encodeURIComponent(channel)}/history`,
    { timeoutMs: 5000 },
  );
  return r.data.history ?? [];
}

interface ScenarioResult {
  name: string;
  ok: boolean;
  ms: number;
  error?: string;
}
const scenarioResults: ScenarioResult[] = [];

async function runScenario(name: string, fn: () => Promise<unknown>): Promise<void> {
  console.log(`\n${'─'.repeat(78)}\n▶ ${name}\n${'─'.repeat(78)}`);
  const t = Date.now();
  try {
    await fn();
    const ms = Date.now() - t;
    scenarioResults.push({ name, ok: true, ms });
    say(`场景结束，耗时 ${(ms / 1000).toFixed(1)}s`);
  } catch (err) {
    const ms = Date.now() - t;
    const message = err instanceof Error ? err.message : String(err);
    scenarioResults.push({ name, ok: false, ms, error: message });
    console.log(`  💥 场景中断：${message}`);
  }
}

// ---------- 四个场景 ----------

async function scenarioParallel(): Promise<ProcHandle[]> {
  const ids = await Promise.all(['parallel-1.json', 'parallel-2.json', 'parallel-3.json'].map(submitFixture));
  const workers = [startWorker('par-1'), startWorker('par-2'), startWorker('par-3')];

  const jobs = await Promise.all(
    ids.map((id) => waitJob(id, (j) => j.status === 'activated', 25_000, '并行作业全部激活')),
  );

  console.log('  构建区间（领取 → 队列接收结果）：');
  const intervals = jobs.map((j) => {
    const claimed = j.events.find((e) => e.type === 'claimed');
    const received = j.events.find((e) => e.type === 'result-received');
    const start = claimed?.at ?? j.createdAt;
    const end = received?.at ?? j.updatedAt;
    console.log(
      `    ${j.input.version.padEnd(12)} worker=${(j.lease?.workerId ?? '?').padEnd(7)} ` +
        `区间 ${(end - start).toString().padStart(5)}ms  激活确认 via=${j.activation?.via}`,
    );
    return { version: j.input.version, worker: j.lease?.workerId ?? '', start, end };
  });

  let maxOverlap = 0;
  let overlapPair = '';
  for (let i = 0; i < intervals.length; i++) {
    for (let k = i + 1; k < intervals.length; k++) {
      const a = intervals[i];
      const b = intervals[k];
      const overlap = Math.min(a.end, b.end) - Math.max(a.start, b.start);
      if (overlap > maxOverlap) {
        maxOverlap = overlap;
        overlapPair = `${a.version}↔${b.version}`;
      }
    }
  }

  check('S1-1 同渠道 3 个作业全部走到 activated', jobs.every((j) => j.status === 'activated'), `${jobs.every((j) => j.status === 'activated')}`);
  check(
    'S1-2 至少 2 个独立工作进程并行领取同一渠道',
    new Set(jobs.map((j) => j.lease?.workerId)).size >= 2,
    `worker 集合=${[...new Set(jobs.map((j) => j.lease?.workerId))].join(',')}`,
  );
  check('S1-3 至少两个构建的时间区间重叠 ≥400ms（真并行）', maxOverlap >= 400, `最大重叠=${maxOverlap}ms（${overlapPair}）`);

  await Promise.all(workers.map((w) => stopHandle(w, 800)));
  return [];
}

async function scenarioLeaseTakeover(): Promise<ProcHandle[]> {
  // 故障工人：领取第一个作业后进程退出
  const bad = startWorker('bad-exit', { WORKER_FAULT: 'exit-first' });
  const id = await submitFixture('lease-exit.json');

  const leased = await waitJob(
    id,
    (j) => j.status === 'leased' && j.lease?.workerId === 'bad-exit',
    10_000,
    '故障工人领取',
  );
  check('S2-1 故障进程确实领取了作业（租约已签发）', leased.lease?.workerId === 'bad-exit');

  const exitInfo = await waitExit(bad, 8000, 'bad-exit 进程退出');
  check('S2-2 领取后进程退出（模拟崩溃），未交付结果', exitInfo.code === 9 || exitInfo.signal !== null, `exit code=${exitInfo.code} signal=${exitInfo.signal}`);

  // 两个普通工人待命，租约到期后接手
  const good1 = startWorker('takeover-1');
  const good2 = startWorker('takeover-2');

  const done = await waitJob(id, (j) => j.status === 'activated', 30_000, '退出换手后激活');
  const reclaimedEvent = done.events.find((e) => e.type === 'lease-reclaimed');
  check(
    'S2-3 租约到期后作业被其他进程接手（attempt=2）并完成激活',
    done.attempt === 2 && ['takeover-1', 'takeover-2'].includes(done.lease?.workerId ?? '') && !!done.activation,
    `attempt=${done.attempt} 接手 worker=${done.lease?.workerId} via=${done.activation?.via}`,
  );
  check('S2-4 作业事件流包含 lease-reclaimed 换手记录', !!reclaimedEvent, reclaimedEvent?.message ?? '');

  // 用旧租约令牌补送一份结果：队列必须以“提交时租约已无效”拒绝
  const firstClaim = done.events.find((e) => e.type === 'claimed' && e.attempt === 1);
  const oldLeaseId = (firstClaim?.leaseId as string | undefined) ?? '';
  const stale = await jsonRequest<{ ok: boolean; error?: string }>(`${QUEUE_URL}/jobs/${id}/deliver`, {
    method: 'POST',
    timeoutMs: 5000,
    body: {
      workerId: 'bad-exit',
      leaseId: oldLeaseId,
      deliveryId: `stale-${Date.now()}`,
      result: { ok: true, version: 'lease-exit-1.0.0', artifact: 'fake/stale' },
    },
  });
  check(
    'S2-5 过期/被替换租约的迟到交付被队列拒绝（LEASE_INVALID 409）',
    stale.status === 409 && stale.data.error === 'LEASE_INVALID',
    `HTTP ${stale.status} ${stale.data.error ?? ''}`,
  );

  // 保留 takeover-1 供 S3 使用
  return [good1, good2];
}

async function scenarioReceiptLoss(svc: { target: ProcHandle; queue: ProcHandle }, liveWorkers: ProcHandle[]): Promise<void> {
  void liveWorkers; // 复用 S2 留下的 takeover 工人
  // 武装目标故障：下一次新激活提交落盘后自杀，不发回执
  const arm = await jsonRequest<{ ok: boolean }>(`${TARGET_URL}/admin/faults`, {
    method: 'POST',
    body: { dropNextActivationReceipt: true },
  });
  check('S3-0 目标故障开关已武装（激活后丢回执+退出）', arm.ok);

  const id = await submitFixture('receipt-1.json');
  const exitInfo = await waitExit(svc.target, 15_000, '发布目标故障退出');
  check(
    'S3-1 发布目标在激活完成后、回执送达前退出',
    exitInfo.signal === 'SIGKILL' || exitInfo.code === null,
    `exit code=${exitInfo.code} signal=${exitInfo.signal}`,
  );

  // 用同一数据目录重启目标
  await sleep(300);
  svc.target = startTarget();
  await waitHealth(TARGET_URL, 15_000, '发布目标重启');
  say('发布目标已用同一数据目录恢复');

  const job = await waitJob(id, (j) => j.status === 'activated', 25_000, '回执丢失后队列对账确认');
  check('S3-2 队列恢复后仍能确认那次已完成的激活', job.activation?.receipt.jobId === id, `receipt.activationId=${job.activation?.receipt.activationId}`);
  check('S3-3 确认通过“查询目标履历”找回（via=query），而非重复激活', job.activation?.via === 'query', `via=${job.activation?.via}`);

  const hist1 = await targetHistory('receipt');
  check(
    'S3-4 目标履历中该版本只记录一次（幂等恢复无重复）',
    hist1.length === 1 && hist1.filter((r) => r.jobId === id).length === 1,
    `履历版本=[${hist1.map((r) => r.version).join(', ')}]`,
  );

  // 重启队列本身：验证“已接收的结果重启后还能继续发布/查询”
  await stopHandle(svc.queue, 1500);
  svc.queue = startQueue();
  await waitHealth(QUEUE_URL, 15_000, '队列重启');
  say('队列服务已用同一数据目录重启');

  const afterRestart = await getJob(id);
  check('S3-5 队列重启后作业与激活回执仍可查到（本地持久化生效）', afterRestart.status === 'activated' && afterRestart.activation?.receipt.version === 'rcpt-1.0.0', `status=${afterRestart.status}`);

  const id2 = await submitFixture('receipt-2.json');
  const job2 = await waitJob(id2, (j) => j.status === 'activated', 25_000, '队列重启后新作业继续发布');
  check('S3-6 队列重启后后续版本能接着发', job2.activation?.receipt.version === 'rcpt-2.0.0', `via=${job2.activation?.via}`);

  const hist2 = await targetHistory('receipt');
  check(
    'S3-7 履历在恢复后继续追加且每版仅一次',
    hist2.length === 2 && new Set(hist2.map((r) => r.version)).size === 2,
    `履历顺序=[${hist2.map((r) => r.version).join(' > ')}]`,
  );

  // ---- S3b：结果已接收（delivered）但激活回执尚未确认时，队列进程重启 ----
  // 旧队列在途的激活请求仍可能被目标处理；新队列重启后会查询/幂等交接，
  // 目标按渠道加锁 + 提交前复查，保证该版本履历仍然只有一条。
  await jsonRequest(`${TARGET_URL}/admin/channels/durability/gate`, {
    method: 'PUT',
    body: { activationDelayMs: 5000 },
  });
  const durId = await submitFixture('durability-restart.json');
  const durReceived = await waitJob(
    durId,
    (j) => j.status === 'delivered',
    12_000,
    'durability 结果已接收待激活',
  );
  check('S3-8 结果已落盘接收（delivered）、激活在途时重启队列', durReceived.status === 'delivered' && !!durReceived.result);

  await stopHandle(svc.queue, 1500);
  svc.queue = startQueue();
  await waitHealth(QUEUE_URL, 15_000, '队列第二次重启');
  say('队列在“结果未确认”窗口内重启完成，对账泵从持久化状态继续');

  const durDone = await waitJob(durId, (j) => j.status === 'activated', 22_000, '未确认结果重启后续发');
  check(
    'S3-9 已接收的结果在队列重启后继续完成激活发布',
    durDone.activation?.receipt.version === 'dur-1.0.0',
    `via=${durDone.activation?.via}`,
  );
  const durHist = await targetHistory('durability');
  check(
    'S3-10 新旧队列交接/并发重试下目标履历仍只记录一次',
    durHist.length === 1 && durHist[0]?.jobId === durId,
    `履历条数=${durHist.length} jobIds=[${durHist.map((r) => r.jobId).join(',')}]`,
  );
  await jsonRequest(`${TARGET_URL}/admin/channels/durability/gate`, { method: 'PUT', body: { activationDelayMs: 0 } });
}

async function scenarioBacklog(): Promise<ProcHandle[]> {
  // 停掉 S2 的普通工人，保证 D1 队首由专用冻结工人确定性领取
  for (const w of takeoverWorkersRef.current) {
    await stopHandle(w, 800);
  }

  const quotaRes = await jsonRequest<{ ok: boolean; channel?: ChannelStat }>(
    `${QUEUE_URL}/admin/channels/backlog/config`,
    { method: 'PUT', body: { maxUnconfirmed: 2 } },
  );
  check('S4-0 渠道 backlog 已配置“已接收未确认激活”上限 = 2', quotaRes.ok && quotaRes.data.channel?.quota === 2, `quota=${quotaRes.data.channel?.quota}`);

  // 队首 D1：冻结工人首个作业即卡死
  const freeze = startWorker('bl-freeze', { WORKER_FAULT: 'freeze-first', WORKER_FREEZE_MS: '25000' });
  const d1 = await submitFixture('backlog-head.json');
  const headLease = await waitJob(
    d1,
    (j) => j.status === 'leased' && j.lease?.workerId === 'bl-freeze',
    10_000,
    '冻结工人领取队首 D1',
  );
  check('S4-1 队首作业 D1 被冻结工人领取（随后事件循环卡死、心跳停止）', headLease.lease?.workerId === 'bl-freeze');

  // 目标侧给 backlog 加 3.5s 激活延迟，制造“已接收但未确认”积压
  const gate = await jsonRequest<{ ok: boolean }>(`${TARGET_URL}/admin/channels/backlog/gate`, {
    method: 'PUT',
    body: { activationDelayMs: 5000 },
  });
  check('S4-2 发布目标 backlog 激活慢门已设置（5000ms，覆盖额度暂停观察窗口）', gate.ok);

  const g1 = startWorker('bl-good-1');
  const g2 = startWorker('bl-good-2');

  const d2 = await submitFixture('backlog-next-1.json');
  const d3 = await submitFixture('backlog-next-2.json');
  const j2 = await waitJob(d2, (j) => j.status === 'delivered' || j.status === 'activated', 15_000, '后继 D2 被接收');
  const j3 = await waitJob(d3, (j) => j.status === 'delivered' || j.status === 'activated', 15_000, '后继 D3 被接收');
  await waitFor(async () => (await channelStat('backlog')).unconfirmed === 2, 10_000, 'backlog 未确认数达到 2');
  const full = await channelStat('backlog');

  check(
    'S4-3 从零积压开始、上限为 2：队首卡住时两份后继结果先被接收（受理序号 #1/#2）',
    j2.acceptedSeq === 1 && j3.acceptedSeq === 2,
    `D2 seq=${j2.acceptedSeq}，D3 seq=${j3.acceptedSeq}`,
  );
  const d1AtFill = await getJob(d1);
  check('S4-4 此时队首 D1 仍停在 leased（卡住未交付）', d1AtFill.status === 'leased' && !d1AtFill.result, `status=${d1AtFill.status}`);
  check('S4-5 额度用完 → 该渠道领取新作业暂停（claimPaused=true）', full.claimPaused === true && full.unconfirmed === 2, JSON.stringify(full));

  // 额度满后提交 D4，观察一个轮询窗口仍不被领取
  const d4 = await submitFixture('backlog-tail.json');
  await sleep(2600);
  const d4Held = await getJob(d4);
  check('S4-6 额度暂停期间提交的 D4 保持 queued、无租约', d4Held.status === 'queued' && !d4Held.lease, `status=${d4Held.status}`);

  // 其他渠道不受影响
  const other = await submitFixture('backlog-other.json');
  const otherJob = await waitJob(other, (j) => j.status === 'activated', 12_000, 'other 渠道照常推进');
  check('S4-7 其他渠道照常领取并激活（渠道隔离）', otherJob.activation?.receipt.version === 'other-1.0.0', `via=${otherJob.activation?.via}`);

  // 队首租约（3s TTL）早已到期 → 好工人接手 D1 并交付
  const d1Done = await waitJob(
    d1,
    (j) => j.status === 'delivered' || j.status === 'activated',
    25_000,
    '超时队首 D1 被接手交付',
  );
  check(
    'S4-8 有积压时超时队首仍被接手并交付（attempt=2，接手者为好工人）',
    d1Done.attempt === 2 && ['bl-good-1', 'bl-good-2'].includes(d1Done.lease?.workerId ?? ''),
    `attempt=${d1Done.attempt} worker=${d1Done.lease?.workerId}`,
  );
  check('S4-9 D1 事件流包含租约换手记录', d1Done.events.some((e) => e.type === 'lease-reclaimed'));

  // 解除慢门，渠道继续发布；等待 D2/D3/D1/D4 全部激活
  await jsonRequest(`${TARGET_URL}/admin/channels/backlog/gate`, { method: 'PUT', body: { activationDelayMs: 0 } });
  const allIds = [d2, d3, d1, d4];
  const finalJobs = await Promise.all(allIds.map((id) => waitJob(id, (j) => j.status === 'activated', 30_000, 'backlog 全部激活')));
  const history = await targetHistory('backlog');
  const versions = history.map((r) => r.version);
  const expectedOrder = ['bl-2.0.0', 'bl-3.0.0', 'bl-1.0.0', 'bl-4.0.0'];
  check(
    'S4-10 按渠道内受理顺序逐版激活（交付受理顺序而非提交顺序）：bl-2 > bl-3 > bl-1 > bl-4',
    JSON.stringify(versions) === JSON.stringify(expectedOrder),
    `实际顺序=[${versions.join(' > ')}]`,
  );
  check('S4-11 激活履历每版只记一次', versions.length === 4 && new Set(versions).size === 4, `履历=${versions.length} 条`);

  const currentRes = await jsonRequest<{ current: ActivationRecord | null }>(`${TARGET_URL}/channels/backlog/current`);
  check('S4-12 当前版本更新为最后受理的 bl-4.0.0', currentRes.data.current?.version === 'bl-4.0.0', `current=${currentRes.data.current?.version ?? 'null'}`);

  const d4Final = finalJobs.find((j) => j.id === d4)!;
  const d4ClaimEvent = d4Final.events.find((e) => e.type === 'claimed');
  const d4WaitMs = d4ClaimEvent ? d4ClaimEvent.at - d4Final.createdAt : -1;
  check('S4-13 积压消化、额度释放后 D4 才被领取并发布（积压后恢复）', d4Final.status === 'activated' && d4WaitMs >= 1500, `D4 提交→领取等待 ${d4WaitMs}ms`);

  await stopHandle(freeze, 300).catch(() => undefined);
  return [g1, g2];
}

// S2 产出的工人句柄需要被 S4 停掉；用模块级引用传递
const takeoverWorkersRef: { current: ProcHandle[] } = { current: [] };

// ---------- 主流程 ----------

const watchdog = setTimeout(() => {
  console.error('\n⏱ 达到 75s 演示总预算，强制结束（请检查是否有等待超时）');
  killAllChildren();
  process.exit(2);
}, 75_000);
watchdog.unref();

process.on('SIGINT', () => {
  killAllChildren();
  process.exit(130);
});
process.on('SIGTERM', () => {
  killAllChildren();
  process.exit(143);
});

async function main(): Promise<void> {
  console.log('╔══════════════════════════════════════════════════════════════════════════╗');
  console.log('║        本地发布中间件 · 端到端演示（队列 + 发布目标 + 多工作进程）        ║');
  console.log('╚══════════════════════════════════════════════════════════════════════════╝');
  console.log(`  队列 API   : ${QUEUE_URL}   数据: ${join(root, 'queue')}`);
  console.log(`  发布目标   : ${TARGET_URL}   数据: ${join(root, 'target')}`);
  console.log(`  夹具目录   : ${fixtureDir}`);
  console.log(`  子进程日志 : ${logDir}`);
  console.log('  租约 TTL=3000ms，激活对账间隔=250ms，演示预算 75s\n');

  const svc: { target: ProcHandle; queue: ProcHandle } = { target: startTarget(), queue: startQueue() };
  await waitHealth(TARGET_URL, 15_000, '发布目标');
  await waitHealth(QUEUE_URL, 15_000, '队列');
  say('两个独立服务均已健康，开始场景');

  await runScenario('场景 1/4 · 并行构建：同渠道多工作进程同时构建', scenarioParallel);

  await runScenario('场景 2/4 · 租约换手：进程退出 + 旧租约交付被拒', async () => {
    const workers = await scenarioLeaseTakeover();
    takeoverWorkersRef.current = workers;
  });

  await runScenario('场景 3/4 · 激活回执丢失：目标自杀、查询找回、队列重启续发', async () => {
    await scenarioReceiptLoss(svc, takeoverWorkersRef.current);
  });

  await runScenario('场景 4/4 · 渠道积压背压：额度暂停、队首换手、按受理顺序恢复发布', scenarioBacklog);

  // ---------- 汇总 ----------
  console.log(`\n${'#'.repeat(78)}`);
  console.log('断言明细汇总');
  console.log('#'.repeat(78));
  for (const c of checks) {
    console.log(`${c.ok ? '✅ PASS' : '❌ FAIL'}  ${c.name}${c.detail ? `  [${c.detail}]` : ''}`);
  }
  console.log(`\n场景耗时：`);
  for (const s of scenarioResults) {
    console.log(`  ${s.ok ? '✅' : '💥'} ${s.name}  ${(s.ms / 1000).toFixed(1)}s`);
  }
  const scenarioFailed = scenarioResults.filter((s) => !s.ok).length;
  const totalMs = Date.now() - DEMO_START;
  console.log(`\n结果：${checks.length - failedChecks}/${checks.length} 条断言通过；场景中断 ${scenarioFailed} 个；总耗时 ${(totalMs / 1000).toFixed(1)}s`);
  console.log(`运行产物（SQL/JSON 持久化文件 + 各进程日志）保留在：${root}`);

  killAllChildren();
  clearTimeout(watchdog);

  if (failedChecks > 0 || scenarioFailed > 0) {
    console.log('\n❌ 演示未全部通过，请查看上方 FAIL 与日志目录中的子进程日志。');
    process.exit(1);
  }
  console.log('\n🎉 全部场景通过：并行构建 / 租约换手 / 激活回执丢失恢复 / 渠道积压后恢复。');
  process.exit(0);
}

main().catch((err) => {
  console.error('\n💥 演示主流程失败:', err);
  killAllChildren();
  process.exit(1);
});
