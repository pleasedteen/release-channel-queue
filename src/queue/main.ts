/**
 * 队列服务（Queue）——独立进程、独立本地数据目录。
 *
 * 对外三组接口：
 *  - 发布方：POST /jobs 提交构建输入；GET /jobs/:id 查进度与最终结果；
 *  - 工作者：POST /jobs/claim 领活；POST /jobs/:id/heartbeat 续租；
 *            POST /jobs/:id/progress 报进度；POST /jobs/:id/deliver 交付结果；
 *  - 管理/对账：GET /admin/channels（额度与积压）、PUT /admin/channels/:channel/config。
 *
 * 关键规则：
 *  1. 领取候选 = 到期租约作业（换手接管，不受渠道额度限制）或可领取的 queued 新作业
 *     （渠道“已接收未确认激活”数达到额度时跳过该渠道）；
 *  2. 交付时校验租约令牌且未到期，否则 409 拒绝——过期租约持有者无法再写入结果；
 *  3. 结果落盘后按渠道分配受理序号，激活泵严格按受理顺序逐版与发布目标交接；
 *  4. 激活前先查目标 by-job，查不到才 POST 幂等激活，因此回执丢失/目标重启后可找回确认。
 */
import { join } from 'node:path';
import { createJsonServer } from '../core/http-server.js';
import { loadQueueConfig, type QueueConfig } from '../core/config.js';
import { AuditLog, JsonFileStore, newId } from '../core/store.js';
import { jsonRequest } from '../core/http-client.js';
import type {
  ActivationRecord,
  BuildInput,
  BuildResultPayload,
  JobRecord,
  JobStatus,
  LeaseInfo,
  QueueState,
} from '../core/types.js';

const log = (msg: string): void => console.log(`[queue ${new Date().toISOString()}] ${msg}`);

function initialState(cfg: QueueConfig): QueueState {
  return {
    format: 'release-queue-state/v1',
    createdAt: Date.now(),
    jobs: {},
    channelAcceptSeq: {},
    quotas: { ...cfg.quotas },
    defaultMaxUnconfirmed: cfg.defaultMaxUnconfirmed,
  };
}

function validateBuildInput(input: unknown): string | null {
  if (!input || typeof input !== 'object') return '请求体必须是构建输入 JSON';
  const b = input as Partial<BuildInput>;
  if (typeof b.channel !== 'string' || !/^[A-Za-z0-9._-]{1,64}$/.test(b.channel.trim())) {
    return 'channel 必须是 1-64 位字母/数字/._-';
  }
  if (typeof b.version !== 'string' || !/^[^\s]{1,64}$/.test(b.version)) {
    return 'version 必须是非空字符串（渠道内唯一版本号）';
  }
  return null;
}

/** 激活对账泵：每个渠道同一时刻只有一个激活在途，保证按受理顺序逐版激活 */
class ActivationPump {
  private readonly inflight = new Set<string>();
  private timer: NodeJS.Timeout | null = null;

  constructor(
    private readonly store: JsonFileStore<QueueState>,
    private readonly targetUrl: string,
    private readonly tickMs: number,
    private readonly audit: AuditLog,
  ) {}

  start(): void {
    this.timer = setInterval(() => void this.tick(), this.tickMs);
    this.timer.unref?.();
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
  }

  /** 结果刚落盘时立即触发一轮 */
  kick(): void {
    void this.tick();
  }

  async tick(): Promise<void> {
    const channels = new Set<string>();
    for (const job of Object.values(this.store.get().jobs)) {
      if (job.status === 'delivered') channels.add(job.channel);
    }
    for (const channel of channels) {
      if (this.inflight.has(channel)) continue;
      const next = this.pickNext(channel);
      if (!next) continue;
      this.inflight.add(channel);
      void this.reconcile(next.id).finally(() => this.inflight.delete(channel));
    }
  }

  /** 该渠道最早被接收（acceptedSeq 最小）的未确认结果 */
  private pickNext(channel: string): JobRecord | undefined {
    return Object.values(this.store.get().jobs)
      .filter((j) => j.channel === channel && j.status === 'delivered')
      .sort((a, b) => (a.acceptedSeq ?? Number.MAX_SAFE_INTEGER) - (b.acceptedSeq ?? Number.MAX_SAFE_INTEGER))[0];
  }

  private confirm(jobId: string, receipt: ActivationRecord, via: 'query' | 'activate'): void {
    this.store.mutate((s) => {
      const job = s.jobs[jobId];
      if (!job || job.status !== 'delivered') return;
      const now = Date.now();
      job.status = 'activated';
      job.activation = { receipt, confirmedAt: now, via };
      job.activationError = undefined;
      job.updatedAt = now;
      job.events.push({
        at: now,
        type: 'activated',
        message: `发布目标已激活 ${receipt.channel}@${receipt.version}（履历 seq=${receipt.seq}，确认方式=${via}）`,
        activationId: receipt.activationId,
        via,
      });
    });
    this.audit.record({ kind: 'activation-confirmed', jobId, channel: receipt.channel, version: receipt.version, via, seq: receipt.seq });
    log(`激活确认 job=${jobId} ${receipt.channel}@${receipt.version} via=${via} seq=${receipt.seq}`);
  }

  private recordError(jobId: string, message: string): void {
    this.store.mutate((s) => {
      const job = s.jobs[jobId];
      if (!job) return;
      job.activationError = { message, at: Date.now(), attempts: (job.activationError?.attempts ?? 0) + 1 };
      job.updatedAt = Date.now();
    });
  }

  private markActivationFailed(jobId: string, message: string): void {
    this.store.mutate((s) => {
      const job = s.jobs[jobId];
      if (!job) return;
      const now = Date.now();
      job.status = 'failed';
      job.updatedAt = now;
      job.activationError = { message, at: now, attempts: (job.activationError?.attempts ?? 0) + 1 };
      job.events.push({ at: now, type: 'activation-failed', message });
    });
    this.audit.record({ kind: 'activation-terminal-failure', jobId, message });
  }

  /** 对单个已接收结果做一次“查询优先、幂等激活兜底”的对账 */
  async reconcile(jobId: string): Promise<void> {
    const job = this.store.get().jobs[jobId];
    if (!job || job.status !== 'delivered') return;
    const channel = job.channel;
    const base = this.targetUrl.replace(/\/$/, '');
    const encCh = encodeURIComponent(channel);
    const encJob = encodeURIComponent(jobId);

    try {
      // 1) 先查目标：若激活其实已提交（目标崩溃/回执丢失/目标重启），直接确认
      const query = await jsonRequest<{ ok: boolean; receipt?: ActivationRecord; error?: string }>(
        `${base}/channels/${encCh}/activations/by-job/${encJob}`,
        { timeoutMs: 3000 },
      );
      if (query.ok && query.data.receipt) {
        this.confirm(jobId, query.data.receipt, 'query');
        return;
      }
      if (query.status !== 404) {
        this.recordError(jobId, `查询激活状态异常 HTTP ${query.status}: ${JSON.stringify(query.data).slice(0, 200)}`);
        return;
      }

      // 2) 目标确认没有该激活 -> 幂等 POST（jobId 即幂等键）
      const artifact = job.result?.payload.artifact ?? job.input.build?.artifact;
      const activate = await jsonRequest<{
        ok: boolean;
        receipt?: ActivationRecord;
        duplicated?: boolean;
        error?: string;
        message?: string;
      }>(`${base}/channels/${encCh}/activate`, {
        method: 'POST',
        timeoutMs: 15_000,
        body: {
          jobId,
          channel,
          version: job.input.version,
          title: job.input.title,
          artifact,
          summary: job.result?.payload.summary ?? `构建 ${job.input.version}`,
        },
      });

      if (activate.ok && activate.data.receipt) {
        this.confirm(jobId, activate.data.receipt, activate.data.duplicated ? 'query' : 'activate');
        return;
      }
      if (activate.status === 409) {
        this.markActivationFailed(jobId, activate.data.message ?? activate.data.error ?? '激活冲突（版本已存在）');
        return;
      }
      this.recordError(jobId, `激活交接失败 HTTP ${activate.status}: ${JSON.stringify(activate.data).slice(0, 200)}`);
    } catch (err) {
      this.recordError(jobId, `与发布目标交接异常: ${(err as Error).message}`);
    }
  }
}

export function createQueueServer(config: QueueConfig) {
  const audit = new AuditLog(join(config.dataDir, 'audit.ndjson'));
  const store = new JsonFileStore<QueueState>(config.dataDir, 'queue-state.json', () => initialState(config));
  const pump = new ActivationPump(store, config.targetUrl, config.activationTickMs, audit);
  const app = createJsonServer('queue');

  const quotaOf = (s: QueueState, channel: string): number =>
    s.quotas[channel] ?? config.quotas[channel] ?? s.defaultMaxUnconfirmed;

  const unconfirmedCount = (s: QueueState, channel: string): number =>
    Object.values(s.jobs).filter((j) => j.channel === channel && j.status === 'delivered').length;

  const channelStats = (channel: string) => {
    const s = store.get();
    const jobs = Object.values(s.jobs).filter((j) => j.channel === channel);
    const unconfirmed = jobs.filter((j) => j.status === 'delivered').length;
    const quota = quotaOf(s, channel);
    return {
      channel,
      quota,
      unconfirmed,
      claimPaused: unconfirmed >= quota,
      queued: jobs.filter((j) => j.status === 'queued').length,
      leased: jobs.filter((j) => j.status === 'leased').length,
      activated: jobs.filter((j) => j.status === 'activated').length,
      failed: jobs.filter((j) => j.status === 'failed').length,
    };
  };

  app.get('/health', () => ({
    ok: true,
    service: 'release-queue',
    time: Date.now(),
    targetUrl: config.targetUrl,
    leaseTtlMs: config.leaseTtlMs,
    jobs: Object.keys(store.get().jobs).length,
  }));

  // ---------- 发布方接口 ----------

  app.post('/jobs', (ctx) => {
    const input = ctx.body as BuildInput;
    const invalid = validateBuildInput(input);
    if (invalid) return { status: 400, data: { ok: false, error: invalid } };

    const now = Date.now();
    const id = newId('job');
    const normalized: BuildInput = { ...input, channel: input.channel.trim(), version: input.version.trim() };
    const job: JobRecord = {
      id,
      channel: normalized.channel,
      input: normalized,
      status: 'queued' as JobStatus,
      createdAt: now,
      updatedAt: now,
      attempt: 0,
      events: [
        {
          at: now,
          type: 'submitted',
          message: `发布方提交构建输入 channel=${normalized.channel} version=${normalized.version}`,
          fixture: normalized.fixture,
        },
      ],
    };
    store.mutate((s) => {
      s.jobs[id] = job;
    });
    audit.record({ kind: 'job-submitted', jobId: id, channel: job.channel, version: job.input.version });
    log(`收到作业 ${id} channel=${job.channel} version=${job.input.version}`);
    return { status: 201, data: { ok: true, jobId: id, status: 'queued', channel: job.channel } };
  });

  app.get('/jobs/:id', (ctx) => {
    const job = store.get().jobs[ctx.params.id];
    if (!job) return { status: 404, data: { ok: false, error: 'JOB_NOT_FOUND', jobId: ctx.params.id } };
    return { ok: true, job };
  });

  app.get('/jobs', (ctx) => {
    const channel = ctx.query.get('channel') ?? undefined;
    const jobs = Object.values(store.get().jobs)
      .filter((j) => !channel || j.channel === channel)
      .sort((a, b) => b.createdAt - a.createdAt);
    return { ok: true, jobs: jobs.map((j) => ({
      id: j.id,
      channel: j.channel,
      version: j.input.version,
      status: j.status,
      attempt: j.attempt,
      createdAt: j.createdAt,
      updatedAt: j.updatedAt,
      workerId: j.lease?.workerId ?? null,
      progress: j.progress ?? null,
      activation: j.activation ? { version: j.activation.receipt.version, via: j.activation.via } : null,
    })) };
  });

  // ---------- 工作者接口 ----------

  app.post('/jobs/claim', (ctx) => {
    const body = (ctx.body ?? {}) as { workerId?: string };
    const workerId = typeof body.workerId === 'string' && body.workerId.trim() ? body.workerId.trim() : null;
    if (!workerId) return { status: 400, data: { ok: false, error: 'BAD_REQUEST: 需要 workerId' } };

    const now = Date.now();
    // 通过容器接收同步突变结果（赋值发生在 store.mutate 回调内，避免控制流窄化为 never）
    const claimOutcome: { job: JobRecord | null } = { job: null };

    store.mutate((s) => {
      const all = Object.values(s.jobs);

      // 1) 租约已到期的在制作业：其他进程接手（租约换手）。
      //    这是对“已派发作业”的接管，不是渠道新领取，因此不受额度暂停限制。
      const expired = all
        .filter((j) => j.status === 'leased' && j.lease && j.lease.expiresAt <= now)
        .sort((a, b) => (a.lease!.expiresAt - b.lease!.expiresAt) || a.createdAt - b.createdAt);
      let candidate: JobRecord | undefined = expired[0];

      // 2) 没有可接手的过期作业时，才领取新 queued 作业；额度满的渠道跳过
      if (!candidate) {
        const queued = all.filter((j) => j.status === 'queued').sort((a, b) => a.createdAt - b.createdAt);
        for (const j of queued) {
          if (unconfirmedCount(s, j.channel) >= quotaOf(s, j.channel)) continue;
          candidate = j;
          break;
        }
      }

      if (!candidate) return;

      candidate.attempt += 1;
      const lease: LeaseInfo = {
        leaseId: newId('lease'),
        workerId,
        attempt: candidate.attempt,
        claimedAt: now,
        expiresAt: now + config.leaseTtlMs,
      };
      const reclaimed = candidate.attempt > 1;
      candidate.status = 'leased';
      candidate.lease = lease;
      candidate.updatedAt = now;
      candidate.events.push({
        at: now,
        type: reclaimed ? 'lease-reclaimed' : 'claimed',
        message: reclaimed
          ? `租约到期，工作者 ${workerId} 接手（第 ${candidate.attempt} 次尝试，原租约已失效）`
          : `工作者 ${workerId} 领取作业（第 1 次尝试，租约 ${config.leaseTtlMs}ms）`,
        workerId,
        attempt: candidate.attempt,
        leaseId: lease.leaseId,
        expiresAt: lease.expiresAt,
        reclaimed,
      });
      claimOutcome.job = candidate;
    });

    const claimed = claimOutcome.job;
    if (!claimed) {
      return { ok: true, job: null, reason: 'NO_CANDIDATE' };
    }

    audit.record({
      kind: 'job-claimed',
      jobId: claimed.id,
      channel: claimed.channel,
      workerId,
      attempt: claimed.attempt,
      leaseId: claimed.lease!.leaseId,
      reclaimed: claimed.attempt > 1,
    });
    log(`领取 ${claimed.id} channel=${claimed.channel} worker=${workerId} attempt=${claimed.attempt}${claimed.attempt > 1 ? ' [租约换手]' : ''}`);

    return {
      ok: true,
      job: {
        jobId: claimed.id,
        channel: claimed.channel,
        input: claimed.input,
        attempt: claimed.attempt,
        lease: claimed.lease,
      },
    };
  });

  app.post('/jobs/:id/heartbeat', (ctx) => {
    const id = ctx.params.id;
    const body = (ctx.body ?? {}) as { workerId?: string; leaseId?: string };
    const job = store.get().jobs[id];
    if (!job) return { status: 404, data: { ok: false, error: 'JOB_NOT_FOUND' } };
    const now = Date.now();
    if (
      !job.lease ||
      job.lease.leaseId !== body.leaseId ||
      job.lease.workerId !== body.workerId ||
      now >= job.lease.expiresAt
    ) {
      return { status: 409, data: { ok: false, error: 'LEASE_INVALID', message: '租约不存在、不匹配或已到期' } };
    }
    const expiresAt = now + config.leaseTtlMs;
    store.mutate((s) => {
      const j = s.jobs[id];
      if (j?.lease) {
        j.lease.expiresAt = expiresAt;
        j.updatedAt = now;
      }
    });
    return { ok: true, leaseExpiresAt: expiresAt };
  });

  app.post('/jobs/:id/progress', (ctx) => {
    const id = ctx.params.id;
    const body = (ctx.body ?? {}) as {
      workerId?: string;
      leaseId?: string;
      percent?: number;
      phase?: string;
      message?: string;
    };
    const job = store.get().jobs[id];
    if (!job) return { status: 404, data: { ok: false, error: 'JOB_NOT_FOUND' } };
    const now = Date.now();
    if (!job.lease || job.lease.leaseId !== body.leaseId || job.lease.workerId !== body.workerId) {
      return { status: 409, data: { ok: false, error: 'LEASE_INVALID' } };
    }
    const phaseChanged = job.progress?.phase !== body.phase;
    store.mutate((s) => {
      const j = s.jobs[id];
      if (!j) return;
      j.progress = {
        percent: Math.max(0, Math.min(100, Number(body.percent ?? j.progress?.percent ?? 0))),
        phase: body.phase ?? j.progress?.phase ?? 'building',
        message: body.message,
        at: now,
      };
      j.updatedAt = now;
      if (phaseChanged) {
        j.events.push({ at: now, type: 'progress', phase: j.progress.phase, message: body.message });
      }
    });
    return { ok: true };
  });

  app.post('/jobs/:id/deliver', (ctx) => {
    const id = ctx.params.id;
    const body = (ctx.body ?? {}) as {
      workerId?: string;
      leaseId?: string;
      deliveryId?: string;
      result?: BuildResultPayload;
    };
    const job = store.get().jobs[id];
    if (!job) return { status: 404, data: { ok: false, error: 'JOB_NOT_FOUND' } };

    // 交付重试幂等：工作者网络重试时复用同一 deliveryId
    if (body.deliveryId && job.result?.deliveryId === body.deliveryId && (job.status === 'delivered' || job.status === 'activated')) {
      return { ok: true, idempotent: true, deliveryId: job.result.deliveryId, status: job.status };
    }

    const now = Date.now();
    const lease = job.lease;
    // 核心闸门：只接收“提交交付那一刻租约仍有效”的进程结果
    if (
      !lease ||
      lease.leaseId !== body.leaseId ||
      lease.workerId !== body.workerId ||
      now >= lease.expiresAt
    ) {
      return {
        status: 409,
        data: {
          ok: false,
          error: 'LEASE_INVALID',
          message: '交付被拒绝：提交时租约已失效或租约不属于当前交付进程（作业可能已被其他进程接手）',
          currentLease: lease
            ? { leaseId: lease.leaseId, workerId: lease.workerId, expiresAt: lease.expiresAt, attempt: lease.attempt }
            : null,
        },
      };
    }

    if (!body.result || typeof body.result.ok !== 'boolean' || typeof body.result.version !== 'string') {
      return { status: 400, data: { ok: false, error: 'BAD_REQUEST: result 必须包含 ok 与 version' } };
    }

    const deliveryId = body.deliveryId ?? newId('dlv');
    const result = body.result;
    let acceptedSeq: number | undefined;

    store.mutate((s) => {
      const j = s.jobs[id];
      if (!j) return;
      j.result = { deliveryId, leaseId: lease.leaseId, receivedAt: now, payload: result };
      j.updatedAt = now;
      if (result.ok) {
        j.status = 'delivered';
        const seq = (s.channelAcceptSeq[j.channel] ?? 0) + 1;
        s.channelAcceptSeq[j.channel] = seq;
        j.acceptedSeq = seq;
        acceptedSeq = seq;
        j.events.push({
          at: now,
          type: 'result-received',
          message: `队列接收结果 version=${result.version}，渠道受理序号 #${seq}，等待逐版激活`,
          deliveryId,
          acceptedSeq: seq,
        });
      } else {
        j.status = 'failed';
        j.events.push({
          at: now,
          type: 'build-failed',
          message: `构建失败：${result.error ?? '未知错误'}`,
          deliveryId,
        });
      }
    });

    audit.record({
      kind: result.ok ? 'result-delivered' : 'build-failed',
      jobId: id,
      channel: job.channel,
      workerId: body.workerId,
      deliveryId,
      leaseId: lease.leaseId,
      acceptedSeq,
      version: result.version,
      ok: result.ok,
    });
    log(`交付接收 ${id} channel=${job.channel} version=${result.version} worker=${body.workerId} seq=${acceptedSeq ?? '-'}${result.ok ? '' : ' [构建失败]'}`);

    if (result.ok) pump.kick();
    return { ok: true, deliveryId, status: result.ok ? 'delivered' : 'failed', acceptedSeq: acceptedSeq ?? null };
  });

  // ---------- 渠道额度 / 管理接口 ----------

  app.get('/admin/channels', () => {
    const s = store.get();
    const channels = new Set<string>([
      ...Object.keys(s.quotas),
      ...Object.keys(config.quotas),
      ...Object.values(s.jobs).map((j) => j.channel),
    ]);
    return { ok: true, defaultMaxUnconfirmed: s.defaultMaxUnconfirmed, channels: [...channels].map(channelStats) };
  });

  app.put('/admin/channels/:channel/config', (ctx) => {
    const channel = ctx.params.channel;
    const body = (ctx.body ?? {}) as { maxUnconfirmed?: number };
    const max = Number(body.maxUnconfirmed);
    if (!Number.isInteger(max) || max < 0) {
      return { status: 400, data: { ok: false, error: 'maxUnconfirmed 必须是非负整数' } };
    }
    store.mutate((s) => {
      s.quotas[channel] = max;
    });
    audit.record({ kind: 'admin-quota-update', channel, maxUnconfirmed: max });
    log(`渠道 ${channel} 额度更新为 ${max}`);
    return { ok: true, channel: channelStats(channel) };
  });

  app.get('/admin/state', () => ({ ok: true, state: store.get(), targetUrl: config.targetUrl }));

  return { app, store, pump };
}

async function main(): Promise<void> {
  const config = loadQueueConfig();
  const { app, pump } = createQueueServer(config);
  pump.start();
  await app.listen(config.port, config.host);
  log(`队列服务已启动 http://${config.host}:${config.port} 数据目录=${config.dataDir} 目标=${config.targetUrl} 租约TTL=${config.leaseTtlMs}ms`);

  const shutdown = async (signal: string) => {
    log(`收到 ${signal}，关闭队列`);
    pump.stop();
    await app.close();
    process.exit(0);
  };
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
  process.on('SIGINT', () => void shutdown('SIGINT'));
}

main().catch((err) => {
  console.error('[queue] 启动失败:', err);
  process.exit(1);
});
