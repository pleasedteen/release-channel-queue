/**
 * 工作进程（Worker）——可启动任意多个，彼此独立，从同一个队列领活。
 *
 * 用法：
 *   node dist/worker/main.js                         # 默认 worker-<pid>，并发 2
 *   WORKER_ID=w1 WORKER_CONCURRENCY=1 node ...      # 环境变量配置
 *   node dist/worker/main.js --id w1 --concurrency 2
 *
 * 构建行为完全由构建输入夹具驱动（input.build.durationMs / fail / artifact ...）。
 * 故障注入（仅演示/测试用）：
 *   WORKER_FAULT=exit-first    领到第一个作业后立即退出（模拟进程崩溃）
 *   WORKER_FAULT=freeze-first  领到第一个作业后用 Atomics.wait 冻结事件循环，
 *                              心跳停摆（模拟进程卡死），租约到期后作业可被接手
 */
import { randomUUID } from 'node:crypto';
import { jsonRequest, jsonRequestWithRetry } from '../core/http-client.js';
import { newId, sleep } from '../core/store.js';
import type { BuildInput, BuildResultPayload, LeaseInfo } from '../core/types.js';

type FaultMode = 'none' | 'exit-first' | 'freeze-first';

interface WorkerConfig {
  queueUrl: string;
  workerId: string;
  concurrency: number;
  pollIntervalMs: number;
  heartbeatIntervalMs: number;
  fault: FaultMode;
  freezeMs: number;
}

interface ClaimedJob {
  jobId: string;
  channel: string;
  input: BuildInput;
  attempt: number;
  lease: LeaseInfo;
}

function parseArgs(argv: string[]): Partial<WorkerConfig> {
  const out: Partial<WorkerConfig> = {};
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--id') out.workerId = argv[++i];
    else if (arg === '--concurrency') out.concurrency = Number(argv[++i]);
    else if (arg === '--queue') out.queueUrl = argv[++i];
    else if (arg === '--fault') out.fault = argv[++i] as FaultMode;
  }
  return out;
}

function loadConfig(): WorkerConfig {
  const args = parseArgs(process.argv.slice(2));
  const faultRaw = (process.env.WORKER_FAULT ?? args.fault ?? 'none') as FaultMode;
  return {
    queueUrl: (process.env.QUEUE_URL ?? args.queueUrl ?? 'http://127.0.0.1:18720').replace(/\/$/, ''),
    workerId: process.env.WORKER_ID ?? args.workerId ?? `worker-${process.pid}-${randomUUID().slice(0, 6)}`,
    concurrency: Number(process.env.WORKER_CONCURRENCY ?? args.concurrency ?? 2),
    pollIntervalMs: Number(process.env.POLL_INTERVAL_MS ?? 500),
    heartbeatIntervalMs: Number(process.env.HEARTBEAT_INTERVAL_MS ?? 2000),
    fault: ['none', 'exit-first', 'freeze-first'].includes(faultRaw) ? faultRaw : 'none',
    freezeMs: Number(process.env.WORKER_FREEZE_MS ?? 20_000),
  };
}

const cfg = loadConfig();
const log = (msg: string): void => console.log(`[worker ${cfg.workerId} ${new Date().toISOString()}] ${msg}`);

const active = new Set<string>();
let faultUsed = false;
let stopping = false;

async function postProgress(job: ClaimedJob, percent: number, phase: string, message?: string): Promise<void> {
  try {
    await jsonRequest(`${cfg.queueUrl}/jobs/${encodeURIComponent(job.jobId)}/progress`, {
      method: 'POST',
      timeoutMs: 3000,
      body: { workerId: cfg.workerId, leaseId: job.lease.leaseId, percent, phase, message },
    });
  } catch {
    /* 进度上报失败不影响构建与交付 */
  }
}

function startHeartbeat(job: ClaimedJob): NodeJS.Timeout {
  const timer = setInterval(() => {
    void (async () => {
      try {
        const res = await jsonRequest(`${cfg.queueUrl}/jobs/${encodeURIComponent(job.jobId)}/heartbeat`, {
          method: 'POST',
          timeoutMs: 3000,
          body: { workerId: cfg.workerId, leaseId: job.lease.leaseId },
        });
        if (res.status === 409) {
          log(`⚠️ 租约已失效（job=${job.jobId}），本进程不再持有该作业`);
          clearInterval(timer);
        }
      } catch {
        /* 队列暂时不可达时跳过本轮，下一轮继续；租约是否到期由队列判定 */
      }
    })();
  }, cfg.heartbeatIntervalMs);
  timer.unref?.();
  return timer;
}

/** 按夹具模拟构建，返回结果载荷 */
async function runBuild(input: BuildInput): Promise<BuildResultPayload> {
  const opts = input.build ?? {};
  const durationMs = Math.max(0, Number(opts.durationMs ?? 800));
  // 分段等待，便于未来替换为真实构建器时插入进度
  const slices = Math.max(1, Math.ceil(durationMs / 200));
  for (let i = 0; i < slices; i++) {
    await sleep(durationMs / slices);
  }
  if (opts.fail) {
    return {
      ok: false,
      version: input.version,
      error: opts.failReason ?? `夹具模拟构建失败（${input.channel}@${input.version}）`,
      logs: opts.logs ?? [`${cfg.workerId}: build failed by fixture`],
      durationMs,
    };
  }
  const artifact = opts.artifact ?? `artifacts/${input.channel}/${input.version}`;
  return {
    ok: true,
    version: input.version,
    artifact,
    summary: input.title ? `${input.title}（${input.channel}@${input.version}）构建完成` : `${input.channel}@${input.version} 构建完成`,
    sizeBytes: 4096 + input.version.length * 256 + durationMs,
    logs: opts.logs ?? [
      `[${cfg.workerId}] checkout ${input.channel}@${input.version}`,
      `[${cfg.workerId}] compile ok (${durationMs}ms)`,
      `[${cfg.workerId}] package -> ${artifact}`,
    ],
    durationMs,
  };
}

async function executeJob(job: ClaimedJob): Promise<void> {
  active.add(job.jobId);
  const heartbeat = startHeartbeat(job);
  // 每次构建尝试生成独立 deliveryId；HTTP 重试复用它以保证交付幂等
  const deliveryId = newId('dlv');

  try {
    // ---- 故障注入：只作用于该进程领到的第一个作业 ----
    if (cfg.fault !== 'none' && !faultUsed) {
      faultUsed = true;
      if (cfg.fault === 'exit-first') {
        log(`💥 故障注入 exit-first：作业 ${job.jobId} 已领取，进程立即退出（不交付）`);
        await sleep(400); // 确保队列已落盘 leased 状态，便于编排器观测
        process.exit(9);
      }
      if (cfg.fault === 'freeze-first') {
        log(`🧊 故障注入 freeze-first：作业 ${job.jobId} 领取后冻结事件循环 ${cfg.freezeMs}ms（心跳停止）`);
        await postProgress(job, 1, 'frozen', '工作进程卡死，事件循环阻塞');
        // 同步阻塞主线程：setInterval 心跳与所有异步回调全部停摆，等价于进程卡住
        const buffer = new SharedArrayBuffer(4);
        const int32 = new Int32Array(buffer);
        Atomics.wait(int32, 0, 0, cfg.freezeMs);
        log('冻结窗口结束（正常演示中该进程会被清理）');
      }
    }

    await postProgress(job, 5, 'building', `开始构建 ${job.input.channel}@${job.input.version}（worker=${cfg.workerId}）`);
    log(`开始构建 ${job.jobId} ${job.input.channel}@${job.input.version} attempt=${job.attempt}`);
    const result = await runBuild(job.input);
    await postProgress(job, 95, 'packaging', result.ok ? `产物 ${result.artifact}` : '构建失败收尾');
    await postProgress(job, 100, result.ok ? 'done' : 'failed', result.ok ? '构建完成，准备交付' : result.error);

    log(`构建结束 ${job.jobId} ok=${result.ok}，向队列交付（delivery=${deliveryId}）`);
    const res = await jsonRequestWithRetry(
      `${cfg.queueUrl}/jobs/${encodeURIComponent(job.jobId)}/deliver`,
      {
        method: 'POST',
        timeoutMs: 5000,
        retries: 6,
        retryDelayMs: 350,
        body: { workerId: cfg.workerId, leaseId: job.lease.leaseId, deliveryId, result },
      },
    );

    if (res.status === 409) {
      log(`🚫 交付被队列拒绝（租约失效）job=${job.jobId}: ${(res.data as { message?: string })?.message ?? ''}`);
    } else if (res.ok) {
      log(`✅ 交付被队列接收 job=${job.jobId} status=${(res.data as { status?: string }).status} seq=${(res.data as { acceptedSeq?: number | null }).acceptedSeq ?? '-'}`);
    } else {
      log(`⚠️ 交付返回异常 status=${res.status} job=${job.jobId}`);
    }
  } catch (err) {
    log(`❌ 执行作业 ${job.jobId} 出错: ${(err as Error).message}`);
  } finally {
    clearInterval(heartbeat);
    active.delete(job.jobId);
  }
}

async function claimOne(): Promise<ClaimedJob | null> {
  try {
    const res = await jsonRequest<{ ok: boolean; job: ClaimedJob | null; reason?: string }>(
      `${cfg.queueUrl}/jobs/claim`,
      { method: 'POST', timeoutMs: 5000, body: { workerId: cfg.workerId } },
    );
    if (!res.ok) {
      log(`领取接口异常 status=${res.status}`);
      return null;
    }
    return res.data.job;
  } catch (err) {
    // 队列重启/不可达时持续重试，不退出进程
    log(`领取失败（稍后重试）: ${(err as Error).message}`);
    return null;
  }
}

async function pollLoop(): Promise<void> {
  while (!stopping) {
    try {
      while (active.size < cfg.concurrency && !stopping) {
        const job = await claimOne();
        if (!job) break;
        log(`领到作业 ${job.jobId} ${job.channel}@${job.input.version}（租约 ${job.lease.leaseId.slice(0, 12)}… 到期 ${new Date(job.lease.expiresAt).toISOString()}）`);
        // 不 await：并发槽由 active 集合管理
        void executeJob(job);
        // 给事件循环一个喘息，避免同一轮同步连续领取
        await sleep(20);
      }
    } catch (err) {
      log(`轮询循环异常: ${(err as Error).message}`);
    }
    await sleep(cfg.pollIntervalMs);
  }
}

process.on('SIGTERM', () => {
  log('收到 SIGTERM，退出');
  stopping = true;
  process.exit(0);
});
process.on('SIGINT', () => {
  stopping = true;
  process.exit(0);
});

log(`工作进程启动 queue=${cfg.queueUrl} concurrency=${cfg.concurrency} poll=${cfg.pollIntervalMs}ms heartbeat=${cfg.heartbeatIntervalMs}ms fault=${cfg.fault}`);
void pollLoop();
