/**
 * 发布方 CLI：
 *   node dist/client/cli.js submit <构建输入夹具.json>
 *   node dist/client/cli.js status <jobId> [--watch]
 *   node dist/client/cli.js list [channel]
 *
 * 队列地址取环境变量 QUEUE_URL，默认 http://127.0.0.1:18720
 */
import { readFileSync } from 'node:fs';
import { jsonRequest } from '../core/http-client.js';
import type { JobRecord } from '../core/types.js';

const queueUrl = (process.env.QUEUE_URL ?? 'http://127.0.0.1:18720').replace(/\/$/, '');

function formatJob(job: JobRecord): string {
  const lines: string[] = [];
  lines.push(`作业 ID   : ${job.id}`);
  lines.push(`渠道/版本 : ${job.channel} @ ${job.input.version}`);
  lines.push(`状态      : ${job.status}（尝试 ${job.attempt} 次）`);
  if (job.lease) {
    lines.push(`当前租约  : worker=${job.lease.workerId} lease=${job.lease.leaseId.slice(0, 14)}… 到期=${new Date(job.lease.expiresAt).toLocaleTimeString()}`);
  }
  if (job.progress) {
    lines.push(`进度      : ${job.progress.percent}% [${job.progress.phase}] ${job.progress.message ?? ''}`);
  }
  if (job.result) {
    const r = job.result.payload;
    lines.push(`构建结果  : ok=${r.ok} artifact=${r.artifact ?? '-'}${r.error ? ` error=${r.error}` : ''}`);
  }
  if (job.activation) {
    lines.push(`激活回执  : seq=${job.activation.receipt.seq} ${job.activation.receipt.activationId} 确认方式=${job.activation.via}`);
  }
  if (job.activationError) {
    lines.push(`激活错误  : ${job.activationError.message}（第 ${job.activationError.attempts} 次）`);
  }
  lines.push('事件时间线:');
  for (const ev of job.events) {
    lines.push(`  ${new Date(ev.at).toLocaleTimeString()}  ${ev.type.padEnd(20)} ${ev.message ?? ''}`);
  }
  return lines.join('\n');
}

async function cmdSubmit(file: string): Promise<void> {
  const input = JSON.parse(readFileSync(file, 'utf8'));
  const res = await jsonRequest<{ ok: boolean; jobId?: string; error?: string }>(`${queueUrl}/jobs`, {
    method: 'POST',
    body: input,
    timeoutMs: 10_000,
  });
  if (!res.ok || !res.data.jobId) {
    console.error(`提交失败 HTTP ${res.status}: ${JSON.stringify(res.data)}`);
    process.exit(1);
  }
  console.log(`✅ 已提交：jobId=${res.data.jobId}`);
  console.log(`   渠道=${input.channel} 版本=${input.version} 夹具=${file}`);
  console.log(`   查询：node dist/client/cli.js status ${res.data.jobId} --watch`);
}

async function cmdStatus(jobId: string, watch: boolean): Promise<void> {
  const fetchOnce = async (): Promise<JobRecord> => {
    const res = await jsonRequest<{ ok: boolean; job?: JobRecord; error?: string }>(
      `${queueUrl}/jobs/${encodeURIComponent(jobId)}`,
      { timeoutMs: 5000 },
    );
    if (!res.ok || !res.data.job) {
      console.error(`查询失败 HTTP ${res.status}: ${JSON.stringify(res.data)}`);
      process.exit(1);
    }
    return res.data.job;
  };

  if (!watch) {
    console.log(formatJob(await fetchOnce()));
    return;
  }

  const terminal = new Set(['activated', 'failed']);
  const deadline = Date.now() + 90_000;
  let lastStatus = '';
  while (Date.now() < deadline) {
    const job = await fetchOnce();
    const marker = `${job.status}:${job.progress?.percent ?? 0}:${job.progress?.phase ?? ''}`;
    if (marker !== lastStatus) {
      console.log(`[${new Date().toLocaleTimeString()}] ${job.status} ${job.progress ? `${job.progress.percent}% ${job.progress.phase} ${job.progress.message ?? ''}` : ''}`);
      lastStatus = marker;
    }
    if (terminal.has(job.status)) {
      console.log('\n' + formatJob(job));
      process.exit(job.status === 'activated' ? 0 : 2);
    }
    await new Promise((r) => setTimeout(r, 800));
  }
  console.error('等待作业终态超时（90s）');
  process.exit(3);
}

async function cmdList(channel?: string): Promise<void> {
  const url = `${queueUrl}/jobs${channel ? `?channel=${encodeURIComponent(channel)}` : ''}`;
  const res = await jsonRequest<{ ok: boolean; jobs: Array<{ id: string; channel: string; version: string; status: string; attempt: number; workerId: string | null }> }>(url);
  for (const j of res.data.jobs) {
    console.log(`${j.id}  ${j.channel.padEnd(10)} ${j.version.padEnd(16)} ${j.status.padEnd(10)} attempt=${j.attempt} worker=${j.workerId ?? '-'}`);
  }
}

async function main(): Promise<void> {
  const [command, ...rest] = process.argv.slice(2);
  if (command === 'submit') {
    if (!rest[0]) {
      console.error('用法: cli submit <fixture.json>');
      process.exit(1);
    }
    await cmdSubmit(rest[0]);
  } else if (command === 'status') {
    if (!rest[0]) {
      console.error('用法: cli status <jobId> [--watch]');
      process.exit(1);
    }
    await cmdStatus(rest[0], rest.includes('--watch'));
  } else if (command === 'list') {
    await cmdList(rest[0]);
  } else {
    console.log('用法:');
    console.log('  node dist/client/cli.js submit <fixture.json>');
    console.log('  node dist/client/cli.js status <jobId> [--watch]');
    console.log('  node dist/client/cli.js list [channel]');
    process.exit(1);
  }
}

main().catch((err) => {
  console.error('CLI 出错:', (err as Error).message);
  process.exit(1);
});
