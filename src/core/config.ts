import { existsSync, readFileSync } from 'node:fs';
import { resolve } from 'node:path';

export interface QueueConfig {
  name: string;
  port: number;
  host: string;
  dataDir: string;
  targetUrl: string;
  /** 租约有效期（毫秒）；工作者心跳会续期，进程退出/卡住后到期可被接手 */
  leaseTtlMs: number;
  /** 激活对账循环间隔 */
  activationTickMs: number;
  /** 渠道未显式配置额度时的默认上限 */
  defaultMaxUnconfirmed: number;
  /** 渠道 -> 已接收未确认激活结果数上限 */
  quotas: Record<string, number>;
}

function readOptionalJson(path: string): Record<string, unknown> {
  if (!existsSync(path)) return {};
  return JSON.parse(readFileSync(path, 'utf8')) as Record<string, unknown>;
}

/**
 * 配置优先级：环境变量 > QUEUE_CONFIG 指定文件 > 工作目录 config/queue.json > 内置默认。
 * 演示脚本通过环境变量注入短租约与独立数据目录。
 */
export function loadQueueConfig(): QueueConfig {
  const configPath = process.env.QUEUE_CONFIG ?? resolve(process.cwd(), 'config', 'queue.json');
  const file = readOptionalJson(configPath);

  const num = (envName: string, fileValue: unknown, fallback: number): number => {
    const raw = process.env[envName] ?? (typeof fileValue === 'number' ? String(fileValue) : undefined);
    const n = raw === undefined ? fallback : Number(raw);
    return Number.isFinite(n) ? n : fallback;
  };

  return {
    name: 'queue',
    port: num('QUEUE_PORT', file.port, 18720),
    host: process.env.HOST ?? (typeof file.host === 'string' ? file.host : '127.0.0.1'),
    dataDir: resolve(process.env.DATA_DIR ?? (typeof file.dataDir === 'string' ? file.dataDir : '.data/queue')),
    targetUrl: process.env.TARGET_URL ?? (typeof file.targetUrl === 'string' ? file.targetUrl : 'http://127.0.0.1:18721'),
    leaseTtlMs: num('LEASE_TTL_MS', file.leaseTtlMs, 12_000),
    activationTickMs: num('ACTIVATION_TICK_MS', file.activationTickMs, 300),
    defaultMaxUnconfirmed: num('DEFAULT_MAX_UNCONFIRMED', file.defaultMaxUnconfirmed, 8),
    quotas:
      file.quotas && typeof file.quotas === 'object'
        ? (file.quotas as Record<string, number>)
        : {},
  };
}

export interface TargetConfig {
  name: string;
  port: number;
  host: string;
  dataDir: string;
}

export function loadTargetConfig(): TargetConfig {
  const configPath = process.env.TARGET_CONFIG ?? resolve(process.cwd(), 'config', 'target.json');
  const file = readOptionalJson(configPath);
  const num = (envName: string, fileValue: unknown, fallback: number): number => {
    const raw = process.env[envName] ?? (typeof fileValue === 'number' ? String(fileValue) : undefined);
    const n = raw === undefined ? fallback : Number(raw);
    return Number.isFinite(n) ? n : fallback;
  };
  return {
    name: 'target',
    port: num('TARGET_PORT', file.port, 18721),
    host: process.env.HOST ?? (typeof file.host === 'string' ? file.host : '127.0.0.1'),
    dataDir: resolve(process.env.DATA_DIR ?? (typeof file.dataDir === 'string' ? file.dataDir : '.data/target')),
  };
}
