import {
  appendFileSync,
  existsSync,
  mkdirSync,
  readFileSync,
  renameSync,
  writeFileSync,
} from 'node:fs';
import { dirname, join } from 'node:path';
import { randomUUID } from 'node:crypto';

/** 生成带前缀的 ID */
export function newId(prefix: string): string {
  return `${prefix}_${Date.now().toString(36)}_${randomUUID().slice(0, 8)}`;
}

/**
 * 单文件 JSON 持久化：
 *  - 每次状态变更都在同一进程的同步临界区内 mutate + 全量原子替换（tmp + rename）；
 *  - 服务进程是各自数据文件的唯一写者，多进程之间只通过 HTTP 交互；
 *  - kill -9 / 崩溃后，最近一次 rename 的状态仍然完整。
 */
export class JsonFileStore<T> {
  readonly filePath: string;
  private state: T;

  constructor(dataDir: string, fileName: string, initial: () => T) {
    mkdirSync(dataDir, { recursive: true });
    this.filePath = join(dataDir, fileName);
    if (existsSync(this.filePath)) {
      try {
        this.state = JSON.parse(readFileSync(this.filePath, 'utf8')) as T;
      } catch (err) {
        throw new Error(`持久化状态文件损坏 ${this.filePath}: ${(err as Error).message}`);
      }
    } else {
      this.state = initial();
      this.flush();
    }
  }

  /** 读取当前状态对象（只读使用；修改请走 mutate） */
  get(): T {
    return this.state;
  }

  /** 在同步临界区内修改并立即落盘 */
  mutate(fn: (state: T) => void): T {
    fn(this.state);
    this.flush();
    return this.state;
  }

  flush(): void {
    const tmp = `${this.filePath}.tmp-${process.pid}`;
    writeFileSync(tmp, JSON.stringify(this.state, null, 2), 'utf8');
    renameSync(tmp, this.filePath);
  }
}

/** 追加式审计日志（NDJSON），方便人工排查交接过程 */
export class AuditLog {
  constructor(private readonly filePath: string) {
    mkdirSync(dirname(filePath), { recursive: true });
  }

  record(event: Record<string, unknown>): void {
    try {
      appendFileSync(
        this.filePath,
        JSON.stringify({ at: new Date().toISOString(), ...event }) + '\n',
        'utf8',
      );
    } catch {
      /* 审计日志失败不影响主流程 */
    }
  }
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
