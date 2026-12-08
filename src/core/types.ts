/**
 * 队列、工作者、发布目标之间共享的领域类型。
 * 三个进程各自持有独立的本地数据文件，仅通过 HTTP + 这些 JSON 结构交接。
 */

/** 作业在队列中的生命周期：
 * queued    已提交，等待领取（受渠道额度限制）
 * leased    已被某个工作进程凭租约领取，构建中
 * delivered 工作者已交付结果，队列已落盘接收，等待向发布目标确认激活
 * activated 发布目标已激活且队列已拿到/查到回执（终态成功）
 * failed    构建失败，或激活遇到不可恢复冲突（终态失败）
 */
export type JobStatus = 'queued' | 'leased' | 'delivered' | 'activated' | 'failed';

/** 构建输入夹具的内容：发布方按渠道提交的构建输入 */
export interface BuildOptions {
  /** 模拟构建耗时（毫秒）。真实场景可替换为调用构建器 */
  durationMs?: number;
  /** 模拟构建失败 */
  fail?: boolean;
  failReason?: string;
  /** 期望产物路径 */
  artifact?: string;
  /** 构建日志片段 */
  logs?: string[];
}

export interface BuildInput {
  /** 渠道标识，例如 web / api / backlog */
  channel: string;
  /** 版本号，渠道内唯一；发布目标按版本去重，每版只记一次履历 */
  version: string;
  /** 标题/说明 */
  title?: string;
  /** 来源夹具名 */
  fixture?: string;
  build?: BuildOptions;
  /** 允许夹具携带任意扩展字段 */
  [key: string]: unknown;
}

/** 工作者交付的构建结果 */
export interface BuildResultPayload {
  ok: boolean;
  version: string;
  artifact?: string;
  summary?: string;
  sizeBytes?: number;
  error?: string;
  logs?: string[];
  /** 实际构建耗时（工作者统计） */
  durationMs?: number;
}

export interface JobEvent {
  at: number;
  type: string;
  message?: string;
  [key: string]: unknown;
}

export interface LeaseInfo {
  /** 租约令牌；交付/心跳/进度都必须带回当前有效租约 */
  leaseId: string;
  workerId: string;
  /** 第几次尝试（首次领取为 1，租约换手后递增） */
  attempt: number;
  claimedAt: number;
  /** 租约到期时间戳；到期后队列可把作业交给其他进程 */
  expiresAt: number;
}

/** 队列已接收的结果（持久化，重启不丢） */
export interface ReceivedResult {
  /** 工作者为本次构建尝试生成的幂等交付 ID，HTTP 重试复用 */
  deliveryId: string;
  leaseId: string;
  receivedAt: number;
  payload: BuildResultPayload;
}

/** 发布目标的激活履历记录（目标侧持久化，按渠道受理顺序追加） */
export interface ActivationRecord {
  activationId: string;
  /** 幂等键：队列作业 ID */
  jobId: string;
  channel: string;
  version: string;
  title?: string;
  artifact?: string;
  summary?: string;
  /** 渠道内激活序号，从 1 开始，即受理/激活顺序 */
  seq: number;
  activatedAt: number;
}

/** 队列侧确认激活时保存的回执 + 确认来源 */
export interface ActivationConfirmation {
  receipt: ActivationRecord;
  confirmedAt: number;
  /** activate=本次 POST 激活成功；query=激活其实已在目标完成，靠查询找回回执 */
  via: 'query' | 'activate';
}

export interface JobRecord {
  id: string;
  channel: string;
  input: BuildInput;
  status: JobStatus;
  createdAt: number;
  updatedAt: number;
  attempt: number;
  progress?: { percent: number; phase: string; message?: string; at: number };
  lease?: LeaseInfo;
  result?: ReceivedResult;
  /** 该渠道内的“结果受理序号”，交付落盘时分配，决定逐版激活顺序 */
  acceptedSeq?: number;
  activation?: ActivationConfirmation;
  activationError?: { message: string; at: number; attempts: number };
  events: JobEvent[];
}

/** 队列持久化根状态（单个原子写入的 JSON 文档） */
export interface QueueState {
  format: 'release-queue-state/v1';
  createdAt: number;
  jobs: Record<string, JobRecord>;
  /** 每个渠道已分配的受理序号 */
  channelAcceptSeq: Record<string, number>;
  /** 每个渠道“已接收未确认激活”结果数上限的运行时覆盖值 */
  quotas: Record<string, number>;
  defaultMaxUnconfirmed: number;
}

/** 发布目标持久化根状态 */
export interface TargetState {
  format: 'release-target-state/v1';
  createdAt: number;
  channels: Record<string, TargetChannelState>;
}

export interface TargetChannelState {
  current: ActivationRecord | null;
  history: ActivationRecord[];
}
