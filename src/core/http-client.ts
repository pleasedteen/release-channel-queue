/** 进程间 HTTP 客户端：统一超时与错误形态，网络错误以异常抛出 */

export interface JsonResponse<T> {
  status: number;
  ok: boolean;
  data: T;
}

export async function jsonRequest<T = any>(
  url: string,
  init: { method?: string; body?: unknown; timeoutMs?: number } = {},
): Promise<JsonResponse<T>> {
  const timeoutMs = init.timeoutMs ?? 5000;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(new Error(`请求超时 ${timeoutMs}ms: ${url}`)), timeoutMs);
  try {
    const res = await fetch(url, {
      method: init.method ?? 'GET',
      headers: init.body !== undefined ? { 'content-type': 'application/json' } : undefined,
      body: init.body !== undefined ? JSON.stringify(init.body) : undefined,
      signal: controller.signal,
    });
    const text = await res.text();
    let data: unknown = null;
    if (text) {
      try {
        data = JSON.parse(text);
      } catch {
        data = { raw: text };
      }
    }
    return { status: res.status, ok: res.ok, data: data as T };
  } finally {
    clearTimeout(timer);
  }
}

/** 带重试的请求（用于工作者轮询/交付等需要容忍队列短暂重启的场景） */
export async function jsonRequestWithRetry<T = any>(
  url: string,
  init: { method?: string; body?: unknown; timeoutMs?: number; retries?: number; retryDelayMs?: number } = {},
): Promise<JsonResponse<T>> {
  const retries = init.retries ?? 0;
  const retryDelayMs = init.retryDelayMs ?? 400;
  let lastError: unknown;
  for (let attempt = 0; attempt <= retries; attempt++) {
    try {
      return await jsonRequest<T>(url, init);
    } catch (err) {
      lastError = err;
      if (attempt < retries) await new Promise((r) => setTimeout(r, retryDelayMs));
    }
  }
  throw lastError;
}
