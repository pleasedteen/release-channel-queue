import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';

export interface HttpContext {
  req: IncomingMessage;
  res: ServerResponse;
  params: Record<string, string>;
  query: URLSearchParams;
  body: unknown;
}

export type RouteHandler = (ctx: HttpContext) => unknown | Promise<unknown>;

interface Route {
  method: string;
  regex: RegExp;
  keys: string[];
  handler: RouteHandler;
}

export interface JsonServer {
  server: Server;
  get: (pattern: string, handler: RouteHandler) => void;
  post: (pattern: string, handler: RouteHandler) => void;
  put: (pattern: string, handler: RouteHandler) => void;
  delete: (pattern: string, handler: RouteHandler) => void;
  listen: (port: number, host: string) => Promise<void>;
  close: () => Promise<void>;
}

function compilePattern(pattern: string): { regex: RegExp; keys: string[] } {
  const keys: string[] = [];
  const source = pattern
    .split('/')
    .map((segment) => {
      if (segment.startsWith(':')) {
        keys.push(segment.slice(1));
        return '([^/]+)';
      }
      return segment.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    })
    .join('/');
  return { regex: new RegExp(`^${source}/?$`), keys };
}

function sendJson(res: ServerResponse, status: number, data: unknown): void {
  const body = JSON.stringify(data);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body),
  });
  res.end(body);
}

async function readBody(req: IncomingMessage, maxBytes = 2 * 1024 * 1024): Promise<unknown> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of req) {
    const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    size += buf.length;
    if (size > maxBytes) throw new Error('请求体过大');
    chunks.push(buf);
  }
  if (chunks.length === 0) return {};
  const text = Buffer.concat(chunks).toString('utf8');
  if (!text.trim()) return {};
  return JSON.parse(text) as unknown;
}

/** 极简 JSON 路由服务器，仅依赖 Node 内置 http */
export function createJsonServer(name: string): JsonServer {
  const routes: Route[] = [];
  const add = (method: string, pattern: string, handler: RouteHandler) => {
    const { regex, keys } = compilePattern(pattern);
    routes.push({ method, regex, keys, handler });
  };

  const server = createServer(async (req, res) => {
    try {
      const url = new URL(req.url ?? '/', 'http://localhost');
      const pathname = url.pathname;
      const route = routes.find(
        (r) => r.method === req.method && r.regex.test(pathname),
      );
      if (!route) {
        sendJson(res, 404, { ok: false, error: `NOT_FOUND: ${req.method} ${pathname}` });
        return;
      }
      const match = pathname.match(route.regex);
      const params: Record<string, string> = {};
      route.keys.forEach((key, i) => {
        params[key] = decodeURIComponent(match?.[i + 1] ?? '');
      });

      let body: unknown = {};
      if (req.method === 'POST' || req.method === 'PUT' || req.method === 'PATCH') {
        body = await readBody(req);
      }

      const ctx: HttpContext = { req, res, params, query: url.searchParams, body };
      const result = await route.handler(ctx);

      if (res.writableEnded || res.destroyed) return;
      if (result && typeof result === 'object' && 'status' in result && 'data' in result) {
        const r = result as { status: number; data: unknown };
        sendJson(res, r.status, r.data);
      } else {
        sendJson(res, 200, result ?? { ok: true });
      }
    } catch (err) {
      if (!res.writableEnded) {
        const message = err instanceof Error ? err.message : String(err);
        sendJson(res, 400, { ok: false, error: message });
      }
      console.error(`[${name}] 请求处理失败:`, err);
    }
  });

  return {
    server,
    get: (p, h) => add('GET', p, h),
    post: (p, h) => add('POST', p, h),
    put: (p, h) => add('PUT', p, h),
    delete: (p, h) => add('DELETE', p, h),
    listen: (port, host) =>
      new Promise<void>((resolve, reject) => {
        server.once('error', reject);
        server.listen(port, host, () => {
          server.removeListener('error', reject);
          resolve();
        });
      }),
    close: () =>
      new Promise<void>((resolve) => {
        server.close(() => resolve());
      }),
  };
}

export { sendJson };
