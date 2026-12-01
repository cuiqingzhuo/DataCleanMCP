import { AsyncLocalStorage } from 'node:async_hooks';
import { randomBytes } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { createServer, request as httpRequest, type IncomingMessage, type ServerResponse } from 'node:http';
import { pipeline } from 'node:stream/promises';
import { toNodeHandler } from '@modelcontextprotocol/node';
import { createMcpHandler, fromJsonSchema, McpServer } from '@modelcontextprotocol/server';

type JsonObject = Record<string, unknown>;
type Call = { headers: Record<string, string> };
const context = new AsyncLocalStorage<Call>();
const title = 'DataClean MCP';
const publicUrl = new URL(process.env.PUBLIC_URL ?? 'http://127.0.0.1:8080');
const backend = new URL(process.env.BACKEND_URL ?? 'http://127.0.0.1:8081');
if (backend.protocol !== 'http:') throw new Error('BACKEND_URL must be an internal http endpoint');

const contracts = JSON.parse(readFileSync(new URL('../contracts/mcp-tools.json', import.meta.url), 'utf8')) as {
  tools: {name: string; description: string; inputSchema: JsonObject; outputSchema: JsonObject}[];
};
const schemas = contracts.tools.map((tool) => ({
  ...tool,
  inputSchema: fromJsonSchema<JsonObject>(tool.inputSchema),
  outputSchema: fromJsonSchema<JsonObject>(tool.outputSchema),
}));
const unavailable = {code: 'UNAVAILABLE', message: '服务暂时不可用，请稍后重试。', retryable: true, field: null};

const mcp = createMcpHandler(() => {
  const server = new McpServer({name: 'dataclean-mcp', title, version: '0.1.0'});
  const call = context.getStore();
  for (const {name, description, inputSchema, outputSchema} of schemas) {
    server.registerTool(name, {description, inputSchema, outputSchema}, async (args) => {
      let payload: JsonObject = unavailable;
      let isError = true;
      if (call) {
        try {
          const response = await fetch(new URL('/internal/tool/' + name, backend), {
            method: 'POST',
            headers: {...call.headers, 'Content-Type': 'application/json'},
            body: JSON.stringify(args),
            signal: AbortSignal.timeout(15000),
          });
          payload = await response.json() as JsonObject;
          isError = !response.ok;
        } catch {
          console.warn(JSON.stringify({event: 'tool.backend_unavailable', tool: name, trace_id: call.headers['x-trace-id']}));
        }
      }
      return {isError, structuredContent: payload, content: [{type: 'text', text: JSON.stringify(payload)}]};
    });
  }
  return server;
}, {
  legacy: 'stateless',
  maxRequestBodySize: 512 * 1024,
});
const serveMcp = toNodeHandler(mcp, {maxRequestBodySize: 512 * 1024});
const uuid = '[a-fA-F0-9-]{36}';
const webPath = new RegExp(
  '^/(?:$|(?:readyz|livez)$|static/(?:app\\.js|styles\\.css)$|' +
  '\\.well-known/oauth-protected-resource(?:/mcp)?$|auth/(?:login|callback)$|' +
  'api/(?:session|actions/[a-z_]+|upload/' + uuid + '|files/[A-Za-z0-9_.-]+|' +
  'artifacts/' + uuid + '/(?:csv|report|reviews)|plans/' + uuid + '(?:/confirm)?)$|' +
  'review/' + uuid + '$|download/' + uuid + '/(?:csv|report|reviews)$)',
);

function json(res: ServerResponse, status: number, body: object) {
  res.writeHead(status, {'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store'});
  res.end(JSON.stringify(body));
}

function trace(): Call {
  const traceId = randomBytes(16).toString('hex');
  return {headers: {'x-trace-id': traceId, traceparent: '00-' + traceId + '-' + randomBytes(8).toString('hex') + '-01'}};
}

async function protocol(req: IncomingMessage, res: ServerResponse, call: Call) {
  for (const name of ['authorization', 'x-dataclean-project']) {
    const value = req.headers[name];
    if (typeof value === 'string') call.headers[name] = value;
  }
  const checks = await fetch(new URL('/internal/auth', backend), {
    headers: call.headers, signal: AbortSignal.timeout(8000),
  });
  if (!checks.ok) {
    const meta = new URL('/.well-known/oauth-protected-resource/mcp', publicUrl);
    if (checks.status === 401) {
      res.setHeader('WWW-Authenticate', 'Bearer resource_metadata="' + meta + '", scope="dataclean:use"');
    }
    const problem = await checks.json() as JsonObject;
    if (problem.code === 'INSUFFICIENT_SCOPE') {
      res.setHeader('WWW-Authenticate', 'Bearer error="insufficient_scope", scope="dataclean:use", resource_metadata="' + meta + '"');
    }
    if (checks.status === 429) res.setHeader('Retry-After', '60');
    res.setHeader('Connection', 'close');
    return json(res, checks.status, problem);
  }
  await checks.body?.cancel();
  await context.run(call, () => serveMcp(req, res));
}

function proxy(req: IncomingMessage, res: ServerResponse, call: Call) {
  const headers = {...req.headers, ...call.headers, host: backend.host};
  const upstream = httpRequest(new URL(backend.origin + req.url), {method: req.method, headers}, (response) => {
    res.writeHead(response.statusCode ?? 502, response.headers);
    void pipeline(response, res).catch(() => res.destroy());
  });
  upstream.setTimeout(310000, () => upstream.destroy());
  res.on('close', () => upstream.destroy());
  upstream.on('error', () => {
    if (!res.headersSent) json(res, 503, unavailable);
    else res.destroy();
  });
  const isUpload = req.method === 'PUT' && /^\/api\/upload\//.test(req.url ?? '');
  let bytes = 0;
  req.on('data', (chunk: Buffer) => {
    if (!isUpload && (bytes += chunk.length) > 64 * 1024) {
      if (!res.headersSent) {
        res.setHeader('Connection', 'close');
        json(res, 413, {code: 'BODY_LIMIT', message: '请求体超过大小限制。', retryable: false, field: null});
      }
      upstream.destroy();
    }
  });
  req.on('error', () => upstream.destroy());
  req.pipe(upstream);
}

const http = createServer({requestTimeout: 300000, headersTimeout: 15000}, (req, res) => {
  const path = req.url?.split('?', 1)[0] ?? '';
  const call = trace();
  res.setHeader('X-Trace-Id', call.headers['x-trace-id']);
  res.setHeader('Referrer-Policy', 'no-referrer');
  res.setHeader('X-Content-Type-Options', 'nosniff');
  if (path !== '/livez' && req.headers.host !== publicUrl.host) {
    return json(res, 403, {code: 'HOST_FORBIDDEN', message: '请求主机与服务配置不一致。', retryable: false, field: null});
  }
  if (path === '/mcp') {
    if (req.headers.origin && req.headers.origin !== publicUrl.origin) {
      return json(res, 403, {code: 'ORIGIN_FORBIDDEN', message: '请求来源不在允许范围内。', retryable: false, field: null});
    }
    void protocol(req, res, call).catch(() => {
      if (!res.headersSent) json(res, 503, unavailable);
      else res.destroy();
    });
  } else if (webPath.test(path)) {
    proxy(req, res, call);
  } else {
    json(res, 404, {code: 'NOT_FOUND', message: '页面不存在。', retryable: false, field: null});
  }
});
http.listen(Number(process.env.PORT ?? '8080'), process.env.BIND_HOST ?? '127.0.0.1', () => {
  console.log(JSON.stringify({event: 'gateway.listening', port: Number(process.env.PORT ?? '8080')}));
});
for (const event of ['SIGINT', 'SIGTERM'] as const) {
  process.once(event, () => { http.close(); void mcp.close(); });
}
