import { randomUUID } from 'node:crypto';
import { execFile } from 'node:child_process';
import { readFile, writeFile } from 'node:fs/promises';
import { basename, join } from 'node:path';
import { performance } from 'node:perf_hooks';
import { setTimeout as delay } from 'node:timers/promises';
import { promisify } from 'node:util';
import { Client, StreamableHTTPClientTransport } from '@modelcontextprotocol/client';

const base = process.env.DATACLEAN_TEST_BASE ?? 'http://127.0.0.1:8080';
const token = process.env.DATACLEAN_TEST_AGENT;
const reviewer = process.env.DATACLEAN_TEST_REVIEWER;
if (!token || !reviewer) throw new Error('Configure DATACLEAN_TEST_AGENT and DATACLEAN_TEST_REVIEWER');
const concurrency = 10;
const elapsed = (start) => Math.round(performance.now() - start);
const p95 = (times) => [...times].sort((a, b) => a - b)[Math.ceil(times.length * 0.95) - 1];

async function connect(index) {
  const client = new Client({name: 'dataclean-benchmark-' + index, version: '1.0.0'}, {versionNegotiation: {mode: 'auto'}});
  await client.connect(new StreamableHTTPClientTransport(new URL(base + '/mcp'), {
    requestInit: {headers: {authorization: 'Bearer ' + token}},
  }));
  return client;
}

async function invoke(client, name, args) {
  const response = await client.callTool({name, arguments: args});
  if (response.isError) throw new Error(JSON.stringify(response.structuredContent ?? response.content));
  return response.structuredContent;
}

async function wait(client, job, interrupt) {
  const start = performance.now();
  let waiting;
  for (;;) {
    const item = await invoke(client, 'get_job_status', {job_id: job.job_id});
    if (item.status === 'running' && waiting === undefined) waiting = elapsed(start);
    if (interrupt && item.stage === 'apply_and_validate') {
      await interrupt();
      interrupt = null;
    }
    if (item.status === 'succeeded') {
      return {result: item.result, observed_wait_ms: waiting ?? null, total_ms: elapsed(start), attempt: item.attempt};
    }
    if (!['queued', 'running'].includes(item.status) || elapsed(start) > 1_200_000) {
      throw new Error(JSON.stringify(item));
    }
    await delay(1100);
  }
}

async function ingest(client, path, fmt, sheet) {
  const bytes = await readFile(path);
  const grant = await invoke(client, 'begin_upload', {filename: basename(path), size: bytes.length, format: fmt});
  const start = performance.now();
  const response = await fetch(grant.upload_url, {method: 'PUT', headers: grant.upload_headers, body: bytes});
  if (!response.ok) throw new Error('Upload status ' + response.status);
  const upload_ms = elapsed(start);
  const job = await invoke(client, 'finish_upload', {upload_id: grant.upload_id, sheet});
  const {result, ...timings} = await wait(client, job);
  return {version: {dataset_id: result.dataset_id, version_id: result.version_id}, job_id: job.job_id,
    bytes: bytes.length, rows: result.rows, upload_ms, ...timings};
}

async function api(path, data, cookie) {
  const response = await fetch(base + path, {
    method: 'POST', headers: {'content-type': 'application/json', origin: base, ...(cookie ? {cookie} : {})},
    body: JSON.stringify(data),
  });
  if (!response.ok) throw new Error('HTTP ' + response.status + ' ' + await response.text());
  return response;
}

const login = await api('/api/session', {token: reviewer});
const cookie = login.headers.get('set-cookie').split(';', 1)[0];

async function plan(client, version, config) {
  const job = await invoke(client, 'plan_cleaning', {...version, ...config});
  const report = await wait(client, job);
  if (report.result.review_required) {
    await api('/api/plans/' + report.result.plan_id + '/confirm', {rules_digest: report.result.rules_digest}, cookie);
  }
  return report;
}

const clients = await Promise.all(Array.from({length: concurrency}, (_, index) => connect(index)));
try {
  const main = clients[0];
  const source = await ingest(main, 'examples/orders.csv', 'csv', null);
  const rules = JSON.parse(await readFile('examples/order-rules.json'));
  const planned = await plan(main, source.version, rules);
  const latency = [];
  const submission = [];
  let jobs = [];
  for (let round = 0; round < 3; ++round) {
    await Promise.all(clients.map(async (client) => {
      const start = performance.now();
      await invoke(client, 'get_job_status', {job_id: source.job_id});
      latency.push(elapsed(start));
    }));
    jobs = await Promise.all(clients.map(async (client) => {
      const start = performance.now();
      const job = await invoke(client, 'clean_data', {plan_id: planned.result.plan_id, idempotency_key: randomUUID()});
      submission.push(elapsed(start));
      return job;
    }));
    await Promise.all(jobs.map((job, index) => wait(clients[index], job)));
  }
  const report = {concurrency, samples: submission.length, short_p95_ms: p95(latency), submit_p95_ms: p95(submission)};
  console.log(JSON.stringify(report));
  if (process.argv[2]) {
    for (const [format, name, sheet] of [['csv', 'orders-100m.csv', null], ['xlsx', 'orders-20m.xlsx', 'Orders']]) {
      const source = await ingest(main, join(process.argv[2], name), format, sheet);
      const planned = await plan(main, source.version, {rules: [{op: 'deduplicate', keys: ['order_id'], conflict: 'keep_first'}]});
      const cleaned = await wait(main, await invoke(main, 'clean_data', {plan_id: planned.result.plan_id, idempotency_key: randomUUID()}));
      const {version, job_id, ...input} = source;
      report[format] = {input, preview_ms: planned.total_ms, cleaning_ms: cleaned.total_ms,
        cleaning_wait_ms: cleaned.observed_wait_ms, rows_out: cleaned.result.rows, dropped: cleaned.result.dropped,
        passed: cleaned.result.passed, attempt: cleaned.attempt};
      if (!cleaned.result.passed || cleaned.result.rows + cleaned.result.dropped !== input.rows
          || (format === 'csv' ? cleaned.result.dropped !== Math.floor(input.rows / 2) : cleaned.result.dropped !== 0)) {
        throw new Error('Unexpected record accounting ' + JSON.stringify(report[format]));
      }
      console.log(JSON.stringify({[format]: report[format]}));
      if (format === 'csv' && process.env.DATACLEAN_TEST_RESTART_WORKER === '1') {
        const job = await invoke(main, 'clean_data', {plan_id: planned.result.plan_id, idempotency_key: randomUUID()});
        let interrupted = false;
        const docker = promisify(execFile);
        const resumed = await wait(main, job, async () => {
          await docker('docker', ['compose', 'kill', '-s', 'SIGKILL', 'worker-heavy']);
          interrupted = true;
          await docker('docker', ['compose', 'start', 'worker-heavy']);
        });
        if (!interrupted || resumed.attempt < 2 || resumed.result.impact_digest !== cleaned.result.impact_digest) {
          throw new Error('Worker restart did not exercise durable retry');
        }
        report.worker_restart = {attempt: resumed.attempt, total_ms: resumed.total_ms, same_impact_digest: true,
          job_id: job.job_id, result_version_id: resumed.result.result_version_id};
        console.log(JSON.stringify({worker_restart: report.worker_restart}));
      }
    }
  }
  if (process.env.DATACLEAN_BENCH_REPORT) {
    await writeFile(process.env.DATACLEAN_BENCH_REPORT, JSON.stringify(report, null, 2) + '\n');
  }
} finally {
  await Promise.all(clients.map((client) => client.close()));
}
