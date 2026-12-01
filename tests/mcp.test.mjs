import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { Client, StreamableHTTPClientTransport } from '@modelcontextprotocol/client';

async function unusedPort() {
  const server = createServer();
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const {port} = server.address();
  await new Promise((resolve) => server.close(resolve));
  return port;
}

const secret = () => randomBytes(32).toString('hex');
const fixture = (name) => readFile(new URL('../examples/' + name, import.meta.url));

async function launch(t) {
  if (process.env.DATACLEAN_TEST_BASE) {
    return {base: process.env.DATACLEAN_TEST_BASE, agent: process.env.DATACLEAN_TEST_AGENT,
      other: process.env.DATACLEAN_TEST_OTHER, reviewer: process.env.DATACLEAN_TEST_REVIEWER,
      otherReviewer: process.env.DATACLEAN_TEST_OTHER_REVIEWER};
  }
  const directory = await mkdtemp(join(process.env.DATACLEAN_TEST_TMP ?? tmpdir(), 'dataclean-test-'));
  const children = [];
  const logs = [];
  t.after(async () => {
    await Promise.all(children.map((child) => {
      if (child.exitCode !== null || child.signalCode !== null) return;
      return new Promise((resolve) => {
        child.once('exit', resolve);
        child.kill();
      });
    }));
    if (!t.passed) t.diagnostic(logs.slice(-25).join(''));
    await rm(directory, {recursive: true, force: true, maxRetries: 5});
  });
  const port = await unusedPort();
  const apiPort = await unusedPort();
  const base = 'http://127.0.0.1:' + port;
  const agent = secret(), other = secret(), reviewer = secret(), otherReviewer = secret();
  const users = {
    [agent]: {sub: 'worker-client', project: 'class/a'},
    [other]: {sub: 'other-client', project: 'other/b'},
    [reviewer]: {sub: 'reviewer', project: 'class/a', browser: true, reviewer: true},
    [otherReviewer]: {sub: 'other-reviewer', project: 'other/b', browser: true, reviewer: true},
  };
  const env = {...process.env, DATA_DIR: directory, TEMP_DIR: join(directory, 'temp'), DATABASE_URL: '',
    S3_BUCKET: '', AUTH_MODE: 'dev', DEV_USERS: JSON.stringify(users), SIGNING_SECRET: secret(),
    PUBLIC_URL: base, BACKEND_URL: 'http://127.0.0.1:' + apiPort, PORT: String(port),
    BIND_HOST: '127.0.0.1', REQUESTS_PER_MINUTE: '3000'};
  const python = process.env.PYTHON ?? 'python';
  for (const [bin, ...args] of [
    [python, '-m', 'uvicorn', 'dataclean.api:app', '--host', '127.0.0.1', '--port', String(apiPort), '--no-access-log'],
    [python, '-m', 'dataclean.worker', 'local'],
    [process.execPath, 'dist/gateway.js'],
  ]) {
    const child = spawn(bin, args, {env, stdio: ['ignore', 'pipe', 'pipe'], windowsHide: true});
    child.on('error', (err) => logs.push(err.message));
    child.stdout.on('data', (data) => logs.push(String(data)));
    child.stderr.on('data', (data) => logs.push(String(data)));
    children.push(child);
  }
  for (let i = 0; i < 100; ++i) {
    const response = await fetch(base + '/readyz').catch(() => null);
    if (response?.ok) return {base, agent, other, reviewer, otherReviewer};
    await delay(200);
  }
  assert.fail('The development stack did not start');
}

async function connect(t, base, token, mode) {
  const versions = mode === 'legacy' ? ['2025-11-25'] : ['2026-07-28'];
  const client = new Client({name: 'dataclean-acceptance-' + mode, version: '1.0.0'},
    {versionNegotiation: {mode, supportedProtocolVersions: versions}});
  t.after(() => client.close());
  await client.connect(new StreamableHTTPClientTransport(new URL(base + '/mcp'), {
    requestInit: {headers: {authorization: 'Bearer ' + token}},
  }));
  assert.equal(client.getProtocolEra(), mode === 'legacy' ? 'legacy' : 'modern');
  return client;
}

async function tool(client, name, args, code) {
  const result = await client.callTool({name, arguments: args});
  const body = result.structuredContent ?? JSON.parse(result.content[0].text);
  if (code) {
    assert.equal(result.isError, true);
    assert.equal(body.code, code);
  } else {
    assert.ok(!result.isError, name + ' ' + JSON.stringify(result));
  }
  return body;
}

async function waitJob(client, job, expected = 'succeeded') {
  for (let i = 0; i < 140; ++i) {
    const current = await tool(client, 'get_job_status', {job_id: job.job_id});
    if (['succeeded', 'rejected', 'failed', 'cancelled'].includes(current.status)) {
      assert.equal(current.status, expected, JSON.stringify(current));
      return current;
    }
    await delay(180);
  }
  assert.fail('Job took too long: ' + job.job_id);
}

async function browser(base, token) {
  const response = await fetch(base + '/api/session', {
    method: 'POST', headers: {'content-type': 'application/json', origin: base},
    body: JSON.stringify({token}),
  });
  assert.equal(response.status, 200);
  return response.headers.get('set-cookie').split(';', 1)[0];
}

async function confirm(base, plan, cookie, expected = 200) {
  const response = await fetch(base + '/api/plans/' + plan.plan_id + '/confirm', {
    method: 'POST', headers: {'content-type': 'application/json', origin: base, cookie},
    body: JSON.stringify({rules_digest: plan.rules_digest}),
  });
  assert.equal(response.status, expected);
}

test('MCP 2026-07-28 and 2025-11-25 complete the order workflow', {timeout: 120000}, async (t) => {
  const {base, agent, other, reviewer, otherReviewer} = await launch(t);
  const unauthorized = await fetch(base + '/mcp', {method: 'POST'});
  assert.equal(unauthorized.status, 401);
  assert.match(unauthorized.headers.get('www-authenticate'), /oauth-protected-resource\/mcp/);
  const badOrigin = await fetch(base + '/mcp', {method: 'POST', headers: {origin: 'https://invalid.example'}});
  assert.equal(badOrigin.status, 403);
  assert.equal((await fetch(base + '/')).status, 200);
  assert.equal((await fetch(base + '/internal/auth')).status, 404);
  const cookie = await browser(base, reviewer);
  const wrongCookie = await browser(base, otherReviewer);
  const outsider = await connect(t, base, other, 'auto');
  const buffers = await Promise.all([fixture('orders.csv'), fixture('order-rules.json')]);
  const [csv, metadata] = buffers;
  const config = JSON.parse(metadata);
  const checksum = createHash('sha256').update(csv).digest('hex');
  const outsiderGrant = await tool(outsider, 'begin_upload', {filename: 'orders.csv', size: csv.length, format: 'csv'});
  const outsiderPut = await fetch(outsiderGrant.upload_url, {method: 'PUT', headers: outsiderGrant.upload_headers, body: csv});
  assert.ok(outsiderPut.ok);
  const outsiderJob = await waitJob(outsider, await tool(outsider, 'finish_upload', {upload_id: outsiderGrant.upload_id}));
  assert.equal(outsiderJob.result.rows, 6);
  const results = [];
  for (const mode of ['auto', 'legacy']) {
    const client = await connect(t, base, agent, mode);
    const list = await client.listTools();
    assert.equal(list.tools.length, 9);
    assert.equal(list.tools.find(({name}) => name === 'plan_cleaning').inputSchema.additionalProperties, false);
    const grant = await tool(client, 'begin_upload', {filename: 'orders.csv', size: csv.length, format: 'csv', sha256: checksum});
    const put = await fetch(grant.upload_url, {method: 'PUT', headers: grant.upload_headers, body: csv});
    assert.ok(put.ok, await put.text());
    const finish = await tool(client, 'finish_upload', {upload_id: grant.upload_id});
    const repeat = await tool(client, 'finish_upload', {upload_id: grant.upload_id});
    assert.equal(repeat.job_id, finish.job_id);
    const original = await waitJob(client, finish);
    assert.equal(original.result.rows, 6);
    assert.equal(original.result.sha256, checksum);
    assert.ok(!(await fetch(grant.upload_url, {method: 'PUT', headers: grant.upload_headers, body: csv})).ok || process.env.DATACLEAN_TEST_S3 === '1');
    const version = {dataset_id: original.result.dataset_id, version_id: original.result.version_id};
    const profiled = await waitJob(client, await tool(client, 'profile_data', version));
    assert.equal(profiled.result.columns[0].candidate, 'string');
    assert.equal(profiled.result.columns[0].leading_zero, 6);
    assert.equal(profiled.result.columns[1].ambiguous_dates, 2);
    assert.equal(profiled.result.examples[0].order_id, '•••');
    await tool(outsider, 'profile_data', version, 'NOT_FOUND');
    await tool(outsider, 'get_job_status', {job_id: finish.job_id}, 'NOT_FOUND');
    await tool(outsider, 'cancel_job', {job_id: finish.job_id}, 'NOT_FOUND');
    await tool(client, 'get_job_status', {job_id: outsiderJob.job_id}, 'NOT_FOUND');
    assert.equal((await tool(client, 'cancel_job', {job_id: finish.job_id})).status, 'succeeded');
    const plan = (await waitJob(client, await tool(client, 'plan_cleaning', {...version, ...config}))).result;
    assert.deepEqual([plan.preview.rows, plan.preview.dropped, plan.preview.reviews], [4, 2, 3]);
    const args = {plan_id: plan.plan_id, idempotency_key: 'orders-' + mode + '-' + secret()};
    await tool(client, 'clean_data', args, 'REVIEW_REQUIRED');
    await tool(outsider, 'clean_data', args, 'NOT_FOUND');
    await confirm(base, plan, '', 401);
    await confirm(base, plan, wrongCookie, 404);
    await confirm(base, {...plan, rules_digest: '0'.repeat(64)}, cookie, 409);
    await confirm(base, plan, cookie);
    const submitted = await Promise.all(Array.from({length: 10}, () => tool(client, 'clean_data', args)));
    assert.equal(new Set(submitted.map(({job_id}) => job_id)).size, 1);
    const cleaned = await waitJob(client, submitted[0]);
    assert.equal(cleaned.result.impact_digest, plan.preview.impact_digest);
    const output = {...version, version_id: cleaned.result_version_id};
    const quality = await tool(client, 'validate_data', {...output, ruleset_version: 'orders-v1'});
    assert.equal(quality.passed, true);
    const exported = await waitJob(client, await tool(client, 'export_data', output));
    const cached = await tool(client, 'export_data', output);
    assert.equal(exported.result.download_url, cached.download_url);
    await tool(outsider, 'export_data', output, 'NOT_FOUND');
    const downloadPath = '/api/artifacts/' + output.version_id;
    assert.equal((await fetch(base + downloadPath + '/csv', {headers: {cookie: wrongCookie}})).status, 404);
    const download = await fetch(base + downloadPath + '/csv', {headers: {cookie}});
    assert.equal(download.status, 200);
    const result = await fetch((await download.json()).url);
    assert.equal(result.status, 200);
    const text = await result.text();
    assert.match(text, /00123,2026-06-05,12.30/);
    assert.match(text, /00300,2026-06-21,,Manual check/);
    assert.match(text, /-5.00,'=A1/);
    results.push(text);
    const reviewFile = await fetch(base + downloadPath + '/reviews', {headers: {cookie}});
    const reviewRows = (await (await fetch((await reviewFile.json()).url)).text()).trim().split('\n').map(JSON.parse);
    assert.ok(reviewRows.some((row) => row.reason === 'parse_failed' && row.source_row === 6 && row.original === 'invalid'));
    assert.ok(reviewRows.some((row) => row.event === 'dropped' && row.source_row === 5 && row.kept_source_row === 4));
    const rejectPlan = (await waitJob(client, await tool(client, 'plan_cleaning', {
      ...version, ...config, quality: {...config.quality, max_reviews: 0},
    }))).result;
    await tool(client, 'clean_data', {...args, plan_id: rejectPlan.plan_id}, 'IDEMPOTENCY_CONFLICT');
    await confirm(base, rejectPlan, cookie);
    const reject = await waitJob(client, await tool(client, 'clean_data', {plan_id: rejectPlan.plan_id,
      idempotency_key: 'rejected-' + secret()}), 'rejected');
    await tool(client, 'export_data', {...version, version_id: reject.result_version_id}, 'EXPORT_BLOCKED');
  }
  assert.equal(results[0], results[1]);
});
