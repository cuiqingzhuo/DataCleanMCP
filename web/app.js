const $ = (id) => document.getElementById(id);
const parts = location.pathname.split('/').slice(1);
const terminal = new Set(['succeeded', 'failed', 'rejected', 'cancelled']);
const labels = {queued: '排队中', running: '运行中', succeeded: '已完成',
  failed: '失败', rejected: '未通过验收', cancel_requested: '等待取消', cancelled: '已取消'};
let session;
let currentPlan;
let lookup = 0;

function notice(message, error = false) {
  $('notice').textContent = message;
  $('notice').classList.toggle('error', error);
  $('notice').hidden = !message;
}

async function api(url, init) {
  const response = await fetch(url, init);
  if (response.status === 204) return null;
  const body = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(body.message ?? '请求失败，请重试。');
  return body;
}

function post(url, body) {
  return api(url, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)});
}

function action(name, args) {
  return post('/api/actions/' + name, args);
}

function on(id, event, fn) {
  $(id).addEventListener(event, async (input) => {
    input.preventDefault();
    notice('');
    try {
      await fn();
    } catch (error) {
      notice(error.message, true);
    }
  });
}

function datum(container, label, value) {
  const term = document.createElement('dt');
  term.textContent = label;
  const description = document.createElement('dd');
  description.textContent = value;
  container.append(term, description);
}

function link(container, label, href) {
  if (!href) return;
  const url = new URL(href, location.href);
  if (url.origin !== location.origin) return;
  const anchor = document.createElement('a');
  anchor.href = url.href;
  anchor.textContent = label;
  container.append(anchor);
}

function renderJob(job) {
  const info = $('job-info');
  info.replaceChildren();
  const list = document.createElement('dl');
  datum(list, '状态', labels[job.status] ?? job.status);
  datum(list, '阶段', job.stage);
  datum(list, '尝试次数', job.attempt);
  if (job.result?.dataset_id) datum(list, '数据集 ID', job.result.dataset_id);
  if (job.result_version_id) datum(list, '版本 ID', job.result_version_id);
  if (job.error) datum(list, '错误', job.error.message);
  info.append(list);
  const links = document.createElement('div');
  links.className = 'links';
  link(links, '打开复核计划', job.result?.review_url);
  link(links, '查看验收报告', job.result?.report_url);
  link(links, '下载复核记录', job.result?.reviews_url);
  link(links, '下载清洗结果', job.result?.download_url);
  info.append(links);
  $('cancel').hidden = terminal.has(job.status) || job.status === 'cancel_requested';
}

async function follow(jobId) {
  const generation = ++lookup;
  $('job-id').value = jobId;
  while (generation === lookup) {
    const job = await action('get_job_status', {job_id: jobId});
    if (generation !== lookup) return;
    renderJob(job);
    if (terminal.has(job.status)) return;
    await new Promise((resolve) => setTimeout(resolve, 1800));
  }
}

function isXlsx() {
  return $('file').files[0]?.name.toLowerCase().endsWith('.xlsx');
}

$('file').addEventListener('change', () => {
  $('sheet-field').hidden = !isXlsx();
  $('csv-options').hidden = isXlsx();
});

let stagedUpload;
on('upload-form', 'submit', async () => {
  const file = $('file').files[0];
  $('upload-button').disabled = true;
  let job;
  try {
    if (!stagedUpload || stagedUpload.file !== file || stagedUpload.grant.expires_at < Date.now() / 1000) {
      const grant = await action('begin_upload', {filename: file.name, size: file.size, format: isXlsx() ? 'xlsx' : 'csv'});
      notice('正在上传文件。');
      const response = await fetch(grant.upload_url, {method: 'PUT', headers: grant.upload_headers, body: file});
      if (!response.ok) throw new Error('上传失败，请重新提交。');
      stagedUpload = {file, grant};
    }
    const delimiter = $('delimiter').value;
    job = await action('finish_upload', {upload_id: stagedUpload.grant.upload_id,
      sheet: isXlsx() ? $('sheet').value.trim() || null : null,
      encoding: $('encoding').value, delimiter: delimiter === 'tab' ? '\t' : delimiter});
    notice('上传完成，作业已登记。');
  } finally {
    $('upload-button').disabled = false;
  }
  await follow(job.job_id);
});

on('job-form', 'submit', () => follow($('job-id').value.trim()));
on('cancel', 'click', async () => {
  const job = await action('cancel_job', {job_id: $('job-id').value.trim()});
  renderJob(job);
});
on('dev-login', 'submit', async () => {
  await post('/api/session', {token: $('token').value});
  $('token').value = '';
  await load();
});
on('logout', 'click', async () => {
  await api('/api/session', {method: 'DELETE'});
  location.reload();
});

async function renderPlan(plan) {
  currentPlan = plan;
  const impact = $('impact');
  impact.replaceChildren();
  for (const [label, value] of [
    ['输入行数', plan.preview.rows_before], ['预计保留', plan.preview.rows],
    ['预计删除', plan.preview.dropped], ['待复核项', plan.preview.reviews],
    ['验收预判', plan.preview.passed ? '通过' : '存在阻断项'], ['规则摘要', plan.rules_digest],
  ]) datum(impact, label, value);
  $('configuration').textContent = JSON.stringify(plan.configuration, null, 2);
  $('examples').textContent = JSON.stringify({删除: plan.preview.dropped_examples, 复核: plan.preview.review_examples,
    命中统计: plan.preview.rule_hits, 阻断项: plan.preview.blocking}, null, 2);
  $('review-state').textContent = plan.confirmed_by ? '已由 ' + plan.confirmed_by + ' 确认。' :
    plan.review_required ? (session.can_review ? '核对规则和预计影响后可确认。' : '等待具备复核权限的成员确认。') : '此计划可直接提交。';
  $('confirm').hidden = !session.can_review || !plan.review_required || Boolean(plan.confirmed_by);
}

on('confirm', 'click', async () => {
  $('confirm').disabled = true;
  try {
    await renderPlan(await post('/api/plans/' + currentPlan.plan_id + '/confirm',
      {rules_digest: currentPlan.rules_digest}));
  } finally {
    $('confirm').disabled = false;
  }
});

on('download-button', 'click', async () => {
  const grant = await api('/api/artifacts/' + encodeURIComponent(parts[1]) + '/' + encodeURIComponent(parts[2]));
  location.assign(grant.url);
});

async function load() {
  for (const view of ['signin', 'account', 'home', 'review', 'download']) $(view).hidden = true;
  session = await api('/api/session');
  if (!session.authenticated) {
    $('signin').hidden = false;
    $('dev-login').hidden = !session.development;
    $('oidc-login').hidden = session.development;
    $('oidc-login').href = '/auth/login?next=' + encodeURIComponent(location.pathname);
    return;
  }
  $('account').hidden = false;
  $('identity').textContent = session.project + ' · ' + session.actor;
  if (parts[0] === 'review') {
    $('review').hidden = false;
    await renderPlan(await api('/api/plans/' + encodeURIComponent(parts[1])));
  } else if (parts[0] === 'download') {
    const title = {csv: '下载清洗数据', report: '下载验收报告', reviews: '下载复核与溯源记录'};
    $('download-title').textContent = title[parts[2]] ?? '下载产物';
    $('download').hidden = false;
  } else {
    $('home').hidden = false;
  }
}

load().catch((error) => notice(error.message, true));
