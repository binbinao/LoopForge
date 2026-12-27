package web

import "testing"

const timelinePrelude = `
const assert = require('node:assert/strict');
const fs = require('node:fs');
const source = fs.readFileSync('app/schedule-plans.js', 'utf8');
globalThis.escapeHTML = function(v){
  return String(v == null ? '' : v).replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;').replaceAll('"', '&quot;').replaceAll("'", '&#39;');
};
globalThis.state = { projectFilter: 'p1', data: { project: { id: 'p1', name: 'P1' }, projects: [{ id: 'p1', name: 'P1' }], workflows: [] } };
`

func TestSchedulePlanTimelineUI(t *testing.T) {
	script := timelinePrelude + `
async function check(assert) {
  const ledger = {
    id: 'lr-1', planId: 'plan-1', planName: '每日巡检', planRevision: 3, workflowId: 'wf-1', status: 'failed',
    triggerOrigin: 'timer', scheduledFor: '2026-12-27T01:00:00Z', createdAt: '2026-12-27T01:00:01Z',
    startedAt: '2026-12-27T01:00:02Z', finishedAt: '2026-12-27T01:00:20Z', runId: 'run-1',
    parameters: { env: 'prod' }, rootCauseNodeId: 'n2', blockedNodeIds: ['n3'],
    planSnapshot: {
      name: '每日巡检', revision: 3, cron: '0 9 * * *', timezone: 'Asia/Shanghai', concurrencyPolicy: 'skip', maxConcurrent: 1,
      workflowSnapshot: { id: 'wf-1', name: '巡检流程', version: 2, nodes: [
        { id: 'n1', name: '汇总步骤', type: 'assistant_task' },
        { id: 'n2', name: '发布步骤', type: 'script' },
        { id: 'n3', name: '通知步骤', type: 'approval' }
      ] }
    },
    usage: { totalTokens: 1200, inputTokens: 800, outputTokens: 400, cacheReadTokens: 100, cacheWriteTokens: 50, costUsd: 0, costStatus: 'unknown' }
  };
  const run = {
    id: 'run-1', status: 'failed', toolCalls: 4,
    usage: { totalTokens: 3000, inputTokens: 2000, outputTokens: 1000, cacheReadTokens: 300, cacheWriteTokens: 100, costUsd: 0.12, costStatus: 'reported' },
    nodes: {
      n1: { nodeId: 'n1', status: 'waiting_approval', attempt: 2, reworkCount: 1, provider: 'openai', model: 'gpt-test',
        startedAt: '2026-12-27T01:00:02Z', finishedAt: '2026-12-27T01:00:08Z',
        attempts: [
          { attempt: 1, status: 'failed', error: 'first failed', startedAt: '2026-12-27T01:00:02Z', finishedAt: '2026-12-27T01:00:04Z' },
          { attempt: 2, status: 'waiting_approval', startedAt: '2026-12-27T01:00:04Z', finishedAt: '2026-12-27T01:00:08Z' }
        ],
        structuredOutput: { summary: 'structured-ok' }, output: 'step output body',
        usage: { totalTokens: 900, inputTokens: 600, outputTokens: 300, cacheReadTokens: 10, cacheWriteTokens: 5, costUsd: 0.02, costStatus: 'reported' }
      },
      n2: { nodeId: 'n2', status: 'failed', attempt: 1, error: 'build failed hard', startedAt: '2026-12-27T01:00:08Z', finishedAt: '2026-12-27T01:00:20Z' },
      n3: { nodeId: 'n3', status: 'skipped', skipReason: 'max_concurrent', blockedBy: 'n2', startedAt: '2026-12-27T01:00:20Z' }
    },
    artifacts: [{ nodeId: 'n1', path: 'report.md', name: 'report', mediaType: 'text/markdown', size: 42 }],
    logs: []
  };
  const newLedger = { ...ledger, id: 'lr-new', status: 'pending', finishedAt: null, rootCauseNodeId: '', blockedNodeIds: [], runId: 'run-2' };

  const calls = [];
  const toasts = [];
  let postError = null;
  let promptValue = '修复构建';
  globalThis.api = async (path, opts = {}) => {
    calls.push({ path, opts });
    if (postError && opts && opts.method === 'POST') throw postError;
    if (path === '/api/schedule-plans/plan-1/runs/lr-1') return ledger;
    if (path === '/api/schedule-plans/plan-1/runs/lr-new') return newLedger;
    if (path === '/api/runs/run-1') return { ...run };
    if (path === '/api/runs/run-2') return { id: 'run-2', status: 'running', toolCalls: 1, usage: {}, nodes: { n1: { nodeId: 'n1', status: 'running', attempt: 1, startedAt: '2026-12-27T01:00:01Z' } }, logs: [], artifacts: [] };
    if (path.startsWith('/api/runs/run-1/logs?')) {
      if (path.includes('nodeId=n1')) return { logs: [{ timestamp: '2026-12-27T01:00:03Z', level: 'info', body: 'n1-context-log', context: { nodeId: 'n1' } }] };
      if (path.includes('nodeId=n2')) return { logs: [{ timestamp: '2026-12-27T01:00:09Z', level: 'error', body: 'n2-top-log', nodeId: 'n2' }] };
      return { logs: [] };
    }
    if (path.startsWith('/api/runs/run-2/logs?')) return { logs: [] };
    if (path === '/api/runs/run-1/approve') return { ok: true };
    if (path === '/api/runs/run-1/reject') return { ok: true };
    if (path === '/api/schedule-plans/plan-1/runs/lr-1/retry') return newLedger;
    if (path === '/api/schedule-plans/plan-1/runs/lr-new/cancel') return { ...newLedger, status: 'cancelled' };
    throw new Error('unexpected api path ' + path);
  };
  globalThis.toast = (m) => toasts.push(m);
  globalThis.afConfirm = async () => true;
  globalThis.afPrompt = async () => promptValue;
  globalThis.location = { hash: '' };
  globalThis.history = { pushState(_s, _t, h){ location.hash = h; }, replaceState(_s, _t, h){ location.hash = h; } };

  const elements = {};
  const classList = () => { const set = new Set(); return { add(c){set.add(c)}, remove(c){set.delete(c)}, contains(c){return set.has(c)} }; };
  const makeEl = () => ({ hidden: true, innerHTML: '', textContent: '', className: '', dataset: {}, classList: classList(), setAttribute(){}, querySelector(){ return null; }, querySelectorAll(){ return []; } });
  const el = (id) => { if(!elements[id]) elements[id] = makeEl(); return elements[id]; };
  spEl = el;
  spQueryAll = () => [];
  spQuery = () => null;

  // Pure rendering helpers and node ordering/filtering.
  assert.deepEqual(spTimelineLogsForNode(run, 'n1'), []);
  assert.deepEqual(spTimelineArtifactsForNode(run, 'n1').map(a => a.path), ['report.md']);
  const order = spTimelineNodeOrder(ledger, run).map(item => item.id);
  assert.deepEqual(order, ['n1', 'n2', 'n3']);
  const skippedHtml = spTimelineHTML({ ...ledger, id: 'lr-skip', status: 'skipped', runId: '', skipReason: 'missed_grace' }, null);
  assert.match(skippedHtml, /本次运行在调度阶段被跳过/);

  // Open timeline deep link: ledger + run + per-node logs fetched and rendered.
  spOpenSchedulePlanTimeline('plan-1', 'lr-1');
  await new Promise(r => setTimeout(r, 5));
  assert.equal(location.hash, '#/schedulePlans/runs/lr-1');
  const body = el('spTimelineBody');
  for (const expected of [
    '计划时间', '冻结快照', '每日巡检', '巡检流程', '结构化输出', 'structured-ok', '节点用量', '聚合用量',
    '工具调用 4 次', '根因节点', '被阻塞', '跳过原因', 'max_concurrent', '等待人工确认', '批准并继续',
    '打回返工', '从本次快照重跑', '查看运行详情', '返回计划', '执行日志', 'n1-context-log', 'n2-top-log',
    'report.md', '失败', 'first failed', 'build failed hard'
  ]) assert.ok(body.innerHTML.includes(expected), 'timeline missing: ' + expected);
  assert.ok(calls.some(c => c.path === '/api/runs/run-1/logs?limit=100&nodeId=n1'));
  assert.ok(calls.some(c => c.path === '/api/runs/run-1/logs?limit=100&nodeId=n2'));

  // Approve/reject with feedback and permission errors.
  await spTimelineApproval('n1', 'approve');
  let approveCall = calls.find(c => c.path === '/api/runs/run-1/approve');
  assert.deepEqual(JSON.parse(approveCall.opts.body), { nodeId: 'n1' });
  assert.match(el('spTimelineNotice').textContent, /已批准/);

  await spTimelineApproval('n1', 'reject');
  const rejectCall = calls.find(c => c.path === '/api/runs/run-1/reject');
  assert.deepEqual(JSON.parse(rejectCall.opts.body), { nodeId: 'n1', reason: '修复构建' });
  assert.match(el('spTimelineNotice').textContent, /已打回/);

  postError = Object.assign(new Error('无权操作该计划运行'), { status: 403, code: 'forbidden' });
  await spTimelineApproval('n1', 'approve');
  assert.match(el('spTimelineNotice').textContent, /无权限批准/);
  assert.equal(el('spTimelineNotice').className, 'sp-notice is-error');
  postError = null;

  // Retry creates a new run from the frozen snapshot and opens the new timeline.
  const retryCount = calls.length;
  await spTimelineRetry();
  const retryCall = calls.slice(retryCount).find(c => c.path === '/api/schedule-plans/plan-1/runs/lr-1/retry');
  assert.ok(retryCall, 'retry endpoint not called');
  assert.ok(JSON.parse(retryCall.opts.body).idempotencyKey);
  await new Promise(r => setTimeout(r, 5));
  assert.equal(location.hash, '#/schedulePlans/runs/lr-new');
  assert.match(body.innerHTML, /lr-new/);
  assert.match(body.innerHTML, /执行运行尚未创建|正在排队|节点/);
  assert.ok(spState.timeline && spState.timeline.runId === 'lr-new');

  // Cancel uses the plan-scoped endpoint and shows feedback.
  await spTimelineCancel();
  const cancelCall = calls.find(c => c.path === '/api/schedule-plans/plan-1/runs/lr-new/cancel');
  assert.ok(cancelCall, 'cancel endpoint not called');
  assert.match(el('spTimelineNotice').textContent, /已请求取消/);
  spForceCloseSchedulePlanTimeline({ restoreRoute: false });
}
new Function('assert', source + '\nreturn (' + check.toString() + ')(assert);')(assert).then(() => console.log('schedule plan timeline ok'));
`
	runSchedulePlanNode(t, script)
}

func TestAssistantTaskNodeEditorUI(t *testing.T) {
	script := `
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const flows = fs.readFileSync('app/flows.js', 'utf8');
function extractFn(src, name) {
  const match = new RegExp('^(?:async )?function ' + name + '\\(', 'm').exec(src);
  assert.ok(match, 'missing function ' + name);
  const tail = src.slice(match.index);
  const next = /\n(?:async )?function |\n(?:let|const) [A-Za-z]/.exec(tail);
  return next ? tail.slice(0, next.index) : tail;
}
let records = 0, dirtyCalls = 0, canvasCalls = 0, propRenders = 0;
const ctx = {
  escapeHTML: (v) => String(v == null ? '' : v).replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;').replaceAll('"', '&quot;'),
  lfT: (zh) => zh,
  flowFold: (_id, title, sub, body) => '<details><summary>' + title + '|' + sub + '</summary>' + body + '</details>',
  flowHistory: { record(){ records += 1; } },
  dirty(){ dirtyCalls += 1; },
  renderCanvas(){ canvasCalls += 1; },
  renderProperties(){ propRenders += 1; },
  api: async () => [],
};
vm.createContext(ctx);
vm.runInContext(extractFn(flows, 'flowAssistantTaskPane'), ctx);
vm.runInContext(extractFn(flows, 'bindAssistantTaskProperties'), ctx);

const node = { id: 'n1', type: 'assistant_task', prompt: '', model: '', sharedTaskId: 'task-1', sharedTaskVersion: 2, workspaceMode: 'workspace', repositoryId: 'repo-1', timeoutMinutes: 30, maxAttempts: 2, retryBackoffSeconds: 5, parameters: { env: 'prod' }, outputSchema: { type: 'object' } };
const pane = ctx.flowAssistantTaskPane(node);
for (const expected of ['data-atp="prompt"', 'data-atp="sharedTaskId"', 'data-atp="sharedTaskVersion"', 'data-atp="model"', 'data-atp="timeoutMinutes"', 'data-atp="maxAttempts"', 'data-atp="retryBackoffSeconds"', 'data-atp="workspaceMode"', 'data-atp="repositoryId"', 'data-atj="parameters"', 'data-atj="outputSchema"', '固定版本', 'task-1', 'env', 'object']) {
  assert.ok(pane.includes(expected), 'assistant task pane missing: ' + expected);
}

function makeInput(key, attrs, value, type) {
  const classes = new Set();
  return { dataset: attrs, value: value == null ? '' : String(value), type: type || 'text',
    classList: { add(c){ classes.add(c); }, remove(c){ classes.delete(c); }, contains(c){ return classes.has(c); } },
    oninput: null };
}
const atp = {
  prompt: makeInput('prompt', { atp: 'prompt' }, node.prompt, 'textarea'),
  sharedTaskId: makeInput('sharedTaskId', { atp: 'sharedTaskId' }, node.sharedTaskId),
  sharedTaskVersion: makeInput('sharedTaskVersion', { atp: 'sharedTaskVersion' }, node.sharedTaskVersion, 'number'),
  workspaceMode: makeInput('workspaceMode', { atp: 'workspaceMode' }, node.workspaceMode, 'select-one'),
  repositoryId: makeInput('repositoryId', { atp: 'repositoryId' }, node.repositoryId),
  timeoutMinutes: makeInput('timeoutMinutes', { atp: 'timeoutMinutes' }, node.timeoutMinutes, 'number'),
};
const atj = {
  parameters: makeInput('parameters', { atj: 'parameters' }, JSON.stringify(node.parameters)),
  outputSchema: makeInput('outputSchema', { atj: 'outputSchema' }, JSON.stringify(node.outputSchema)),
};
const hints = {
  parameters: { textContent: '', classList: atj.parameters.classList },
  outputSchema: { textContent: '', classList: atj.outputSchema.classList },
};
const host = {
  querySelectorAll(sel) { if (sel === '[data-atp]') return Object.values(atp); if (sel === '[data-atj]') return Object.values(atj); return []; },
  querySelector(sel) {
    if (sel === '#atSharedTaskList') return null;
    const m = /\[data-atj-hint="([^"]+)"\]/.exec(sel);
    return m ? hints[m[1]] : null;
  }
};
ctx.bindAssistantTaskProperties(host, node);
for (const input of Object.values(atp)) assert.equal(typeof input.oninput, 'function');
for (const input of Object.values(atj)) assert.equal(typeof input.oninput, 'function');

atp.prompt.value = '写一份发布说明';
atp.prompt.oninput();
assert.equal(node.prompt, '写一份发布说明');
atp.timeoutMinutes.value = '45';
atp.timeoutMinutes.oninput();
assert.equal(node.timeoutMinutes, 45);
atp.sharedTaskId.value = '';
atp.sharedTaskId.oninput();
assert.equal(node.sharedTaskId, undefined);
assert.equal(node.sharedTaskVersion, 0);
assert.equal(propRenders, 1);
atp.sharedTaskId.value = 'task-2';
atp.sharedTaskId.oninput();
assert.equal(node.sharedTaskId, 'task-2');
assert.equal(node.sharedTaskVersion, 1);
atp.workspaceMode.value = '';
atp.workspaceMode.oninput();
assert.equal(node.workspaceMode, undefined);
assert.equal(node.repositoryId, undefined);
assert.equal(propRenders, 2);

atj.parameters.value = '{"env":"staging","count":2}';
atj.parameters.oninput();
assert.equal(JSON.stringify(node.parameters), JSON.stringify({ env: 'staging', count: 2 }));
assert.equal(atj.parameters.classList.contains('is-invalid'), false);
assert.equal(records, 6);
atj.parameters.value = '{bad';
atj.parameters.oninput();
assert.equal(JSON.stringify(node.parameters), JSON.stringify({ env: 'staging', count: 2 }));
assert.equal(atj.parameters.classList.contains('is-invalid'), true);
assert.match(hints.parameters.textContent, /JSON 无效/);
atj.parameters.value = '';
atj.parameters.oninput();
assert.equal(node.parameters, undefined);
assert.equal(atj.parameters.classList.contains('is-invalid'), false);
atj.outputSchema.value = '{"type":"array","items":{"type":"string"}}';
atj.outputSchema.oninput();
assert.equal(JSON.stringify(node.outputSchema), JSON.stringify({ type: 'array', items: { type: 'string' } }));
assert.equal(dirtyCalls > 0, true);
assert.equal(canvasCalls > 0, true);
console.log('assistant task node editor ok');
`
	runSchedulePlanNode(t, script)
}
