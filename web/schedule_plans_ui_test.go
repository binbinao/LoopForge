package web

import (
	"os/exec"
	"testing"
)

func runSchedulePlanNode(t *testing.T, script string) {
	t.Helper()
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node is not installed")
	}
	cmd := exec.Command(node, "-e", script)
	cmd.Dir = "."
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("node schedule plan test failed: %v\n%s", err, out)
	}
}

const schedulePlanNodePrelude = `
const assert = require('node:assert/strict');
const fs = require('node:fs');
const source = fs.readFileSync('app/schedule-plans.js', 'utf8');
globalThis.escapeHTML = function(v){
  return String(v == null ? '' : v).replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;').replaceAll('"', '&quot;').replaceAll("'", '&#39;');
};
globalThis.state = { projectFilter: 'p1', data: { project: { id: 'p1', name: '项目一' }, projects: [{ id: 'p1', name: '项目一' }], workflows: [] } };
globalThis.toast = function(){};
globalThis.afConfirm = async function(){ return true; };
`

func TestSchedulePlanUIHelpers(t *testing.T) {
	script := schedulePlanNodePrelude + `
function check(assert) {
  const validFields = () => ({ projectId: 'p1', name: '每日巡检', description: '', workflowId: 'wf1', triggerType: 'cron', cron: '0 9 * * 1-5', intervalSec: '', parameters: [], concurrencyPolicy: 'skip', maxConcurrent: '2', timeoutMinutes: '45', enabled: true });
  assert.equal(spValidateCronExpr('0 9 * * 1-5'), '');
  assert.equal(spValidateCronExpr('*/15 * * * *'), '');
  assert.equal(spValidateCronExpr('0 9 * * 7'), '');
  assert.match(spValidateCronExpr('0 9 * *'), /5 段/);
  assert.match(spValidateCronExpr('60 9 * * *'), /0–59/);
  assert.match(spValidateCronExpr('0 9 32 * *'), /1–31/);
  assert.match(spValidateCronExpr('0 9 * * 8'), /0–7/);
  assert.match(spValidateCronExpr('0 a * * *'), /格式无效/);
  assert.match(spValidateCronExpr('*/0 * * * *'), /步长无效/);
  assert.match(spValidateCronExpr('0 9 5-2 * *'), /范围超出/);
  assert.match(spValidateCronExpr(''), /必填/);

  assert.equal(spNormalizeSecretRef('${secret:API_TOKEN}'), '${secret:API_TOKEN}');
  assert.equal(spNormalizeSecretRef('API_TOKEN'), '${secret:API_TOKEN}');
  assert.equal(spNormalizeSecretRef('plaintext value'), '');
  assert.equal(spNormalizeSecretRef('${secret:bad-name}'), '');
  assert.equal(spNormalizeSecretRef(''), '');

  const built = spBuildPlanPayload(validFields(), null);
  assert.equal(built.projectId, 'p1');
  assert.equal(built.enabled, true);
  assert.equal(built.cron, '0 9 * * 1-5');
  assert.equal(built.intervalSec, 0);
  assert.equal(built.timezone, 'Asia/Shanghai');
  assert.equal(built.concurrencyPolicy, 'skip');
  assert.equal(built.maxConcurrent, 2);
  assert.equal(built.timeoutMinutes, 45);
  assert.ok(!('revision' in built));
  assert.ok(!('refreshWorkflowSnapshot' in built));

  const withParams = spBuildPlanPayload({ ...validFields(), parameters: [
    { name: 'env', label: '环境', type: 'string', required: true, secret: false, default: 'prod', secretRef: '' },
    { name: 'api_token', label: '令牌', type: 'integer', required: true, secret: true, default: 'plaintext-must-drop', secretRef: 'API_TOKEN' },
    { name: 'secret_only', type: 'string', required: false, secret: false, default: '', secretRef: '${secret:OTHER}' },
  ] }, null);
  assert.deepEqual(withParams.parameters[0], { name: 'env', type: 'string', required: true, label: '环境', default: 'prod' });
  assert.deepEqual(withParams.parameters[1], { name: 'api_token', type: 'string', required: true, label: '令牌', secret: true, secretRef: '${secret:API_TOKEN}' });
  assert.deepEqual(withParams.parameters[2], { name: 'secret_only', type: 'string', required: false, secret: true, secretRef: '${secret:OTHER}' });
  assert.ok(!('default' in withParams.parameters[1]));

  const intervalBuilt = spBuildPlanPayload({ ...validFields(), triggerType: 'interval', cron: '0 9 * * *', intervalSec: '600' }, null);
  assert.equal(intervalBuilt.cron, '');
  assert.equal(intervalBuilt.intervalSec, 600);
  const editBuilt = spBuildPlanPayload({ ...validFields(), refreshWorkflowSnapshot: true }, { revision: 7 });
  assert.equal(editBuilt.revision, 7);
  assert.equal(editBuilt.refreshWorkflowSnapshot, true);
  assert.ok(!('projectId' in editBuilt));
  assert.ok(!('enabled' in editBuilt));

  assert.deepEqual(spValidatePlanFields(validFields(), null), []);
  assert.ok(spValidatePlanFields({ ...validFields(), name: '' }, null).some(e => e.includes('计划名称必填')));
  assert.ok(spValidatePlanFields({ ...validFields(), projectId: '' }, null).some(e => e.includes('所属项目必填')));
  assert.ok(spValidatePlanFields({ ...validFields(), workflowId: '' }, null).some(e => e.includes('必须选择已发布的 LOOP')));
  assert.ok(spValidatePlanFields({ ...validFields(), cron: '' }, null).some(e => e.includes('必须设置 Cron 表达式或触发间隔')));
  assert.ok(spValidatePlanFields({ ...validFields(), triggerType: 'interval', intervalSec: '10' }, null).some(e => e.includes('至少 30 秒')));
  assert.ok(spValidatePlanFields({ ...validFields(), triggerType: 'interval', intervalSec: '30.5' }, null).some(e => e.includes('整数')));
  assert.ok(spValidatePlanFields({ ...validFields(), concurrencyPolicy: 'parallel' }, null).some(e => e.includes('并发策略必须')));
  assert.ok(spValidatePlanFields({ ...validFields(), maxConcurrent: '0' }, null).some(e => e.includes('1–20')));
  assert.ok(spValidatePlanFields({ ...validFields(), maxConcurrent: '1.5' }, null).some(e => e.includes('整数')));
  assert.ok(spValidatePlanFields({ ...validFields(), timeoutMinutes: '241' }, null).some(e => e.includes('1–240')));
  assert.ok(spValidatePlanFields(validFields(), { revision: 0 }).some(e => e.includes('计划版本')));
  assert.ok(spValidatePlanFields(validFields(), { revision: 5 }).length === 0);
  assert.ok(spValidatePlanFields({ ...validFields(), description: 'x'.repeat(2001) }, null).some(e => e.includes('最多 2000')));

  const secretErrors = spValidatePlanFields({ ...validFields(), parameters: [
    { name: 'api_token', type: 'string', required: true, secret: true, secretRef: 'API_TOKEN', default: 'plain-secret' },
    { name: 'bad_ref', type: 'string', required: true, secret: true, secretRef: 'not a ref!' },
    { name: 'bad_type', type: 'integer', required: true, secret: true, secretRef: '${secret:X}' },
  ] }, null);
  assert.ok(secretErrors.some(e => e.includes('不能填写明文默认值')));
  assert.ok(secretErrors.some(e => e.includes('秘密引用格式无效')));
  assert.ok(secretErrors.some(e => e.includes('类型必须为 string')));

  const directPayload = { ...built, intervalSec: 60, timezone: 'UTC', parameters: [
    { name: 'sec', type: 'string', secret: true, secretRef: '${secret:X}', default: 'plain' },
    { name: 'dup', type: 'string' },
    { name: 'dup', type: 'string' },
    { name: 'bad', type: 'string', secret: true, secretRef: 'bad ref' },
    { name: 'bool', type: 'boolean', default: 'yes' },
    { name: 'num', type: 'number', default: 'abc' },
  ] };
  const directErrors = spValidatePlanPayload(directPayload, { existing: true });
  assert.ok(directErrors.some(e => e.includes('只能设置一个')));
  assert.ok(directErrors.some(e => e.includes('时区仅支持 Asia/Shanghai')));
  assert.ok(directErrors.some(e => e.includes('缺少计划版本')));
  assert.ok(directErrors.some(e => e.includes('不能填写明文默认值')));
  assert.ok(directErrors.some(e => e.includes('参数名必须唯一')));
  assert.ok(directErrors.some(e => e.includes('秘密引用格式无效')));
  assert.ok(directErrors.some(e => e.includes('true 或 false')));
  assert.ok(directErrors.some(e => e.includes('必须为数字')));
  const intervalPayloadErrors = spValidatePlanPayload({ ...built, cron: '', intervalSec: -5 }, {});
  assert.ok(intervalPayloadErrors.some(e => e.includes('至少 30 秒')));
  assert.ok(spValidatePlanPayload({ ...built, intervalSec: 0, cron: '' }, {}).some(e => e.includes('必须设置 Cron 表达式或触发间隔')));
  assert.ok(spValidatePlanPayload({ ...built, projectId: '' }, {}).some(e => e.includes('所属项目必填')));

  const q1 = new URLSearchParams(spBuildPlanQuery({ projectId: 'p1', search: '巡检', status: 'archived' }, 0));
  assert.equal(q1.get('projectId'), 'p1');
  assert.equal(q1.get('q'), '巡检');
  assert.equal(q1.get('archived'), 'true');
  assert.equal(q1.get('limit'), '50');
  assert.equal(q1.get('offset'), null);
  const q2 = new URLSearchParams(spBuildPlanQuery({ projectId: 'p1', status: 'enabled' }, 100));
  assert.equal(q2.get('enabled'), 'true');
  assert.equal(q2.get('archived'), 'false');
  assert.equal(q2.get('offset'), '100');
  const q3 = new URLSearchParams(spBuildPlanQuery({ projectId: 'p1', status: 'disabled' }, 0));
  assert.equal(q3.get('enabled'), 'false');
  assert.equal(q3.get('archived'), 'false');
  const q4 = new URLSearchParams(spBuildPlanQuery({ projectId: 'p1', includeArchived: true }, 0));
  assert.equal(q4.get('includeArchived'), 'true');

  const manualPlan = { parameters: [
    { name: 'env', label: '环境', type: 'string', required: true, default: 'prod' },
    { name: 'flag', type: 'boolean', required: true, default: '' },
    { name: 'api_token', label: '令牌', type: 'string', required: true, secret: true, secretRef: '${secret:API}' },
    { name: 'opt_secret', type: 'string', required: false, secret: true, secretRef: '${secret:OPT}' },
  ] };
  let collected = spCollectManualParameters(manualPlan, { flag: 'true' }, '  hello  ');
  assert.deepEqual(collected.errors, []);
  assert.deepEqual(collected.parameters, { flag: 'true' });
  assert.equal(collected.input, 'hello');
  collected = spCollectManualParameters(manualPlan, { flag: 'true', api_token: 'plain text' }, '');
  assert.equal(collected.errors.length, 1);
  assert.match(collected.errors[0], /令牌.*只接受秘密引用/);
  assert.ok(!('api_token' in collected.parameters));
  collected = spCollectManualParameters(manualPlan, { flag: 'true', api_token: 'API_TOKEN', opt_secret: '${secret:OTHER}' }, '');
  assert.deepEqual(collected.errors, []);
  assert.equal(collected.parameters.api_token, '${secret:API_TOKEN}');
  assert.equal(collected.parameters.opt_secret, '${secret:OTHER}');
  collected = spCollectManualParameters({ parameters: [{ name: 'need', required: true, type: 'string' }] }, {}, '');
  assert.match(collected.errors[0], /必填参数/);
  collected = spCollectManualParameters({ parameters: [{ name: 'need', required: true, type: 'string', default: 'x' }] }, {}, '');
  assert.deepEqual(collected.errors, []);
  collected = spCollectManualParameters({ parameters: [{ name: 's', required: true, secret: true, secretRef: '' }] }, {}, '');
  assert.match(collected.errors[0], /缺少秘密引用/);

  assert.equal(spIsRevisionConflict({ code: 'revision_conflict' }), true);
  assert.equal(spIsRevisionConflict({ message: '计划已被其他人修改' }), true);
  assert.equal(spIsRevisionConflict(new Error('other')), false);
  assert.equal(spIsForbidden({ code: 'forbidden' }), true);
  assert.equal(spIsForbidden({ status: 403, message: 'x' }), true);
  assert.equal(spIsForbidden({ code: 'plan_archived' }), false);
  assert.equal(spIsPlanArchived({ code: 'plan_archived' }), true);
  assert.equal(spIsPlanArchived({ message: '计划已归档，不能修改' }), true);
  assert.equal(spIsPlanEnabled({ message: '请先禁用计划再删除' }), true);
  assert.equal(spIsSchedulerUnavailable({ code: 'scheduler_unavailable' }), true);
  const k1 = spNewIdempotencyKey(), k2 = spNewIdempotencyKey();
  assert.match(k1, /^plan-run-/);
  assert.notEqual(k1, k2);

  assert.equal(spRunReason({}), '');
  assert.equal(spRunReason({ error: 'bad', rootCauseNodeId: 'n1' }), 'bad；失败/阻塞节点：n1');
  assert.equal(spRunReason({ error: 'x', blockedNodeIds: ['a', 'b'] }), 'x；阻塞节点：a、b');
  assert.equal(spRunReason({ skipReason: 'missed_grace' }), '错过宽限窗口，已跳过');
  assert.equal(spRunReason({ skipReason: 'max_concurrent' }), '达到并发上限，已跳过');
  assert.equal(spRunReason({ skipReason: 'other' }), '跳过原因：other');
  assert.equal(spRunReason({ queueReason: 'max_concurrent' }), '达到并发上限，已排队');
  assert.equal(spRunReason({ status: 'cancelled' }), '运行已取消');
  assert.deepEqual(spPlanRunStatus('waiting_approval'), { key: 'waiting_approval', label: '待确认', tone: 'warn' });
  assert.deepEqual(spPlanRunStatus('mystery'), { key: 'mystery', label: 'mystery', tone: 'neutral' });
  assert.equal(spRunTerminal('succeeded'), true);
  assert.equal(spRunTerminal('running'), false);
  assert.equal(spRunOriginLabel({ triggerOrigin: 'manual_run' }), '手动运行');
  assert.equal(spRunOriginLabel({ triggerOrigin: 'timer' }), '定时触发');
  assert.equal(spRunOriginLabel({ triggerOrigin: 'custom' }), 'custom');
  assert.equal(spRunOriginLabel(null), '—');
  assert.equal(spFormatInterval(3600), '每 1 小时');
  assert.equal(spFormatInterval(90), '每 90 秒');
  assert.equal(spFormatTime(''), '—');
  assert.equal(spFormatTime('0001-01-01T00:00:00Z'), '—');
  assert.equal(spFormatTime(0), '—');
  assert.match(spFormatTime('2026-11-26T01:00:00Z'), /2026/);
  assert.match(spFormatTime('2026-11-26T01:00:00Z'), /09:00/);
  assert.equal(spPlanWorkflowName({ workflowSnapshot: { name: '巡检流程' } }), '巡检流程');
  assert.equal(spTriggerLabel({ cron: '0 9 * * 1-5' }), 'Cron 0 9 * * 1-5');
  assert.equal(spTriggerLabel({ intervalSec: 600 }), '每 10 分钟');

  const plan = { id: 'plan-1', name: '每日<b>巡检</b>', description: '检查 "生产"', projectId: 'p1', workflowId: 'wf-1', workflowSnapshot: { id: 'wf-1', name: '巡检流程', version: 2, publishedRevision: 7, nodes: [{}, {}] }, workflowVersion: 2, workflowRevision: 7, cron: '0 9 * * 1-5', intervalSec: 0, timezone: 'Asia/Shanghai', parameters: [{ name: 'env', type: 'string', required: true, default: 'prod' }, { name: 'token', type: 'string', secret: true, secretRef: '${secret:API_TOKEN}', required: true }], concurrencyPolicy: 'queue', maxConcurrent: 3, timeoutMinutes: 45, enabled: true, revision: 5, archivedAt: null, nextRunAt: '2026-11-26T01:00:00Z', createdAt: '2026-11-20T00:00:00Z', updatedAt: '2026-11-25T00:00:00Z' };
  const latest = { id: 'row-1', planId: 'plan-1', runId: 'run-1', triggerOrigin: 'timer', scheduledFor: '2026-11-26T01:00:00Z', status: 'failed', error: '节点超时', rootCauseNodeId: 'node-build', attempts: 2, createdAt: '2026-11-26T01:00:03Z' };
  assert.deepEqual(spPlanStatus(plan), { key: 'enabled', label: '已启用', tone: 'success' });
  assert.equal(spPlanStatus({ enabled: false }).key, 'disabled');
  assert.equal(spPlanStatus({ enabled: true, archivedAt: 'x' }).key, 'archived');

  const html = spRenderPlanCard(plan, { latest });
  assert.match(html, /每日&lt;b&gt;巡检&lt;\/b&gt;/);
  assert.match(html, /检查 &quot;生产&quot;/);
  assert.match(html, /已启用/);
  assert.match(html, /Cron 0 9 \* \* 1-5/);
  assert.match(html, /巡检流程/);
  assert.match(html, /快照 v2 · r7 · 2 个节点/);
  assert.match(html, /2 个参数（1 个秘密引用）/);
  assert.match(html, /排队等待/);
  assert.match(html, /最多 3 个/);
  assert.match(html, /超时 45 分钟/);
  assert.match(html, /data-plan-status="enabled"/);
  assert.match(html, /data-sp-action="toggle-plan" data-plan-id="plan-1">禁用<\/button>/);
  assert.match(html, /data-sp-action="manual-run" data-plan-id="plan-1">立即运行<\/button>/);
  assert.match(html, /data-sp-action="plan-history" data-plan-id="plan-1">运行历史<\/button>/);
  assert.match(html, /data-sp-action="open-run" data-run-id="run-1">查看运行 ↗<\/button>/);
  assert.match(html, /节点超时；失败\/阻塞节点：node-build/);
  assert.match(spRenderRunRow(latest, { planId: 'plan-1' }), /尝试 2 次/);

  const archived = { ...plan, enabled: false, archivedAt: '2026-11-27T00:00:00Z' };
  const archivedHtml = spRenderPlanCard(archived, { latest: null, latestError: true });
  assert.match(archivedHtml, /data-plan-status="archived"/);
  assert.doesNotMatch(archivedHtml, /data-sp-action="toggle-plan"/);
  assert.match(archivedHtml, /data-sp-action="manual-run"[^>]* disabled>立即运行<\/button>/);
  assert.doesNotMatch(archivedHtml, /data-sp-action="archive-plan"/);
  assert.match(archivedHtml, /data-sp-action="edit-plan" data-plan-id="plan-1" disabled>编辑<\/button>/);
  assert.match(archivedHtml, /data-sp-action="delete-plan"/);
  assert.match(archivedHtml, /最近运行读取失败/);
  assert.match(spRenderPlanCard(plan, { latest: null }), /暂无运行记录/);
  const busyHtml = spRenderPlanCard(plan, { latest, busy: { toggle: true, any: true } });
  assert.match(busyHtml, /data-sp-action="toggle-plan"[^>]* disabled>禁用<\/button>/);
  assert.match(busyHtml, /正在更新启用状态…/);
  assert.match(busyHtml, /data-sp-action="delete-plan"[^>]* disabled>删除<\/button>/);

  const forbidden = spRenderState('forbidden', { title: '没有权限查看计划', message: '<bad>' });
  assert.match(forbidden, /is-forbidden/);
  assert.match(forbidden, /&lt;bad&gt;/);
  assert.doesNotMatch(forbidden, /<bad>/);
  assert.match(forbidden, /role="alert"/);
  assert.match(spRenderState('loading', {}), /sp-spinner/);
  assert.match(spRenderState('loading', {}), /is-loading/);
  assert.match(spRenderState('error', { message: '加载失败', actionHtml: '<button id="retry">重试</button>' }), /<button id="retry">/);
  assert.match(spRenderState('empty', { title: '还没有计划', message: '创建第一个计划' }), /还没有计划/);
  assert.equal(spRenderPlanList([], {}), '');
  const listHtml = spRenderPlanList([plan, archived], { latest: { 'plan-1': latest }, busy: { 'plan-1:toggle': true } });
  assert.match(listHtml, /data-plan-id="plan-1"/);
  assert.match(listHtml, /data-sp-action="toggle-plan"[^>]* disabled>禁用<\/button>/);

  const manualRun = { ...latest, id: 'row-2', runId: 'run-2', status: 'running', triggerOrigin: 'manual_run', scheduledFor: null, error: '', rootCauseNodeId: '', attempts: 1, createdAt: '2026-11-26T02:00:00Z' };
  const manualHtml = spRenderRunRow(manualRun, { planId: 'plan-1' });
  assert.match(manualHtml, /手动运行/);
  assert.match(manualHtml, /尝试 1 次/);
  assert.match(manualHtml, /计划时间 —/);
  assert.match(manualHtml, /触发时间/);
  assert.match(manualHtml, /data-sp-action="open-run" data-run-id="run-2">查看运行 ↗<\/button>/);
  assert.match(manualHtml, /data-sp-action="cancel-run" data-run-id="row-2" data-plan-id="plan-1">取消运行<\/button>/);
  assert.match(manualHtml, /无异常或跳过原因/);
  const succeededHtml = spRenderRunRow({ ...manualRun, id: 'row-3', runId: 'run-3', status: 'succeeded' }, { planId: 'plan-1' });
  assert.doesNotMatch(succeededHtml, /cancel-run/);
  const cancellingHtml = spRenderRunRow(manualRun, { planId: 'plan-1', cancelling: true });
  assert.match(cancellingHtml, /取消中…/);
  assert.doesNotMatch(cancellingHtml, /data-sp-action="cancel-run"/);
  const skippedHtml = spRenderRunRow({ ...manualRun, id: 'row-4', runId: '', status: 'skipped', skipReason: 'missed_grace' }, { planId: 'plan-1' });
  assert.match(skippedHtml, /错过宽限窗口，已跳过/);
  assert.match(skippedHtml, /尚无关联运行/);
  assert.doesNotMatch(skippedHtml, /cancel-run/);

  const selectedNew = { id: 'wf-1', name: '巡检流程', version: 2, publishedRevision: 8, revision: 8, nodes: [{}, {}, {}], status: 'published' };
  assert.match(spRenderSnapshotPreviewHTML(plan, selectedNew), /已有更新版本/);
  assert.match(spRenderSnapshotPreviewHTML(plan, selectedNew), /当前冻结快照/);
  assert.match(spRenderSnapshotPreviewHTML(plan, { ...selectedNew, id: 'wf-2', name: '新流程' }), /已切换 LOOP/);
  assert.match(spRenderSnapshotPreviewHTML(null, { id: 'wf-1', name: '新流程', version: 1, publishedRevision: 1, nodes: [{}] }), /将绑定/);
}
new Function('assert', source + '\nreturn (' + check.toString() + ')(assert);')(assert);
console.log('schedule plan helpers ok');
`
	runSchedulePlanNode(t, script)
}

func TestSchedulePlanUIAsyncFlows(t *testing.T) {
	script := schedulePlanNodePrelude + `
async function check(assert) {
  const calls = [];
  const toasts = [];
  let apiHandler = async () => { throw new Error('unexpected api call'); };
  globalThis.api = async (path, opts) => { calls.push({ path, opts }); return apiHandler(path, opts); };
  globalThis.toast = (m) => toasts.push(m);
  globalThis.afConfirm = async () => true;

  function makeEl(){ return { hidden: true, innerHTML: '', className: '', textContent: '', value: '', dataset: {}, disabled: false, setAttribute(){}, focus(){}, scrollIntoView(){}, querySelectorAll(){ return []; }, querySelector(){ return null; }, closest(){ return null; }, addEventListener(){} }; }
  const elements = {};
  const el = (id) => { if(!elements[id]) elements[id] = makeEl(); return elements[id]; };
  const E = el;
  spEl = (id) => el(id);
  spQueryAll = () => [];
  spQuery = () => null;
  let latestCalls = 0;
  spRefreshLatestForPlan = async () => {};
  loadSchedulePlanLatestRuns = async () => { latestCalls++; };

  const basePlan = { id: 'plan-1', projectId: 'p1', name: '巡检', description: '', workflowId: 'wf-1', workflowSnapshot: { id: 'wf-1', name: '巡检流程', version: 2, publishedRevision: 7, nodes: [{}] }, workflowVersion: 2, workflowRevision: 7, cron: '0 9 * * 1-5', intervalSec: 0, timezone: 'Asia/Shanghai', parameters: [{ name: 'api_token', type: 'string', secret: true, secretRef: '${secret:API}', required: true }], concurrencyPolicy: 'skip', maxConcurrent: 1, timeoutMinutes: 30, enabled: true, revision: 5, archivedAt: null, nextRunAt: '2026-11-26T01:00:00Z', createdAt: '2026-11-20T00:00:00Z', updatedAt: '2026-11-25T00:00:00Z' };
  spState.filters = { projectId: '', search: '', status: '', includeArchived: false };
  spState.busy = {};
  spState.latest = {};
  spState.latestPending = {};
  spState.latestError = {};
  spState.items = [];
  spState.total = 0;
  spState.seq = 0;
  spState.loaded = false;
  spState.loading = false;
  spState.loadingMore = false;
  spState.error = '';
  spState.forbidden = false;

  // 1. list load populates state and requests the project query.
  apiHandler = async (path) => {
    assert.match(path, /^\/api\/schedule-plans\?/);
    const u = new URLSearchParams(path.split('?')[1]);
    assert.equal(u.get('projectId'), 'p1');
    assert.equal(u.get('limit'), '50');
    return { items: [basePlan], total: 1, hasMore: false };
  };
  await refreshSchedulePlans();
  assert.equal(spState.items.length, 1);
  assert.equal(spState.total, 1);
  assert.equal(spState.loaded, true);
  assert.equal(spState.error, '');
  assert.equal(latestCalls, 1);

  // 2. forbidden list response shows forbidden state, not a generic error.
  apiHandler = async () => { throw { code: 'forbidden', message: '没有权限查看项目计划' }; };
  await refreshSchedulePlans();
  assert.equal(spState.forbidden, true);
  assert.match(spState.error, /没有权限/);
  assert.equal(spState.items.length, 0);
  assert.equal(spState.loaded, false);

  // 3. generic load error keeps the message.
  apiHandler = async () => { throw new Error('network down'); };
  spState.forbidden = false;
  await refreshSchedulePlans();
  assert.equal(spState.forbidden, false);
  assert.match(spState.error, /network down/);

  // 4. toggle PATCH body and local update.
  spState.items = [basePlan];
  spState.busy = {};
  apiHandler = async (path, opts) => {
    assert.equal(path, '/api/schedule-plans/plan-1/enabled');
    assert.equal(opts.method, 'PATCH');
    assert.deepEqual(JSON.parse(opts.body), { enabled: false, revision: 5 });
    return { ...basePlan, enabled: false, revision: 6 };
  };
  await spTogglePlan(basePlan);
  assert.equal(spState.items[0].enabled, false);
  assert.equal(spState.items[0].revision, 6);
  assert.equal(Object.keys(spState.busy).length, 0);
  assert.ok(E('schedulePlanNotice').innerHTML.includes('已禁用'));
  assert.ok(toasts.some(t => t.includes('禁用')));

  // 5. toggle revision conflict surfaces a conflict and refreshes the list.
  let refreshed = 0;
  refreshSchedulePlans = async () => { refreshed++; spState.items = [{ ...basePlan, revision: 9 }]; };
  apiHandler = async () => { throw { code: 'revision_conflict', message: '计划已被其他人修改' }; };
  await spTogglePlan(spState.items[0]);
  assert.equal(refreshed, 1);
  assert.ok(E('schedulePlanNotice').innerHTML.includes('已被其他人修改'));
  assert.equal(Object.keys(spState.busy).length, 0);

  // 6. manual run rejects plaintext secrets locally without calling the API.
  spState.manualPlan = { ...basePlan, parameters: [{ name: 'api_token', label: '令牌', type: 'string', secret: true, secretRef: '${secret:API}', required: true }] };
  spState.manualSeq = 1;
  spState.manualKey = 'manual-key-1';
  spState.manualBusy = false;
  spState.manualNotice = null;
  E('spManualInput').value = '';
  spQueryAll = () => [{ dataset: { spRunParam: 'api_token' }, value: 'plaintext-secret' }];
  calls.length = 0;
  apiHandler = async () => { throw new Error('must not call API'); };
  await spSubmitManualRun({ preventDefault(){} });
  assert.equal(calls.length, 0);
  assert.match(E('spManualNotice').innerHTML, /只接受秘密引用/);

  // 7. manual run sends secret reference and idempotency key; duplicate submit is ignored.
  spQueryAll = () => [{ dataset: { spRunParam: 'api_token' }, value: 'API_TOKEN' }];
  let resolveManual;
  let manualCalls = 0;
  apiHandler = (path, opts) => {
    manualCalls++;
    assert.equal(path, '/api/schedule-plans/plan-1/run');
    assert.equal(opts.method, 'POST');
    const b = JSON.parse(opts.body);
    assert.equal(b.idempotencyKey, 'manual-key-1');
    assert.deepEqual(b.parameters, { api_token: '${secret:API_TOKEN}' });
    assert.ok(!JSON.stringify(b).includes('plaintext'));
    return new Promise(resolve => { resolveManual = resolve; });
  };
  const p1 = spSubmitManualRun({ preventDefault(){} });
  await Promise.resolve();
  await spSubmitManualRun({ preventDefault(){} });
  assert.equal(manualCalls, 1);
  resolveManual({ id: 'row-9', planId: 'plan-1', runId: 'run-9', triggerOrigin: 'manual_run', status: 'pending' });
  await p1;
  assert.equal(manualCalls, 1);
  assert.equal(spState.manualPlan, null);
  assert.equal(spState.manualBusy, false);

  // 8. edit form sends revision and shows conflict notice without closing.
  spState.editing = basePlan;
  spState.formSeq = 1;
  spState.formSaving = false;
  spState.formConflictActive = false;
  spReadPlanFields = () => ({ projectId: 'p1', name: '改名计划', description: '', workflowId: 'wf-1', triggerType: 'cron', cron: '0 9 * * 1-5', intervalSec: '', parameters: [], concurrencyPolicy: 'skip', maxConcurrent: 2, timeoutMinutes: 45, enabled: true, refreshWorkflowSnapshot: false });
  spCheckTriggerBeforeSave = async () => ({ ok: true });
  let closed = false;
  const originalClose = spForceCloseSchedulePlanForm;
  spForceCloseSchedulePlanForm = () => { closed = true; originalClose(); };
  calls.length = 0;
  apiHandler = (path, opts) => {
    if(path === '/api/schedule-plans/plan-1' && opts && opts.method === 'PUT') {
      const b = JSON.parse(opts.body);
      assert.equal(b.revision, 5);
      assert.equal(b.name, '改名计划');
      assert.equal(b.maxConcurrent, 2);
      return Promise.reject({ code: 'revision_conflict', message: '计划已被其他人修改' });
    }
    if(path === '/api/schedule-plans/plan-1' && (!opts || !opts.method)) {
      return Promise.reject(new Error('ignore background refresh'));
    }
    throw new Error('unexpected path ' + path);
  };
  await spSubmitSchedulePlanForm({ preventDefault(){} });
  assert.equal(closed, false);
  assert.match(E('schedulePlanFormNotice').innerHTML, /已被其他人修改/);
  assert.match(E('schedulePlanFormNotice').innerHTML, /reload-conflict/);
  assert.equal(spState.formSaving, false);

  // 9. create form validation blocks the call; valid create normalizes secrets and closes.
  spState.editing = null;
  spState.formSeq = 2;
  spState.formSaving = false;
  spReadPlanFields = () => ({ projectId: '', name: '', workflowId: '', triggerType: 'cron', cron: '', intervalSec: '', parameters: [], concurrencyPolicy: 'skip', maxConcurrent: 1, timeoutMinutes: 30, enabled: true });
  calls.length = 0;
  await spSubmitSchedulePlanForm({ preventDefault(){} });
  assert.equal(calls.length, 0);
  assert.match(E('schedulePlanFormNotice').innerHTML, /无法保存计划/);
  closed = false;
  spState.formSeq = 3;
  spState.formSaving = false;
  spReadPlanFields = () => ({ projectId: 'p1', name: '新计划', description: '', workflowId: 'wf-1', triggerType: 'cron', cron: '0 9 * * 1-5', intervalSec: '', parameters: [{ name: 'api_token', label: '令牌', type: 'string', required: true, secret: true, secretRef: 'API_TOKEN', default: '' }], concurrencyPolicy: 'skip', maxConcurrent: 2, timeoutMinutes: 45, enabled: true, refreshWorkflowSnapshot: false });
  apiHandler = (path, opts) => {
    assert.equal(path, '/api/schedule-plans');
    assert.equal(opts.method, 'POST');
    const b = JSON.parse(opts.body);
    assert.equal(b.projectId, 'p1');
    assert.equal(b.enabled, true);
    assert.deepEqual(b.parameters, [{ name: 'api_token', type: 'string', required: true, label: '令牌', secret: true, secretRef: '${secret:API_TOKEN}' }]);
    return { id: 'plan-2', ...b, revision: 1 };
  };
  await spSubmitSchedulePlanForm({ preventDefault(){} });
  assert.equal(closed, true);
  assert.equal(spState.formSaving, false);
  assert.ok(E('schedulePlanNotice').innerHTML.includes('计划已创建'));

  // 10. history list loads with pagination and cancel updates the row.
  spState.historyPlan = basePlan;
  spState.historySeq = 0;
  spState.historyRuns = [];
  spState.historyTotal = 0;
  spState.historyHasMore = false;
  spState.historyStatus = '';
  spState.historyLoading = false;
  spState.historyLoadingMore = false;
  spState.historyError = '';
  spState.historyForbidden = false;
  spState.historyNotice = null;
  spState.cancellingRun = '';
  calls.length = 0;
  apiHandler = async (path) => {
    assert.match(path, /^\/api\/schedule-plans\/plan-1\/runs\?/);
    const u = new URLSearchParams(path.split('?')[1]);
    assert.equal(u.get('limit'), '50');
    assert.equal(u.get('offset'), '0');
    return { items: [{ id: 'row-2', planId: 'plan-1', runId: 'run-2', triggerOrigin: 'manual_run', status: 'running', createdAt: '2026-11-26T02:00:00Z' }], total: 1, hasMore: false };
  };
  await loadSchedulePlanHistory({ append: false });
  assert.equal(spState.historyRuns.length, 1);
  assert.equal(spState.historyError, '');
  calls.length = 0;
  apiHandler = async (path, opts) => {
    assert.equal(path, '/api/schedule-plans/plan-1/runs/row-2/cancel');
    assert.equal(opts.method, 'POST');
    assert.deepEqual(JSON.parse(opts.body), {});
    return { status: 'cancelling' };
  };
  await spCancelRun('row-2', 'plan-1');
  assert.equal(spState.historyRuns[0].status, 'cancelling');
  assert.equal(spState.cancellingRun, '');
  assert.match(E('spHistoryNotice').innerHTML, /取消/);

  // 11. history forbidden state does not overwrite the list with a generic error.
  spState.historySeq = 0;
  spState.historyRuns = [];
  spState.historyTotal = 0;
  spState.historyHasMore = false;
  spState.historyError = '';
  spState.historyForbidden = false;
  apiHandler = async () => { throw { code: 'forbidden', message: '没有权限查看运行历史' }; };
  await loadSchedulePlanHistory({ append: false });
  assert.equal(spState.historyForbidden, true);
  assert.match(spState.historyError, /没有权限/);
  assert.equal(spState.historyRuns.length, 0);

  console.log('schedule plan async flows ok');
}
const run = new Function('assert', source + '\nreturn (' + check.toString() + ')(assert);');
Promise.resolve(run(assert)).catch(err => { console.error(err); process.exit(1); });
`
	runSchedulePlanNode(t, script)
}
