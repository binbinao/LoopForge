import test from 'node:test';
import assert from 'node:assert/strict';
import { chooseOption, loadApp, settle } from '../lib/load-app.mjs';

const PLAN = {
  id: 'plan-1', name: 'Nightly delivery', description: 'Run every weeknight', projectId: 'project-1',
  workflowId: 'flow-1', workflowName: 'Delivery Flow', enabled: true, revision: 3, cron: '0 9 * * 1-5',
  timezone: 'Asia/Shanghai', concurrencyPolicy: 'queue', maxConcurrent: 2, timeoutMinutes: 30,
  nextRunAt: '2026-12-30T01:00:00Z', scheduledFor: '2026-12-30T01:00:00Z',
  parameters: [
    { name: 'env', label: 'Environment', type: 'string', required: true, default: 'prod' },
    { name: 'token', label: 'Token', secret: true, secretRef: '${secret:TOKEN}' },
  ],
  workflowSnapshot: {
    id: 'flow-1', name: 'Delivery Flow', version: 2, revision: 4,
    nodes: [{ id: 'node-1', name: 'Implement', type: 'agent' }, { id: 'node-2', name: 'Review', type: 'approval' }],
  },
};
const RUN = {
  id: 'plan-run-1', planId: 'plan-1', status: 'failed', triggerOrigin: 'timer', attempts: 2,
  scheduledFor: '2026-12-30T01:00:00Z', createdAt: '2026-12-30T01:00:02Z', updatedAt: '2026-12-30T01:02:00Z',
  startedAt: '2026-12-30T01:00:02Z', finishedAt: '2026-12-30T01:02:00Z', runId: 'exec-1',
  error: 'build failed', rootCauseNodeId: 'node-1', blockedNodeIds: ['node-2'], skipReason: 'missed_grace',
  queueReason: 'max_concurrent',
};
const RUN_OK = {
  id: 'plan-run-2', planId: 'plan-1', status: 'running', triggerOrigin: 'manual_run', attempts: 1,
  createdAt: '2026-12-30T02:00:00Z', runId: 'exec-2',
};
const LEDGER = {
  id: 'plan-run-2', planId: 'plan-1', planName: 'Nightly delivery', planRevision: 3, status: 'failed',
  runId: 'exec-2', triggerOrigin: 'manual_run', createdAt: '2026-12-30T02:00:00Z', startedAt: '2026-12-30T02:00:01Z',
  finishedAt: '2026-12-30T02:03:00Z', scheduledFor: '2026-12-30T02:00:00Z', rootCauseNodeId: 'node-1',
  blockedNodeIds: ['node-2'], error: 'script failed',
  planSnapshot: {
    name: 'Nightly delivery', cron: '0 9 * * 1-5', timezone: 'Asia/Shanghai', concurrencyPolicy: 'skip',
    workflowSnapshot: {
      id: 'flow-1', name: 'Delivery Flow', nodes: [
        { id: 'node-1', name: 'Implement', type: 'agent' },
        { id: 'node-2', name: 'Review', type: 'approval' },
        { id: 'node-3', name: 'Verify', type: 'script' },
      ],
    },
  },
  parameters: { env: 'prod', secret: '${secret:TOKEN}' },
  usage: { totalTokens: 12000, inputTokens: 10000, outputTokens: 2000, cacheReadTokens: 300, cacheWriteTokens: 20, costUsd: 0.03, costStatus: 'reported' },
};
const EXEC_RUN = {
  id: 'exec-2', status: 'failed', toolCalls: 3, usage: LEDGER.usage,
  nodes: {
    'node-1': {
      status: 'failed', attempt: 2, retryCount: 1, startedAt: '2026-12-30T02:00:01Z', finishedAt: '2026-12-30T02:00:11Z',
      provider: 'openai', model: 'gpt-5', error: 'script failed', output: 'tail output', structuredOutput: { ok: false, exit: 3 },
      skipReason: 'dependency failed', blockedBy: 'node-0', usage: LEDGER.usage,
      attempts: [
        { attempt: 1, status: 'failed', startedAt: '2026-12-30T02:00:01Z', finishedAt: '2026-12-30T02:00:06Z', timeout: true, error: 'timeout' },
        { attempt: 2, status: 'failed', startedAt: '2026-12-30T02:00:06Z', finishedAt: '2026-12-30T02:00:11Z' },
      ],
    },
    'node-2': { status: 'waiting_approval', question: 'Approve deploy?', startedAt: '2026-12-30T02:00:11Z' },
    'node-3': { status: 'skipped', skipReason: 'blocked by node-1', blockedBy: 'node-1', startedAt: '', finishedAt: '' },
    'extra-node': { status: 'cancelled' },
  },
  logs: [
    { nodeId: 'node-1', timestamp: '2026-12-30T02:00:02Z', level: 'info', body: 'started' },
    { context: { nodeId: 'node-1' }, timestamp: '2026-12-30T02:00:03Z', stream: 'stderr', body: 'failed' },
    { nodeId: 'node-2', timestamp: '2026-12-30T02:00:04Z', level: 'info', body: 'waiting' },
  ],
  artifacts: [{ nodeId: 'node-1', path: 'dist/app.js', mediaType: 'text/javascript', size: 1234 }],
};

test('schedule plan helpers format, validate, render cards, run rows, and timeline states', async (t) => {
  const app = await loadApp();
  t.after(app.close);
  const out = app.evaluate(`(() => {
    const plan = ${JSON.stringify(PLAN)};
    const run = ${JSON.stringify(RUN)};
    const runOk = ${JSON.stringify(RUN_OK)};
    const ledger = ${JSON.stringify(LEDGER)};
    const execRun = ${JSON.stringify(EXEC_RUN)};
    const archived = {...plan, id: 'plan-archived', archivedAt: '2026-12-01T00:00:00Z', enabled: false};
    const disabled = {...plan, id: 'plan-disabled', enabled: false, nextRunAt: '', cron: '', intervalSec: 3600};
    const result = {};
    result.format = {
      time: [spFormatTime('2026-12-30T01:00:00Z'), spFormatTime('invalid'), spFormatTime(null)],
      interval: [spFormatInterval(0), spFormatInterval(30), spFormatInterval(60), spFormatInterval(3600), spFormatInterval(86400), spFormatInterval(7200)],
      duration: [spFormatDurationMs(NaN), spFormatDurationMs(-1), spFormatDurationMs(500), spFormatDurationMs(5000), spFormatDurationMs(65000), spFormatDurationMs(3725000)],
      tokens: [spFormatTokens(0), spFormatTokens(12000), spFormatTokens(2000000), spFormatTokens(12000000)],
      usage: [spFormatUsageUsage({}), spFormatUsageUsage({totalTokens:12000,inputTokens:10000,outputTokens:2000,costStatus:'unknown'}), spFormatUsageUsage({totalTokens:10,inputTokens:6,outputTokens:4,costUsd:0.03,costStatus:'reported'})],
      byteLength: [spByteLength('abc'), spByteLength('你好')],
      idempotency: spNewIdempotencyKey().startsWith('plan-run-'),
    };
    result.normalize = ['', '\${secret:TOKEN}', 'TOKEN', 'bad key', '\${secret:bad-key}'].map(spNormalizeSecretRef);
    result.cron = [
      spValidateCronExpr(''), spValidateCronExpr('0 9 * *'), spValidateCronExpr('0 9 * * 1-5'),
      spValidateCronExpr('a 9 * * *'), spValidateCronExpr('0/0 9 * * *'), spValidateCronExpr('0 9 * * 1-5,1-5'),
      spValidateCronExpr('0 9 * * 1-'), spValidateCronExpr('0 9 * * 1-8'), spValidateCronExpr('0 24 * * *'),
      spValidateCronExpr('60 9 * * *'), spValidateCronExpr('0 9 0 * *'), spValidateCronExpr('0 9 * 13 *'),
      spValidateCronExpr('0 9 * * 8'), spValidateCronExpr('0 9 * * x'),
    ];
    result.status = {
      plans: [spPlanStatus(plan).key, spPlanStatus(archived).key, spPlanStatus(disabled).key],
      workflow: [spPlanWorkflowName(plan), spPlanWorkflowName({})],
      trigger: [spTriggerLabel(plan), spTriggerLabel(disabled), spTriggerLabel({})],
      concurrency: spConcurrencyLabel(plan),
      snapshots: [spWorkflowSnapshotSummary(plan.workflowSnapshot), spWorkflowSnapshotSummary(null), spWorkflowSnapshotLabel(plan), spWorkflowLatestLabel(plan.workflowSnapshot), spWorkflowLatestLabel({}), spWorkflowRev(plan.workflowSnapshot)],
      run: [spPlanRunStatus('failed').label, spPlanRunStatus('wat').label, spRunTerminal('succeeded'), spRunTerminal('running')],
      origins: [spRunOriginLabel({triggerOrigin:'manual_run'}), spRunOriginLabel({triggerOrigin:'timer'}), spRunOriginLabel({triggerOrigin:'other'})],
      reasons: [spRunReason(run), spRunReason({status:'failed',skipReason:'max_concurrent'}), spRunReason({status:'failed',queueReason:'max_concurrent'}), spRunReason({status:'failed',skipReason:'other',queueReason:'other'}), spRunReason({status:'cancelled'}), spRunReason({status:'succeeded'})],
    };
    result.rendering = {
      state: [spRenderState('loading'), spRenderState('forbidden'), spRenderState('error'), spRenderState('empty',{message:'x'})],
      errors: spRenderErrorList(['a','b']),
      preview: spRenderSnapshotPreviewHTML(plan, plan.workflowSnapshot),
      previewNewer: spRenderSnapshotPreviewHTML({...plan, workflowSnapshot:{...plan.workflowSnapshot, version:1, revision:1}}, plan.workflowSnapshot),
      previewChanged: spRenderSnapshotPreviewHTML({...plan, workflowId:'flow-other'}, plan.workflowSnapshot),
      previewNone: spRenderSnapshotPreviewHTML(null, null),
      card: spRenderPlanCard(plan, {latest: run, busy:{toggle:true}}),
      cardBusy: spRenderPlanCard(plan, {latestPending:true, busy:{archive:true}}),
      cardError: spRenderPlanCard(plan, {latestError:true, busy:{delete:true}}),
      cardDisabled: spRenderPlanCard(disabled),
      cardArchived: spRenderPlanCard(archived),
      cardEmpty: spRenderPlanCard({}),
      list: spRenderPlanList([plan, disabled], {latest:{'plan-1':run}, latestPending:{'plan-disabled':true}, busy:{'plan-1:toggle':true}}),
      stateKeys: [spStateKeyBusy(null,'p','a'), spStateKeyBusy({'p:a':true},'p','a'), spStateKeyBusy({p:{archive:true}},'p','archive')],
      latest: [spRenderLatestRunHTML(plan,{latest:run}), spRenderLatestRunHTML(plan,{latestPending:true}), spRenderLatestRunHTML(plan,{latestError:true}), spRenderLatestRunHTML(plan)],
      runRow: [spRenderRunRow(run), spRenderRunRow(runOk), spRenderRunRow({...runOk, status:'cancelled'}), spRenderRunRow({...runOk, status:'cancelled'}, {cancelling:true}), spRenderRunRow({id:'row-no-plan', status:'pending'}), spRenderRunRow({})],
    };
    result.timeline = {
      cause: spTimelineCause(ledger, execRun),
      order: spTimelineNodeOrder(ledger, execRun).map(x => x.id),
      logs: spTimelineLogsForNode(execRun,'node-1').length,
      artifacts: spTimelineArtifactsForNode(execRun,'node-1').length,
      attempts: spTimelineAttemptsHTML(execRun.nodes['node-1']),
      node: spTimelineNodeHTML({id:'node-1', node:ledger.planSnapshot.workflowSnapshot.nodes[0], nr:execRun.nodes['node-1']}, {run:execRun, ledger, root:'node-1', blocked:new Set(['node-3'])}),
      waiting: spTimelineNodeHTML({id:'node-2', node:ledger.planSnapshot.workflowSnapshot.nodes[1], nr:execRun.nodes['node-2']}, {run:execRun, ledger}),
      idle: spTimelineNodeHTML({id:'node-9', node:{id:'node-9'}, nr:null}, {run:execRun, ledger}),
      snapshot: spTimelineSnapshotHTML(ledger),
      summary: spTimelineLedgerSummaryHTML(ledger),
      full: spTimelineHTML(ledger, execRun),
      noRun: [spTimelineHTML({...ledger, status:'skipped', runId:''}, null), spTimelineHTML({...ledger, status:'queued', runId:''}, null), spTimelineHTML({...ledger, runId:''}, null)],
      runError: spTimelineHTML(ledger, null, {runError:'run not found'}),
      loading: spTimelineHTML(ledger, null),
      noNodes: spTimelineHTML({...ledger, planSnapshot:{...ledger.planSnapshot, workflowSnapshot:{nodes:[]}}}, {nodes:{}}),
    };
    result.validation = {
      payload: spBuildPlanPayload({
        projectId:'project-1', name:'Name', description:'Desc', workflowId:'flow-1', triggerType:'interval', intervalSec:60,
        parameters:[{name:'a',label:'A',type:'integer',required:true,default:'2'},{name:'s',secret:true,secretRef:'TOKEN',type:'string',default:'x'}],
        concurrencyPolicy:'queue', maxConcurrent:'2', timeoutMinutes:'30', enabled:true,
      }, null),
      payloadEdit: spBuildPlanPayload({name:'Name2',workflowId:'flow-1',triggerType:'cron',cron:'0 9 * * *',parameters:[],concurrencyPolicy:'skip',maxConcurrent:1,timeoutMinutes:1,refreshWorkflowSnapshot:true}, {revision:2}),
      invalidPayload: spValidatePlanPayload({
        name:'x'.repeat(300), description:'d'.repeat(2001), workflowId:'', cron:'0 9 * * *', intervalSec:30, timezone:'UTC',
        parameters:[
          {name:'', type:'bad', secret:true, secretRef:'bad'},
          {name:'dup', type:'integer', default:'abc', secret:false},
          {name:'dup', type:'boolean', default:'maybe'},
          {name:'pct', type:'number', default:'nope'},
          {name:'s', type:'integer', secret:true, secretRef:'TOKEN', default:'secret'},
        ],
        concurrencyPolicy:'bad', maxConcurrent:0, timeoutMinutes:0,
      }, {}),
      invalidEdit: spValidatePlanPayload({name:'ok', workflowId:'flow-1', cron:'0 9 * * *', concurrencyPolicy:'skip', maxConcurrent:1, timeoutMinutes:1}, {existing:true}),
      invalidFields: spValidatePlanFields({
        name:'', description:'', workflowId:'', triggerType:'interval', intervalSec:'abc', maxConcurrent:'x', timeoutMinutes:'y',
        parameters:[{name:'s', secret:true, secretRef:'bad', type:'integer', default:'plain'}],
      }, null),
      manual: spCollectManualParameters({parameters:[
        {name:'secretRequired', label:'Secret', secret:true, required:true},
        {name:'secretBad', secret:true},
        {name:'secretOk', secret:true},
        {name:'required', required:true},
        {name:'defaulted', required:true, default:'x'},
        {name:'plain'},
      ]}, {secretBad:'plain secret', secretOk:'\${secret:OK}', required:'', plain:'value'}, ' input '),
      queries: [spBuildPlanQuery({projectId:'p',search:'q',status:'archived'},0), spBuildPlanQuery({status:'enabled'},5), spBuildPlanQuery({status:'disabled',includeArchived:true},10), spBuildPlanQuery({includeArchived:true},0), spBuildPlanQuery({},0)],
    };
    result.workflows = {
      labels: [spWorkflowOptionLabel({id:'w1',name:'W1',generic:true,version:3}), spWorkflowOptionLabel({id:'w2',name:'W2',shared:true}), spWorkflowOptionLabel({})],
      available: spAvailableWorkflows([
        {id:'pub', status:'published', projectId:'project-1'},
        {id:'shared', status:'published', shared:true},
        {id:'generic', status:'published', generic:true},
        {id:'other', status:'published', projectId:'other'},
        {id:'draft', status:'draft', projectId:'project-1'},
        {id:'flow-1', status:'published', projectId:'project-1'},
      ], 'project-1', {...plan, workflowId:'snapshot-only'}).map(w => ({id:w.id,current:!!w._currentSnapshot})),
    };
    return result;
  })()`);

  assert.match(out.format.interval[0], /—/);
  assert.match(out.format.interval[1], /30 秒/);
  assert.match(out.format.interval[4], /1 天/);
  assert.match(out.format.duration[2], /500 ms/);
  assert.match(out.format.duration[4], /1 分 5 秒/);
  assert.match(out.format.duration[5], /1 小时 2 分/);
  assert.match(out.format.usage[0], /—/);
  assert.match(out.format.usage[1], /成本未知/);
  assert.match(out.format.usage[2], /\$0\.0300/);
  assert.equal(out.format.idempotency, true);
  assert.equal(JSON.stringify(out.normalize), JSON.stringify(['', '${secret:TOKEN}', '${secret:TOKEN}', '', '']));
  assert.equal(out.cron[0], 'Cron 表达式必填');
  assert.equal(out.cron[1], 'Cron 表达式需为 5 段（分 时 日 月 周），例如 0 9 * * 1-5');
  assert.equal(out.cron[2], '');
  assert.match(out.cron[3], /格式无效/);
  assert.match(out.cron[4], /步长无效/);
  assert.equal(out.cron[5], '');
  assert.match(out.cron[6], /范围无效/);
  assert.match(out.cron[7], /范围超出/);
  assert.match(out.cron[8], /数值超出/);
  assert.match(out.status.workflow[1], /未绑定/);
  assert.match(out.status.reasons[1], /并发上限/);
  assert.match(out.status.reasons[2], /并发上限/);
  assert.match(out.status.reasons[3], /跳过原因/);
  assert.match(out.status.reasons[4], /运行已取消/);
  assert.match(out.rendering.card, /sp-card|is-enabled/);
  assert.match(out.rendering.cardBusy, /正在归档|sp-card-busy/);
  assert.match(out.rendering.cardError, /最近运行读取失败/);
  assert.match(out.rendering.cardArchived, /is-archived/);
  assert.equal(out.rendering.cardEmpty, '');
  assert.match(out.rendering.list, /sp-card/);
  assert.equal(JSON.stringify(out.rendering.stateKeys), JSON.stringify([false, true, true]));
  assert.match(out.rendering.runRow[0], /sp-run-row/);
  assert.match(out.rendering.runRow[3], /取消中/);
  assert.match(out.rendering.runRow[4], /尚无关联运行/);
  assert.equal(out.rendering.runRow[5], '');
  assert.equal(out.timeline.cause.root, 'node-1');
  assert.equal(JSON.stringify(out.timeline.order), JSON.stringify(['node-1', 'node-2', 'node-3', 'extra-node']));
  assert.equal(out.timeline.logs, 2);
  assert.equal(out.timeline.artifacts, 1);
  assert.match(out.timeline.attempts, /sp-tl-attempt/);
  assert.match(out.timeline.node, /根因节点|被阻塞|结构化输出|执行日志/);
  assert.match(out.timeline.waiting, /等待人工确认|批准并继续/);
  assert.match(out.timeline.snapshot, /冻结快照|运行参数/);
  assert.match(out.timeline.summary, /从本次快照重跑|取消运行|返回计划/);
  assert.match(out.timeline.full, /节点时间线|聚合用量/);
  assert.match(out.timeline.noRun[0], /调度阶段被跳过/);
  assert.match(out.timeline.noRun[1], /正在排队/);
  assert.match(out.timeline.runError, /节点详情加载失败/);
  assert.match(out.timeline.loading, /正在加载节点详情/);
  assert.match(out.timeline.noNodes, /没有节点/);
  assert.equal(out.validation.payload.parameters[1].secretRef, '${secret:TOKEN}');
  assert.equal(out.validation.payloadEdit.revision, 2);
  assert.ok(out.validation.invalidPayload.length >= 8);
  assert.ok(out.validation.invalidEdit.length >= 1);
  assert.ok(out.validation.invalidFields.length >= 3);
  assert.ok(out.validation.manual.errors.length >= 2);
  assert.equal(out.validation.manual.input, 'input');
  assert.match(out.validation.queries[0], /archived=true/);
  assert.match(out.validation.queries[1], /offset=5/);
  assert.equal(out.workflows.labels[0], 'W1 · 通用 · v3');
  assert.equal(out.workflows.available.some((w) => w.current), true);
});

test('schedule plan list, form, actions, history, manual run, and timeline UI flows', async (t) => {
  const workflows = [
    { id: 'flow-1', projectId: 'project-1', name: 'Delivery Flow', status: 'published', version: 2, revision: 4, nodes: PLAN.workflowSnapshot.nodes },
    { id: 'flow-2', projectId: 'project-1', name: 'Draft Flow', status: 'draft', nodes: [] },
  ];
  const app = await loadApp({ routes: [
    { method: 'GET', path: '/api/workflows', body: workflows },
    { method: 'GET', path: '/api/schedule-plans', body: { items: [PLAN], total: 1, hasMore: false } },
    { method: 'GET', path: '/api/schedule-plans/plan-1/runs', body: { items: [RUN], total: 1, hasMore: false } },
    { method: 'GET', path: '/api/schedule-plans/plan-1', body: { ...PLAN, revision: 4 } },
    { method: 'POST', path: '/api/schedule-plans', body: { ...PLAN, id: 'plan-new', name: 'New plan', revision: 1 } },
    { method: 'PUT', path: '/api/schedule-plans/plan-1', body: { ...PLAN, name: 'Updated plan', revision: 4 } },
    { method: 'POST', path: '/api/schedule-plans/preview', body: { next: ['2026-12-30T01:00:00Z', '2026-12-31T01:00:00Z'], timezone: 'Asia/Shanghai' } },
    { method: 'PATCH', path: '/api/schedule-plans/plan-1/enabled', body: { ...PLAN, enabled: false, revision: 4 } },
    { method: 'POST', path: '/api/schedule-plans/plan-1/archive', body: { ...PLAN, archivedAt: '2026-12-30T03:00:00Z', enabled: false, revision: 4 } },
    { method: 'DELETE', path: '/api/schedule-plans/plan-1', body: { ok: true } },
    { method: 'POST', path: '/api/schedule-plans/plan-1/run', body: { ...RUN_OK, id: 'plan-run-manual' } },
    { method: 'GET', path: '/api/schedule-plans/plan-1/runs/plan-run-1', body: LEDGER },
    { method: 'GET', path: '/api/runs/exec-2', body: EXEC_RUN },
    { method: 'GET', path: '/api/runs/exec-2/logs', body: { logs: EXEC_RUN.logs } },
    { method: 'POST', path: '/api/schedule-plans/plan-1/runs/plan-run-1/cancel', body: { ...RUN, status: 'cancelled' } },
  ] });
  t.after(app.close);
  app.router.get('/api/schedule-plans/plan-1/runs', (call) => call.search.includes('limit=1')
    ? { items: [RUN], total: 1, hasMore: false }
    : { items: [RUN, RUN_OK], total: 3, hasMore: true });
  app.evaluate(`afConfirm=async()=>true;afPrompt=async()=> 'needs work';state.projectFilter='project-1';state.data.projects=[{id:'project-1',name:'Atlas'}];state.data.workflows=${JSON.stringify(workflows)}`);
  app.evaluate('openSchedulePlansView()');
  await settle();
  assert.match(app.document.querySelector('#schedulePlanList').innerHTML, /Nightly delivery/);
  assert.match(app.document.querySelector('#schedulePlanSummary').innerHTML, /个计划/);

  // New plan form: validation, trigger and parameter controls, and successful create.
  app.document.querySelector('#newSchedulePlan').click();
  await settle();
  assert.equal(app.document.querySelector('#schedulePlanDialog').hidden, false);
  app.evaluate('spSubmitSchedulePlanForm()');
  await settle();
  assert.match(app.document.querySelector('#schedulePlanFormNotice').textContent, /无法保存计划/);
  app.document.querySelector('#spPlanName').value = 'New plan';
  app.document.querySelector('#spPlanDescription').value = 'Created from UI';
  chooseOption(app.document.querySelector('#spPlanProject'), 'project-1');
  await settle();
  chooseOption(app.document.querySelector('#spPlanWorkflow'), 'flow-1');
  app.document.querySelector('#spCron').value = '0 9 * * 1-5';
  app.document.querySelector('#spCron').dispatchEvent(new app.window.Event('input', { bubbles: true }));
  app.document.querySelector('#spTriggerInterval').checked = true;
  app.document.querySelector('#spTriggerInterval').dispatchEvent(new app.window.Event('change', { bubbles: true }));
  app.document.querySelector('#spIntervalSec').value = '60';
  app.document.querySelector('#spIntervalSec').dispatchEvent(new app.window.Event('change', { bubbles: true }));
  app.document.querySelector('#spAddParam').click();
  await settle();
  const row = app.document.querySelector('[data-sp-param-row]');
  row.querySelector('[data-sp-param-field="name"]').value = 'env';
  row.querySelector('[data-sp-param-field="label"]').value = 'Env';
  row.querySelector('[data-sp-param-field="default"]').value = 'prod';
  row.querySelector('[data-sp-param-field="required"]').checked = true;
  row.querySelector('[data-sp-param-field="secret"]').checked = true;
  row.querySelector('[data-sp-param-field="secret"]').dispatchEvent(new app.window.Event('change', { bubbles: true }));
  row.querySelector('[data-sp-param-field="secret"]').checked = false;
  row.querySelector('[data-sp-param-field="secret"]').dispatchEvent(new app.window.Event('change', { bubbles: true }));
  row.querySelector('[data-sp-param-field="type"]').value = 'integer';
  row.querySelector('[data-sp-param-field="type"]').dispatchEvent(new app.window.Event('change', { bubbles: true }));
  app.evaluate(`spSubmitSchedulePlanForm()`);
  await settle(8);
  assert.ok(app.router.calls.some((call) => call.method === 'POST' && call.path === '/api/schedule-plans'));
  assert.equal(app.document.querySelector('#schedulePlanDialog').hidden, true);

  // Form edit and revision conflict path.
  app.evaluate(`openSchedulePlanForm(spState.items.find(p=>p.id==='plan-1'))`);
  await settle();
  app.document.querySelector('#spPlanName').value = 'Updated plan';
  app.router.put('/api/schedule-plans/plan-1', { status: 409, body: { code: 'revision_conflict', message: '版本冲突' } });
  await app.evaluate('spSubmitSchedulePlanForm()');
  await settle(6);
  assert.match(app.document.querySelector('#schedulePlanFormNotice').textContent, /保存冲突|无法保存/);
  app.document.querySelector('[data-sp-action="reload-conflict"]')?.click();
  await settle(6);
  app.evaluate('spForceCloseSchedulePlanForm()');

  // List actions: toggle, history, manual run, cancel, archive/delete confirmation.
  await app.evaluate('spTogglePlan(spState.items.find(p=>p.id==="plan-1"))');
  await settle();
  assert.ok(app.router.calls.some((call) => call.method === 'PATCH' && call.path === '/api/schedule-plans/plan-1/enabled'));
  await app.evaluate('spArchivePlan(spState.items.find(p=>p.id==="plan-1"))');
  await settle();
  assert.ok(app.router.calls.some((call) => call.method === 'POST' && call.path === '/api/schedule-plans/plan-1/archive'));
  await app.evaluate('openSchedulePlanRun(spState.items.find(p=>p.id==="plan-1"))');
  await settle();
  assert.equal(app.document.querySelector('#schedulePlanManualDialog').hidden, false);
  app.evaluate('spSubmitManualRun()');
  await settle();
  assert.ok(app.router.calls.some((call) => call.method === 'POST' && call.path === '/api/schedule-plans/plan-1/run'));
  await app.evaluate('openSchedulePlanHistory(spState.items.find(p=>p.id==="plan-1"))');
  await settle();
  assert.match(app.document.querySelector('#spHistoryList').innerHTML, /sp-run-row/);
  app.evaluate('spCancelRun("plan-run-1","plan-1")');
  await settle();
  assert.ok(app.router.calls.some((call) => call.method === 'POST' && call.path === '/api/schedule-plans/plan-1/runs/plan-run-1/cancel'));
  app.evaluate('openSchedulePlanRun(spState.items.find(p=>p.id==="plan-1"))');
  await settle();
  app.evaluate('spSubmitManualRun()');
  await settle();
  app.evaluate('spForceCloseSchedulePlanManual()');

  // Timeline and its actions.
  app.evaluate(`spOpenSchedulePlanTimeline('plan-1','plan-run-1',{fromRoute:true})`);
  await settle(8);
  assert.match(app.document.querySelector('#spTimelineBody').innerHTML, /节点时间线/);
  await app.evaluate('spTimelineApproval("node-2","approve")');
  await settle();
  await app.evaluate('spTimelineRetry()');
  await settle();
  await app.evaluate('spTimelineCancel()');
  await settle();
  app.evaluate('spForceCloseSchedulePlanTimeline({restoreRoute:false})');

  // Delete path after the plan is disabled/archived.
  await app.evaluate('spDeletePlan({...spState.items[0], archivedAt:"2026-12-30T03:00:00Z", enabled:false})');
  await settle();
  assert.ok(app.router.calls.some((call) => call.method === 'DELETE' && call.path === '/api/schedule-plans/plan-1'));

  // Direct branch coverage for error states and list pagination.
  await app.evaluate(`(() => {
    spState.items = [{...${JSON.stringify(PLAN)}}, {...${JSON.stringify(PLAN)}, id:'plan-2', name:'Second'}];
    spState.total = 3; spState.hasMore = true;
    spState.latest = {'plan-1': ${JSON.stringify(RUN)}}; spState.latestPending = {'plan-2': true};
    renderSchedulePlans();
    spState.forbidden = true; spState.error = 'forbidden'; renderSchedulePlans();
    spState.forbidden = false; spState.error = 'boom'; spState.items = []; renderSchedulePlans();
    spState.loading = true; renderSchedulePlans();
    spState.loading = false; spState.filters.search = 'none'; spState.items = []; renderSchedulePlans();
    spClearFilters();
    spSetPlanNotice('saved','success'); spSetPlanNotice('', 'info');
    spSetHistoryNotice('notice','warn'); spSetHistoryNotice('');
    spSetPlanBusy('plan-1','toggle',true); spSetPlanBusy('plan-1','toggle',false);
    spFindPlan('missing'); spPruneLatest(); spReplacePlan(null);
  })()`);
  await settle();
});
