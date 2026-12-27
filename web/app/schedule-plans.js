// 计划管理：已发布 LOOP 的 Cron / 固定间隔计划、参数、快照与运行历史。
const SP_TIMEZONE='Asia/Shanghai';
const SP_MIN_INTERVAL_SEC=30;
const SP_MAX_INTERVAL_SEC=366*24*60*60;
const SP_DEFAULT_MAX_CONCURRENT=1;
const SP_DEFAULT_TIMEOUT_MINUTES=30;
const SP_PLAN_PAGE_SIZE=50;
const SP_RUN_PAGE_SIZE=50;
const SP_CONCURRENCY_POLICIES={
  skip:'跳过重叠运行',
  queue:'排队等待',
  cancel_previous:'取消上一次运行',
};
const SP_RUN_STATUSES={
  pending:{label:'等待调度',tone:'info'},
  running:{label:'运行中',tone:'info'},
  waiting_approval:{label:'待确认',tone:'warn'},
  retrying:{label:'重试中',tone:'warn'},
  queued:{label:'排队中',tone:'info'},
  cancelling:{label:'取消中',tone:'warn'},
  succeeded:{label:'成功',tone:'success'},
  failed:{label:'失败',tone:'error'},
  cancelled:{label:'已取消',tone:'neutral'},
  skipped:{label:'已跳过',tone:'warn'},
};
const SP_TERMINAL_RUN_STATUSES=new Set(['succeeded','failed','cancelled','skipped']);

const spState={
  bound:false,
  project:'',
  seq:0,
  loading:false,
  loadingMore:false,
  loaded:false,
  error:'',
  forbidden:false,
  items:[],
  total:0,
  hasMore:false,
  filters:{projectId:'',search:'',status:'',includeArchived:false},
  searchTimer:null,
  latest:{},
  latestPending:{},
  latestError:{},
  busy:{},
  workflows:null,
  editing:null,
  formSeq:0,
  formDirty:false,
  formSaving:false,
  formConflictActive:false,
  conflictPlan:null,
  previewSeq:0,
  previewTimer:null,
  historyPlan:null,
  historySeq:0,
  historyRuns:[],
  historyTotal:0,
  historyHasMore:false,
  historyStatus:'',
  historyLoading:false,
  historyLoadingMore:false,
  historyError:'',
  historyForbidden:false,
  historyNotice:null,
  cancellingRun:'',
  timeline:null,
  manualPlan:null,
  manualSeq:0,
  manualKey:'',
  manualBusy:false,
  manualNotice:null,
};

function spEl(id){return typeof document!=='undefined'?document.getElementById(id):null}
function spQuery(selector,root){return typeof document!=='undefined'?(root||document).querySelector(selector):null}
function spQueryAll(selector,root){return typeof document!=='undefined'?Array.from((root||document).querySelectorAll(selector)):[]}

function spApiError(err){
  if(!err)return '';
  if(typeof err==='string')return err;
  return String(err.message||'请求失败');
}
function spIsForbidden(err){
  if(!err)return false;
  const code=String(err.code||'');
  if(code==='forbidden'||code==='unauthorized'||err.status===401||err.status===403)return true;
  return /forbidden|permission denied|unauthori[sz]ed|无权限|没有权限|无权访问|无权操作|无权修改/i.test(spApiError(err));
}
function spIsRevisionConflict(err){
  if(!err)return false;
  if(String(err.code||'')==='revision_conflict')return true;
  return /revision.?conflict|版本冲突|修订版本冲突|已被.*修改/i.test(spApiError(err));
}
function spIsPlanArchived(err){
  if(!err)return false;
  if(String(err.code||'')==='plan_archived')return true;
  return /计划已归档|归档.*不能|archived/i.test(spApiError(err));
}
function spIsPlanEnabled(err){
  if(!err)return false;
  if(String(err.code||'')==='plan_enabled')return true;
  return /请先禁用计划|计划.*启用.*删除|still enabled/i.test(spApiError(err));
}
function spIsSchedulerUnavailable(err){
  if(!err)return false;
  if(String(err.code||'')==='scheduler_unavailable')return true;
  return /scheduler.*unavailable|调度.*不可用|调度服务/i.test(spApiError(err));
}
function spToast(message,tone='ok'){
  if(typeof toast==='function')toast(message,tone);
}

function spByteLength(value){
  let n=0;
  for(const ch of String(value??'')){
    const cp=ch.codePointAt(0);
    n+=cp<0x80?1:cp<0x800?2:cp<0x10000?3:4;
  }
  return n;
}
function spFormatTime(value){
  if(value==null||value==='')return '—';
  const d=value instanceof Date?value:new Date(value);
  if(Number.isNaN(d.getTime())||d.getUTCFullYear()<=1970)return '—';
  try{
    return new Intl.DateTimeFormat('zh-CN',{timeZone:SP_TIMEZONE,year:'numeric',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',second:'2-digit',hour12:false}).format(d);
  }catch(_){
    return d.toLocaleString();
  }
}
function spFormatInterval(sec){
  const s=Math.floor(Number(sec)||0);
  if(s<=0)return '—';
  if(s%86400===0)return `每 ${s/86400} 天`;
  if(s%3600===0)return `每 ${s/3600} 小时`;
  if(s%60===0)return `每 ${s/60} 分钟`;
  return `每 ${s} 秒`;
}
function spPlanStatus(plan){
  if(plan&&plan.archivedAt)return {key:'archived',label:'已归档',tone:'warn'};
  if(plan&&plan.enabled)return {key:'enabled',label:'已启用',tone:'success'};
  return {key:'disabled',label:'已禁用',tone:'neutral'};
}
function spPlanWorkflowName(plan){
  return String(plan?.workflowSnapshot?.name||plan?.workflowName||plan?.workflowId||'未绑定 LOOP');
}
function spTriggerLabel(plan){
  if(plan&&String(plan.cron||'').trim())return `Cron ${String(plan.cron).trim()}`;
  if(plan&&Number(plan.intervalSec)>0)return spFormatInterval(plan.intervalSec);
  return '未设置触发';
}
function spConcurrencyLabel(plan){
  const policy=String(plan?.concurrencyPolicy||'skip');
  return `${SP_CONCURRENCY_POLICIES[policy]||policy} · 最多 ${Number(plan?.maxConcurrent)||SP_DEFAULT_MAX_CONCURRENT} 个 · 超时 ${Number(plan?.timeoutMinutes)||SP_DEFAULT_TIMEOUT_MINUTES} 分钟`;
}
function spWorkflowRev(w){
  if(!w)return 0;
  return Number(w.publishedRevision)||Number(w.revision)||Number(w.version)||0;
}
function spWorkflowSnapshotSummary(w){
  if(!w)return '未选择 LOOP';
  const bits=[];
  const version=Number(w.version)||0;
  const revision=Number(w.publishedRevision)||Number(w.revision)||0;
  if(version)bits.push(`v${version}`);
  if(revision)bits.push(`r${revision}`);
  if(Array.isArray(w.nodes))bits.push(`${w.nodes.length} 个节点`);
  return `${String(w.name||w.id||'未命名 LOOP')}${bits.length?`（${bits.join(' · ')}）`:''}`;
}
function spWorkflowSnapshotLabel(plan){
  const snap=plan?.workflowSnapshot||{};
  const bits=[];
  const version=Number(plan?.workflowVersion||snap.version)||0;
  const revision=Number(plan?.workflowRevision||snap.publishedRevision||snap.revision)||0;
  if(version)bits.push(`v${version}`);
  if(revision)bits.push(`r${revision}`);
  if(Array.isArray(snap.nodes))bits.push(`${snap.nodes.length} 个节点`);
  return bits.length?`快照 ${bits.join(' · ')}`:'快照';
}
function spWorkflowLatestLabel(w){
  if(!w)return '';
  const bits=[];
  if(Number(w.version))bits.push(`v${Number(w.version)}`);
  const rev=Number(w.publishedRevision)||Number(w.revision)||0;
  if(rev)bits.push(`r${rev}`);
  return bits.length?bits.join(' · '):'latest';
}

function spBadge(label,tone){
  return `<span class="hui-badge" data-size="sm" data-tone="${escapeHTML(tone||'neutral')}"><span class="hui-badge-label">${escapeHTML(label)}</span></span>`;
}
function spPlanRunStatus(status){
  const key=String(status||'');
  const info=SP_RUN_STATUSES[key];
  return info?{key,label:info.label,tone:info.tone}:{key,label:key||'未知状态',tone:'neutral'};
}
function spRunTerminal(status){
  return SP_TERMINAL_RUN_STATUSES.has(String(status||''));
}
function spRunOriginLabel(run){
  const origin=String(run?.triggerOrigin||'');
  if(origin==='manual_run')return '手动运行';
  if(origin==='timer')return '定时触发';
  return origin||'—';
}
function spRunReason(run){
  if(!run)return '';
  const parts=[];
  const error=String(run.error||'').trim();
  if(error)parts.push(error);
  if(run.rootCauseNodeId)parts.push(`失败/阻塞节点：${run.rootCauseNodeId}`);
  else if(Array.isArray(run.blockedNodeIds)&&run.blockedNodeIds.length)parts.push(`阻塞节点：${run.blockedNodeIds.join('、')}`);
  const skip=String(run.skipReason||'');
  if(skip)parts.push(skip==='missed_grace'?'错过宽限窗口，已跳过':skip==='max_concurrent'?'达到并发上限，已跳过':`跳过原因：${skip}`);
  const queue=String(run.queueReason||'');
  if(queue)parts.push(queue==='max_concurrent'?'达到并发上限，已排队':`排队原因：${queue}`);
  if(!parts.length&&String(run.status||'')==='cancelled')parts.push('运行已取消');
  return parts.join('；');
}

function spRenderState(kind,opts={}){
  if(kind==='loading'){
    return `<div class="sp-state-card is-loading" role="status"><span class="sp-spinner" aria-hidden="true"></span><div><b>${escapeHTML(opts.title||'正在加载…')}</b>${opts.message?`<p>${escapeHTML(opts.message)}</p>`:''}</div></div>`;
  }
  if(kind==='forbidden'){
    return `<div class="sp-state-card is-forbidden" role="alert"><b>${escapeHTML(opts.title||'没有权限')}</b><p>${escapeHTML(opts.message||'当前账号无权访问该内容。')}</p>${opts.actionHtml||''}</div>`;
  }
  if(kind==='error'){
    return `<div class="sp-state-card is-error" role="alert"><b>${escapeHTML(opts.title||'加载失败')}</b><p>${escapeHTML(opts.message||'请求失败，请稍后重试。')}</p>${opts.actionHtml||''}</div>`;
  }
  if(kind==='empty'){
    return `<div class="sp-state-card is-empty"><b>${escapeHTML(opts.title||'暂无内容')}</b><p>${escapeHTML(opts.message||'')}</p>${opts.actionHtml||''}</div>`;
  }
  return '';
}
function spRenderErrorList(errors){
  const list=Array.isArray(errors)?errors:(errors?[String(errors)]:[]);
  if(!list.length)return '';
  return `<ul class="sp-error-list">${list.map(item=>`<li>${escapeHTML(item)}</li>`).join('')}</ul>`;
}
function spRenderSnapshotPreviewHTML(plan,selectedWorkflow){
  const snap=plan&&plan.workflowSnapshot&&plan.workflowSnapshot.id?plan.workflowSnapshot:null;
  const selected=selectedWorkflow||null;
  const parts=[];
  if(snap){
    parts.push(`<p class="sp-snapshot-line"><b>当前冻结快照：</b>${escapeHTML(spWorkflowSnapshotSummary(snap))}${plan&&plan.updatedAt?` <span class="sp-muted">（${escapeHTML(spFormatTime(plan.updatedAt))}）</span>`:''}</p>`);
    if(selected&&(!plan.workflowId||selected.id===plan.workflowId)){
      const latest=spWorkflowRev(selected);
      const frozen=spWorkflowRev(snap);
      if(latest&&frozen&&latest!==frozen){
        parts.push('<p class="sp-hint sp-warn-text">所选 LOOP 已有更新版本；勾选“保存时刷新工作流快照”才会采用最新已发布定义，否则继续使用当前冻结快照。</p>');
      }
    }
    if(plan.workflowId&&selected&&selected.id!==plan.workflowId){
      parts.push('<p class="sp-hint sp-warn-text">已切换 LOOP：保存时会重新冻结所选 LOOP 的已发布定义快照。</p>');
    }
  }else if(selected){
    parts.push(`<p class="sp-snapshot-line"><b>将绑定：</b>${escapeHTML(spWorkflowSnapshotSummary(selected))}</p><p class="sp-hint">保存时会冻结该 LOOP 当前的已发布定义；之后修改 LOOP 不会影响此计划，除非编辑时刷新快照。</p>`);
  }else{
    parts.push('<p class="sp-hint">选择一个已发布的 LOOP 查看将冻结的定义快照。</p>');
  }
  return parts.join('');
}

function spNormalizeSecretRef(raw){
  const v=String(raw??'').trim();
  if(!v)return '';
  const exact=v.match(/^\$\{secret:([A-Za-z_][A-Za-z0-9_]{0,63})\}$/);
  if(exact)return '${secret:'+exact[1]+'}';
  if(/^[A-Za-z_][A-Za-z0-9_]{0,63}$/.test(v))return '${secret:'+v+'}';
  return '';
}
function spValidateCronExpr(expr){
  const raw=String(expr??'').trim();
  if(!raw)return 'Cron 表达式必填';
  const fields=raw.split(/\s+/);
  if(fields.length!==5)return 'Cron 表达式需为 5 段（分 时 日 月 周），例如 0 9 * * 1-5';
  const ranges=[[0,59],[0,23],[1,31],[1,12],[0,7]];
  const names=['分钟','小时','日','月','周'];
  for(let i=0;i<5;i++){
    const field=fields[i];
    const [min,max]=ranges[i];
    if(!/^[0-9*/,\-]+$/.test(field))return `Cron ${names[i]}段格式无效`;
    for(const part of field.split(',')){
      if(!part)return `Cron ${names[i]}段格式无效`;
      const slash=part.split('/');
      if(slash.length>2)return `Cron ${names[i]}段格式无效`;
      const range=slash[0];
      if(slash.length===2){
        if(!/^\d+$/.test(slash[1])||Number(slash[1])<=0)return `Cron ${names[i]}段步长无效`;
      }
      if(range==='*')continue;
      if(range.includes('-')){
        const bounds=range.split('-');
        if(bounds.length!==2||!/^\d+$/.test(bounds[0])||!/^\d+$/.test(bounds[1]))return `Cron ${names[i]}段范围无效`;
        const a=Number(bounds[0]),b=Number(bounds[1]);
        if(a<min||b>max||a>b)return `Cron ${names[i]}段范围超出 ${min}–${max}`;
      }else{
        if(!/^\d+$/.test(range))return `Cron ${names[i]}段格式无效`;
        const n=Number(range);
        if(n<min||n>max)return `Cron ${names[i]}段数值超出 ${min}–${max}`;
      }
    }
  }
  return '';
}
function spBuildPlanPayload(fields,existing){
  const f=fields||{};
  const params=Array.isArray(f.parameters)?f.parameters:[];
  const parameters=params.map(p=>{
    const rawRef=String(p.secretRef||'').trim();
    const secret=!!p.secret||!!rawRef;
    const out={name:String(p.name||'').trim(),type:secret?'string':(String(p.type||'string').trim().toLowerCase()||'string'),required:!!p.required};
    const label=String(p.label||'').trim();
    if(label)out.label=label;
    if(secret){
      out.secret=true;
      out.secretRef=spNormalizeSecretRef(rawRef);
    }else{
      const def=String(p.default??'').trim();
      if(def)out.default=def;
    }
    return out;
  });
  const triggerType=f.triggerType==='interval'?'interval':'cron';
  const payload={
    name:String(f.name||'').trim(),
    description:String(f.description||'').trim(),
    workflowId:String(f.workflowId||'').trim(),
    timezone:SP_TIMEZONE,
    cron:triggerType==='cron'?String(f.cron||'').trim():'',
    intervalSec:triggerType==='interval'?Math.floor(Number(f.intervalSec)||0):0,
    parameters,
    concurrencyPolicy:String(f.concurrencyPolicy||'skip'),
    maxConcurrent:Math.floor(Number(f.maxConcurrent)||0),
    timeoutMinutes:Math.floor(Number(f.timeoutMinutes)||0),
  };
  if(existing){
    payload.revision=Number(existing.revision)||0;
    if(f.refreshWorkflowSnapshot)payload.refreshWorkflowSnapshot=true;
  }else{
    payload.projectId=String(f.projectId||'').trim();
    payload.enabled=!!f.enabled;
  }
  return payload;
}
function spValidatePlanPayload(payload,opts={}){
  const p=payload||{};
  const existing=!!opts.existing;
  const errors=[];
  if(!existing){
    const projectId=String(p.projectId||'').trim();
    if(!projectId)errors.push('所属项目必填');
  }
  const name=String(p.name||'').trim();
  if(!name)errors.push('计划名称必填');
  else if(spByteLength(name)>255)errors.push('计划名称最多 255 字节');
  if(spByteLength(String(p.description||'').trim())>2000)errors.push('计划描述最多 2000 字节');
  if(!String(p.workflowId||'').trim())errors.push('必须选择已发布的 LOOP');
  const cron=String(p.cron||'').trim();
  const interval=Number(p.intervalSec)||0;
  if(cron&&interval!==0)errors.push('Cron 表达式和触发间隔只能设置一个');
  else if(!cron&&interval===0)errors.push('必须设置 Cron 表达式或触发间隔');
  else if(interval!==0){
    if(interval<SP_MIN_INTERVAL_SEC)errors.push(`触发间隔至少 ${SP_MIN_INTERVAL_SEC} 秒`);
    else if(interval>SP_MAX_INTERVAL_SEC)errors.push(`触发间隔不能超过 ${SP_MAX_INTERVAL_SEC} 秒`);
  }
  if(cron){const cronError=spValidateCronExpr(cron);if(cronError)errors.push(cronError)}
  if(p.timezone&&String(p.timezone).trim()&&String(p.timezone).trim()!==SP_TIMEZONE)errors.push(`计划时区仅支持 ${SP_TIMEZONE}`);
  const params=Array.isArray(p.parameters)?p.parameters:[];
  if(params.length>50)errors.push('计划参数数量最多 50 个');
  const known=new Set();
  params.forEach((param,index)=>{
    const name=String(param?.name||'').trim();
    const label=String(param?.label||'').trim();
    const type=String(param?.type||'string').trim().toLowerCase()||'string';
    const secret=!!param?.secret||!!String(param?.secretRef||'').trim();
    const where=name?`参数 ${name}`:`第 ${index+1} 个参数`;
    if(!/^[a-zA-Z][a-zA-Z0-9_]{0,31}$/.test(name)||known.has(name))errors.push(`${where}：参数名必须唯一，以字母开头，只能包含字母、数字或下划线（最长 32）`);
    if(label&&spByteLength(label)>120)errors.push(`参数 ${name||index+1} 的显示名称不能超过 120 字节`);
    if(!['string','integer','number','boolean'].includes(type))errors.push(`参数 ${name||index+1} 的类型无效`);
    known.add(name);
    if(secret){
      if(type!=='string')errors.push(`秘密${where}的类型必须为 string`);
      const rawRef=String(param?.secretRef||'').trim();
      if(!rawRef){
        errors.push(`秘密${where}必须提供秘密引用，不能填写明文默认值`);
      }else{
        const normalized=spNormalizeSecretRef(rawRef);
        if(!normalized)errors.push(`${where} 的秘密引用格式无效`);
        const def=String(param?.default||'').trim();
        if(def&&normalized&&def!==normalized&&def!==rawRef)errors.push(`${where}是秘密参数，不能填写明文默认值`);
      }
    }else if(type&&String(param?.default||'').trim()){
      const def=String(param.default).trim();
      if(type==='boolean'&&!['true','false'].includes(def.toLowerCase()))errors.push(`参数 ${name||index+1} 的默认值必须为 true 或 false`);
      if(type==='integer'&&!/^-?\d+$/.test(def))errors.push(`参数 ${name||index+1} 的默认值必须为整数`);
      if(type==='number'&&Number.isNaN(Number(def)))errors.push(`参数 ${name||index+1} 的默认值必须为数字`);
    }
  });
  if(!['skip','queue','cancel_previous'].includes(String(p.concurrencyPolicy||''))){
    errors.push('并发策略必须为 skip、queue 或 cancel_previous');
  }
  const maxConcurrent=Math.floor(Number(p.maxConcurrent)||0);
  if(!Number.isInteger(Number(p.maxConcurrent))||maxConcurrent<1||maxConcurrent>20)errors.push('最大并发数必须为 1–20');
  const timeoutMinutes=Math.floor(Number(p.timeoutMinutes)||0);
  if(!Number.isInteger(Number(p.timeoutMinutes))||timeoutMinutes<1||timeoutMinutes>240)errors.push('计划超时必须为 1–240 分钟');
  if(existing){
    if(!(Number(p.revision)>0))errors.push('缺少计划版本（revision），请刷新后重试');
  }
  return errors;
}
function spValidatePlanFields(fields,existing){
  const payload=spBuildPlanPayload(fields,existing||null);
  const errors=spValidatePlanPayload(payload,{existing:!!existing});
  const unique=[...new Set(errors)];
  const rawParams=Array.isArray(fields?.parameters)?fields.parameters:[];
  rawParams.forEach((p,index)=>{
    const rawRef=String(p?.secretRef||'').trim();
    const refValid=!!spNormalizeSecretRef(rawRef);
    const secret=!!p?.secret||!!rawRef||refValid;
    const where=String(p?.name||'').trim()||`第 ${index+1} 个参数`;
    if(secret){
      if(String(p?.type||'').trim()&&String(p.type).trim().toLowerCase()!=='string'){
        unique.push(`秘密参数 ${where} 的类型必须为 string`);
      }
      const def=String(p?.default??'').trim();
      if(def)unique.push(`参数 ${where} 是秘密参数，不能填写明文默认值`);
      if(rawRef&&!refValid)unique.push(`参数 ${where} 的秘密引用格式无效`);
    }
  });
  const rawMax=String(fields?.maxConcurrent??'').trim();
  if(rawMax&&!/^\d+$/.test(rawMax))unique.push('最大并发数必须为整数');
  const rawTimeout=String(fields?.timeoutMinutes??'').trim();
  if(rawTimeout&&!/^\d+$/.test(rawTimeout))unique.push('计划超时必须为整数');
  if(fields?.triggerType==='interval'){
    const rawInterval=String(fields?.intervalSec??'').trim();
    if(rawInterval&&!/^\d+$/.test(rawInterval))unique.push('触发间隔必须为整数秒');
  }
  return [...new Set(unique)];
}
function spCollectManualParameters(plan,values={},input=''){
  const parameters={};
  const errors=[];
  const params=Array.isArray(plan?.parameters)?plan.parameters:[];
  for(const p of params){
    const name=String(p?.name||'').trim();
    if(!name)continue;
    const label=String(p.label||name);
    const val=String(values&&values[name]!=null?values[name]:'').trim();
    if(p.secret){
      if(!val){
        if(p.required&&!p.secretRef)errors.push(`必填机密参数 ${label} 缺少秘密引用`);
        continue;
      }
      const ref=spNormalizeSecretRef(val);
      if(!ref)errors.push(`机密参数 ${label} 只接受秘密引用，不接受明文`);
      else parameters[name]=ref;
    }else{
      if(!val){
        if(p.required&&!String(p.default??'').trim())errors.push(`必填参数 ${label} 缺少取值`);
        continue;
      }
      parameters[name]=val;
    }
  }
  return {parameters,input:String(input??'').trim(),errors};
}

function spBuildPlanQuery(filters,offset){
  const f=filters||{};
  const params=new URLSearchParams();
  if(String(f.projectId||'').trim())params.set('projectId',String(f.projectId).trim());
  if(String(f.search||'').trim())params.set('q',String(f.search).trim());
  if(f.status==='archived'){
    params.set('archived','true');
  }else if(f.status==='enabled'){
    params.set('enabled','true');
    params.set('archived','false');
  }else if(f.status==='disabled'){
    params.set('enabled','false');
    params.set('archived','false');
  }else if(f.includeArchived){
    params.set('includeArchived','true');
  }
  params.set('limit',String(f.limit||SP_PLAN_PAGE_SIZE));
  const off=Math.max(0,Math.floor(Number(offset)||0));
  if(off>0)params.set('offset',String(off));
  return params.toString();
}
function spNewIdempotencyKey(){
  try{
    if(globalThis.crypto&&typeof globalThis.crypto.randomUUID==='function')return 'plan-run-'+globalThis.crypto.randomUUID();
  }catch(_){}
  return 'plan-run-'+Date.now().toString(36)+'-'+Math.random().toString(36).slice(2,10);
}

function spRenderLatestRunHTML(plan,opts={}){
  const latest=opts.latest||null;
  const pending=!!opts.latestPending;
  const failed=!!opts.latestError;
  if(latest){
    const st=spPlanRunStatus(latest.status);
    const reason=spRunReason(latest);
    const runLink=latest.runId?`<button type="button" class="button ghost small" data-sp-action="open-run" data-run-id="${escapeHTML(latest.runId)}">查看运行 ↗</button>`:'';
    return `<div class="sp-latest sp-latest-run"><span class="sp-latest-label">最近运行</span>${spBadge(st.label,st.tone)}<span class="sp-latest-meta">${escapeHTML(spRunOriginLabel(latest))} · ${escapeHTML(spFormatTime(latest.scheduledFor||latest.createdAt))}</span>${reason?`<span class="sp-latest-reason">${escapeHTML(reason)}</span>`:''}${runLink}</div>`;
  }
  if(pending)return '<div class="sp-latest sp-latest-pending"><span class="sp-latest-label">最近运行</span><span class="sp-muted">正在加载最近运行…</span></div>';
  if(failed)return '<div class="sp-latest sp-latest-error"><span class="sp-latest-label">最近运行</span><span class="sp-muted">最近运行读取失败</span></div>';
  return '<div class="sp-latest sp-latest-empty"><span class="sp-latest-label">最近运行</span><span class="sp-muted">暂无运行记录</span></div>';
}
function spRenderPlanCard(plan,opts={}){
  if(!plan||!plan.id)return '';
  const status=spPlanStatus(plan);
  const archived=status.key==='archived';
  const busy=opts.busy||{};
  const anyBusy=!!(busy.any||busy.toggle||busy.archive||busy.delete);
  const id=escapeHTML(plan.id);
  const latest=opts.latest||null;
  const pending=!!opts.latestPending;
  const latestError=!!opts.latestError;
  const params=Array.isArray(plan.parameters)?plan.parameters:[];
  const secretCount=params.filter(p=>p&&(p.secret||p.secretRef)).length;
  const paramsLabel=params.length?`${params.length} 个参数${secretCount?`（${secretCount} 个秘密引用）`:''}`:'无参数';
  let nextLabel='未安排下次触发';
  if(archived)nextLabel='已归档，不再自动触发';
  else if(plan.enabled&&plan.nextRunAt)nextLabel=`下次触发 ${spFormatTime(plan.nextRunAt)}`;
  else if(plan.enabled)nextLabel='等待调度器安排下次触发';
  else nextLabel='已禁用，不自动触发';
  const workflowName=spPlanWorkflowName(plan);
  const snapshotLabel=spWorkflowSnapshotLabel(plan);
  const buttons=[];
  const btn=(action,label,disabled=false,extra='')=>`<button type="button" class="button ghost small${extra?` ${extra}`:''}" data-sp-action="${action}" data-plan-id="${id}"${disabled?' disabled':''}>${escapeHTML(label)}</button>`;
  buttons.push(btn('edit-plan','编辑',archived||anyBusy));
  if(!archived)buttons.push(btn('toggle-plan',status.key==='enabled'?'禁用':'启用',anyBusy));
  buttons.push(btn('manual-run','立即运行',archived||anyBusy));
  buttons.push(btn('plan-history','运行历史',false));
  if(!archived)buttons.push(btn('archive-plan','归档',anyBusy));
  buttons.push(btn('delete-plan','删除',anyBusy,'sp-danger'));
  const desc=String(plan.description||'').trim();
  const toggleBusy=!!busy.toggle;
  const archiveBusy=!!busy.archive;
  const deleteBusy=!!busy.delete;
  const busyHint=toggleBusy?'正在更新启用状态…':archiveBusy?'正在归档…':deleteBusy?'正在删除…':'';
  return `<article class="sp-card${archived?' is-archived':''}${plan.enabled&&!archived?' is-enabled':' is-disabled'}" data-plan-id="${id}" data-plan-status="${status.key}">
    <div class="sp-card-head">
      <div class="sp-card-title-wrap">
        ${spBadge(status.label,status.tone)}
        <h3 class="sp-card-title">${escapeHTML(plan.name||'未命名计划')}</h3>
        <code class="sp-plan-id">${escapeHTML(plan.id)}</code>
      </div>
      <div class="sp-card-actions" role="group" aria-label="计划操作">${buttons.join('')}</div>
    </div>
    ${desc?`<p class="sp-card-desc">${escapeHTML(desc)}</p>`:''}
    <div class="sp-card-meta">
      <span class="sp-meta-item"><span class="sp-meta-label">LOOP</span><b>${escapeHTML(workflowName)}</b><code class="sp-meta-code">${escapeHTML(plan.workflowId||'')}</code><span class="sp-meta-sub">${escapeHTML(snapshotLabel)}</span></span>
      <span class="sp-meta-item"><span class="sp-meta-label">触发</span><b>${escapeHTML(spTriggerLabel(plan))}</b><span class="sp-meta-sub">${escapeHTML(plan.timezone||SP_TIMEZONE)}</span></span>
      <span class="sp-meta-item"><span class="sp-meta-label">下次触发</span><span>${escapeHTML(nextLabel)}</span></span>
      <span class="sp-meta-item"><span class="sp-meta-label">执行策略</span><span>${escapeHTML(spConcurrencyLabel(plan))}</span></span>
      <span class="sp-meta-item"><span class="sp-meta-label">参数</span><span>${escapeHTML(paramsLabel)}</span></span>
    </div>
    ${spRenderLatestRunHTML(plan,{latest,pending:opts.latestPending,latestError})}
    ${busyHint?`<div class="sp-card-busy" role="status">${escapeHTML(busyHint)}</div>`:''}
  </article>`;
}
function spRenderPlanList(plans,opts={}){
  const list=Array.isArray(plans)?plans:[];
  if(!list.length)return '';
  const latest=opts.latest||{};
  const pending=opts.latestPending||{};
  const errors=opts.latestError||{};
  const busy=opts.busy||{};
  return list.map(plan=>{
    const id=plan.id;
    const planBusy={};
    for(const action of ['toggle','archive','delete']){
      planBusy[action]=!!spStateKeyBusy(busy,id,action);
    }
    planBusy.any=planBusy.toggle||planBusy.archive||planBusy.delete;
    return spRenderPlanCard(plan,{
      latest:latest[id]||null,
      latestPending:!!pending[id],
      latestError:!!errors[id],
      busy:planBusy,
    });
  }).join('');
}
function spStateKeyBusy(busy,planId,action){
  if(!busy)return false;
  if(busy[planId+':'+action])return true;
  const nested=busy[planId];
  return !!(nested&&(nested[action]||nested.any));
}
function spRenderRunRow(run,opts={}){
  if(!run||!run.id)return '';
  const st=spPlanRunStatus(run.status);
  const reason=spRunReason(run);
  const runId=run.runId?String(run.runId):'';
  const planId=String(run.planId||opts.planId||'');
  const origin=spRunOriginLabel(run);
  const scheduled=run.scheduledFor?spFormatTime(run.scheduledFor):'—';
  const triggered=spFormatTime(run.createdAt||run.updatedAt);
  const attempts=Number(run.attempts)||0;
  const cancelling=!!opts.cancelling;
  const canCancel=!spRunTerminal(run.status)&&run.status!=='cancelling'&&!!planId&&!cancelling;
  const timelineLink=planId?`<button type="button" class="button ghost small sp-run-link" data-sp-action="open-timeline" data-run-id="${escapeHTML(run.id)}" data-plan-id="${escapeHTML(planId)}">时间线</button>`:'';
  const runLink=runId?`<button type="button" class="button ghost small sp-run-link" data-sp-action="open-run" data-run-id="${escapeHTML(runId)}">查看运行 ↗</button>`:'<span class="sp-muted">尚无关联运行</span>';
  const cancel=canCancel?`<button type="button" class="button ghost small sp-danger" data-sp-action="cancel-run" data-run-id="${escapeHTML(run.id)}" data-plan-id="${escapeHTML(planId)}">取消运行</button>`:(cancelling?`<button type="button" class="button ghost small sp-danger" disabled>取消中…</button>`:'');
  return `<article class="sp-run-row" data-run-row="${escapeHTML(run.id)}" data-status="${escapeHTML(run.status||'')}">
    <div class="sp-run-main">
      <div class="sp-run-head">${spBadge(st.label,st.tone)}<span class="sp-run-origin">${escapeHTML(origin)}</span><span class="sp-run-time">计划时间 ${escapeHTML(scheduled)}</span><span class="sp-run-time">触发时间 ${escapeHTML(triggered)}</span></div>
      <div class="sp-run-reason">${reason?`<span class="sp-run-reason-label">原因</span><span>${escapeHTML(reason)}</span>`:'<span class="sp-muted">无异常或跳过原因</span>'}</div>
    </div>
    <div class="sp-run-side">${attempts?`<span class="sp-run-meta">尝试 ${attempts} 次</span>`:''}${timelineLink}${runLink}${cancel}</div>
  </article>`;
}

const SP_NODE_TYPES={
  agent:'Agent 步骤',script:'脚本步骤',approval:'人工门禁',sop:'子 LOOP',
  assistant_task:'定时助手任务',preview:'预览构建',command:'命令步骤',human:'人工确认',
};
const SP_NODE_STATUSES={
  pending:{label:'等待执行',tone:'neutral'},running:{label:'运行中',tone:'info'},
  waiting_approval:{label:'待确认',tone:'warn'},retrying:{label:'重试中',tone:'warn'},
  succeeded:{label:'成功',tone:'success'},failed:{label:'失败',tone:'error'},
  cancelled:{label:'已取消',tone:'neutral'},skipped:{label:'已跳过',tone:'warn'},
};
function spFormatDurationMs(ms){
  const n=Number(ms);
  if(!Number.isFinite(n)||n<0)return '—';
  if(n<1000)return `${Math.round(n)} ms`;
  const s=n/1000;
  if(s<60)return `${s.toFixed(s<10?1:0)} 秒`;
  const m=Math.floor(s/60),r=Math.round(s%60);
  if(m<60)return `${m} 分 ${r} 秒`;
  return `${Math.floor(m/60)} 小时 ${m%60} 分`;
}
function spTimeMs(value){
  if(value==null||value==='')return NaN;
  const d=new Date(value);
  const t=d.getTime();
  return Number.isFinite(t)&&d.getUTCFullYear()>1970?t:NaN;
}
function spNodeDurationMs(nr){
  if(!nr)return NaN;
  const start=spTimeMs(nr.startedAt),end=spTimeMs(nr.finishedAt);
  if(Number.isFinite(start)&&Number.isFinite(end)&&end>=start)return end-start;
  let total=0;
  for(const at of Array.isArray(nr.attempts)?nr.attempts:[]){
    const a=spTimeMs(at.startedAt),b=spTimeMs(at.finishedAt);
    if(Number.isFinite(a)&&Number.isFinite(b)&&b>=a)total+=b-a;
  }
  return total||NaN;
}
function spFormatTokens(n){
  const v=Number(n)||0;
  if(v>=1e6)return `${(v/1e6).toFixed(v>=1e7?0:1)}M`;
  if(v>=1e4)return `${(v/1e3).toFixed(0)}k`;
  return v.toLocaleString('en-US');
}
function spFormatUsageUsage(usage){
  const u=usage||{};
  const total=Number(u.totalTokens)||Number(u.inputTokens||0)+Number(u.outputTokens||0);
  if(!total&&!Number(u.costUsd))return '—';
  const status=String(u.costStatus||'');
  const cost=status==='unknown'||(!status&&!Number(u.costUsd))?'成本未知':`$${Number(u.costUsd||0).toFixed(4)}`;
  return `${spFormatTokens(total)} tokens · ${spFormatTokens(u.inputTokens)} 输入 / ${spFormatTokens(u.outputTokens)} 输出 · 缓存 ${spFormatTokens(u.cacheReadTokens)} 读 / ${spFormatTokens(u.cacheWriteTokens)} 写 · ${cost}`;
}
function spUsageSummaryHTML(usage){
  const u=usage||{};
  const costStatus=String(u.costStatus||'');
  const cost=Number(u.costUsd||0);
  const costText=costStatus==='unknown'||(!cost&&costStatus!=='reported'&&costStatus!=='estimated')?'成本未知':`$${cost.toFixed(4)}`;
  return `<div class="sp-tl-usage" data-tl-usage>
    <div class="sp-tl-metric"><span>总 Token</span><b>${escapeHTML(spFormatTokens(u.totalTokens))}</b></div>
    <div class="sp-tl-metric"><span>输入</span><b>${escapeHTML(spFormatTokens(u.inputTokens))}</b></div>
    <div class="sp-tl-metric"><span>输出</span><b>${escapeHTML(spFormatTokens(u.outputTokens))}</b></div>
    <div class="sp-tl-metric"><span>缓存读 / 写</span><b>${escapeHTML(spFormatTokens(u.cacheReadTokens))} / ${escapeHTML(spFormatTokens(u.cacheWriteTokens))}</b></div>
    <div class="sp-tl-metric"><span>费用</span><b>${escapeHTML(costText)}</b></div>
  </div>`;
}
function spTimelineCause(ledger,run){
  const root=String(run?.rootCauseNodeId||ledger?.rootCauseNodeId||'');
  const blocked=new Set([...(Array.isArray(run?.blockedNodeIds)?run.blockedNodeIds:[]),...(Array.isArray(ledger?.blockedNodeIds)?ledger.blockedNodeIds:[])]);
  return {root,blocked};
}
function spTimelineNodeOrder(ledger,run){
  const wf=(ledger&&ledger.planSnapshot&&ledger.planSnapshot.workflowSnapshot)||run?.workflowSnapshot||{};
  const defs=Array.isArray(wf.nodes)?wf.nodes:[];
  const nodes=run?.nodes||{};
  const out=[],seen=new Set();
  for(const def of defs){
    if(!def||!def.id||seen.has(def.id))continue;
    seen.add(def.id);
    out.push({id:def.id,node:def,nr:nodes[def.id]||null});
  }
  for(const id of Object.keys(nodes)){
    if(seen.has(id))continue;
    seen.add(id);
    out.push({id,node:{id,name:id,type:''},nr:nodes[id]||null});
  }
  return out;
}
function spTimelineLogsForNode(run,nodeId){
  const logs=Array.isArray(run?.logs)?run.logs:[];
  return logs.filter(log=>String((log&&log.nodeId)||(log&&log.context&&log.context.nodeId)||'')===String(nodeId||''));
}
function spTimelineArtifactsForNode(run,nodeId){
  const artifacts=Array.isArray(run?.artifacts)?run.artifacts:[];
  return artifacts.filter(a=>String(a&&a.nodeId||'')===String(nodeId||''));
}
function spTimelineAttemptsHTML(nr){
  const attempts=Array.isArray(nr&&nr.attempts)?nr.attempts:[];
  if(!attempts.length)return '';
  return `<ol class="sp-tl-attempts" aria-label="执行尝试">${attempts.map((at,i)=>{
    const st=SP_NODE_STATUSES[at.status]||{label:at.status||'未知',tone:'neutral'};
    const start=spTimeMs(at.startedAt),end=spTimeMs(at.finishedAt);
    const dur=Number.isFinite(start)&&Number.isFinite(end)&&end>=start?spFormatDurationMs(end-start):'';
    return `<li class="sp-tl-attempt" data-attempt="${escapeHTML(at.attempt==null?i+1:at.attempt)}">
      <span class="sp-tl-attempt-no">#${escapeHTML(at.attempt==null?i+1:at.attempt)}</span>
      ${spBadge(st.label,st.tone)}
      <span class="sp-tl-attempt-time">${escapeHTML(spFormatTime(at.startedAt))}${dur?` · ${escapeHTML(dur)}`:''}</span>
      ${at.timeout?'<span class="sp-run-reason-label">超时</span>':''}
      ${at.error?`<span class="sp-tl-attempt-error">${escapeHTML(at.error)}</span>`:''}
    </li>`;
  }).join('')}</ol>`;
}
function spTimelineNodeHTML(item,ctx){
  const {id,node,nr}=item||{};
  const {run,ledger,root,blocked}=ctx||{};
  const status=nr?(SP_NODE_STATUSES[nr.status]||{label:nr.status||'未执行',tone:'neutral'}):{label:'未执行',tone:'neutral'};
  const typeLabel=SP_NODE_TYPES[node.type]||node.type||'步骤';
  const name=node.name||id;
  const isRoot=root&&root===id;
  const isBlocked=blocked&&blocked.has(id)||!!(nr&&nr.blockedBy);
  const attempt=Number(nr?.attempt)||0;
  const rework=Number(nr?.reworkCount)||0;
  const retry=Number(nr?.retryCount)||0;
  const dur=spNodeDurationMs(nr);
  const skip=String(nr?.skipReason||'').trim();
  const error=String(nr?.error||'').trim();
  const blockedBy=String(nr?.blockedBy||'').trim();
  const logs=spTimelineLogsForNode(run,id);
  const artifacts=spTimelineArtifactsForNode(run,id);
  const usage=nr&&nr.usage?nr.usage:null;
  const structured=nr&&nr.structuredOutput!=null?nr.structuredOutput:null;
  let structuredText='';
  if(structured!=null){
    if(typeof structured==='string')structuredText=structured;
    else try{structuredText=JSON.stringify(structured,null,2)}catch{structuredText=String(structured)}
  }
  const output=String(nr?.output||nr?.outputTail||'');
  const logsHTML=logs.length?`<details class="sp-tl-detail" open><summary>执行日志（${logs.length}）</summary><div class="sp-tl-logs">${logs.slice(0,80).map(log=>`<div class="sp-tl-log" data-log-level="${escapeHTML(log.level||'')}"><span class="sp-tl-log-time">${escapeHTML(spFormatTime(log.timestamp))}</span><span class="sp-tl-log-level">${escapeHTML(String(log.level||log.stream||'log').toUpperCase())}</span><span class="sp-tl-log-body">${escapeHTML(String(log.body||''))}</span></div>`).join('')}${logs.length>80?`<p class="sp-hint">仅显示前 80 条日志，完整日志请查看运行详情。</p>`:''}</div></details>`:'';
  const artifactsHTML=artifacts.length?`<details class="sp-tl-detail" open><summary>产物（${artifacts.length}）</summary><ul class="sp-tl-artifacts">${artifacts.map(a=>`<li><span class="sp-meta-code">${escapeHTML(a.path||a.name||a.id||'产物')}</span><span class="sp-hint">${escapeHTML(a.mediaType||'')}${Number(a.size)>0?` · ${escapeHTML(String(a.size))} bytes`:''}</span></li>`).join('')}</ul></details>`:'';
  const approval=nr&&nr.status==='waiting_approval'?`<div class="sp-tl-approval" role="status">
    <b>等待人工确认</b>
    <p>${escapeHTML(nr.question||nr.activity||'该步骤等待有权限的成员批准或打回。')}</p>
    <div class="sp-tl-approval-actions">
      <button type="button" class="button primary small" data-sp-tl-action="approve" data-node-id="${escapeHTML(id)}">批准并继续</button>
      <button type="button" class="button ghost small sp-danger" data-sp-tl-action="reject" data-node-id="${escapeHTML(id)}">打回返工</button>
    </div>
  </div>`:'';
  return `<article class="sp-tl-node${nr?'':' is-idle'}${isRoot?' is-root-cause':''}${isBlocked?' is-blocked':''}${nr&&nr.status==='waiting_approval'?' is-waiting':''}" data-tl-node="${escapeHTML(id)}" data-node-status="${escapeHTML(nr?.status||'')}">
    <header class="sp-tl-node-head">
      <span class="sp-tl-dot" data-tone="${escapeHTML(status.tone)}" aria-hidden="true"></span>
      <div class="sp-tl-node-title"><b>${escapeHTML(name)}</b><span class="sp-hint">${escapeHTML(typeLabel)} · <code>${escapeHTML(id)}</code></span></div>
      <div class="sp-tl-node-badges">${isRoot?spBadge('根因节点','error'):''}${isBlocked?spBadge('被阻塞','warn'):''}${spBadge(status.label,status.tone)}</div>
    </header>
    <div class="sp-tl-node-meta">
      ${attempt?`<span>尝试 ${attempt} 次</span>`:''}${rework?`<span>返工 ${rework} 轮</span>`:''}${retry?`<span>重试 ${retry} 次</span>`:''}
      <span>开始 ${escapeHTML(spFormatTime(nr?.startedAt))}</span><span>结束 ${escapeHTML(spFormatTime(nr?.finishedAt))}</span>
      ${Number.isFinite(dur)?`<span>耗时 ${escapeHTML(spFormatDurationMs(dur))}</span>`:''}
      ${nr?.provider||nr?.model?`<span>${escapeHTML([nr.provider,nr.model].filter(Boolean).join(' / '))}</span>`:''}
    </div>
    ${usage?`<div class="sp-tl-node-usage"><span>节点用量</span><b>${escapeHTML(spFormatUsageUsage(usage))}</b></div>`:''}
    ${skip?`<div class="sp-tl-node-note is-skip"><b>跳过原因</b><span>${escapeHTML(skip)}</span></div>`:''}
    ${blockedBy?`<div class="sp-tl-node-note is-skip"><b>阻塞来源</b><span>${escapeHTML(blockedBy)}</span></div>`:''}
    ${error?`<div class="sp-tl-node-note is-error" role="alert"><b>错误信息</b><span>${escapeHTML(error)}</span></div>`:''}
    ${spTimelineAttemptsHTML(nr)}
    ${approval}
    ${structuredText?`<details class="sp-tl-detail"><summary>结构化输出</summary><pre class="sp-tl-pre">${escapeHTML(structuredText)}</pre></details>`:''}
    ${output?`<details class="sp-tl-detail"><summary>步骤输出</summary><pre class="sp-tl-pre">${escapeHTML(output)}</pre></details>`:''}
    ${logsHTML}${artifactsHTML}
  </article>`;
}
function spTimelineSnapshotHTML(ledger){
  const snap=ledger&&ledger.planSnapshot||{};
  const wf=snap.workflowSnapshot||{};
  const params=ledger&&ledger.parameters&&typeof ledger.parameters==='object'?Object.entries(ledger.parameters):[];
  const paramRows=params.length?params.map(([k,v])=>`<span class="sp-tl-param"><span class="sp-meta-code">${escapeHTML(k)}</span><span>${escapeHTML(String(v??''))}</span></span>`).join(''):'<span class="sp-muted">无参数</span>';
  const trigger=String(snap.cron||'').trim()?`Cron ${snap.cron}`:Number(snap.intervalSec)>0?spFormatInterval(snap.intervalSec):'—';
  return `<section class="sp-tl-section" aria-label="冻结快照">
    <h3 class="sp-tl-h3">冻结快照</h3>
    <div class="sp-tl-meta-grid">
      <div><span class="sp-meta-label">计划</span><b>${escapeHTML(ledger?.planName||snap.name||ledger?.planId||'—')}</b></div>
      <div><span class="sp-meta-label">计划版本</span><b>r${escapeHTML(String(ledger?.planRevision||snap.revision||'—'))}</b></div>
      <div><span class="sp-meta-label">工作流</span><b>${escapeHTML(wf.name||ledger?.workflowId||'—')}</b></div>
      <div><span class="sp-meta-label">触发规则</span><b>${escapeHTML(trigger)}</b><span class="sp-muted"> · ${escapeHTML(snap.timezone||SP_TIMEZONE)}</span></div>
      <div><span class="sp-meta-label">并发策略</span><b>${escapeHTML(spConcurrencyLabel(snap))}</b></div>
      <div><span class="sp-meta-label">快照节点</span><b>${escapeHTML(String((wf.nodes||[]).length))} 个</b></div>
    </div>
    <div class="sp-tl-params"><span class="sp-meta-label">运行参数</span>${paramRows}</div>
  </section>`;
}
function spTimelineLedgerSummaryHTML(ledger){
  if(!ledger)return '';
  const st=spPlanRunStatus(ledger.status);
  const reason=spRunReason(ledger);
  const started=spTimeMs(ledger.startedAt),finished=spTimeMs(ledger.finishedAt)||spTimeMs(ledger.updatedAt);
  const duration=Number.isFinite(started)&&Number.isFinite(finished)&&finished>=started?finished-started:NaN;
  const runId=ledger.runId?String(ledger.runId):'';
  const canCancel=!spRunTerminal(ledger.status)&&ledger.status!=='cancelling';
  const canRetry=ledger.status==='failed';
  return `<section class="sp-tl-summary" aria-label="运行概要">
    <div class="sp-tl-summary-head">
      ${spBadge(st.label,st.tone)}
      <span class="sp-run-origin">${escapeHTML(spRunOriginLabel(ledger))}</span>
      <span class="sp-run-time">计划时间 ${escapeHTML(ledger.scheduledFor?spFormatTime(ledger.scheduledFor):'—')}</span>
      <span class="sp-run-time">触发时间 ${escapeHTML(spFormatTime(ledger.createdAt))}</span>
      <span class="sp-run-time">结束时间 ${escapeHTML(spFormatTime(ledger.finishedAt))}</span>
      ${Number.isFinite(duration)?`<span class="sp-run-time">耗时 ${escapeHTML(spFormatDurationMs(duration))}</span>`:''}
    </div>
    <div class="sp-tl-run-id"><span class="sp-meta-label">计划运行</span><code>${escapeHTML(ledger.id)}</code>${runId?`<span class="sp-meta-label">关联运行</span><code>${escapeHTML(runId)}</code>`:''}</div>
    ${reason?`<div class="sp-tl-node-note is-error"><b>异常原因</b><span>${escapeHTML(reason)}</span></div>`:''}
    <div class="sp-tl-actions">
      ${runId?`<button type="button" class="button ghost small" data-sp-tl-action="open-run" data-run-id="${escapeHTML(runId)}">查看运行详情 ↗</button>`:''}
      ${canRetry?`<button type="button" class="button primary small" data-sp-tl-action="retry">从本次快照重跑</button>`:''}
      ${canCancel?`<button type="button" class="button ghost small sp-danger" data-sp-tl-action="cancel">取消运行</button>`:''}
      <button type="button" class="button ghost small" data-sp-tl-action="back-to-plan">返回计划</button>
    </div>
  </section>`;
}
function spTimelineHTML(ledger,run,opts={}){
  const parts=[];
  parts.push(spTimelineLedgerSummaryHTML(ledger));
  parts.push(spTimelineSnapshotHTML(ledger));
  parts.push(`<section class="sp-tl-section" aria-label="用量汇总">
    <h3 class="sp-tl-h3">聚合用量</h3>
    ${spUsageSummaryHTML(run?.usage||ledger?.usage)}
    ${run?`<span class="sp-hint">工具调用 ${Number(run.toolCalls)||0} 次</span>`:''}
  </section>`);
  if(!ledger?.runId&&!run){
    const hint=ledger?.status==='skipped'?'本次运行在调度阶段被跳过，没有创建执行运行。':ledger?.status==='queued'?'本次运行正在排队，创建执行运行后会显示节点时间线。':'执行运行尚未创建，稍后可刷新查看节点时间线。';
    parts.push(spRenderState('empty',{title:'暂无节点执行记录',message:hint}));
    return parts.join('');
  }
  if(opts.runError){
    parts.push(spRenderState('error',{title:'节点详情加载失败',message:opts.runError,actionHtml:'<button type="button" class="button ghost small" data-sp-tl-action="refresh">重新加载</button>'}));
    return parts.join('');
  }
  if(!run){
    parts.push(spRenderState('loading',{title:'正在加载节点详情…',message:'正在获取节点状态、日志和产物。'}));
    return parts.join('');
  }
  const cause=spTimelineCause(ledger,run);
  const items=spTimelineNodeOrder(ledger,run);
  const ctx={run,ledger,root:cause.root,blocked:cause.blocked};
  parts.push(`<section class="sp-tl-section" aria-label="节点时间线">
    <div class="sp-tl-section-head"><h3 class="sp-tl-h3">节点时间线</h3><span class="sp-hint">${items.length} 个节点 · 按执行顺序</span></div>
    <div class="sp-tl-nodes">${items.length?items.map(item=>spTimelineNodeHTML(item,ctx)).join(''):spRenderState('empty',{title:'流程没有节点',message:'冻结快照中的工作流未配置节点。'})}</div>
  </section>`);
  return parts.join('');
}

function spFindPlan(id){
  if(!id)return null;
  return spState.items.find(p=>p.id===id)
    ||(spState.editing&&spState.editing.id===id?spState.editing:null)
    ||(spState.manualPlan&&spState.manualPlan.id===id?spState.manualPlan:null)
    ||(spState.historyPlan&&spState.historyPlan.id===id?spState.historyPlan:null);
}
function spReplacePlan(updated){
  if(!updated||!updated.id)return;
  const index=spState.items.findIndex(p=>p.id===updated.id);
  if(index>=0)spState.items.splice(index,1,updated);
  if(spState.historyPlan&&spState.historyPlan.id===updated.id)spState.historyPlan=updated;
  if(spState.manualPlan&&spState.manualPlan.id===updated.id)spState.manualPlan=updated;
  if(spState.editing&&spState.editing.id===updated.id&&!spState.formConflictActive)spState.editing=updated;
}
function spPruneLatest(){
  const ids=new Set(spState.items.map(p=>p.id));
  for(const key of Object.keys(spState.latest))if(!ids.has(key))delete spState.latest[key];
  for(const key of Object.keys(spState.latestPending))if(!ids.has(key))delete spState.latestPending[key];
  for(const key of Object.keys(spState.latestError))if(!ids.has(key))delete spState.latestError[key];
}
function spSetPlanBusy(planId,action,on){
  if(!planId||!action)return;
  const key=planId+':'+action;
  if(on)spState.busy[key]=true;
  else delete spState.busy[key];
}
function spSetPlanNotice(message,tone='success'){
  const el=spEl('schedulePlanNotice');
  if(!el)return;
  if(!message){el.hidden=true;el.innerHTML='';el.className='sp-notice';return;}
  el.hidden=false;
  el.className=`sp-notice is-${tone||'success'}`;
  el.setAttribute('role',tone==='error'?'alert':'status');
  el.innerHTML=`<span class="sp-notice-text">${escapeHTML(message)}</span>`;
}
function spSetHistoryNotice(message,tone='info'){
  spState.historyNotice=message?{message:escapeHTML(message),tone}:null;
  spRenderHistoryNotice();
}
function spRenderHistoryNotice(){
  const el=spEl('spHistoryNotice');
  if(!el)return;
  const notice=spState.historyNotice;
  if(!notice){el.hidden=true;el.innerHTML='';el.className='sp-notice';return;}
  el.hidden=false;
  el.className=`sp-notice is-${notice.tone||'info'}`;
  el.innerHTML=`<span class="sp-notice-text">${notice.message}</span>`;
}

function renderSchedulePlans(){
  const listEl=spEl('schedulePlanList');
  const stateEl=spEl('schedulePlanState');
  const summaryEl=spEl('schedulePlanSummary');
  const moreWrap=spEl('schedulePlanLoadMoreWrap');
  const moreBtn=spEl('schedulePlanLoadMore');
  if(!listEl||!stateEl)return;
  const finish=(stateHtml,listHtml)=>{
    stateEl.hidden=!stateHtml;stateEl.innerHTML=stateHtml||'';
    listEl.innerHTML=listHtml||'';
    if(summaryEl)summaryEl.innerHTML='';
    if(moreWrap)moreWrap.hidden=true;
  };
  if(spState.forbidden){
    finish(spRenderState('forbidden',{title:'没有权限查看计划',message:spState.error||'当前账号无权查看该项目的计划。',actionHtml:'<button type="button" class="button ghost small" data-sp-action="retry-plans">重新加载</button>'}),'');
    return;
  }
  if(spState.error&&!spState.items.length){
    finish(spRenderState('error',{title:'计划加载失败',message:spState.error,actionHtml:'<button type="button" class="button ghost small" data-sp-action="retry-plans">重新加载</button>'}),'');
    return;
  }
  if(spState.loading&&!spState.items.length){
    finish(spRenderState('loading',{title:'正在加载计划…',message:'正在获取计划、触发配置与最近运行。'}),'');
    return;
  }
  if(!spState.items.length){
    const filtered=!!(spState.filters.search||spState.filters.status||spState.filters.includeArchived);
    finish(spRenderState('empty',{
      title:filtered?'没有匹配的计划':'还没有计划',
      message:filtered?'调整搜索关键词或筛选条件，或新建一个计划。':'创建第一个计划，按 Cron 或固定间隔自动运行已发布的 LOOP。',
      actionHtml:filtered
        ?'<button type="button" class="button ghost small" data-sp-action="clear-filters">清除筛选</button>'
        :'<button type="button" class="button primary small" data-sp-action="new-plan">新建计划</button>',
    }),'');
    return;
  }
  stateEl.hidden=true;stateEl.innerHTML='';
  const total=spState.total||spState.items.length;
  const enabledCount=spState.items.filter(p=>p.enabled&&!p.archivedAt).length;
  if(summaryEl){
    summaryEl.innerHTML=`<span class="sp-summary-item">共 <b>${total}</b> 个计划</span><span class="sp-summary-item">当前列表已启用 <b>${enabledCount}</b> 个</span><span class="sp-summary-item">时区 <b>${SP_TIMEZONE}</b></span>${spState.loading?'<span class="sp-summary-item sp-summary-loading">正在刷新…</span>':''}`;
  }
  listEl.innerHTML=spRenderPlanList(spState.items,{latest:spState.latest,latestPending:spState.latestPending,latestError:spState.latestError,busy:spState.busy});
  if(moreWrap){
    moreWrap.hidden=!spState.hasMore;
  }
  if(moreBtn){
    moreBtn.disabled=!!spState.loadingMore;
    moreBtn.textContent=spState.loadingMore?'加载中…':'加载更多';
  }
}

async function loadSchedulePlanLatestRuns(items,seq){
  const plans=Array.isArray(items)?items:[];
  if(!plans.length)return;
  for(const plan of plans){
    if(!plan||!plan.id)continue;
    spState.latestPending[plan.id]=true;
    spState.latestError[plan.id]=false;
  }
  renderSchedulePlans();
  plans.forEach(plan=>{
    if(!plan||!plan.id)return;
    const id=plan.id;
    api(`/api/schedule-plans/${encodeURIComponent(id)}/runs?limit=1`,{silent:true}).then(page=>{
      if(seq!==spState.seq)return;
      if(!spState.items.some(p=>p.id===id))return;
      const runs=Array.isArray(page)?page:(page?.items||[]);
      spState.latest[id]=runs[0]||null;
      spState.latestPending[id]=false;
      spState.latestError[id]=false;
      renderSchedulePlans();
    }).catch(()=>{
      if(seq!==spState.seq)return;
      if(!spState.items.some(p=>p.id===id))return;
      spState.latestPending[id]=false;
      spState.latestError[id]=true;
      renderSchedulePlans();
    });
  });
}
async function spRefreshLatestForPlan(planId){
  if(!planId)return;
  try{
    const page=await api(`/api/schedule-plans/${encodeURIComponent(planId)}/runs?limit=1`,{silent:true});
    if(!spState.items.some(p=>p.id===planId))return;
    const runs=Array.isArray(page)?page:(page?.items||[]);
    spState.latest[planId]=runs[0]||null;
    spState.latestPending[planId]=false;
    spState.latestError[planId]=false;
    renderSchedulePlans();
  }catch(_){}
}

async function refreshSchedulePlans(opts={}){
  const keep=!!opts.keep&&spState.items.length>0;
  const seq=++spState.seq;
  spState.loading=true;
  spState.error='';
  spState.forbidden=false;
  if(!keep){
    spState.items=[];
    spState.total=0;
    spState.hasMore=false;
    spState.loaded=false;
  }
  renderSchedulePlans();
  const filters={...spState.filters,projectId:String(state?.projectFilter||'')};
  try{
    const res=await api(`/api/schedule-plans?${spBuildPlanQuery(filters,0)}`,{silent:true});
    if(seq!==spState.seq)return;
    const items=Array.isArray(res)?res:(Array.isArray(res?.items)?res.items:[]);
    spState.items=items;
    spState.total=Number(res&&res.total!=null?res.total:items.length)||items.length;
    spState.hasMore=!!(res&&res.hasMore);
    spState.loaded=true;
    spState.loading=false;
    spState.error='';
    spState.forbidden=false;
    spPruneLatest();
    renderSchedulePlans();
    loadSchedulePlanLatestRuns(items,seq);
  }catch(err){
    if(seq!==spState.seq)return;
    spState.loading=false;
    spState.loaded=false;
    if(spIsForbidden(err)){
      spState.forbidden=true;
      spState.error=spApiError(err)||'没有权限查看计划';
      spState.items=[];
    }else{
      spState.error=spApiError(err)||'请求失败';
      if(!keep)spState.items=[];
    }
    renderSchedulePlans();
  }
}
async function loadMoreSchedulePlans(){
  if(spState.loadingMore||!spState.hasMore)return;
  const seq=spState.seq;
  spState.loadingMore=true;
  renderSchedulePlans();
  const filters={...spState.filters,projectId:String(state?.projectFilter||'')};
  const offset=spState.items.length;
  try{
    const res=await api(`/api/schedule-plans?${spBuildPlanQuery(filters,offset)}`,{silent:true});
    if(seq!==spState.seq)return;
    const items=Array.isArray(res)?res:(Array.isArray(res?.items)?res.items:[]);
    const known=new Set(spState.items.map(p=>p.id));
    const fresh=items.filter(p=>p&&p.id&&!known.has(p.id));
    spState.items=spState.items.concat(fresh);
    spState.total=Number(res&&res.total!=null?res.total:spState.items.length)||spState.items.length;
    spState.hasMore=!!(res&&res.hasMore);
    spState.loadingMore=false;
    renderSchedulePlans();
    loadSchedulePlanLatestRuns(fresh,seq);
  }catch(err){
    if(seq!==spState.seq)return;
    spState.loadingMore=false;
    spSetPlanNotice(`加载更多失败：${spApiError(err)||'请求失败'}`,'error');
    renderSchedulePlans();
  }
}

function spClearFilters(){
  spState.filters={projectId:String(state?.projectFilter||''),search:'',status:'',includeArchived:false};
  const search=spEl('schedulePlanSearch');if(search)search.value='';
  const status=spEl('schedulePlanStatusFilter');if(status)status.value='';
  const archived=spEl('schedulePlanIncludeArchived');if(archived)archived.checked=false;
  void refreshSchedulePlans();
}
function spHandlePlanActionError(err,actionLabel){
  if(spIsRevisionConflict(err)){
    spSetPlanNotice(`${actionLabel}冲突：计划已被其他人修改，正在重新加载最新版本，请确认后重试。`,'warn');
    spToast('计划版本已变化，已重新加载','warn');
    void refreshSchedulePlans({keep:true});
    return;
  }
  if(spIsPlanArchived(err)){
    spSetPlanNotice(`计划已归档，无法${actionLabel}。`,'warn');
    void refreshSchedulePlans({keep:true});
    return;
  }
  if(spIsPlanEnabled(err)){
    spSetPlanNotice('请先禁用计划再删除。','warn');
    spToast('请先禁用计划再删除','warn');
    return;
  }
  if(spIsForbidden(err)){
    spSetPlanNotice(`无权限${actionLabel}：${spApiError(err)||'当前账号没有权限'}`,'error');
    spToast('没有权限执行该操作','err');
    return;
  }
  spSetPlanNotice(`${actionLabel}失败：${spApiError(err)||'请求失败'}`,'error');
  spToast(`${actionLabel}失败`,'err');
}

async function spTogglePlan(plan){
  if(!plan||plan.archivedAt)return;
  if(spState.busy[plan.id+':toggle'])return;
  const nextEnabled=!plan.enabled;
  spSetPlanBusy(plan.id,'toggle',true);
  renderSchedulePlans();
  try{
    const saved=await api(`/api/schedule-plans/${encodeURIComponent(plan.id)}/enabled`,{
      method:'PATCH',
      body:JSON.stringify({enabled:nextEnabled,revision:Number(plan.revision)||0}),
    });
    spSetPlanBusy(plan.id,'toggle',false);
    spReplacePlan(saved||{...plan,enabled:nextEnabled});
    spState.loaded=true;
    renderSchedulePlans();
    const message=saved&&saved.enabled?'计划已启用':'计划已禁用';
    spSetPlanNotice(`${message}：${(saved&&saved.name)||plan.name}`,'success');
    spToast(message,'ok');
    void spRefreshLatestForPlan(plan.id);
  }catch(err){
    spSetPlanBusy(plan.id,'toggle',false);
    renderSchedulePlans();
    spHandlePlanActionError(err,nextEnabled?'启用计划':'禁用计划');
  }
}
async function spArchivePlan(plan){
  if(!plan||plan.archivedAt)return;
  if(typeof afConfirm==='function'){
    const ok=await afConfirm({
      title:'归档计划',
      message:`归档后计划“${plan.name||plan.id}”会立即禁用并停止自动触发，历史运行记录仍保留。`,
      confirmText:'归档计划',
      danger:true,
      isDanger:true,
    });
    if(!ok)return;
  }
  if(spState.busy[plan.id+':archive'])return;
  spSetPlanBusy(plan.id,'archive',true);
  renderSchedulePlans();
  try{
    const saved=await api(`/api/schedule-plans/${encodeURIComponent(plan.id)}/archive`,{
      method:'POST',
      body:JSON.stringify({revision:Number(plan.revision)||0}),
    });
    spSetPlanBusy(plan.id,'archive',false);
    spReplacePlan(saved||{...plan,enabled:false,archivedAt:new Date().toISOString()});
    renderSchedulePlans();
    spSetPlanNotice(`计划已归档：${(saved&&saved.name)||plan.name}`,'success');
    spToast('计划已归档','ok');
    void refreshSchedulePlans({keep:true});
  }catch(err){
    spSetPlanBusy(plan.id,'archive',false);
    renderSchedulePlans();
    spHandlePlanActionError(err,'归档计划');
  }
}
async function spDeletePlan(plan){
  if(!plan)return;
  if(plan.enabled&&!plan.archivedAt){
    spSetPlanNotice('请先禁用计划再删除。','warn');
    spToast('请先禁用计划再删除','warn');
    return;
  }
  if(typeof afConfirm==='function'){
    const ok=await afConfirm({
      title:'删除计划',
      message:`确认删除计划“${plan.name||plan.id}”？此操作不可恢复。`,
      confirmText:'确认删除',
      danger:true,
      isDanger:true,
    });
    if(!ok)return;
  }
  if(spState.busy[plan.id+':delete'])return;
  spSetPlanBusy(plan.id,'delete',true);
  renderSchedulePlans();
  try{
    await api(`/api/schedule-plans/${encodeURIComponent(plan.id)}`,{
      method:'DELETE',
      body:JSON.stringify({revision:Number(plan.revision)||0}),
    });
    spSetPlanBusy(plan.id,'delete',false);
    spState.items=spState.items.filter(p=>p.id!==plan.id);
    spState.total=Math.max(0,(Number(spState.total)||spState.items.length+1)-1);
    delete spState.latest[plan.id];
    delete spState.latestPending[plan.id];
    delete spState.latestError[plan.id];
    if(spState.historyPlan&&spState.historyPlan.id===plan.id)spForceCloseSchedulePlanHistory();
    if(spState.manualPlan&&spState.manualPlan.id===plan.id)spForceCloseSchedulePlanManual();
    if(spState.editing&&spState.editing.id===plan.id)spForceCloseSchedulePlanForm();
    renderSchedulePlans();
    spSetPlanNotice(`计划已删除：${plan.name||plan.id}`,'success');
    spToast('计划已删除','ok');
    void refreshSchedulePlans({keep:true});
  }catch(err){
    spSetPlanBusy(plan.id,'delete',false);
    renderSchedulePlans();
    if(spIsPlanEnabled(err)){
      spSetPlanNotice('请先禁用计划再删除。','warn');
      spToast('请先禁用计划再删除','warn');
      void refreshSchedulePlans({keep:true});
      return;
    }
    spHandlePlanActionError(err,'删除计划');
  }
}

function spWorkflowOptionLabel(w){
  const bits=[String(w.name||w.id||'未命名 LOOP')];
  if(w.generic)bits.push('通用');
  else if(w.shared)bits.push('共享');
  if(Number(w.version))bits.push(`v${Number(w.version)}`);
  return bits.join(' · ');
}
function spAvailableWorkflows(workflows,projectId,currentPlan){
  const list=(Array.isArray(workflows)?workflows:[]).filter(w=>{
    if(!w||!w.id)return false;
    if(w.status!=='published')return false;
    return !!(w.generic||w.shared||String(w.projectId||'')===String(projectId||''));
  });
  const currentId=currentPlan&&currentPlan.workflowId?String(currentPlan.workflowId):'';
  if(currentId&&!list.some(w=>w.id===currentId)){
    const snap=currentPlan.workflowSnapshot&&currentPlan.workflowSnapshot.id
      ? currentPlan.workflowSnapshot
      : {id:currentId,name:currentId,status:'snapshot',nodes:[]};
    list.push({...snap,id:currentId,_currentSnapshot:true});
  }
  return list;
}
function spPopulateProjectOptions(selectedId){
  const select=spEl('spPlanProject');
  if(!select)return;
  const projects=Array.isArray(state?.data?.projects)?state.data.projects:[];
  let list=projects.map(p=>({id:p.id,name:p.name||p.id}));
  let selected=String(selectedId||'');
  if(!selected)selected=String(state?.projectFilter||'');
  if(selected&&!list.some(p=>p.id===selected))list.push({id:selected,name:selected});
  if(!selected&&list.length)selected=list[0].id;
  select.innerHTML=list.length
    ?list.map(p=>`<option value="${escapeHTML(p.id)}">${escapeHTML(p.name)}</option>`).join('')
    :'<option value="">请选择项目</option>';
  if(selected)select.value=selected;
}
function spPopulateWorkflowOptions(projectId,selectedId,editingPlan){
  const select=spEl('spPlanWorkflow');
  if(!select)return;
  const available=spAvailableWorkflows(spState.workflows||[],projectId,editingPlan);
  select.innerHTML='<option value="">请选择已发布的 LOOP</option>'+available.map(w=>{
    const label=w._currentSnapshot?`${w.name||w.id}（当前快照，非已发布）`:spWorkflowOptionLabel(w);
    return `<option value="${escapeHTML(w.id)}">${escapeHTML(label)}</option>`;
  }).join('');
  select.value=String(selectedId||'');
  if(select.value!==String(selectedId||''))select.value='';
}
function spUpdateWorkflowPreview(){
  const el=spEl('spWorkflowPreview');
  if(!el)return;
  const wfId=spEl('spPlanWorkflow')?.value||'';
  const wfs=spState.workflows||[];
  let selected=wfs.find(w=>w.id===wfId)||null;
  if(!selected&&spState.editing){
    const snap=spState.editing.workflowSnapshot;
    if(snap&&snap.id===wfId)selected=snap;
  }
  el.innerHTML=spRenderSnapshotPreviewHTML(spState.editing,selected);
}
function spSyncParamRowSecret(row){
  if(!row)return;
  const secret=!!spQuery('[data-sp-param-field="secret"]',row)?.checked;
  const defWrap=spQuery('.sp-param-default-wrap',row);
  const secretWrap=spQuery('.sp-param-secret-wrap',row);
  if(defWrap)defWrap.hidden=secret;
  if(secretWrap)secretWrap.hidden=!secret;
  const typeSel=spQuery('[data-sp-param-field="type"]',row);
  if(typeSel){
    if(secret){typeSel.value='string';typeSel.disabled=true;}
    else typeSel.disabled=false;
  }
  const defInput=spQuery('[data-sp-param-field="default"]',row);
  if(secret&&defInput)defInput.value='';
}
function spParameterRowHTML(param,index){
  const p=param||{};
  const rawRef=String(p.secretRef||'');
  const secret=!!p.secret||!!rawRef.trim();
  const type=String(p.type||'string');
  const typeOptions=[['string','文本'],['integer','整数'],['number','数字'],['boolean','布尔']]
    .map(([value,label])=>`<option value="${value}"${type===value?' selected':''}>${label}</option>`).join('');
  return `<div class="sp-param-row" data-sp-param-row data-index="${Number(index)||0}">
    <div class="sp-param-grid">
      <label class="sp-field"><span class="sp-label">参数名</span><input class="input" data-sp-param-field="name" value="${escapeHTML(p.name||'')}" placeholder="如 target_env" autocomplete="off" spellcheck="false"></label>
      <label class="sp-field"><span class="sp-label">显示名称</span><input class="input" data-sp-param-field="label" value="${escapeHTML(p.label||'')}" placeholder="可选" autocomplete="off"></label>
      <label class="sp-field"><span class="sp-label">类型</span><select class="select" data-sp-param-field="type"${secret?' disabled':''}>${typeOptions}</select></label>
      <div class="sp-param-checks"><label class="sp-check"><input type="checkbox" data-sp-param-field="required"${p.required?' checked':''}><span>必填</span></label><label class="sp-check"><input type="checkbox" data-sp-param-field="secret"${secret?' checked':''}><span>机密引用</span></label><button type="button" class="button ghost small sp-danger" data-sp-action="remove-param">移除</button></div>
    </div>
    <div class="sp-param-default-wrap"${secret?' hidden':''}><label class="sp-field"><span class="sp-label">默认值</span><input class="input" data-sp-param-field="default" value="${escapeHTML(secret?'':(p.default||''))}" placeholder="可选；布尔值填 true / false" autocomplete="off"></label></div>
    <div class="sp-param-secret-wrap"${secret?'':' hidden'}><label class="sp-field"><span class="sp-label">秘密引用</span><input class="input" data-sp-param-field="secretRef" value="${escapeHTML(rawRef)}" placeholder="\${secret:NAME} 或 NAME" autocomplete="off" spellcheck="false"></label><small class="sp-hint">仅保存秘密引用，绝不保存或显示明文。机密参数不可填写默认值。</small></div>
  </div>`;
}
function spUpdateParamsEmpty(){
  const list=spEl('spParamsList');
  const empty=spEl('spParamsEmpty');
  if(!empty)return;
  empty.hidden=!!(list&&list.children.length>0);
}
function spAddParameterRow(param){
  const list=spEl('spParamsList');
  if(!list)return;
  const index=list.querySelectorAll('[data-sp-param-row]').length;
  list.insertAdjacentHTML('beforeend',spParameterRowHTML(param||{},index));
  spUpdateParamsEmpty();
  const rows=list.querySelectorAll('[data-sp-param-row]');
  const row=rows[rows.length-1];
  row?.querySelector('[data-sp-param-field="name"]')?.focus();
}
function spReadPlanParameters(){
  return spQueryAll('#spParamsList [data-sp-param-row]').map(row=>{
    const val=field=>spQuery(`[data-sp-param-field="${field}"]`,row)?.value||'';
    const checked=field=>!!spQuery(`[data-sp-param-field="${field}"]`,row)?.checked;
    return {
      name:val('name').trim(),
      label:val('label').trim(),
      type:val('type')||'string',
      required:checked('required'),
      secret:checked('secret'),
      default:val('default'),
      secretRef:val('secretRef').trim(),
    };
  });
}
function spReadPlanFields(){
  const checkedTrigger=spQuery('input[name="spTrigger"]:checked');
  const triggerType=checkedTrigger&&checkedTrigger.value==='interval'?'interval':'cron';
  return {
    projectId:String(spEl('spPlanProject')?.value||'').trim(),
    name:String(spEl('spPlanName')?.value||''),
    description:String(spEl('spPlanDescription')?.value||''),
    workflowId:String(spEl('spPlanWorkflow')?.value||'').trim(),
    triggerType,
    cron:String(spEl('spCron')?.value||''),
    intervalSec:String(spEl('spIntervalSec')?.value||''),
    parameters:spReadPlanParameters(),
    concurrencyPolicy:String(spEl('spConcurrencyPolicy')?.value||'skip'),
    maxConcurrent:String(spEl('spMaxConcurrent')?.value??''),
    timeoutMinutes:String(spEl('spTimeoutMinutes')?.value??''),
    enabled:!!spEl('spPlanEnabled')?.checked,
    refreshWorkflowSnapshot:!!spEl('spPlanRefreshSnapshot')?.checked,
  };
}
function spSyncTriggerFields(){
  const interval=spQuery('input[name="spTrigger"]:checked')?.value==='interval';
  const cronField=spEl('spCronField');
  const intervalField=spEl('spIntervalField');
  if(cronField)cronField.hidden=interval;
  if(intervalField)intervalField.hidden=!interval;
}
function spShowFormBusy(busy){
  const btn=spEl('spSavePlan');
  if(btn){
    btn.disabled=!!busy;
    btn.textContent=busy?'保存中…':(spState.editing?'保存修改':'创建计划');
  }
}
function spClearFormNotice(){
  const notice=spEl('schedulePlanFormNotice');
  if(!notice)return;
  notice.hidden=true;notice.innerHTML='';notice.className='sp-form-notice';
}
function spShowFormErrors(errors){
  const list=Array.isArray(errors)?errors:(errors?[String(errors)]:[]);
  if(!list.length){spClearFormNotice();return;}
  spState.formConflictActive=false;
  const notice=spEl('schedulePlanFormNotice');
  if(!notice)return;
  notice.hidden=false;
  notice.className='sp-form-notice is-error';
  notice.innerHTML=`<b>无法保存计划</b>${spRenderErrorList(list)}`;
}
function spShowFormConflictNotice(){
  spState.formConflictActive=true;
  const notice=spEl('schedulePlanFormNotice');
  if(!notice)return;
  notice.hidden=false;
  notice.className='sp-form-notice is-warn';
  notice.innerHTML='<b>保存冲突</b><p>计划已被其他人修改，本次修改尚未保存。请加载最新版本，重新应用修改后再保存。</p><div class="sp-form-notice-actions"><button type="button" class="button ghost small" data-sp-action="reload-conflict">加载最新版本</button></div>';
}
function spFillPlanForm(plan){
  const editing=!!plan;
  spState.editing=plan||null;
  spPopulateProjectOptions(editing?plan.projectId:'');
  const projectSelect=spEl('spPlanProject');
  if(projectSelect)projectSelect.disabled=editing;
  const projectId=String(spEl('spPlanProject')?.value||'');
  spPopulateWorkflowOptions(projectId,editing?plan.workflowId:'',editing?plan:null);
  const nameEl=spEl('spPlanName');if(nameEl)nameEl.value=editing?(plan.name||''):'';
  const descEl=spEl('spPlanDescription');if(descEl)descEl.value=editing?(plan.description||''):'';
  const interval=editing&&Number(plan.intervalSec)>0&&!String(plan.cron||'').trim();
  const cronRadio=spEl('spTriggerCron');if(cronRadio)cronRadio.checked=!interval;
  const intervalRadio=spEl('spTriggerInterval');if(intervalRadio)intervalRadio.checked=interval;
  spSyncTriggerFields();
  const cronEl=spEl('spCron');if(cronEl)cronEl.value=editing?(plan.cron||''):'';
  const intervalEl=spEl('spIntervalSec');if(intervalEl)intervalEl.value=editing&&plan.intervalSec?String(plan.intervalSec):'';
  const params=editing&&Array.isArray(plan.parameters)?plan.parameters:[];
  const paramsList=spEl('spParamsList');
  if(paramsList)paramsList.innerHTML=params.map((p,i)=>spParameterRowHTML(p,i)).join('');
  spUpdateParamsEmpty();
  const concurrency=spEl('spConcurrencyPolicy');if(concurrency)concurrency.value=(editing&&plan.concurrencyPolicy)||'skip';
  const maxConcurrent=spEl('spMaxConcurrent');if(maxConcurrent)maxConcurrent.value=String(editing&&plan.maxConcurrent?plan.maxConcurrent:SP_DEFAULT_MAX_CONCURRENT);
  const timeout=spEl('spTimeoutMinutes');if(timeout)timeout.value=String(editing&&plan.timeoutMinutes?plan.timeoutMinutes:SP_DEFAULT_TIMEOUT_MINUTES);
  const enabled=spEl('spPlanEnabled');if(enabled)enabled.checked=editing?!!plan.enabled:true;
  const enabledWrap=spEl('spEnabledWrap');if(enabledWrap)enabledWrap.hidden=editing;
  const refreshWrap=spEl('spRefreshSnapshotWrap');if(refreshWrap)refreshWrap.hidden=!editing;
  const refresh=spEl('spPlanRefreshSnapshot');if(refresh)refresh.checked=false;
  spUpdateWorkflowPreview();
  spState.previewSeq++;
  spCancelPreviewTimer();
  const previewEl=spEl('spTriggerPreview');
  if(previewEl){
    if(editing&&(String(plan.cron||'').trim()||Number(plan.intervalSec)>0)){
      previewEl.innerHTML='<span class="sp-hint">正在计算下次触发时间…</span>';
      scheduleTriggerPreview(0);
    }else{
      previewEl.innerHTML='<span class="sp-hint">填写 Cron 或间隔后预览接下来的触发时间。</span>';
    }
  }
  spClearFormNotice();
  spState.formDirty=false;
}
async function spEnsureWorkflows(force=false){
  if(!force&&Array.isArray(spState.workflows)&&spState.workflows.length)return spState.workflows;
  let list=null;
  try{
    const res=await api('/api/workflows',{silent:true});
    if(Array.isArray(res))list=res;
    else if(Array.isArray(res?.workflows))list=res.workflows;
    else if(Array.isArray(res?.items))list=res.items;
  }catch(_){}
  if((!list||!list.length)&&Array.isArray(state?.data?.workflows)&&state.data.workflows.length)list=state.data.workflows;
  if(Array.isArray(list))spState.workflows=list;
  return spState.workflows||[];
}
async function openSchedulePlanForm(plan){
  if(plan&&plan.archivedAt){
    spSetPlanNotice('已归档的计划不能编辑。','warn');
    spToast('已归档的计划不能编辑','warn');
    return;
  }
  spState.formSeq=(spState.formSeq||0)+1;
  spState.formSaving=false;
  spState.formConflictActive=false;
  spState.conflictPlan=null;
  spClearFormNotice();
  spShowFormBusy(false);
  const dialog=spEl('schedulePlanDialog');
  const title=spEl('schedulePlanDialogTitle');
  if(title)title.textContent=plan?'编辑计划':'新建计划';
  if(dialog){dialog.hidden=false;dialog.setAttribute('aria-hidden','false');}
  spSyncModalBody();
  try{await spEnsureWorkflows(true);}catch(_){}
  if(!dialog||dialog.hidden)return;
  spFillPlanForm(plan||null);
  const wfs=spState.workflows||[];
  const available=spAvailableWorkflows(wfs,String(spEl('spPlanProject')?.value||''),plan||null);
  if(!available.length)spShowFormErrors(['没有可选的已发布 LOOP，请先在流程模板中发布一个 LOOP。']);
  setTimeout(()=>{spEl('spPlanName')?.focus()},0);
}
function spForceCloseSchedulePlanForm(){
  spState.formSeq=(spState.formSeq||0)+1;
  spCancelPreviewTimer();
  spState.formSaving=false;
  spState.formDirty=false;
  spState.formConflictActive=false;
  spState.conflictPlan=null;
  spState.editing=null;
  const dialog=spEl('schedulePlanDialog');
  if(dialog){dialog.hidden=true;dialog.setAttribute('aria-hidden','true');}
  spSyncModalBody();
}
async function spRequestCloseSchedulePlanForm(){
  if(spState.formSaving)return;
  if(spState.formDirty||spState.formConflictActive){
    if(typeof afConfirm==='function'){
      const ok=await afConfirm({
        title:'放弃未保存的修改？',
        message:'关闭后当前计划表单中的修改会丢失。',
        confirmText:'放弃修改',
        danger:true,
        isDanger:true,
      });
      if(!ok)return;
    }
  }
  spForceCloseSchedulePlanForm();
}
function spCancelPreviewTimer(){
  if(spState.previewTimer){clearTimeout(spState.previewTimer);spState.previewTimer=null;}
}
function scheduleTriggerPreview(delay=250){
  spCancelPreviewTimer();
  if(delay<=0){void refreshTriggerPreview();return;}
  spState.previewTimer=setTimeout(()=>{spState.previewTimer=null;void refreshTriggerPreview()},delay);
}
async function refreshTriggerPreview(){
  const previewEl=spEl('spTriggerPreview');
  if(!previewEl)return;
  const triggerType=spQuery('input[name="spTrigger"]:checked')?.value==='interval'?'interval':'cron';
  const cron=String(spEl('spCron')?.value||'').trim();
  const intervalSec=Math.floor(Number(spEl('spIntervalSec')?.value)||0);
  const seq=++spState.previewSeq;
  let validationError='';
  if(triggerType==='cron'){
    if(!cron){previewEl.innerHTML='<span class="sp-hint">填写 Cron 表达式后预览接下来的触发时间。</span>';return;}
    validationError=spValidateCronExpr(cron);
  }else{
    if(intervalSec<=0){previewEl.innerHTML='<span class="sp-hint">填写间隔秒数后预览接下来的触发时间。</span>';return;}
    if(intervalSec<SP_MIN_INTERVAL_SEC)validationError=`触发间隔至少 ${SP_MIN_INTERVAL_SEC} 秒`;
    else if(intervalSec>SP_MAX_INTERVAL_SEC)validationError=`触发间隔不能超过 ${SP_MAX_INTERVAL_SEC} 秒`;
  }
  if(validationError){
    previewEl.innerHTML=`<span class="sp-preview-error">${escapeHTML(validationError)}</span>`;
    return;
  }
  previewEl.innerHTML='<span class="sp-hint">正在计算下次触发时间…</span>';
  try{
    const res=await api('/api/schedule-plans/preview',{
      method:'POST',
      silent:true,
      body:JSON.stringify(triggerType==='cron'?{cron,intervalSec:0,count:3}:{cron:'',intervalSec,count:3}),
    });
    if(seq!==spState.previewSeq)return;
    const next=Array.isArray(res?.next)?res.next:[];
    previewEl.innerHTML=spTriggerPreviewHTML(next,res?.timezone);
  }catch(err){
    if(seq!==spState.previewSeq)return;
    previewEl.innerHTML=`<span class="sp-preview-error">${escapeHTML(spApiError(err)||'无法计算触发时间')}</span>`;
  }
}
function spTriggerPreviewHTML(next,timezone){
  if(!Array.isArray(next)||!next.length)return '<span class="sp-preview-error">未来一年内没有可触发时间</span>';
  return `<div class="sp-preview-head"><b>接下来 ${next.length} 次触发</b><span>${escapeHTML(timezone||SP_TIMEZONE)}</span></div><ol class="sp-preview-times">${next.map(item=>`<li><time datetime="${escapeHTML(String(item))}">${escapeHTML(spFormatTime(item))}</time></li>`).join('')}</ol>`;
}
async function spCheckTriggerBeforeSave(payload){
  if(payload.cron){
    const cronError=spValidateCronExpr(payload.cron);
    if(cronError)return {ok:false,message:cronError};
  }else if(Number(payload.intervalSec)<SP_MIN_INTERVAL_SEC||Number(payload.intervalSec)>SP_MAX_INTERVAL_SEC){
    return {ok:false,message:`触发间隔需在 ${SP_MIN_INTERVAL_SEC}–${SP_MAX_INTERVAL_SEC} 秒之间`};
  }
  try{
    const res=await api('/api/schedule-plans/preview',{
      method:'POST',
      silent:true,
      body:JSON.stringify({cron:payload.cron||'',intervalSec:Number(payload.intervalSec)||0,count:1}),
    });
    if(!Array.isArray(res?.next)||!res.next.length)return {ok:false,message:'所选触发规则在未来一年内没有可触发时间'};
    return {ok:true};
  }catch(err){
    const code=String(err?.code||'');
    if(code==='invalid_trigger'||code==='invalid_query'||code==='invalid_json')return {ok:false,message:spApiError(err)||'触发规则无效'};
    return {ok:true};
  }
}
async function spSubmitSchedulePlanForm(e){
  if(e&&typeof e.preventDefault==='function')e.preventDefault();
  if(spState.formSaving)return;
  const seq=spState.formSeq;
  const existing=spState.editing||null;
  const fields=spReadPlanFields();
  const errors=spValidatePlanFields(fields,existing);
  if(errors.length){spShowFormErrors(errors);return;}
  const payload=spBuildPlanPayload(fields,existing);
  spState.formSaving=true;
  spShowFormBusy(true);
  spState.formConflictActive=false;
  spClearFormNotice();
  try{
    const check=await spCheckTriggerBeforeSave(payload);
    if(seq!==spState.formSeq)return;
    if(!check||!check.ok){
      spState.formSaving=false;
      spShowFormBusy(false);
      spShowFormErrors([check&&check.message?check.message:'触发规则无效']);
      return;
    }
    let saved;
    if(existing){
      saved=await api(`/api/schedule-plans/${encodeURIComponent(existing.id)}`,{method:'PUT',body:JSON.stringify(payload)});
    }else{
      saved=await api('/api/schedule-plans',{method:'POST',body:JSON.stringify(payload)});
    }
    spState.formSaving=false;
    spShowFormBusy(false);
    if(seq!==spState.formSeq){void refreshSchedulePlans({keep:true});return;}
    const finalPlan=saved&&saved.id?saved:{...payload,id:existing?.id||''};
    spForceCloseSchedulePlanForm();
    if(finalPlan.id)spReplacePlan(finalPlan);
    renderSchedulePlans();
    const action=existing?'计划已保存':'计划已创建';
    spSetPlanNotice(`${action}：${finalPlan.name||payload.name}`,'success');
    spToast(action,'ok');
    void refreshSchedulePlans({keep:true});
  }catch(err){
    if(seq!==spState.formSeq)return;
    spState.formSaving=false;
    spShowFormBusy(false);
    if(spIsRevisionConflict(err)){
      spShowFormConflictNotice();
      if(existing&&existing.id){
        api(`/api/schedule-plans/${encodeURIComponent(existing.id)}`,{silent:true}).then(latest=>{
          if(!latest||!latest.id)return;
          spState.conflictPlan=latest;
          spReplacePlan(latest);
          renderSchedulePlans();
        }).catch(()=>{});
      }
      return;
    }
    if(spIsForbidden(err)){
      spShowFormErrors([`无权限保存计划：${spApiError(err)||'当前账号没有权限'}`]);
      return;
    }
    if(spIsPlanArchived(err)){
      spShowFormErrors(['计划已归档，无法保存。']);
      void refreshSchedulePlans({keep:true});
      return;
    }
    spShowFormErrors([`保存失败：${spApiError(err)||'请求失败'}`]);
  }
}
async function spReloadConflictPlan(){
  const current=spState.editing;
  if(!current||!current.id||spState.formSaving)return;
  const seq=spState.formSeq;
  spState.formSaving=true;
  spShowFormBusy(true);
  try{
    let latest=spState.conflictPlan;
    if(!latest||!latest.id||latest.id!==current.id){
      latest=await api(`/api/schedule-plans/${encodeURIComponent(current.id)}`,{silent:true});
    }
    if(seq!==spState.formSeq)return;
    if(!latest||!latest.id){spShowFormErrors(['无法读取最新计划版本，请稍后重试。']);return;}
    spState.formSaving=false;
    spShowFormBusy(false);
    spState.conflictPlan=null;
    spState.formConflictActive=false;
    spReplacePlan(latest);
    spFillPlanForm(latest);
    renderSchedulePlans();
    spClearFormNotice();
    spSetPlanNotice(`已加载最新计划版本：${latest.name||latest.id}，请重新应用修改后再保存。`,'info');
  }catch(err){
    if(seq!==spState.formSeq)return;
    spState.formSaving=false;
    spShowFormBusy(false);
    spShowFormErrors([`加载最新版本失败：${spApiError(err)||'请求失败'}`]);
  }
}
function spHandleFormInput(e){
  spState.formDirty=true;
  const target=e&&e.target;
  if(!target)return;
  if(target.id==='spCron'||target.id==='spIntervalSec')scheduleTriggerPreview(300);
}
function spHandleFormChange(e){
  spState.formDirty=true;
  const target=e&&e.target;
  if(!target)return;
  if(target.id==='spPlanProject'){
    const previous=spEl('spPlanWorkflow')?.value||'';
    const projectId=String(target.value||'');
    const editing=spState.editing;
    const available=spAvailableWorkflows(spState.workflows||[],projectId,editing);
    spPopulateWorkflowOptions(projectId,available.some(w=>w.id===previous)?previous:'',editing);
    spUpdateWorkflowPreview();
    return;
  }
  if(target.id==='spPlanWorkflow'){
    spUpdateWorkflowPreview();
    return;
  }
  if(target.name==='spTrigger'){
    spSyncTriggerFields();
    scheduleTriggerPreview(0);
    return;
  }
  if(target.id==='spCron'||target.id==='spIntervalSec'){
    scheduleTriggerPreview(250);
    return;
  }
  const field=target.dataset?target.dataset.spParamField:'';
  if(field==='secret'||field==='type'){
    const row=target.closest?target.closest('[data-sp-param-row]'):null;
    if(row){
      if(field==='type'&&target.value!=='string'){
        const secret=spQuery('[data-sp-param-field="secret"]',row);
        if(secret)secret.checked=false;
      }
      spSyncParamRowSecret(row);
    }
  }
}

function spRenderManualParams(plan){
  const params=Array.isArray(plan?.parameters)?plan.parameters:[];
  if(!params.length)return '<p class="sp-hint">此计划没有声明参数，将使用计划默认配置运行。</p>';
  return params.map(p=>{
    const name=String(p.name||'');
    const label=escapeHTML(p.label||name);
    const req=p.required?'<span class="sp-req" aria-hidden="true">*</span>':'';
    if(p.secret){
      const safePlaceholder=p.secretRef?`留空沿用 ${p.secretRef}`:'只接受秘密引用，如 ${secret:NAME}';
      return `<label class="sp-field"><span class="sp-label">${label}${req} <span class="sp-tag">机密引用</span></span><input class="input sp-secret-input" type="text" data-sp-run-param="${escapeHTML(name)}" placeholder="${escapeHTML(safePlaceholder)}" autocomplete="off" spellcheck="false" aria-label="${label}"><small class="sp-hint">仅接受秘密引用（如 \${secret:NAME} 或 NAME），不会提交或显示明文。</small></label>`;
    }
    const def=p.default==null?'':String(p.default);
    const type=String(p.type||'string');
    const hint=def?`留空使用计划默认值 ${def}`:'留空使用计划默认配置';
    return `<label class="sp-field"><span class="sp-label">${label}${req} <code class="sp-param-name">${escapeHTML(name)}</code> <span class="sp-tag">${escapeHTML(type)}</span></span><input class="input" type="text" data-sp-run-param="${escapeHTML(name)}" value="${escapeHTML(def)}" placeholder="${escapeHTML(def||(type==='boolean'?'true / false':type==='integer'?'整数':type==='number'?'数字':'可留空'))}" autocomplete="off"><small class="sp-hint">${escapeHTML(hint)}</small></label>`;
  }).join('');
}
function spSetManualNotice(message,tone='info'){
  spState.manualNotice=message?{message,tone}:null;
  const el=spEl('spManualNotice');
  if(!el)return;
  if(!message){el.hidden=true;el.innerHTML='';el.className='sp-form-notice';return;}
  el.hidden=false;
  el.className=`sp-form-notice is-${tone||'info'}`;
  if(Array.isArray(message)){
    el.innerHTML=`<b>请检查以下问题</b>${spRenderErrorList(message)}`;
  }else{
    el.innerHTML=`<span>${escapeHTML(message)}</span>`;
  }
}
function spShowManualBusy(busy){
  const btn=spEl('spSubmitManualRun');
  if(btn){
    btn.disabled=!!busy;
    btn.textContent=busy?'正在提交…':'提交手动运行';
  }
}
function openSchedulePlanRun(plan){
  if(!plan)return;
  if(plan.archivedAt){
    spSetPlanNotice('已归档的计划不能手动运行。','warn');
    spToast('已归档的计划不能手动运行','warn');
    return;
  }
  spState.manualSeq=(spState.manualSeq||0)+1;
  spState.manualPlan=plan;
  spState.manualKey=spNewIdempotencyKey();
  spState.manualBusy=false;
  spState.manualNotice=null;
  const dialog=spEl('schedulePlanManualDialog');
  const title=spEl('schedulePlanManualTitle');
  if(title)title.textContent=`立即运行 · ${plan.name||plan.id}`;
  const desc=spEl('schedulePlanManualDesc');
  if(desc)desc.textContent='手动运行会立即创建一次计划运行；幂等键在本次弹窗内保持不变，重复提交不会重复创建。';
  const paramsEl=spEl('spManualParams');
  if(paramsEl)paramsEl.innerHTML=spRenderManualParams(plan);
  const inputEl=spEl('spManualInput');if(inputEl)inputEl.value='';
  spSetManualNotice('');
  spShowManualBusy(false);
  if(dialog){dialog.hidden=false;dialog.setAttribute('aria-hidden','false');}
  spSyncModalBody();
  setTimeout(()=>{spQuery('#spManualParams input, #spManualInput')?.focus()},0);
}
function spForceCloseSchedulePlanManual(){
  spState.manualSeq=(spState.manualSeq||0)+1;
  spState.manualPlan=null;
  spState.manualKey='';
  spState.manualBusy=false;
  spState.manualNotice=null;
  const dialog=spEl('schedulePlanManualDialog');
  if(dialog){dialog.hidden=true;dialog.setAttribute('aria-hidden','true');}
  spSyncModalBody();
}
async function spSubmitManualRun(e){
  if(e&&typeof e.preventDefault==='function')e.preventDefault();
  if(spState.manualBusy)return;
  const plan=spState.manualPlan;
  if(!plan)return;
  const seq=spState.manualSeq;
  const values={};
  spQueryAll('#spManualParams [data-sp-run-param]').forEach(input=>{
    const name=input.dataset?input.dataset.spRunParam:'';
    if(name)values[name]=input.value;
  });
  const inputEl=spEl('spManualInput');
  const collected=spCollectManualParameters(plan,values,inputEl?inputEl.value:'');
  if(collected.errors.length){
    spSetManualNotice(collected.errors,'error');
    return;
  }
  spState.manualBusy=true;
  spShowManualBusy(true);
  spSetManualNotice('正在提交手动运行…','info');
  const body={idempotencyKey:spState.manualKey,parameters:collected.parameters};
  if(collected.input)body.input=collected.input;
  try{
    const run=await api(`/api/schedule-plans/${encodeURIComponent(plan.id)}/run`,{method:'POST',body:JSON.stringify(body)});
    if(seq!==spState.manualSeq)return;
    spState.manualBusy=false;
    spForceCloseSchedulePlanManual();
    const st=spPlanRunStatus(run?.status||'pending');
    spSetPlanNotice(`手动运行已提交：${st.label}`,'success');
    spToast('已提交手动运行','ok');
    if(run&&run.id){
      spState.latest[plan.id]=run;
      spState.latestPending[plan.id]=false;
      spState.latestError[plan.id]=false;
    }
    renderSchedulePlans();
    void spRefreshLatestForPlan(plan.id);
    if(spState.historyPlan&&spState.historyPlan.id===plan.id&&spEl('schedulePlanHistoryDialog')&&!spEl('schedulePlanHistoryDialog').hidden){
      void loadSchedulePlanHistory({append:false});
    }
  }catch(err){
    if(seq!==spState.manualSeq)return;
    spState.manualBusy=false;
    spShowManualBusy(false);
    let message;
    if(spIsForbidden(err))message=`无权限手动运行该计划：${spApiError(err)||'当前账号没有权限'}`;
    else if(spIsPlanArchived(err))message='计划已归档，无法手动运行。';
    else if(spIsSchedulerUnavailable(err))message='调度服务暂时不可用，请稍后重试；幂等键保持不变，重试不会重复创建运行。';
    else message=`手动运行失败：${spApiError(err)||'请求失败'}（幂等键保持不变，可直接重试）`;
    spSetManualNotice(message,'error');
  }
}

function spSyncModalBody(){
  if(typeof document==='undefined'||!document.body)return;
  const any=['schedulePlanDialog','schedulePlanManualDialog','schedulePlanHistoryDialog','schedulePlanTimelineDialog'].some(id=>{
    const el=spEl(id);
    return !!(el&&!el.hidden);
  });
  document.body.classList.toggle('sp-modal-open',any);
}
async function openSchedulePlanHistory(plan){
  if(!plan)return;
  spState.historyPlan=plan;
  spState.historySeq=(spState.historySeq||0)+1;
  spState.historyRuns=[];
  spState.historyTotal=0;
  spState.historyHasMore=false;
  spState.historyStatus='';
  spState.historyLoading=true;
  spState.historyLoadingMore=false;
  spState.historyError='';
  spState.historyForbidden=false;
  spState.historyNotice=null;
  spState.cancellingRun='';
  const dialog=spEl('schedulePlanHistoryDialog');
  if(dialog){dialog.hidden=false;dialog.setAttribute('aria-hidden','false');}
  spSyncModalBody();
  const statusSel=spEl('spHistoryStatus');if(statusSel)statusSel.value='';
  spRenderHistoryNotice();
  renderSchedulePlanHistory();
  await loadSchedulePlanHistory({append:false});
}
function spForceCloseSchedulePlanHistory(){
  spState.historySeq=(spState.historySeq||0)+1;
  spState.historyPlan=null;
  spState.historyRuns=[];
  spState.historyTotal=0;
  spState.historyHasMore=false;
  spState.historyLoading=false;
  spState.historyLoadingMore=false;
  spState.historyError='';
  spState.historyForbidden=false;
  spState.historyNotice=null;
  spState.cancellingRun='';
  const dialog=spEl('schedulePlanHistoryDialog');
  if(dialog){dialog.hidden=true;dialog.setAttribute('aria-hidden','true');}
  spSyncModalBody();
}
async function loadSchedulePlanHistory(opts={}){
  const plan=spState.historyPlan;
  if(!plan)return;
  const append=!!opts.append;
  const seq=(spState.historySeq||0)+1;
  spState.historySeq=seq;
  if(append){
    if(spState.historyLoadingMore||!spState.historyHasMore)return;
    spState.historyLoadingMore=true;
  }else{
    spState.historyLoading=true;
    spState.historyError='';
    spState.historyForbidden=false;
  }
  renderSchedulePlanHistory();
  const params=new URLSearchParams();
  params.set('limit',String(SP_RUN_PAGE_SIZE));
  params.set('offset',String(append?spState.historyRuns.length:0));
  if(spState.historyStatus)params.set('status',spState.historyStatus);
  try{
    const page=await api(`/api/schedule-plans/${encodeURIComponent(plan.id)}/runs?${params.toString()}`,{silent:true});
    if(seq!==spState.historySeq)return;
    const items=Array.isArray(page)?page:(Array.isArray(page?.items)?page.items:[]);
    spState.historyRuns=append?spState.historyRuns.concat(items.filter(item=>item&&item.id&&!spState.historyRuns.some(r=>r.id===item.id))):items;
    spState.historyTotal=Number(page&&page.total!=null?page.total:spState.historyRuns.length)||spState.historyRuns.length;
    spState.historyHasMore=!!(page&&page.hasMore);
    spState.historyLoading=false;
    spState.historyLoadingMore=false;
    spState.historyError='';
    spState.historyForbidden=false;
    renderSchedulePlanHistory();
  }catch(err){
    if(seq!==spState.historySeq)return;
    spState.historyLoading=false;
    spState.historyLoadingMore=false;
    if(spIsForbidden(err)){
      spState.historyForbidden=true;
      spState.historyError=spApiError(err)||'没有权限查看运行历史';
      if(!append)spState.historyRuns=[];
    }else{
      spState.historyError=spApiError(err)||'加载运行历史失败';
      if(!append)spState.historyRuns=[];
    }
    renderSchedulePlanHistory();
  }
}
function renderSchedulePlanHistory(){
  const plan=spState.historyPlan;
  const title=spEl('schedulePlanHistoryTitle');
  if(title)title.textContent=plan?`运行历史 · ${plan.name||plan.id}`:'运行历史';
  const stateEl=spEl('spHistoryState');
  const listEl=spEl('spHistoryList');
  const moreWrap=spEl('spHistoryLoadMoreWrap');
  const moreBtn=spEl('spHistoryLoadMore');
  const summary=spEl('spHistorySummary');
  spRenderHistoryNotice();
  if(!stateEl||!listEl)return;
  const finish=(stateHtml,listHtml='')=>{
    stateEl.hidden=!stateHtml;stateEl.innerHTML=stateHtml||'';
    listEl.innerHTML=listHtml||'';
    if(summary)summary.textContent='';
    if(moreWrap)moreWrap.hidden=true;
  };
  if(!plan){finish('');return;}
  if(spState.historyForbidden){
    finish(spRenderState('forbidden',{title:'没有权限查看运行历史',message:spState.historyError||'当前账号无权查看该计划的运行历史。',actionHtml:'<button type="button" class="button ghost small" data-sp-action="history-retry">重新加载</button>'}),'');
    return;
  }
  if(spState.historyError&&!spState.historyRuns.length){
    finish(spRenderState('error',{title:'运行历史加载失败',message:spState.historyError,actionHtml:'<button type="button" class="button ghost small" data-sp-action="history-retry">重新加载</button>'}),'');
    return;
  }
  if(spState.historyLoading&&!spState.historyRuns.length){
    finish(spRenderState('loading',{title:'正在加载运行历史…',message:'正在获取该计划的运行记录。'}),'');
    return;
  }
  if(!spState.historyRuns.length){
    finish(spRenderState('empty',{
      title:spState.historyStatus?'没有符合条件的运行记录':'暂无运行记录',
      message:spState.historyStatus?'调整状态筛选查看其他运行记录。':'该计划还没有运行记录；启用后将在下次触发时创建，也可以立即手动运行。',
    }),'');
    return;
  }
  stateEl.hidden=true;stateEl.innerHTML='';
  if(summary)summary.textContent=`共 ${spState.historyTotal||spState.historyRuns.length} 条运行${spState.historyRuns.length<Number(spState.historyTotal||0)?` · 已显示 ${spState.historyRuns.length} 条`:''}`;
  listEl.innerHTML=spState.historyRuns.map(run=>spRenderRunRow(run,{planId:plan.id,cancelling:spState.cancellingRun===run.id})).join('');
  if(moreWrap)moreWrap.hidden=!spState.historyHasMore;
  if(moreBtn){
    moreBtn.disabled=!!spState.historyLoadingMore;
    moreBtn.textContent=spState.historyLoadingMore?'加载中…':'加载更多';
  }
}
async function spCancelRun(runId,planId){
  if(!runId||!planId||spState.cancellingRun)return;
  if(typeof afConfirm==='function'){
    const ok=await afConfirm({
      title:'取消运行',
      message:'确定取消这次计划运行？正在执行的节点会被中止。',
      confirmText:'取消运行',
      danger:true,
      isDanger:true,
    });
    if(!ok)return;
  }
  spState.cancellingRun=runId;
  spSetHistoryNotice('正在请求取消运行…','info');
  renderSchedulePlanHistory();
  try{
    const saved=await api(`/api/schedule-plans/${encodeURIComponent(planId)}/runs/${encodeURIComponent(runId)}/cancel`,{method:'POST',body:'{}'});
    spState.cancellingRun='';
    const index=spState.historyRuns.findIndex(r=>r.id===runId);
    if(index>=0&&saved&&saved.id)spState.historyRuns.splice(index,1,saved);
    else if(index>=0&&saved)spState.historyRuns.splice(index,1,{...spState.historyRuns[index],...saved});
    spSetHistoryNotice('已请求取消运行，稍后刷新查看最新状态。','success');
    spToast('已请求取消运行','ok');
    renderSchedulePlanHistory();
    void spRefreshLatestForPlan(planId);
  }catch(err){
    spState.cancellingRun='';
    if(spIsForbidden(err))spSetHistoryNotice(`无权限取消运行：${spApiError(err)||'当前账号没有权限'}`,'error');
    else if(spIsRevisionConflict(err))spSetHistoryNotice('运行状态已变化，正在重新加载历史。','warn');
    else spSetHistoryNotice(`取消运行失败：${spApiError(err)||'请求失败'}`,'error');
    renderSchedulePlanHistory();
    if(spIsRevisionConflict(err))void loadSchedulePlanHistory({append:false});
  }
}
function spOpenRun(runId){
  if(!runId)return;
  spForceCloseSchedulePlanTimeline({restoreRoute:false});
  spForceCloseSchedulePlanHistory();
  spForceCloseSchedulePlanManual();
  spForceCloseSchedulePlanForm();
  if(typeof switchView==='function')switchView('runs');
  if(typeof showRunDetail==='function')showRunDetail(runId);
}

function spSetTimelineNotice(message,tone='info'){
  const el=spEl('spTimelineNotice');
  if(!el)return;
  const noticeTone=tone||'info';
  if(!message){el.hidden=true;el.textContent='';el.className='sp-notice';return;}
  el.hidden=false;el.textContent=message;el.className=`sp-notice is-${noticeTone}`;
}
function spTimelineBusyLabel(busy){
  return busy==='retry'?'正在从冻结快照创建新的运行…':busy==='cancel'?'正在请求取消运行…':busy==='approve'?'正在提交批准…':busy==='reject'?'正在提交打回…':busy==='refresh'?'正在刷新时间线…':'';
}
function renderSchedulePlanTimeline(){
  const tl=spState.timeline;
  const title=spEl('schedulePlanTimelineTitle');
  const body=spEl('spTimelineBody');
  if(!title||!body)return;
  if(!tl){title.textContent='运行时间线';body.innerHTML='';spSetTimelineNotice('');return;}
  const ledger=tl.ledger;
  const planName=(ledger&&(ledger.planName||(ledger.planSnapshot&&ledger.planSnapshot.name)))||tl.planName||tl.planId||'计划运行';
  title.textContent=`运行时间线 · ${planName}`;
  if(!ledger){
    if(tl.forbidden){
      body.innerHTML=spRenderState('forbidden',{title:'没有权限查看运行时间线',message:tl.error||'当前账号无权查看该计划运行。',actionHtml:''});
      return;
    }
    if(tl.error){
      body.innerHTML=spRenderState('error',{title:'运行时间线加载失败',message:tl.error,actionHtml:'<button type="button" class="button ghost small" data-sp-tl-action="refresh">重新加载</button>'});
      return;
    }
    body.innerHTML=spRenderState('loading',{title:'正在加载运行时间线…',message:'正在获取计划运行快照、节点状态、日志和产物。'});
    return;
  }
  const busyLabel=spTimelineBusyLabel(tl.busy);
  body.innerHTML=spTimelineHTML(ledger,tl.run,{runError:tl.runError});
  if(busyLabel)body.querySelectorAll('[data-sp-tl-action="retry"],[data-sp-tl-action="cancel"],[data-sp-tl-action="approve"],[data-sp-tl-action="reject"]').forEach(btn=>{btn.disabled=true;btn.setAttribute('aria-busy','true')});
}
function spTimelineIsActive(ledger){
  if(!ledger)return false;
  if(spRunTerminal(ledger.status)||ledger.status==='cancelling')return false;
  return ['pending','running','waiting_approval','retrying','queued'].includes(String(ledger.status||''));
}
function spScheduleTimelinePoll(){
  const tl=spState.timeline;
  if(!tl)return;
  if(tl.pollTimer){clearTimeout(tl.pollTimer);tl.pollTimer=null;}
  if(!spTimelineIsActive(tl.ledger)||tl.busy)return;
  if(typeof document!=='undefined'&&document.hidden)return;
  tl.pollTimer=setTimeout(()=>{
    tl.pollTimer=null;
    if(spState.timeline===tl&&!tl.busy)void spLoadTimeline({silent:true});
  },3000);
}
async function spLoadTimeline(opts={}){
  const tl=spState.timeline;
  if(!tl||!tl.runId)return;
  const seq=(tl.seq||0)+1;
  tl.seq=seq;
  tl.loading=true;
  if(!opts.silent){tl.error='';tl.forbidden=false;}
  renderSchedulePlanTimeline();
  try{
    const url=tl.planId
      ?`/api/schedule-plans/${encodeURIComponent(tl.planId)}/runs/${encodeURIComponent(tl.runId)}`
      :`/api/schedule-plan-runs/${encodeURIComponent(tl.runId)}`;
    const ledger=await api(url,{silent:true});
    if(spState.timeline!==tl||tl.seq!==seq)return;
    tl.loading=false;tl.error='';tl.forbidden=false;
    tl.planId=ledger.planId||tl.planId;
    tl.ledger=ledger;
    tl.planName=ledger.planName||(ledger.planSnapshot&&ledger.planSnapshot.name)||tl.planName||'';
    const runId=String(ledger.runId||'');
    tl.runError='';
    if(runId){
      try{
        const run=await api(`/api/runs/${encodeURIComponent(runId)}`,{silent:true});
        if(spState.timeline!==tl||tl.seq!==seq)return;
        let logs=Array.isArray(run.logs)?run.logs:[];
        if(!logs.length){
          const wfNodes=ledger.planSnapshot&&ledger.planSnapshot.workflowSnapshot&&Array.isArray(ledger.planSnapshot.workflowSnapshot.nodes)?ledger.planSnapshot.workflowSnapshot.nodes:[];
          const nodeIds=[...new Set([...wfNodes.map(n=>n&&n.id).filter(Boolean),...Object.keys(run.nodes||{})])];
          if(nodeIds.length){
            const pages=await Promise.all(nodeIds.map(nodeId=>api(`/api/runs/${encodeURIComponent(runId)}/logs?limit=100&nodeId=${encodeURIComponent(nodeId)}`,{silent:true}).then(page=>Array.isArray(page&&page.logs)?page.logs:[]).catch(()=>[])));
            logs=pages.flat();
          }else{
            const page=await api(`/api/runs/${encodeURIComponent(runId)}/logs?limit=200`,{silent:true}).catch(()=>null);
            logs=Array.isArray(page&&page.logs)?page.logs:[];
          }
        }
        if(spState.timeline!==tl||tl.seq!==seq)return;
        tl.run={...run,logs};
      }catch(runErr){
        if(spState.timeline!==tl||tl.seq!==seq)return;
        tl.run=null;
        tl.runError=spIsForbidden(runErr)?'没有权限查看关联的运行详情，节点日志与产物不可用。':(spApiError(runErr)||'加载关联运行失败');
      }
    }else{
      tl.run=null;
    }
    renderSchedulePlanTimeline();
    spScheduleTimelinePoll();
  }catch(err){
    if(spState.timeline!==tl||tl.seq!==seq)return;
    tl.loading=false;
    if(opts.silent&&tl.ledger){spScheduleTimelinePoll();return;}
    tl.forbidden=spIsForbidden(err);
    tl.error=spApiError(err)||'加载运行时间线失败';
    renderSchedulePlanTimeline();
  }
}
function spOpenSchedulePlanTimeline(planId,runId,opts={}){
  if(!runId)return;
  const existing=spState.timeline;
  if(existing&&existing.runId===runId&&existing.planId===(planId||'')&&!existing.closed){
    renderSchedulePlanTimeline();
    if(!opts.skipLoad)void spLoadTimeline({silent:!!existing.ledger});
    return;
  }
  spForceCloseSchedulePlanHistory();
  spForceCloseSchedulePlanManual();
  spForceCloseSchedulePlanForm();
  if(existing&&existing.pollTimer){clearTimeout(existing.pollTimer);existing.pollTimer=null;}
  spState.timeline={seq:0,planId:planId||'',runId:String(runId),planName:'',ledger:null,run:null,loading:true,error:'',forbidden:false,runError:'',busy:'',pollTimer:null};
  const dialog=spEl('schedulePlanTimelineDialog');
  if(dialog){
    dialog.hidden=false;dialog.setAttribute('aria-hidden','false');
    const panel=dialog.querySelector('.sp-dialog');if(panel&&typeof panel.focus==='function')panel.focus({preventScroll:true});
  }
  spSyncModalBody();
  spSetTimelineNotice('');
  if(!opts.fromRoute&&typeof location!=='undefined'&&typeof history!=='undefined'&&history.pushState){
    const hash=`#/schedulePlans/runs/${encodeURIComponent(runId)}`;
    if(location.hash!==hash)history.pushState(null,'',hash);
  }
  renderSchedulePlanTimeline();
  void spLoadTimeline();
}
function spOpenSchedulePlanTimelineByRunId(runId,opts={}){
  spOpenSchedulePlanTimeline('',runId,{...opts,fromRoute:true});
}
function spForceCloseSchedulePlanTimeline(opts={}){
  const tl=spState.timeline;
  if(tl&&tl.pollTimer){clearTimeout(tl.pollTimer);tl.pollTimer=null;}
  if(tl)tl.closed=true;
  spState.timeline=null;
  const dialog=spEl('schedulePlanTimelineDialog');
  if(dialog){dialog.hidden=true;dialog.setAttribute('aria-hidden','true');}
  spSetTimelineNotice('');
  spSyncModalBody();
  if(opts.restoreRoute!==false&&typeof location!=='undefined'&&location.hash.startsWith('#/schedulePlans/runs/')){
    if(typeof history!=='undefined'&&history.replaceState)history.replaceState(null,'','#/schedulePlans');
  }
}
function closeSchedulePlanTimelineForRoute(){
  const tl=spState.timeline;
  if(tl)spForceCloseSchedulePlanTimeline({restoreRoute:false});
}
function spReturnToPlanFromTimeline(){
  const planId=spState.timeline&&spState.timeline.planId||'';
  spForceCloseSchedulePlanTimeline({restoreRoute:false});
  if(typeof switchView==='function'&&activeViewName()!=='schedulePlans'){
    switchView('schedulePlans');
  }else{
    if(typeof history!=='undefined'&&history.replaceState)history.replaceState(null,'','#/schedulePlans');
    if(typeof openSchedulePlansView==='function')openSchedulePlansView();
  }
  if(planId&&typeof spRefreshLatestForPlan==='function')void spRefreshLatestForPlan(planId);
}
async function spTimelineCancel(){
  const tl=spState.timeline;
  if(!tl||!tl.ledger||tl.busy)return;
  if(typeof afConfirm==='function'){
    const ok=await afConfirm({title:'取消运行',message:'确定取消这次计划运行？正在执行的节点会被中止。',confirmText:'取消运行',danger:true,isDanger:true});
    if(!ok)return;
  }
  if(spState.timeline!==tl||!spState.timeline.ledger)return;
  tl.busy='cancel';
  spSetTimelineNotice(spTimelineBusyLabel('cancel'),'info');
  renderSchedulePlanTimeline();
  try{
    const saved=await api(`/api/schedule-plans/${encodeURIComponent(tl.planId)}/runs/${encodeURIComponent(tl.runId)}/cancel`,{method:'POST',body:'{}'});
    if(spState.timeline!==tl)return;
    tl.busy='';
    if(saved&&saved.id)tl.ledger={...tl.ledger,...saved};
    spSetTimelineNotice('已请求取消运行，稍后刷新查看最新状态。','success');
    spToast('已请求取消运行','ok');
    renderSchedulePlanTimeline();
    void spLoadTimeline({silent:true});
    if(tl.planId&&typeof spRefreshLatestForPlan==='function')void spRefreshLatestForPlan(tl.planId);
  }catch(err){
    if(spState.timeline!==tl)return;
    tl.busy='';
    const message=spIsForbidden(err)?`无权限取消运行：${spApiError(err)||'当前账号没有权限'}`:`取消运行失败：${spApiError(err)||'请求失败'}`;
    spSetTimelineNotice(message,'error');
    renderSchedulePlanTimeline();
    if(spIsRevisionConflict(err))void spLoadTimeline({silent:true});
  }
}
async function spTimelineRetry(){
  const tl=spState.timeline;
  if(!tl||!tl.ledger||tl.busy||tl.ledger.status!=='failed')return;
  if(typeof afConfirm==='function'){
    const ok=await afConfirm({title:'从本次快照重跑',message:'将使用这次失败运行冻结的计划快照创建一个新的手动运行，原失败记录保持不变。',confirmText:'重跑',danger:false});
    if(!ok)return;
  }
  if(spState.timeline!==tl||!spState.timeline.ledger)return;
  tl.busy='retry';
  spSetTimelineNotice(spTimelineBusyLabel('retry'),'info');
  renderSchedulePlanTimeline();
  const idempotencyKey=`timeline-retry-${tl.ledger.id}-${Date.now()}-${Math.random().toString(36).slice(2,10)}`;
  const sourcePlanId=tl.planId;
  try{
    const created=await api(`/api/schedule-plans/${encodeURIComponent(tl.planId)}/runs/${encodeURIComponent(tl.runId)}/retry`,{method:'POST',body:JSON.stringify({idempotencyKey})});
    if(spState.timeline!==tl)return;
    tl.busy='';
    spToast('已从冻结快照创建新的运行','ok');
    if(sourcePlanId&&typeof spRefreshLatestForPlan==='function')void spRefreshLatestForPlan(sourcePlanId);
    if(created&&created.id){
      if(typeof history!=='undefined'&&history.replaceState)history.replaceState(null,'',`#/schedulePlans/runs/${encodeURIComponent(created.id)}`);
      spOpenSchedulePlanTimeline(sourcePlanId,created.id,{fromRoute:true});
    }else{
      void spLoadTimeline({silent:true});
    }
  }catch(err){
    if(spState.timeline!==tl)return;
    tl.busy='';
    let message;
    if(spIsForbidden(err))message=`无权限重跑计划运行：${spApiError(err)||'当前账号没有权限'}`;
    else if(spIsRevisionConflict(err)||err&&err.status===409)message=`无法重跑该运行：${spApiError(err)||'运行状态不允许重跑'}`;
    else message=`从快照重跑失败：${spApiError(err)||'请求失败'}`;
    spSetTimelineNotice(message,'error');
    renderSchedulePlanTimeline();
  }
}
async function spTimelineApproval(nodeId,decision){
  const tl=spState.timeline;
  if(!tl||!tl.ledger||!nodeId||tl.busy)return;
  const runId=String(tl.ledger.runId||tl.run&&tl.run.id||'');
  if(!runId){spSetTimelineNotice('该计划运行尚未创建关联执行，无法提交确认。','warn');return;}
  let reason='';
  if(decision==='reject'){
    if(typeof afPrompt==='function'){
      const input=await afPrompt({title:'打回返工',message:'请输入打回原因：',defaultValue:'验证未通过，请修复后重新提交'});
      if(input===null||input===undefined)return;
      reason=String(input).trim();
      if(!reason){spSetTimelineNotice('打回返工需要填写原因。','warn');renderSchedulePlanTimeline();return;}
    }else{
      reason='验证未通过，请修复后重新提交';
    }
  }
  if(spState.timeline!==tl)return;
  tl.busy=decision==='approve'?'approve':'reject';
  spSetTimelineNotice(spTimelineBusyLabel(tl.busy),'info');
  renderSchedulePlanTimeline();
  try{
    const body=decision==='approve'?{nodeId}:{nodeId,reason};
    await api(`/api/runs/${encodeURIComponent(runId)}/${decision}`,{method:'POST',body:JSON.stringify(body)});
    if(spState.timeline!==tl)return;
    tl.busy='';
    spToast(decision==='approve'?'已批准该步骤':'已打回返工','ok');
    spSetTimelineNotice(decision==='approve'?'已批准，节点将继续执行。':'已打回返工，节点将按配置返工。','success');
    renderSchedulePlanTimeline();
    void spLoadTimeline({silent:true});
    if(tl.planId&&typeof spRefreshLatestForPlan==='function')void spRefreshLatestForPlan(tl.planId);
  }catch(err){
    if(spState.timeline!==tl)return;
    tl.busy='';
    const actionLabel=decision==='approve'?'批准':'打回';
    let message;
    if(spIsForbidden(err))message=`无权限${actionLabel}该步骤：${spApiError(err)||'只有具备权限的成员可以操作'}`;
    else if(spIsRevisionConflict(err))message=`节点状态已变化，正在刷新：${spApiError(err)||''}`;
    else message=`${actionLabel}失败：${spApiError(err)||'请求失败'}`;
    spSetTimelineNotice(message,'error');
    renderSchedulePlanTimeline();
    if(spIsRevisionConflict(err))void spLoadTimeline({silent:true});
  }
}
function spHandleTimelineClick(e){
  const target=e&&e.target;
  if(!target||typeof target.closest!=='function')return;
  const closeEl=target.closest('[data-sp-close]');
  if(closeEl){
    e.preventDefault();
    if(closeEl.dataset.spClose==='timeline'){
      spForceCloseSchedulePlanTimeline();
      if(typeof history!=='undefined'&&history.replaceState&&activeViewName()==='schedulePlans')history.replaceState(null,'','#/schedulePlans');
    }
    return;
  }
  const btn=target.closest('[data-sp-tl-action]');
  if(btn){
    if(btn.disabled)return;
    const action=String(btn.dataset.spTlAction||'');
    e.preventDefault();
    if(action==='close'){spForceCloseSchedulePlanTimeline();return;}
    if(action==='back-to-plan'){spReturnToPlanFromTimeline();return;}
    if(action==='refresh'){void spLoadTimeline({silent:!!spState.timeline?.ledger});return;}
    if(action==='open-run'){const id=btn.dataset.runId||spState.timeline?.ledger?.runId||'';spOpenRun(id);return;}
    if(action==='cancel'){void spTimelineCancel();return;}
    if(action==='retry'){void spTimelineRetry();return;}
    if(action==='approve'){void spTimelineApproval(btn.dataset.nodeId||'','approve');return;}
    if(action==='reject'){void spTimelineApproval(btn.dataset.nodeId||'','reject');return;}
    return;
  }
  const nodeBtn=target.closest('[data-tl-node]');
  if(nodeBtn&&target.closest('.sp-tl-node-head')){
    const article=nodeBtn;
    if(article&&article.dataset.expandable==='1')article.classList.toggle('is-expanded');
  }
}
function spHandleViewClick(e){
  const target=e&&e.target;
  if(!target||typeof target.closest!=='function')return;
  const closeEl=target.closest('[data-sp-close]');
  if(closeEl){
    e.preventDefault();
    const targetName=closeEl.dataset?closeEl.dataset.spClose:'';
    if(targetName==='plan-form')void spRequestCloseSchedulePlanForm();
    else if(targetName==='manual-run')spForceCloseSchedulePlanManual();
    else if(targetName==='history')spForceCloseSchedulePlanHistory();
    return;
  }
  const btn=target.closest('[data-sp-action]');
  if(!btn||btn.disabled)return;
  const action=String(btn.dataset?btn.dataset.spAction:'');
  if(action==='retry-plans'){e.preventDefault();void refreshSchedulePlans();return;}
  if(action==='new-plan'){e.preventDefault();void openSchedulePlanForm(null);return;}
  if(action==='clear-filters'){e.preventDefault();spClearFilters();return;}
  if(action==='open-run'){e.preventDefault();spOpenRun(btn.dataset.runId||'');return;}
  if(action==='open-timeline'){e.preventDefault();spOpenSchedulePlanTimeline(btn.dataset.planId||spState.historyPlan?.id||'',btn.dataset.runId||'');return;}
  if(action==='add-param'){e.preventDefault();spAddParameterRow();spState.formDirty=true;return;}
  if(action==='remove-param'){
    e.preventDefault();
    const row=target.closest('[data-sp-param-row]');
    if(row&&row.parentNode){row.parentNode.removeChild(row);spUpdateParamsEmpty();spState.formDirty=true;}
    return;
  }
  if(action==='preview-trigger'){e.preventDefault();spCancelPreviewTimer();void refreshTriggerPreview();return;}
  if(action==='reload-conflict'){e.preventDefault();void spReloadConflictPlan();return;}
  if(action==='history-refresh'){e.preventDefault();spSetHistoryNotice('');void loadSchedulePlanHistory({append:false});return;}
  if(action==='history-retry'){e.preventDefault();void loadSchedulePlanHistory({append:false});return;}
  if(action==='history-load-more'){e.preventDefault();void loadSchedulePlanHistory({append:true});return;}
  if(action==='cancel-run'){e.preventDefault();void spCancelRun(btn.dataset.runId||'',btn.dataset.planId||spState.historyPlan?.id||'');return;}
  const plan=spFindPlan(btn.dataset.planId||'');
  if(!plan)return;
  if(action==='edit-plan'){e.preventDefault();void openSchedulePlanForm(plan);}
  else if(action==='toggle-plan'){e.preventDefault();void spTogglePlan(plan);}
  else if(action==='manual-run'){e.preventDefault();openSchedulePlanRun(plan);}
  else if(action==='plan-history'){e.preventDefault();void openSchedulePlanHistory(plan);}
  else if(action==='archive-plan'){e.preventDefault();void spArchivePlan(plan);}
  else if(action==='delete-plan'){e.preventDefault();void spDeletePlan(plan);}
}
function spHandleKeydown(e){
  if(!e||e.key!=='Escape')return;
  const timelineDialog=spEl('schedulePlanTimelineDialog');
  if(timelineDialog&&!timelineDialog.hidden){e.preventDefault();spForceCloseSchedulePlanTimeline();if(typeof history!=='undefined'&&history.replaceState&&activeViewName()==='schedulePlans')history.replaceState(null,'','#/schedulePlans');return;}
  const historyDialog=spEl('schedulePlanHistoryDialog');
  if(historyDialog&&!historyDialog.hidden){e.preventDefault();spForceCloseSchedulePlanHistory();return;}
  const manualDialog=spEl('schedulePlanManualDialog');
  if(manualDialog&&!manualDialog.hidden){e.preventDefault();spForceCloseSchedulePlanManual();return;}
  const formDialog=spEl('schedulePlanDialog');
  if(formDialog&&!formDialog.hidden){e.preventDefault();void spRequestCloseSchedulePlanForm();}
}
function spInitSchedulePlans(){
  if(spState.bound)return;
  spState.bound=true;
  const view=spEl('schedulePlansView');
  if(view){
    view.addEventListener('click',spHandleViewClick);
  }
  document.addEventListener('click',e=>{
    const timelineDialog=spEl('schedulePlanTimelineDialog');
    if(timelineDialog&&!timelineDialog.hidden&&e&&e.target&&timelineDialog.contains(e.target))spHandleTimelineClick(e);
  });
  const newBtn=spEl('newSchedulePlan');
  if(newBtn)newBtn.addEventListener('click',()=>{void openSchedulePlanForm(null)});
  const refreshBtn=spEl('refreshSchedulePlans');
  if(refreshBtn)refreshBtn.addEventListener('click',()=>{void refreshSchedulePlans({keep:spState.items.length>0})});
  const loadMore=spEl('schedulePlanLoadMore');
  if(loadMore)loadMore.addEventListener('click',()=>{void loadMoreSchedulePlans()});
  const search=spEl('schedulePlanSearch');
  if(search){
    search.addEventListener('input',()=>{
      if(spState.searchTimer)clearTimeout(spState.searchTimer);
      spState.searchTimer=setTimeout(()=>{
        spState.searchTimer=null;
        spState.filters.search=String(search.value||'').trim();
        void refreshSchedulePlans();
      },250);
    });
  }
  const statusFilter=spEl('schedulePlanStatusFilter');
  if(statusFilter){
    statusFilter.addEventListener('change',()=>{
      spState.filters.status=String(statusFilter.value||'');
      const archived=spEl('schedulePlanIncludeArchived');
      if(archived&&spState.filters.status==='archived')archived.checked=true;
      void refreshSchedulePlans();
    });
  }
  const includeArchived=spEl('schedulePlanIncludeArchived');
  if(includeArchived){
    includeArchived.addEventListener('change',()=>{
      spState.filters.includeArchived=!!includeArchived.checked;
      void refreshSchedulePlans();
    });
  }
  const form=spEl('schedulePlanForm');
  if(form){
    form.addEventListener('submit',spSubmitSchedulePlanForm);
    form.addEventListener('input',spHandleFormInput);
    form.addEventListener('change',spHandleFormChange);
  }
  const manualForm=spEl('schedulePlanManualForm');
  if(manualForm)manualForm.addEventListener('submit',spSubmitManualRun);
  const historyStatus=spEl('spHistoryStatus');
  if(historyStatus){
    historyStatus.addEventListener('change',()=>{
      spState.historyStatus=String(historyStatus.value||'');
      spSetHistoryNotice('');
      void loadSchedulePlanHistory({append:false});
    });
  }
  document.addEventListener('keydown',spHandleKeydown);
}
function openSchedulePlansView(){
  spInitSchedulePlans();
  const project=String(state?.projectFilter||'');
  if(spState.project!==project){
    spState.project=project;
    spState.items=[];
    spState.total=0;
    spState.hasMore=false;
    spState.latest={};
    spState.latestPending={};
    spState.latestError={};
    spState.loaded=false;
    spState.error='';
    spState.forbidden=false;
    spPruneLatest();
  }
  spState.filters.projectId=project;
  if(!spState.loading){
    void refreshSchedulePlans({keep:spState.items.length>0});
  }else{
    renderSchedulePlans();
  }
  void spEnsureWorkflows(false);
  spUpdateParamsEmpty();
  spSyncTriggerFields();
}
function resetSchedulePlansForProject(){
  spForceCloseSchedulePlanForm();
  spForceCloseSchedulePlanManual();
  spForceCloseSchedulePlanHistory();
  spForceCloseSchedulePlanTimeline({restoreRoute:false});
  spState.seq=(spState.seq||0)+1;
  spState.project=String(state?.projectFilter||'');
  spState.items=[];
  spState.total=0;
  spState.hasMore=false;
  spState.loading=false;
  spState.loadingMore=false;
  spState.loaded=false;
  spState.error='';
  spState.forbidden=false;
  spState.latest={};
  spState.latestPending={};
  spState.latestError={};
  spState.busy={};
  spState.filters={projectId:spState.project,search:'',status:'',includeArchived:false};
  if(spState.searchTimer){clearTimeout(spState.searchTimer);spState.searchTimer=null;}
  const search=spEl('schedulePlanSearch');if(search)search.value='';
  const status=spEl('schedulePlanStatusFilter');if(status)status.value='';
  const archived=spEl('schedulePlanIncludeArchived');if(archived)archived.checked=false;
  spSetPlanNotice('');
  const active=typeof activeViewName==='function'?activeViewName():'';
  if(active==='schedulePlans'||spEl('schedulePlansView')?.classList.contains('active')){
    void refreshSchedulePlans();
  }else{
    renderSchedulePlans();
  }
}
