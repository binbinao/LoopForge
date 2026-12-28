package domain

import (
	"fmt"
	"regexp"
	"strings"
	"time"

	"agentflow/internal/cronexpr"
)

const (
	SchedulePlanTimezone              = "Asia/Shanghai"
	ConcurrencyPolicySkip             = "skip"
	ConcurrencyPolicyQueue            = "queue"
	ConcurrencyPolicyCancelPrevious   = "cancel_previous"
	MaxSchedulePlanWorkflowNodes      = 200
	MaxSchedulePlanWorkflowEdges      = 500
	MaxSchedulePlanParameters         = 50
	MaxSchedulePlanIntervalSec        = 366 * 24 * 60 * 60
	MinSchedulePlanIntervalSec        = 30
	MaxSchedulePlanConcurrent         = 20
	DefaultSchedulePlanMaxConcurrent  = 1
	DefaultSchedulePlanTimeoutMinutes = 30
)

// SchedulePlanParameter defines one input parameter of a schedule plan. Secret
// parameters only persist a reference to a secret, never its plaintext value.
type SchedulePlanParameter struct {
	Name      string `json:"name"`
	Label     string `json:"label,omitempty"`
	Type      string `json:"type"`
	Required  bool   `json:"required,omitempty"`
	Default   string `json:"default,omitempty"`
	Secret    bool   `json:"secret,omitempty"`
	SecretRef string `json:"secretRef,omitempty"`
}

// SchedulePlanPreview is the computed next-fire preview for a plan trigger.
type SchedulePlanPreview struct {
	Timezone    string      `json:"timezone"`
	TriggerType string      `json:"triggerType"`
	Next        []time.Time `json:"next"`
}

// SchedulePlan binds a trigger to an immutable snapshot of a published
// workflow definition. Revision is the optimistic concurrency version.
type SchedulePlan struct {
	ID                string                  `json:"id"`
	ProjectID         string                  `json:"projectId"`
	Name              string                  `json:"name"`
	Description       string                  `json:"description,omitempty"`
	WorkflowID        string                  `json:"workflowId"`
	WorkflowSnapshot  WorkflowDefinition      `json:"workflowSnapshot"`
	WorkflowRevision  int                     `json:"workflowRevision,omitempty"`
	WorkflowVersion   int                     `json:"workflowVersion,omitempty"`
	Cron              string                  `json:"cron,omitempty"`
	IntervalSec       int                     `json:"intervalSec,omitempty"`
	Timezone          string                  `json:"timezone"`
	Parameters        []SchedulePlanParameter `json:"parameters"`
	Enabled           bool                    `json:"enabled"`
	ConcurrencyPolicy string                  `json:"concurrencyPolicy"`
	MaxConcurrent     int                     `json:"maxConcurrent"`
	TimeoutMinutes    int                     `json:"timeoutMinutes"`
	OwnerUserID       int64                   `json:"ownerUserId,omitempty"`
	RunAsUserID       int64                   `json:"runAsUserId,omitempty"`
	Notifications     []NotificationBinding   `json:"notifications,omitempty"`
	EnabledAt         time.Time               `json:"enabledAt,omitempty"`
	NextRunAt         *time.Time              `json:"nextRunAt,omitempty"`
	ArchivedAt        *time.Time              `json:"archivedAt,omitempty"`
	ArchivedBy        int64                   `json:"archivedBy,omitempty"`
	CreatedAt         time.Time               `json:"createdAt"`
	UpdatedAt         time.Time               `json:"updatedAt"`
	Revision          int                     `json:"revision"`
}

var schedulePlanParameterName = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_]{0,31}$`)
var schedulePlanSecretRef = regexp.MustCompile(`^\$\{secret:([A-Za-z_][A-Za-z0-9_]{0,63})\}$`)

// NormalizeSchedulePlanSecretRef normalizes a secret reference to the canonical
// ${secret:NAME} form. A bare NAME is also accepted.
func NormalizeSchedulePlanSecretRef(raw string) (string, bool) {
	raw = strings.TrimSpace(raw)
	if m := schedulePlanSecretRef.FindStringSubmatch(raw); len(m) == 2 {
		return "${secret:" + m[1] + "}", true
	}
	if schedulePlanSecretRef.MatchString("${secret:"+raw+"}") && !strings.ContainsAny(raw, "${}: ") {
		return "${secret:" + raw + "}", true
	}
	return "", false
}

// NormalizeAndValidateSchedulePlan applies defaults and validates a plan in
// place. Validation errors never include secret default values.
func NormalizeAndValidateSchedulePlan(p *SchedulePlan) error {
	p.ProjectID = strings.TrimSpace(p.ProjectID)
	p.Name = strings.TrimSpace(p.Name)
	p.Description = strings.TrimSpace(p.Description)
	p.WorkflowID = strings.TrimSpace(p.WorkflowID)
	p.Cron = strings.TrimSpace(p.Cron)
	if p.ProjectID == "" {
		return fmt.Errorf("所属项目必填")
	}
	if p.Name == "" || len(p.Name) > 255 {
		return fmt.Errorf("计划名称必填，最多 255 字节")
	}
	if len(p.Description) > 2000 {
		return fmt.Errorf("计划描述最多 2000 字节")
	}
	if p.WorkflowID == "" {
		return fmt.Errorf("必须选择已发布的工作流")
	}
	if p.WorkflowSnapshot.ID == "" {
		return fmt.Errorf("缺少工作流定义快照")
	}
	if strings.TrimSpace(p.WorkflowSnapshot.ID) != p.WorkflowID {
		return fmt.Errorf("工作流定义快照与所选工作流不一致")
	}
	if p.WorkflowSnapshot.Status != "published" {
		return fmt.Errorf("只能绑定已发布的工作流")
	}
	if len(p.WorkflowSnapshot.Nodes) == 0 {
		return fmt.Errorf("工作流定义至少需要一个节点")
	}
	if len(p.WorkflowSnapshot.Nodes) > MaxSchedulePlanWorkflowNodes {
		return fmt.Errorf("工作流节点数量超过上限 %d", MaxSchedulePlanWorkflowNodes)
	}
	if len(p.WorkflowSnapshot.Edges) > MaxSchedulePlanWorkflowEdges {
		return fmt.Errorf("工作流边数量超过上限 %d", MaxSchedulePlanWorkflowEdges)
	}
	if err := ValidateWorkflowDAG(p.WorkflowSnapshot); err != nil {
		return fmt.Errorf("工作流定义无效: %v", err)
	}
	for _, node := range p.WorkflowSnapshot.Nodes {
		if node.Type == "assistant_task" {
			if err := ValidateAssistantTaskNode(node); err != nil {
				return err
			}
		}
	}

	if p.Cron != "" && p.IntervalSec > 0 {
		return fmt.Errorf("Cron 表达式和触发间隔只能设置一个")
	}
	if p.Cron == "" && p.IntervalSec <= 0 {
		return fmt.Errorf("必须设置 Cron 表达式或触发间隔")
	}
	if p.IntervalSec != 0 {
		if p.IntervalSec < MinSchedulePlanIntervalSec {
			return fmt.Errorf("触发间隔至少 %d 秒", MinSchedulePlanIntervalSec)
		}
		if p.IntervalSec > MaxSchedulePlanIntervalSec {
			return fmt.Errorf("触发间隔不能超过 %d 秒", MaxSchedulePlanIntervalSec)
		}
	}
	if p.Cron != "" {
		schedule, err := cronexpr.Parse(p.Cron)
		if err != nil {
			return fmt.Errorf("Cron 表达式无效: %v", err)
		}
		if _, err := schedule.Next(time.Now().UTC()); err != nil {
			return fmt.Errorf("Cron 表达式在未来一年内没有可触发时间")
		}
	}

	p.Timezone = strings.TrimSpace(p.Timezone)
	if p.Timezone == "" {
		p.Timezone = SchedulePlanTimezone
	}
	if p.Timezone != SchedulePlanTimezone {
		return fmt.Errorf("计划时区仅支持 %s", SchedulePlanTimezone)
	}

	if p.Parameters == nil {
		p.Parameters = []SchedulePlanParameter{}
	}
	if len(p.Parameters) > MaxSchedulePlanParameters {
		return fmt.Errorf("计划参数数量超过上限 %d", MaxSchedulePlanParameters)
	}
	known := map[string]bool{}
	for i := range p.Parameters {
		param := &p.Parameters[i]
		param.Name = strings.TrimSpace(param.Name)
		param.Label = strings.TrimSpace(param.Label)
		param.Type = strings.ToLower(strings.TrimSpace(param.Type))
		param.Default = strings.TrimSpace(param.Default)
		param.SecretRef = strings.TrimSpace(param.SecretRef)
		if param.Type == "" {
			param.Type = "string"
		}
		if !schedulePlanParameterName.MatchString(param.Name) || known[param.Name] {
			return fmt.Errorf("参数名必须唯一，以字母开头，使用字母、数字或下划线")
		}
		if param.Label == "" {
			param.Label = param.Name
		}
		if len(param.Label) > 120 {
			return fmt.Errorf("参数 %s 的显示名称不能超过 120 字节", param.Name)
		}
		if param.SecretRef == "" && param.Secret && param.Default != "" && strings.HasPrefix(param.Default, "${secret:") {
			param.SecretRef, param.Default = param.Default, ""
		}
		if param.SecretRef != "" {
			ref, ok := NormalizeSchedulePlanSecretRef(param.SecretRef)
			if !ok {
				return fmt.Errorf("参数 %s 的秘密引用格式无效", param.Name)
			}
			param.Secret = true
			param.SecretRef = ref
			secretName, ok := SchedulePlanSecretName(ref)
			if !ok {
				return fmt.Errorf("参数 %s 的秘密引用格式无效", param.Name)
			}
			if err := ValidateProjectCredentialVariable(secretName); err != nil {
				return fmt.Errorf("参数 %s 的秘密引用名称无效或由沙箱保留", param.Name)
			}
			if param.Default != "" && param.Default != ref {
				return fmt.Errorf("参数 %s 是秘密参数，不能填写明文默认值", param.Name)
			}
			param.Default = ""
		}
		if param.Secret {
			if param.Type != "string" {
				return fmt.Errorf("秘密参数 %s 的类型必须为 string", param.Name)
			}
			if param.SecretRef == "" {
				return fmt.Errorf("秘密参数 %s 必须提供秘密引用，不能填写明文默认值", param.Name)
			}
			param.Default = ""
		} else if _, err := normalizeScheduleParameter(ScheduleParameter{Name: param.Name, Label: param.Label, Type: param.Type, Required: param.Required, Default: param.Default}, param.Default, false); err != nil {
			return fmt.Errorf("参数 %s: %v", param.Name, err)
		}
		known[param.Name] = true
	}
	if err := ValidateSchedulePlanBindings(*p); err != nil {
		return err
	}
	if strings.TrimSpace(p.ConcurrencyPolicy) == "" {
		p.ConcurrencyPolicy = ConcurrencyPolicySkip
	}
	p.ConcurrencyPolicy = strings.ToLower(strings.TrimSpace(p.ConcurrencyPolicy))
	switch p.ConcurrencyPolicy {
	case ConcurrencyPolicySkip, ConcurrencyPolicyQueue, ConcurrencyPolicyCancelPrevious:
	default:
		return fmt.Errorf("并发策略必须为 skip、queue 或 cancel_previous")
	}
	if p.MaxConcurrent == 0 {
		p.MaxConcurrent = DefaultSchedulePlanMaxConcurrent
	}
	if p.MaxConcurrent < 1 || p.MaxConcurrent > MaxSchedulePlanConcurrent {
		return fmt.Errorf("maxConcurrent 必须为 1–%d", MaxSchedulePlanConcurrent)
	}
	if p.TimeoutMinutes == 0 {
		p.TimeoutMinutes = DefaultSchedulePlanTimeoutMinutes
	}
	timeout, err := NormalizeScheduleTimeoutMinutes(p.TimeoutMinutes)
	if err != nil {
		return fmt.Errorf("计划超时必须为 1–240 分钟")
	}
	p.TimeoutMinutes = timeout
	if p.ArchivedAt != nil {
		p.Enabled = false
		p.NextRunAt = nil
	}
	return nil
}

// NextSchedulePlanRunAt computes the next fire time strictly after now. A
// disabled or archived plan has no next run.
func NextSchedulePlanRunAt(p SchedulePlan, now time.Time) (time.Time, bool) {
	if !p.Enabled || p.ArchivedAt != nil {
		return time.Time{}, false
	}
	now = now.UTC()
	if p.Cron != "" {
		next, err := cronexpr.Next(p.Cron, now)
		if err != nil {
			return time.Time{}, false
		}
		return next.UTC(), true
	}
	if p.IntervalSec <= 0 {
		return time.Time{}, false
	}
	interval := time.Duration(p.IntervalSec) * time.Second
	anchor := p.EnabledAt
	if anchor.IsZero() {
		anchor = p.CreatedAt
	}
	if anchor.IsZero() || anchor.After(now) {
		if anchor.After(now) {
			return anchor.UTC(), true
		}
		return now.Add(interval).UTC(), true
	}
	anchor = anchor.UTC()
	elapsed := now.Sub(anchor)
	steps := elapsed/interval + 1
	return anchor.Add(steps * interval).UTC(), true
}

// PreviewSchedulePlanTrigger computes the next fire times for a validated
// trigger. It does not persist or mutate a plan.
func PreviewSchedulePlanTrigger(cron string, intervalSec int, after time.Time, count int) (SchedulePlanPreview, error) {
	cron = strings.TrimSpace(cron)
	if count <= 0 {
		count = 3
	}
	if count > 10 {
		count = 10
	}
	after = after.UTC()
	preview := SchedulePlanPreview{Timezone: SchedulePlanTimezone, Next: make([]time.Time, 0, count)}
	switch {
	case cron != "" && intervalSec > 0:
		return preview, fmt.Errorf("Cron 表达式和触发间隔只能设置一个")
	case cron != "":
		preview.TriggerType = "cron"
		schedule, err := cronexpr.Parse(cron)
		if err != nil {
			return preview, fmt.Errorf("Cron 表达式无效: %v", err)
		}
		cursor := after
		for i := 0; i < count; i++ {
			next, err := schedule.Next(cursor)
			if err != nil {
				return preview, fmt.Errorf("Cron 表达式在未来一年内没有可触发时间")
			}
			next = next.UTC()
			preview.Next = append(preview.Next, next)
			cursor = next
		}
	case intervalSec > 0:
		if intervalSec < MinSchedulePlanIntervalSec || intervalSec > MaxSchedulePlanIntervalSec {
			return preview, fmt.Errorf("触发间隔必须为 %d–%d 秒", MinSchedulePlanIntervalSec, MaxSchedulePlanIntervalSec)
		}
		preview.TriggerType = "interval"
		cursor := after
		for i := 0; i < count; i++ {
			cursor = cursor.Add(time.Duration(intervalSec) * time.Second)
			preview.Next = append(preview.Next, cursor.UTC())
		}
	default:
		return preview, fmt.Errorf("必须设置 Cron 表达式或触发间隔")
	}
	return preview, nil
}
