package domain

import (
	"fmt"
	"strings"
	"time"
)

// SchedulePlanRun trigger origins mirror the existing schedule contracts.
const (
	SchedulePlanTriggerOriginTimer  = "timer"
	SchedulePlanTriggerOriginManual = "manual_run"

	SchedulePlanRunStatusPending         = "pending"
	SchedulePlanRunStatusRunning         = "running"
	SchedulePlanRunStatusWaitingApproval = "waiting_approval"
	SchedulePlanRunStatusRetrying        = "retrying"
	SchedulePlanRunStatusQueued          = "queued"
	// SchedulePlanRunStatusCancelling is the durable intent state for a
	// displaced or explicitly cancelled trigger whose linked run has not yet
	// been confirmed cancelled. It is intentionally non-terminal so recovery
	// can retry cancellation without rewriting a terminal ledger row.
	SchedulePlanRunStatusCancelling = "cancelling"
	SchedulePlanRunStatusSucceeded  = "succeeded"
	SchedulePlanRunStatusFailed     = "failed"
	SchedulePlanRunStatusCancelled  = "cancelled"
	SchedulePlanRunStatusSkipped    = "skipped"

	SchedulePlanRunSkipMissedGrace    = "missed_grace"
	SchedulePlanRunSkipMaxConcurrent  = "max_concurrent"
	SchedulePlanRunQueueMaxConcurrent = "max_concurrent"

	MaxSchedulePlanRunIdempotencyKeyLength = 200
)

// SchedulePlanRun is the durable trigger ledger for a schedule plan. A timer
// trigger is identified by its plan and scheduled fire time; a manual trigger
// is identified by the caller's idempotency key. The unique database key on
// (plan_id, trigger_key) is the final at-most-once guarantee and both timer
// and manual creation settle it inside the same transaction that advances the
// plan's next fire time or creates the manual request.
type SchedulePlanRun struct {
	ID                string                  `json:"id"`
	PlanID            string                  `json:"planId"`
	ProjectID         string                  `json:"projectId"`
	PlanRevision      int                     `json:"planRevision"`
	WorkflowID        string                  `json:"workflowId"`
	PlanSnapshot      SchedulePlan            `json:"planSnapshot"`
	TriggerOrigin     string                  `json:"triggerOrigin"`
	TriggerKey        string                  `json:"triggerKey,omitempty"`
	IdempotencyKey    string                  `json:"idempotencyKey,omitempty"`
	ScheduledFor      *time.Time              `json:"scheduledFor,omitempty"`
	Parameters        map[string]string       `json:"parameters,omitempty"`
	RunID             string                  `json:"runId,omitempty"`
	Status            string                  `json:"status"`
	SkipReason        string                  `json:"skipReason,omitempty"`
	QueueReason       string                  `json:"queueReason,omitempty"`
	QueuedAt          *time.Time              `json:"queuedAt,omitempty"`
	QueueSeq          int64                   `json:"queueSeq,omitempty"`
	Error             string                  `json:"error,omitempty"`
	RootCauseNodeID   string                  `json:"rootCauseNodeId,omitempty"`
	BlockedNodeIDs    []string                `json:"blockedNodeIds,omitempty"`
	RequestedByUserID int64                   `json:"requestedByUserId,omitempty"`
	RunAsUserID       int64                   `json:"runAsUserId,omitempty"`
	LeaseOwner        string                  `json:"leaseOwner,omitempty"`
	LeaseUntil        *time.Time              `json:"leaseUntil,omitempty"`
	Attempts          int                     `json:"attempts,omitempty"`
	StartedAt         *time.Time              `json:"startedAt,omitempty"`
	FinishedAt        *time.Time              `json:"finishedAt,omitempty"`
	CreatedAt         time.Time               `json:"createdAt"`
	UpdatedAt         time.Time               `json:"updatedAt"`
	Revision          int                     `json:"revision"`
	PlanName          string                  `json:"planName,omitempty"`
	Notifications     []NotificationBinding   `json:"notifications,omitempty"`
	TraceID           string                  `json:"traceId,omitempty"`
	Usage             TokenUsage              `json:"usage"`
	NodeUsage         []SchedulePlanNodeUsage `json:"nodeUsage,omitempty"`
}

// SchedulePlanRunStatusForRun maps a live Run onto the plan ledger status
// operators see. Waiting runs distinguish human approval gates from retry
// backoff so the two parked states are not conflated.
func SchedulePlanRunStatusForRun(run Run) string {
	switch run.Status {
	case "waiting":
		if run.HasWaitingApprovalNode() {
			return SchedulePlanRunStatusWaitingApproval
		}
		if run.HasRetryingNode() {
			return SchedulePlanRunStatusRetrying
		}
		return SchedulePlanRunStatusWaitingApproval
	case "running":
		return SchedulePlanRunStatusRunning
	default:
		return run.Status
	}
}

func SchedulePlanRunTerminal(status string) bool {
	switch strings.TrimSpace(status) {
	case SchedulePlanRunStatusSucceeded, SchedulePlanRunStatusFailed, SchedulePlanRunStatusCancelled, SchedulePlanRunStatusSkipped:
		return true
	default:
		return false
	}
}

func (r SchedulePlanRun) Terminal() bool {
	return SchedulePlanRunTerminal(r.Status)
}

// SchedulePlanLaunch is the frozen input handed to the run engine. The
// engine creates a normal LOOP run from Plan.WorkflowSnapshot and records the
// plan linkage on the Run.
type SchedulePlanLaunch struct {
	Plan              SchedulePlan
	PlanRunID         string
	TriggerOrigin     string
	ScheduledFor      *time.Time
	Parameters        map[string]string
	RequestedByUserID int64
	Input             string
	TraceID           string
}

// SchedulePlanRunRunID derives the normal Run ID from the ledger ID. The
// deterministic mapping is what lets a crash-recovery retry find and reuse
// the already-created Run instead of executing twice.
func SchedulePlanRunRunID(planRunID string) string {
	return "run-" + strings.TrimSpace(planRunID)
}

func TimerSchedulePlanRunTriggerKey(scheduledFor time.Time) string {
	return "timer:" + scheduledFor.UTC().Format(time.RFC3339Nano)
}

func ManualSchedulePlanRunTriggerKey(idempotencyKey string) string {
	return "manual:" + strings.TrimSpace(idempotencyKey)
}

// RetrySchedulePlanRunTriggerKey scopes an idempotency key to one source
// ledger so repeated retries of the same failed run return the same new run
// while retries of different runs never collide.
func RetrySchedulePlanRunTriggerKey(sourceID, idempotencyKey string) string {
	return "retry:" + strings.TrimSpace(sourceID) + ":" + strings.TrimSpace(idempotencyKey)
}

// ResolveSchedulePlanRunParameters merges declared defaults with trigger
// overrides and validates required/type rules. Secret parameters never
// receive plaintext values: only canonical ${secret:NAME} references are
// persisted in the trigger snapshot. Unknown names are rejected.
func ResolveSchedulePlanRunParameters(plan SchedulePlan, overrides map[string]string) (map[string]string, error) {
	declared := make(map[string]SchedulePlanParameter, len(plan.Parameters))
	for _, p := range plan.Parameters {
		p.Name = strings.TrimSpace(p.Name)
		if p.Name == "" {
			continue
		}
		declared[p.Name] = p
	}
	for rawName, value := range overrides {
		name := strings.TrimSpace(rawName)
		if _, ok := declared[name]; !ok {
			return nil, fmt.Errorf("未知的计划参数 %q", name)
		}
		if p := declared[name]; !(p.Secret || strings.TrimSpace(p.SecretRef) != "") {
			if strings.TrimSpace(value) == "" {
				continue
			}
			if _, err := normalizeScheduleParameter(ScheduleParameter{Name: p.Name, Label: p.Label, Type: p.Type, Required: p.Required}, value, false); err != nil {
				return nil, fmt.Errorf("参数 %q: %v", p.Name, err)
			}
		}
	}
	out := make(map[string]string)
	for _, p := range plan.Parameters {
		name := strings.TrimSpace(p.Name)
		if name == "" {
			continue
		}
		raw, overridden := overrides[name]
		raw = strings.TrimSpace(raw)
		if raw == "" {
			// Tolerate whitespace around override keys supplied by callers.
			for key, value := range overrides {
				if strings.TrimSpace(key) == name && strings.TrimSpace(value) != "" {
					raw, overridden = strings.TrimSpace(value), true
					break
				}
			}
		}
		if p.Secret || strings.TrimSpace(p.SecretRef) != "" {
			ref := strings.TrimSpace(p.SecretRef)
			if overridden && raw != "" {
				normalized, ok := NormalizeSchedulePlanSecretRef(raw)
				if !ok {
					return nil, fmt.Errorf("机密参数 %q 只接受机密引用，不接受明文", name)
				}
				ref = normalized
			}
			if ref == "" {
				if p.Required {
					return nil, fmt.Errorf("必填机密参数 %q 缺少秘密引用", name)
				}
				continue
			}
			normalized, ok := NormalizeSchedulePlanSecretRef(ref)
			if !ok {
				return nil, fmt.Errorf("机密参数 %q 的秘密引用格式无效", name)
			}
			out[name] = normalized
			continue
		}
		value := raw
		if !overridden || value == "" {
			value = p.Default
		}
		normalized, err := normalizeScheduleParameter(ScheduleParameter{Name: p.Name, Label: p.Label, Type: p.Type, Required: p.Required, Default: p.Default}, value, true)
		if err != nil {
			return nil, fmt.Errorf("参数 %q: %v", name, err)
		}
		if normalized != "" {
			out[name] = normalized
		}
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

// SchedulePlanRunInputsSnapshot builds the redacted parameter snapshot frozen
// onto a run. Secret entries are stored as canonical references only.
func SchedulePlanRunInputsSnapshot(plan SchedulePlan, resolved map[string]string) *SchedulePlanRunInputs {
	if len(plan.Parameters) == 0 && len(resolved) == 0 {
		return nil
	}
	snapshot := &SchedulePlanRunInputs{
		Definitions: append([]SchedulePlanParameter(nil), plan.Parameters...),
	}
	if len(resolved) > 0 {
		snapshot.Parameters = make(map[string]string, len(resolved))
		for key, value := range resolved {
			snapshot.Parameters[key] = value
		}
	}
	for i := range snapshot.Definitions {
		p := &snapshot.Definitions[i]
		if p.Secret || p.SecretRef != "" {
			if ref, ok := NormalizeSchedulePlanSecretRef(p.SecretRef); ok {
				p.SecretRef = ref
			}
			p.Default = ""
		}
	}
	return snapshot
}

// SchedulePlanSecretName extracts the secret name from a canonical reference.
func SchedulePlanSecretName(ref string) (string, bool) {
	normalized, ok := NormalizeSchedulePlanSecretRef(ref)
	if !ok {
		return "", false
	}
	return strings.TrimSuffix(strings.TrimPrefix(normalized, "${secret:"), "}"), true
}

// ResolveSchedulePlanExecutionParameters resolves the frozen parameter schema
// and snapshot into runtime values. Non-secret values stay as stored; secret
// references are resolved through lookup only at execution time. The returned
// values map contains secrets for execution, so callers must never persist it.
func ResolveSchedulePlanExecutionParameters(inputs *SchedulePlanRunInputs, lookup func(string) (string, bool)) (values map[string]string, secrets map[string]string, err error) {
	values = make(map[string]string)
	if inputs == nil {
		return values, nil, nil
	}
	secrets = make(map[string]string)
	for _, p := range inputs.Definitions {
		name := strings.TrimSpace(p.Name)
		if name == "" {
			continue
		}
		stored := ""
		if inputs.Parameters != nil {
			stored = strings.TrimSpace(inputs.Parameters[name])
		}
		if p.Secret || strings.TrimSpace(p.SecretRef) != "" {
			ref := stored
			if ref == "" {
				ref = strings.TrimSpace(p.SecretRef)
			}
			normalized, ok := NormalizeSchedulePlanSecretRef(ref)
			if !ok {
				if p.Required {
					return nil, nil, fmt.Errorf("必填机密参数 %q 缺少秘密引用", name)
				}
				values[name] = ""
				continue
			}
			secretName, ok := SchedulePlanSecretName(normalized)
			if !ok {
				return nil, nil, fmt.Errorf("机密参数 %q 的秘密引用格式无效", name)
			}
			value, ok := lookup(secretName)
			if !ok || value == "" {
				return nil, nil, fmt.Errorf("机密参数 %q 引用的秘密 %s 未配置", name, secretName)
			}
			values[name] = value
			secrets[name] = value
			continue
		}
		value := stored
		if value == "" {
			value = p.Default
		}
		normalized, err := normalizeScheduleParameter(ScheduleParameter{Name: p.Name, Label: p.Label, Type: p.Type, Required: p.Required, Default: p.Default}, value, true)
		if err != nil {
			return nil, nil, fmt.Errorf("参数 %q: %v", name, err)
		}
		values[name] = normalized
	}
	return values, secrets, nil
}

// SchedulePlanRunInput derives a deterministic LOOP input from the frozen
// plan snapshot. Manual callers may supply an explicit input.
func SchedulePlanRunInput(plan SchedulePlan) string {
	if input := strings.TrimSpace(plan.Description); input != "" {
		return input
	}
	return strings.TrimSpace(plan.Name)
}
