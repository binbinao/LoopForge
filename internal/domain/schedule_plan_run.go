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

	SchedulePlanRunStatusPending = "pending"
	SchedulePlanRunStatusRunning = "running"
	SchedulePlanRunStatusQueued  = "queued"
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
	ID                string            `json:"id"`
	PlanID            string            `json:"planId"`
	ProjectID         string            `json:"projectId"`
	PlanRevision      int               `json:"planRevision"`
	WorkflowID        string            `json:"workflowId"`
	PlanSnapshot      SchedulePlan      `json:"planSnapshot"`
	TriggerOrigin     string            `json:"triggerOrigin"`
	TriggerKey        string            `json:"triggerKey,omitempty"`
	IdempotencyKey    string            `json:"idempotencyKey,omitempty"`
	ScheduledFor      *time.Time        `json:"scheduledFor,omitempty"`
	Parameters        map[string]string `json:"parameters,omitempty"`
	RunID             string            `json:"runId,omitempty"`
	Status            string            `json:"status"`
	SkipReason        string            `json:"skipReason,omitempty"`
	QueueReason       string            `json:"queueReason,omitempty"`
	QueuedAt          *time.Time        `json:"queuedAt,omitempty"`
	QueueSeq          int64             `json:"queueSeq,omitempty"`
	Error             string            `json:"error,omitempty"`
	RequestedByUserID int64             `json:"requestedByUserId,omitempty"`
	RunAsUserID       int64             `json:"runAsUserId,omitempty"`
	LeaseOwner        string            `json:"leaseOwner,omitempty"`
	LeaseUntil        *time.Time        `json:"leaseUntil,omitempty"`
	Attempts          int               `json:"attempts,omitempty"`
	StartedAt         *time.Time        `json:"startedAt,omitempty"`
	FinishedAt        *time.Time        `json:"finishedAt,omitempty"`
	CreatedAt         time.Time         `json:"createdAt"`
	UpdatedAt         time.Time         `json:"updatedAt"`
	Revision          int               `json:"revision"`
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

// ResolveSchedulePlanRunParameters merges declared defaults with trigger
// overrides. Secret parameters never receive plaintext values: an override
// must already be a secret reference. Unknown parameter names are rejected.
func ResolveSchedulePlanRunParameters(plan SchedulePlan, overrides map[string]string) (map[string]string, error) {
	declared := make(map[string]SchedulePlanParameter, len(plan.Parameters))
	for _, p := range plan.Parameters {
		name := strings.TrimSpace(p.Name)
		if name == "" {
			continue
		}
		declared[name] = p
	}
	out := make(map[string]string)
	for name, p := range declared {
		if p.Secret || strings.TrimSpace(p.SecretRef) != "" {
			continue
		}
		if p.Default != "" {
			out[name] = p.Default
		}
	}
	for rawName, value := range overrides {
		name := strings.TrimSpace(rawName)
		p, ok := declared[name]
		if !ok {
			return nil, fmt.Errorf("未知的计划参数 %q", name)
		}
		value = strings.TrimSpace(value)
		if p.Secret || strings.TrimSpace(p.SecretRef) != "" {
			if value == "" {
				delete(out, name)
				continue
			}
			ref, ok := NormalizeSchedulePlanSecretRef(value)
			if !ok {
				return nil, fmt.Errorf("机密参数 %q 只接受机密引用，不接受明文", name)
			}
			out[name] = ref
			continue
		}
		if value == "" {
			delete(out, name)
			continue
		}
		out[name] = value
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

// SchedulePlanRunInput derives a deterministic LOOP input from the frozen
// plan snapshot. Manual callers may supply an explicit input.
func SchedulePlanRunInput(plan SchedulePlan) string {
	if input := strings.TrimSpace(plan.Description); input != "" {
		return input
	}
	return strings.TrimSpace(plan.Name)
}
