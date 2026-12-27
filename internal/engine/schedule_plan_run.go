package engine

import (
	"context"
	"fmt"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/locale"
)

// StartSchedulePlanRun starts a normal LOOP run from the frozen plan snapshot
// stored on the schedule plan run ledger. The run ID is derived from the
// ledger ID, so retry/recovery after a crash returns the already-created run
// instead of starting a second one. Plan linkage is stamped before persistence.
func (e *Engine) StartSchedulePlanRun(ctx context.Context, launch domain.SchedulePlanLaunch) (domain.Run, error) {
	plan := launch.Plan
	if strings.TrimSpace(plan.ID) == "" || strings.TrimSpace(plan.ProjectID) == "" {
		return domain.Run{}, fmt.Errorf("schedule plan snapshot is incomplete")
	}
	if strings.TrimSpace(launch.PlanRunID) == "" {
		return domain.Run{}, fmt.Errorf("schedule plan run id is required")
	}
	runID := domain.SchedulePlanRunRunID(launch.PlanRunID)
	if existing, ok := e.repo.RunState(runID); ok {
		return existing, nil
	}
	wf := plan.WorkflowSnapshot
	if strings.TrimSpace(wf.ID) == "" {
		wf.ID = plan.WorkflowID
	}
	if strings.TrimSpace(wf.ID) != strings.TrimSpace(plan.WorkflowID) {
		return domain.Run{}, fmt.Errorf("schedule plan workflow snapshot does not match workflow %s", plan.WorkflowID)
	}
	if strings.TrimSpace(wf.ProjectID) == "" {
		wf.ProjectID = plan.ProjectID
	}
	if strings.TrimSpace(plan.ProjectID) != "" && strings.TrimSpace(wf.ProjectID) != "" && strings.TrimSpace(wf.ProjectID) != strings.TrimSpace(plan.ProjectID) {
		return domain.Run{}, fmt.Errorf("schedule plan workflow snapshot belongs to another project")
	}
	runAs := plan.RunAsUserID
	if runAs <= 0 {
		runAs = plan.OwnerUserID
	}
	if runAs <= 0 {
		runAs = launch.RequestedByUserID
	}
	resolvedParameters, err := domain.ResolveSchedulePlanRunParameters(plan, launch.Parameters)
	if err != nil {
		return domain.Run{}, err
	}
	wf.SchedulePlanInputs = domain.SchedulePlanRunInputsSnapshot(plan, resolvedParameters)
	executionContext := domain.TelemetryContext{
		ProjectID:         strings.TrimSpace(plan.ProjectID),
		ResponsibleUserID: runAs,
		TraceID:           strings.TrimSpace(launch.TraceID),
	}
	input := strings.TrimSpace(launch.Input)
	if input == "" {
		input = domain.SchedulePlanRunInput(plan)
	}
	timeoutMinutes := plan.TimeoutMinutes
	if timeoutMinutes <= 0 {
		timeoutMinutes = domain.DefaultSchedulePlanTimeoutMinutes
	}
	if normalized, err := domain.NormalizeScheduleTimeoutMinutes(timeoutMinutes); err == nil {
		timeoutMinutes = normalized
	}
	deadline := e.clockNow().Add(time.Duration(timeoutMinutes) * time.Minute)
	seed := func(r *domain.Run) {
		r.SchedulePlanID = plan.ID
		r.SchedulePlanRunID = launch.PlanRunID
		r.SchedulePlanRevision = plan.Revision
		r.TriggerOrigin = launch.TriggerOrigin
		r.PlanTimeoutMinutes = timeoutMinutes
		r.PlanDeadline = deadline
		if launch.ScheduledFor != nil {
			scheduledFor := launch.ScheduledFor.UTC()
			r.ScheduledFor = &scheduledFor
		}
	}
	return e.startWorkflowDefinitionSeededWithOptions(ctx, wf, input, nil, executionContext, false, seed, runStartOptions{runID: runID})
}

// FailSchedulePlanRunDeadline fails a linked run that exceeded the plan's
// persisted maximum duration. It returns handled=false when another live
// worker owns the run, so the caller can fall back to the cancel control path.
func (e *Engine) FailSchedulePlanRunDeadline(runID string) (bool, error) {
	current, ok := e.repo.RunState(runID)
	if !ok || domain.TerminalRunStatus(current.Status) {
		return true, nil
	}
	if isLiveStatus(current.Status) && !e.ownsRun(current) {
		if strings.TrimSpace(current.OwnerInstanceID) != "" && current.LeaseUntil.After(time.Now().UTC()) {
			return false, nil
		}
		leased, err := e.acquireLease(current)
		if err != nil {
			return false, nil
		}
		current = leased
		defer func() {
			_ = e.repo.ReleaseRunLease(runID, e.instanceID, current.Generation)
		}()
	}
	e.stopRunScheduler(runID)
	for _, nr := range current.Nodes {
		if nr != nil && strings.TrimSpace(nr.ChildRunID) != "" {
			_ = e.Cancel(nr.ChildRunID)
		}
	}
	e.cancelRunnerTasksForRun(runID)
	lang := locale.Language(current.ExecutionContext.Language)
	msg := lang.Text("计划运行超过最大执行时长", "Schedule plan run exceeded its maximum duration")
	if !current.PlanDeadline.IsZero() {
		msg = fmt.Sprintf("%s（截止 %s）", msg, current.PlanDeadline.UTC().Format("2006-01-02T15:04:05Z07:00"))
	}
	generation := current.Generation
	updated := e.updateRunAt(runID, false, func(r *domain.Run) {
		if r.Generation != generation || domain.TerminalRunStatus(r.Status) {
			return
		}
		now := e.clockNow()
		wf := workflowForRun(e.repo, *r)
		for _, node := range wf.Nodes {
			nr := r.Nodes[node.ID]
			if nr == nil {
				continue
			}
			switch nr.Status {
			case "running", "pending_input", "retrying", "waiting_approval", "pending":
				if nr.Status == "running" {
					recordNodeAttemptAt(nr, nr.Attempt, "timeout", ErrNodeTimeout, true, now)
				}
				nr.Status = "failed"
				nr.Error = msg
				nr.RecoveryState = domain.RunRecoveryNone
				nr.RetryBackoffUntil = time.Time{}
				nr.FinishedAt = now
				nr.Activity = ""
				e.event(r, node.ID, "node.failed", msg)
			}
		}
		r.Status = "failed"
		e.event(r, "", "run.failed", msg)
		domain.SyncRunFailureSummary(wf, r)
	})
	return updated, nil
}

// CancelSchedulePlanRun cancels a run linked from a plan ledger. It uses the
// normal cancel path for live workers and settles an unowned control-plane row
// that has no worker process to acknowledge the control flag.
func (e *Engine) CancelSchedulePlanRun(runID string) error {
	runID = strings.TrimSpace(runID)
	if runID == "" {
		return nil
	}
	if err := e.Cancel(runID); err != nil {
		current, ok := e.repo.RunState(runID)
		if !ok || domain.TerminalRunStatus(current.Status) {
			return nil
		}
		if !isLiveStatus(current.Status) || strings.TrimSpace(current.OwnerInstanceID) != "" {
			return err
		}
	}
	current, ok := e.repo.RunState(runID)
	if !ok {
		return nil
	}
	if isLiveStatus(current.Status) && strings.TrimSpace(current.OwnerInstanceID) == "" {
		lang := locale.Language(current.ExecutionContext.Language)
		e.forceTerminate(runID, "cancelled", lang.Text("流水线已取消", "Pipeline cancelled"))
		e.publish(runID)
	}
	return nil
}
