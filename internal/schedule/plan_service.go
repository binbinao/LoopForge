package schedule

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
)

const (
	DefaultPlanLeaseTTL     = 30 * time.Second
	DefaultPlanTickInterval = 5 * time.Second
	DefaultPlanCatchUpGrace = 5 * time.Minute
)

// PlanRunLauncher is the run engine seam used by the plan scheduler. The real
// engine starts a normal LOOP run from the frozen plan snapshot with a
// deterministic run ID; tests inject a fake launcher.
type PlanRunLauncher interface {
	StartSchedulePlanRun(ctx context.Context, launch domain.SchedulePlanLaunch) (domain.Run, error)
}

type planRunCanceller interface {
	CancelSchedulePlanRun(runID string) error
}

// planRunDeadlineStopper lets the run engine fail a run that exceeded the plan
// maximum duration with an explicit timeout root cause. Fake launchers used by
// tests may omit it; the service then falls back to the normal cancel seam.
type planRunDeadlineStopper interface {
	FailSchedulePlanRunDeadline(runID string) (bool, error)
}

// planRunResumer lets a scheduler tick wake runs parked on retry backoff once
// their persisted deadline is due, even without waiting for the engine's own
// recovery poll.
type planRunResumer interface {
	ResumeInterruptedRuns() []string
}

type PlanServiceOptions struct {
	InstanceID   string
	LeaseTTL     time.Duration
	TickInterval time.Duration
	CatchUpGrace time.Duration
	Now          func() time.Time
	Notifier     PlanRunNotifier
}

type PlanTickResult struct {
	Triggered int
	Queued    int
	Skipped   int
	Recovered int
	Failed    int
}

// PlanService is the independent schedule plan trigger ledger service. It is
// decoupled from the legacy ScheduleJob scheduler: due plans are claimed in
// the database, ledger rows are inserted with a unique trigger key in the same
// transaction that advances NextRunAt, and the normal LOOP run is created
// deterministically from the frozen snapshot.
type PlanService struct {
	repo         *repo.Store
	launcher     PlanRunLauncher
	notifier     PlanRunNotifier
	instanceID   string
	leaseTTL     time.Duration
	tickInterval time.Duration
	catchUpGrace time.Duration
	now          func() time.Time

	mu     sync.Mutex
	stopCh chan struct{}
	done   chan struct{}
}

func NewPlanService(st *repo.Store, launcher PlanRunLauncher, opts PlanServiceOptions) *PlanService {
	host, _ := os.Hostname()
	instanceID := strings.TrimSpace(opts.InstanceID)
	if instanceID == "" {
		instanceID = fmt.Sprintf("%s-%d", host, os.Getpid())
	}
	leaseTTL := opts.LeaseTTL
	if leaseTTL <= 0 {
		leaseTTL = DefaultPlanLeaseTTL
	}
	tickInterval := opts.TickInterval
	if tickInterval <= 0 {
		tickInterval = DefaultPlanTickInterval
	}
	grace := opts.CatchUpGrace
	if grace < 0 {
		grace = 0
	}
	if opts.CatchUpGrace == 0 {
		grace = DefaultPlanCatchUpGrace
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	} else if setter, ok := launcher.(interface{ SetClock(func() time.Time) }); ok {
		setter.SetClock(now)
	}
	notifier := opts.Notifier
	if notifier == nil {
		notifier = repoPlanNotifier{repo: st}
	}
	return &PlanService{
		repo: st, launcher: launcher, notifier: notifier, instanceID: instanceID,
		leaseTTL: leaseTTL, tickInterval: tickInterval, catchUpGrace: grace, now: now,
	}
}

func (p *PlanService) InstanceID() string          { return p.instanceID }
func (p *PlanService) Now() time.Time              { return p.now().UTC() }
func (p *PlanService) CatchUpGrace() time.Duration { return p.catchUpGrace }

// Start runs Tick on startup and every TickInterval until the context is
// cancelled or Stop is called. Only one loop is started per service.
func (p *PlanService) Start(ctx context.Context) {
	p.mu.Lock()
	if p.stopCh != nil {
		p.mu.Unlock()
		return
	}
	stopCh := make(chan struct{})
	done := make(chan struct{})
	p.stopCh, p.done = stopCh, done
	p.mu.Unlock()
	go func() {
		defer close(done)
		if ctx == nil {
			ctx = context.Background()
		}
		_, _ = p.Tick(ctx)
		ticker := time.NewTicker(p.tickInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-stopCh:
				return
			case <-ticker.C:
				if _, err := p.Tick(ctx); err != nil {
					log.Printf("schedule plan tick: %v", err)
				}
			}
		}
	}()
}

func (p *PlanService) Stop() {
	p.mu.Lock()
	stopCh, done := p.stopCh, p.done
	p.stopCh, p.done = nil, nil
	p.mu.Unlock()
	if stopCh != nil {
		close(stopCh)
		<-done
	}
}

// Tick claims due plans and recovers pending ledger rows. It is exported so
// tests and operators can drive a deterministic tick without waiting on the
// background loop.
func (p *PlanService) Tick(ctx context.Context) (result PlanTickResult, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	started := p.now().UTC()
	tickTrace := domain.NewTraceID()
	defer func() {
		p.recordTickEvent(started, result, err, tickTrace)
	}()
	p.syncRunningLedgers()
	if resumer, ok := p.launcher.(planRunResumer); ok {
		for _, runID := range resumer.ResumeInterruptedRuns() {
			if ledger, ok := p.repo.SchedulePlanRunByRunID(runID); ok {
				p.recordRunRecovered(ledger, "interrupted_run_resumed")
			} else {
				p.recordPlanEvent(domain.SchedulePlanEvent{
					Type: domain.SchedulePlanEventRunRecovered, Phase: "recovery", RunID: runID, TraceID: runID,
					MetricName: domain.SchedulePlanMetricRunsRecovered, MetricValue: 1, MetricUnit: "count",
					Message: "interrupted run resumed", Attributes: map[string]string{"runId": runID, "reason": "interrupted_run_resumed"},
				})
			}
		}
	}
	if err = p.recoverCancellingLedgers(); err != nil {
		return result, err
	}
	if err = p.cleanupTerminalCancelledRuns(); err != nil {
		return result, err
	}
	now := p.now().UTC()
	pending, err := p.repo.ClaimPendingSchedulePlanRuns(now, p.instanceID, p.leaseTTL)
	if err != nil {
		return result, err
	}
	for _, ledger := range pending {
		result.Recovered++
		p.recordRunRecovered(ledger, "pending_ledger_recovered")
		if p.materializeLeased(ctx, ledger) {
			result.Failed++
		}
	}
	now = p.now().UTC()
	queued, err := p.repo.DrainQueuedSchedulePlanRuns(now, p.instanceID, p.leaseTTL)
	if err != nil {
		return result, err
	}
	for _, ledger := range queued {
		result.Triggered++
		if p.materializeLeased(ctx, ledger) {
			result.Failed++
		}
	}
	now = p.now().UTC()
	admissions, err := p.repo.ClaimDueSchedulePlanRunAdmissions(now, p.instanceID, p.leaseTTL, p.catchUpGrace)
	if err != nil {
		return result, err
	}
	for _, admission := range admissions {
		ledger := admission.Ledger
		if !admission.Created {
			if ledger.Status == domain.SchedulePlanRunStatusQueued {
				result.Queued++
			}
			if !ledger.Terminal() && ledger.LeaseOwner != "" && ledger.LeaseOwner != p.instanceID && ledger.LeaseUntil != nil && ledger.LeaseUntil.After(now) {
				p.recordLeaseContention(ledger, "admission_claim_lost")
			}
			continue
		}
		switch ledger.Status {
		case domain.SchedulePlanRunStatusSkipped:
			result.Skipped++
			p.recordRunSkipped(ledger)
		case domain.SchedulePlanRunStatusQueued:
			result.Queued++
			p.recordRunQueued(ledger)
		case domain.SchedulePlanRunStatusPending:
			result.Triggered++
			if err = p.cancelDisplacedLedgers(admission.Cancelled); err != nil {
				_ = p.repo.ReleaseSchedulePlanRunLease(ledger.ID, p.instanceID, p.now().UTC())
				return result, err
			}
			if p.materializeLeased(ctx, ledger) {
				result.Failed++
			}
		}
	}
	return result, nil
}

func (p *PlanService) syncRunningLedgers() {
	ledgers, err := p.repo.RunningSchedulePlanRuns()
	if err != nil {
		return
	}
	for _, ledger := range ledgers {
		p.SyncRun(ledger)
	}
}

// recoverCancellingLedgers replays durable cancellation intent for displaced
// active triggers. The ledger only becomes terminal cancelled after its linked
// run (or deterministic pending run) is confirmed cancelled, so a crash or
// cancellation failure can safely retry on any scheduler instance.
func (p *PlanService) recoverCancellingLedgers() error {
	ledgers, err := p.repo.CancellingSchedulePlanRuns()
	if err != nil {
		return err
	}
	for _, ledger := range ledgers {
		if err := p.cancelLedgerRun(ledger); err != nil {
			return fmt.Errorf("cancel displaced plan run %s: %w", ledger.ID, err)
		}
		cancelled, _, err := p.repo.CancelSchedulePlanRun(ledger.ID, p.now().UTC())
		if err != nil {
			return err
		}
		p.observeLedgerChange(ledger, cancelled, p.linkedRun(ledger), "cancellation_recovered")
	}
	return nil
}

// cleanupTerminalCancelledRuns closes the recovery gap for legacy or
// crash-stranded terminal cancelled ledgers that still point at an active run.
func (p *PlanService) cleanupTerminalCancelledRuns() error {
	ledgers, err := p.repo.CancelledSchedulePlanRunsWithActiveRun(200)
	if err != nil {
		return err
	}
	for _, ledger := range ledgers {
		if err := p.cancelLedgerRun(ledger); err != nil {
			return fmt.Errorf("cancel orphaned run for cancelled plan run %s: %w", ledger.ID, err)
		}
	}
	return nil
}

func (p *PlanService) cancelDisplacedLedgers(displaced []domain.SchedulePlanRun) error {
	for _, ledger := range displaced {
		if err := p.cancelLedgerRun(ledger); err != nil {
			return fmt.Errorf("cancel displaced plan run %s: %w", ledger.ID, err)
		}
		cancelled, _, err := p.repo.CancelSchedulePlanRun(ledger.ID, p.now().UTC())
		if err != nil {
			return err
		}
		p.observeLedgerChange(ledger, cancelled, p.linkedRun(ledger), "cancellation_displaced")
	}
	return nil
}

func (p *PlanService) linkedRun(ledger domain.SchedulePlanRun) domain.Run {
	runID := p.linkedRunID(ledger)
	if runID == "" {
		return domain.Run{}
	}
	run, _ := p.repo.RunState(runID)
	return run
}

func (p *PlanService) linkedRunID(ledger domain.SchedulePlanRun) string {
	if runID := strings.TrimSpace(ledger.RunID); runID != "" {
		if _, ok := p.repo.RunState(runID); ok {
			return runID
		}
	}
	if runID, ok := p.repo.SchedulePlanRunLinkedRunID(ledger.ID); ok {
		return runID
	}
	runID := domain.SchedulePlanRunRunID(ledger.ID)
	if _, ok := p.repo.RunState(runID); ok {
		return runID
	}
	return ""
}

func (p *PlanService) cancelLedgerRun(ledger domain.SchedulePlanRun) error {
	runID := p.linkedRunID(ledger)
	if runID == "" {
		return nil
	}
	run, ok := p.repo.RunState(runID)
	if !ok || domain.TerminalRunStatus(run.Status) {
		return nil
	}
	return p.cancelRun(runID)
}

func (p *PlanService) launchForLedger(ledger domain.SchedulePlanRun, input string) domain.SchedulePlanLaunch {
	if strings.TrimSpace(input) == "" {
		input = domain.SchedulePlanRunInput(ledger.PlanSnapshot)
	}
	return domain.SchedulePlanLaunch{
		Plan: ledger.PlanSnapshot, PlanRunID: ledger.ID,
		TriggerOrigin: ledger.TriggerOrigin, ScheduledFor: ledger.ScheduledFor,
		Parameters: ledger.Parameters, RequestedByUserID: ledger.RequestedByUserID,
		Input: input, TraceID: ledger.TraceID,
	}
}

// launchWithHeartbeat starts the normal Run while renewing the ledger lease in
// the background. The heartbeat stops as soon as launch returns or the context
// is cancelled; a failed renewal is intentionally ignored here because the
// following Complete/Fail call has authoritative lease fencing.
func (p *PlanService) launchWithHeartbeat(ctx context.Context, ledger domain.SchedulePlanRun, owner, input string) (domain.Run, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	if p.leaseTTL > 0 {
		go func() {
			defer close(done)
			interval := p.leaseTTL / 3
			if interval <= 0 {
				interval = time.Millisecond
			}
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				select {
				case <-runCtx.Done():
					return
				case <-ticker.C:
					if _, err := p.repo.RenewSchedulePlanRunLease(ledger.ID, owner, p.now().UTC(), p.leaseTTL); err != nil {
						return
					}
				}
			}
		}()
	} else {
		close(done)
	}
	run, err := p.launcher.StartSchedulePlanRun(runCtx, p.launchForLedger(ledger, input))
	cancel()
	<-done
	return run, err
}

// materializeLeased launches the normal Run for a ledger row this service
// already owns a lease for, then links the result. Failure to launch is
// terminal for the ledger; lease loss leaves the row for recovery.
func (p *PlanService) materializeLeased(ctx context.Context, ledger domain.SchedulePlanRun) bool {
	owner := ledger.LeaseOwner
	if owner == "" {
		owner = p.instanceID
	}
	run, err := p.launchWithHeartbeat(ctx, ledger, owner, "")
	_, failed, _ := p.finishMaterialization(ledger, owner, run, err)
	return failed
}

func (p *PlanService) finishMaterialization(ledger domain.SchedulePlanRun, owner string, run domain.Run, launchErr error) (domain.SchedulePlanRun, bool, bool) {
	now := p.now().UTC()
	if launchErr != nil {
		if current, ok := p.repo.SchedulePlanRun(ledger.ID); ok &&
			(current.Status == domain.SchedulePlanRunStatusCancelling || current.Status == domain.SchedulePlanRunStatusCancelled) {
			if strings.TrimSpace(run.ID) != "" {
				_ = p.cancelRun(run.ID)
			}
			return current, false, current.Terminal()
		}
		failed, ferr := p.repo.FailSchedulePlanRunMaterialization(ledger.ID, owner, launchErr.Error(), now)
		if ferr != nil {
			lost := errors.Is(ferr, repo.ErrSchedulePlanRunLeaseLost) || errors.Is(ferr, repo.ErrSchedulePlanRunNotFound)
			if lost {
				p.recordLeaseContention(ledger, "materialization_lease_lost")
			}
			if !lost {
				if current, ok := p.repo.SchedulePlanRun(ledger.ID); ok {
					return current, true, true
				}
			}
			return ledger, !lost, false
		}
		failed = p.observeLedgerChange(ledger, failed, domain.Run{}, "materialization_failed")
		return failed, true, true
	}
	updated, err := p.repo.CompleteSchedulePlanRunMaterialized(ledger.ID, run.ID, owner, now)
	if err != nil {
		if current, ok := p.repo.SchedulePlanRun(ledger.ID); ok {
			if current.Status == domain.SchedulePlanRunStatusCancelled || current.Status == domain.SchedulePlanRunStatusCancelling {
				_ = p.cancelRun(run.ID)
				return current, false, current.Terminal()
			}
			if errors.Is(err, repo.ErrSchedulePlanRunLeaseLost) || errors.Is(err, repo.ErrSchedulePlanRunNotFound) {
				p.recordLeaseContention(ledger, "materialization_lease_lost")
				return current, false, false
			}
		}
		if errors.Is(err, repo.ErrSchedulePlanRunLeaseLost) || errors.Is(err, repo.ErrSchedulePlanRunNotFound) {
			p.recordLeaseContention(ledger, "materialization_lease_lost")
		}
		return ledger, !errors.Is(err, repo.ErrSchedulePlanRunLeaseLost) && !errors.Is(err, repo.ErrSchedulePlanRunNotFound), false
	}
	updated = p.observeLedgerChange(ledger, updated, run, "materialized")
	if updated.Terminal() && updated.Status == domain.SchedulePlanRunStatusCancelled {
		_ = p.cancelRun(run.ID)
		return updated, false, true
	}
	return p.syncRun(updated, run), false, true
}

func (p *PlanService) cancelRun(runID string) error {
	if p.launcher == nil || strings.TrimSpace(runID) == "" {
		return nil
	}
	if canceller, ok := p.launcher.(planRunCanceller); ok {
		return canceller.CancelSchedulePlanRun(runID)
	}
	if canceller, ok := p.launcher.(interface{ Cancel(string) error }); ok {
		return canceller.Cancel(runID)
	}
	return nil
}

func planRunFailureMessage(run domain.Run) string {
	message := ""
	for i := len(run.Events) - 1; i >= 0; i-- {
		ev := run.Events[i]
		if strings.Contains(strings.ToLower(ev.Type), "fail") && strings.TrimSpace(ev.Message) != "" {
			message = strings.TrimSpace(ev.Message)
			break
		}
	}
	if message == "" || message == "流水线执行失败" || strings.EqualFold(message, "pipeline failed") {
		if nr := run.Nodes[run.RootCauseNodeID]; nr != nil && strings.TrimSpace(nr.Error) != "" {
			return strings.TrimSpace(nr.Error)
		}
	}
	if message != "" {
		return message
	}
	for i := len(run.Events) - 1; i >= 0; i-- {
		if strings.TrimSpace(run.Events[i].Message) != "" {
			return strings.TrimSpace(run.Events[i].Message)
		}
	}
	return "run failed"
}

func (p *PlanService) enforcePlanDeadline(run domain.Run) domain.Run {
	if run.PlanDeadline.IsZero() || domain.TerminalRunStatus(run.Status) || p.now().UTC().Before(run.PlanDeadline) {
		return run
	}
	if stopper, ok := p.launcher.(planRunDeadlineStopper); ok {
		if handled, err := stopper.FailSchedulePlanRunDeadline(run.ID); err == nil && handled {
			if updated, ok := p.repo.RunState(run.ID); ok {
				return updated
			}
			return run
		}
	}
	if err := p.cancelRun(run.ID); err == nil {
		if updated, ok := p.repo.RunState(run.ID); ok {
			return updated
		}
	}
	return run
}

func (p *PlanService) syncRun(ledger domain.SchedulePlanRun, run domain.Run) domain.SchedulePlanRun {
	if ledger.Terminal() {
		return ledger
	}
	if strings.TrimSpace(ledger.RunID) == "" {
		return ledger
	}
	if !domain.TerminalRunStatus(run.Status) {
		run = p.enforcePlanDeadline(run)
		if current, ok := p.repo.RunState(ledger.RunID); ok {
			run = current
		}
		if !domain.TerminalRunStatus(run.Status) {
			rootCause, blocked := domain.RunFailureSummary(run.WorkflowSnapshot, run)
			status := domain.SchedulePlanRunStatusForRun(run)
			if status == ledger.Status && rootCause == ledger.RootCauseNodeID && slices.Equal(blocked, ledger.BlockedNodeIDs) {
				return p.observeLedgerChange(ledger, ledger, run, "")
			}
			updated, err := p.repo.SyncSchedulePlanRunFromRun(ledger.ID, status, "", rootCause, blocked, time.Time{}, p.now().UTC())
			if err != nil {
				return ledger
			}
			return p.observeLedgerChange(ledger, updated, run, "")
		}
	}
	status := run.Status
	errMsg := ""
	reason := "terminal"
	if status == "failed" {
		errMsg = planRunFailureMessage(run)
		reason = "failed"
	} else if status == "cancelled" {
		reason = "cancelled"
	} else if status == "succeeded" {
		reason = "succeeded"
	}
	rootCause, blocked := domain.RunFailureSummary(run.WorkflowSnapshot, run)
	finished := run.UpdatedAt
	if finished.IsZero() {
		finished = p.now().UTC()
	}
	updated, err := p.repo.SyncSchedulePlanRunFromRun(ledger.ID, status, errMsg, rootCause, blocked, finished, p.now().UTC())
	if err != nil {
		return ledger
	}
	return p.observeLedgerChange(ledger, updated, run, reason)
}

// SyncRun refreshes a running ledger row from its linked normal Run. API
// reads call this so history/detail reflects terminal run state without a
// background polling dependency.
func (p *PlanService) SyncRun(ledger domain.SchedulePlanRun) domain.SchedulePlanRun {
	if strings.TrimSpace(ledger.RunID) == "" {
		return ledger
	}
	run, ok := p.repo.RunState(ledger.RunID)
	if !ok {
		return ledger
	}
	if ledger.Terminal() {
		return p.observeLedgerChange(ledger, ledger, run, "")
	}
	return p.syncRun(ledger, run)
}

// TriggerManual creates (or returns the existing) manual plan run ledger row
// for the idempotency key and materializes it immediately. A repeat call with
// the same key never launches again.
func (p *PlanService) TriggerManual(ctx context.Context, planID, idempotencyKey string, parameters map[string]string, requestedByUserID int64, input string) (domain.SchedulePlanRun, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	p.syncRunningLedgers()
	if err := p.recoverCancellingLedgers(); err != nil {
		return domain.SchedulePlanRun{}, false, err
	}
	if err := p.cleanupTerminalCancelledRuns(); err != nil {
		return domain.SchedulePlanRun{}, false, err
	}
	now := p.now().UTC()
	admission, err := p.repo.AdmitManualSchedulePlanRun(planID, idempotencyKey, parameters, requestedByUserID, p.instanceID, p.leaseTTL, now)
	if err != nil {
		return domain.SchedulePlanRun{}, false, err
	}
	return p.materializeAdmission(ctx, admission, input)
}

// RetryFailed schedules a new manual plan run from a failed ledger's frozen
// snapshot. The failed source ledger is never modified; repeated calls with
// the same idempotency key return the same new ledger.
func (p *PlanService) RetryFailed(ctx context.Context, sourceID, idempotencyKey string, requestedByUserID int64, input string) (domain.SchedulePlanRun, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	p.syncRunningLedgers()
	if err := p.recoverCancellingLedgers(); err != nil {
		return domain.SchedulePlanRun{}, false, err
	}
	if err := p.cleanupTerminalCancelledRuns(); err != nil {
		return domain.SchedulePlanRun{}, false, err
	}
	now := p.now().UTC()
	admission, err := p.repo.AdmitRetrySchedulePlanRun(sourceID, idempotencyKey, requestedByUserID, p.instanceID, p.leaseTTL, now)
	if err != nil {
		return domain.SchedulePlanRun{}, false, err
	}
	return p.materializeAdmission(ctx, admission, input)
}

func (p *PlanService) materializeAdmission(ctx context.Context, admission repo.SchedulePlanRunAdmission, input string) (domain.SchedulePlanRun, bool, error) {
	ledger := admission.Ledger
	if !admission.Created {
		return p.SyncRun(ledger), false, nil
	}
	if err := p.cancelDisplacedLedgers(admission.Cancelled); err != nil {
		_ = p.repo.ReleaseSchedulePlanRunLease(ledger.ID, p.instanceID, p.now().UTC())
		return ledger, true, err
	}
	if ledger.Status != domain.SchedulePlanRunStatusPending {
		switch ledger.Status {
		case domain.SchedulePlanRunStatusQueued:
			p.recordRunQueued(ledger)
		case domain.SchedulePlanRunStatusSkipped:
			p.recordRunSkipped(ledger)
		}
		return ledger, true, nil
	}
	run, launchErr := p.launchWithHeartbeat(ctx, ledger, p.instanceID, input)
	result, _, _ := p.finishMaterialization(ledger, p.instanceID, run, launchErr)
	return result, true, nil
}

// Cancel requests cancellation of a plan run. Pending trigger records are
// cancelled before any run exists; a linked active run is cancelled through
// the engine and its terminal status is mirrored onto the ledger.
func (p *PlanService) Cancel(ctx context.Context, ledgerID string) (domain.SchedulePlanRun, error) {
	_ = ctx
	ledger, ok := p.repo.SchedulePlanRun(ledgerID)
	if !ok {
		return domain.SchedulePlanRun{}, repo.ErrSchedulePlanRunNotFound
	}
	if ledger.Status == domain.SchedulePlanRunStatusCancelled {
		// Repeated cancel also retries cancel for a legacy terminal ledger
		// whose linked run outlived the ledger transition.
		if err := p.cancelLedgerRun(ledger); err != nil {
			return ledger, err
		}
		return ledger, nil
	}
	if ledger.Terminal() {
		return ledger, nil
	}
	updated, _, err := p.repo.RequestSchedulePlanRunCancellation(ledger.ID, p.now().UTC())
	if err != nil {
		return domain.SchedulePlanRun{}, err
	}
	updated = p.observeLedgerChange(ledger, updated, p.linkedRun(ledger), "cancel_requested")
	if updated.Terminal() {
		return updated, nil
	}
	if err := p.cancelLedgerRun(updated); err != nil {
		return updated, err
	}
	cancelled, _, err := p.repo.CancelSchedulePlanRun(updated.ID, p.now().UTC())
	if err != nil {
		return domain.SchedulePlanRun{}, err
	}
	cancelled = p.observeLedgerChange(updated, cancelled, p.linkedRun(updated), "cancelled")
	return cancelled, nil
}
