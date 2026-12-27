package schedule

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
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

type PlanServiceOptions struct {
	InstanceID   string
	LeaseTTL     time.Duration
	TickInterval time.Duration
	CatchUpGrace time.Duration
	Now          func() time.Time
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
	}
	return &PlanService{
		repo: st, launcher: launcher, instanceID: instanceID,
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
func (p *PlanService) Tick(ctx context.Context) (PlanTickResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var result PlanTickResult
	p.syncRunningLedgers()
	now := p.now().UTC()
	pending, err := p.repo.ClaimPendingSchedulePlanRuns(now, p.instanceID, p.leaseTTL)
	if err != nil {
		return result, err
	}
	for _, ledger := range pending {
		result.Recovered++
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
			continue
		}
		switch ledger.Status {
		case domain.SchedulePlanRunStatusSkipped:
			result.Skipped++
		case domain.SchedulePlanRunStatusQueued:
			result.Queued++
		case domain.SchedulePlanRunStatusPending:
			result.Triggered++
			p.cancelDisplacedLedgers(admission.Cancelled)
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

func (p *PlanService) cancelDisplacedLedgers(displaced []domain.SchedulePlanRun) {
	for _, ledger := range displaced {
		if strings.TrimSpace(ledger.RunID) == "" {
			continue
		}
		p.cancelRun(ledger.RunID)
		if run, ok := p.repo.RunState(ledger.RunID); ok && domain.TerminalRunStatus(run.Status) {
			p.syncRun(ledger, run)
		}
	}
}

func (p *PlanService) launchForLedger(ledger domain.SchedulePlanRun, input string) domain.SchedulePlanLaunch {
	if strings.TrimSpace(input) == "" {
		input = domain.SchedulePlanRunInput(ledger.PlanSnapshot)
	}
	return domain.SchedulePlanLaunch{
		Plan: ledger.PlanSnapshot, PlanRunID: ledger.ID,
		TriggerOrigin: ledger.TriggerOrigin, ScheduledFor: ledger.ScheduledFor,
		Parameters: ledger.Parameters, RequestedByUserID: ledger.RequestedByUserID,
		Input: input,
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
		failed, ferr := p.repo.FailSchedulePlanRunMaterialization(ledger.ID, owner, launchErr.Error(), now)
		if ferr != nil {
			lost := errors.Is(ferr, repo.ErrSchedulePlanRunLeaseLost) || errors.Is(ferr, repo.ErrSchedulePlanRunNotFound)
			if !lost {
				if current, ok := p.repo.SchedulePlanRun(ledger.ID); ok {
					return current, true, true
				}
			}
			return ledger, !lost, false
		}
		return failed, true, true
	}
	updated, err := p.repo.CompleteSchedulePlanRunMaterialized(ledger.ID, run.ID, owner, now)
	if err != nil {
		if current, ok := p.repo.SchedulePlanRun(ledger.ID); ok {
			if current.Terminal() && current.Status == domain.SchedulePlanRunStatusCancelled {
				p.cancelRun(run.ID)
				return current, false, true
			}
			if errors.Is(err, repo.ErrSchedulePlanRunLeaseLost) || errors.Is(err, repo.ErrSchedulePlanRunNotFound) {
				return current, false, false
			}
		}
		return ledger, !errors.Is(err, repo.ErrSchedulePlanRunLeaseLost) && !errors.Is(err, repo.ErrSchedulePlanRunNotFound), false
	}
	if updated.Terminal() && updated.Status == domain.SchedulePlanRunStatusCancelled {
		p.cancelRun(run.ID)
		return updated, false, true
	}
	return p.syncRun(updated, run), false, true
}

func (p *PlanService) cancelRun(runID string) {
	if p.launcher == nil || strings.TrimSpace(runID) == "" {
		return
	}
	if canceller, ok := p.launcher.(planRunCanceller); ok {
		_ = canceller.CancelSchedulePlanRun(runID)
		return
	}
	if canceller, ok := p.launcher.(interface{ Cancel(string) error }); ok {
		_ = canceller.Cancel(runID)
	}
}

func planRunFailureMessage(run domain.Run) string {
	for i := len(run.Events) - 1; i >= 0; i-- {
		ev := run.Events[i]
		if strings.Contains(strings.ToLower(ev.Type), "fail") && strings.TrimSpace(ev.Message) != "" {
			return strings.TrimSpace(ev.Message)
		}
	}
	for i := len(run.Events) - 1; i >= 0; i-- {
		if strings.TrimSpace(run.Events[i].Message) != "" {
			return strings.TrimSpace(run.Events[i].Message)
		}
	}
	return "run failed"
}

func (p *PlanService) syncRun(ledger domain.SchedulePlanRun, run domain.Run) domain.SchedulePlanRun {
	if ledger.Terminal() {
		return ledger
	}
	if strings.TrimSpace(ledger.RunID) == "" {
		return ledger
	}
	if !domain.TerminalRunStatus(run.Status) {
		if current, ok := p.repo.RunState(ledger.RunID); ok {
			run = current
		}
		if !domain.TerminalRunStatus(run.Status) {
			return ledger
		}
	}
	status := run.Status
	errMsg := ""
	if status == "failed" {
		errMsg = planRunFailureMessage(run)
	}
	finished := run.UpdatedAt
	if finished.IsZero() {
		finished = p.now().UTC()
	}
	updated, err := p.repo.FinishSchedulePlanRunFromRun(ledger.ID, status, errMsg, finished, p.now().UTC())
	if err != nil {
		return ledger
	}
	return updated
}

// SyncRun refreshes a running ledger row from its linked normal Run. API
// reads call this so history/detail reflects terminal run state without a
// background polling dependency.
func (p *PlanService) SyncRun(ledger domain.SchedulePlanRun) domain.SchedulePlanRun {
	if ledger.Terminal() || strings.TrimSpace(ledger.RunID) == "" {
		return ledger
	}
	run, ok := p.repo.RunState(ledger.RunID)
	if !ok {
		return ledger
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
	now := p.now().UTC()
	admission, err := p.repo.AdmitManualSchedulePlanRun(planID, idempotencyKey, parameters, requestedByUserID, p.instanceID, p.leaseTTL, now)
	if err != nil {
		return domain.SchedulePlanRun{}, false, err
	}
	ledger := admission.Ledger
	if !admission.Created {
		return p.SyncRun(ledger), false, nil
	}
	p.cancelDisplacedLedgers(admission.Cancelled)
	if ledger.Status != domain.SchedulePlanRunStatusPending {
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
	if ledger.Terminal() {
		return ledger, nil
	}
	if ledger.Status == domain.SchedulePlanRunStatusPending || ledger.Status == domain.SchedulePlanRunStatusQueued {
		updated, changed, err := p.repo.CancelPendingSchedulePlanRun(ledger.ID, p.now().UTC())
		if err != nil {
			return domain.SchedulePlanRun{}, err
		}
		if changed {
			if strings.TrimSpace(updated.RunID) != "" {
				p.cancelRun(updated.RunID)
			}
			return updated, nil
		}
		ledger = updated
		if ledger.Terminal() {
			return ledger, nil
		}
	}
	if strings.TrimSpace(ledger.RunID) != "" {
		p.cancelRun(ledger.RunID)
		if ledger.Status == domain.SchedulePlanRunStatusRunning {
			if synced := p.SyncRun(ledger); synced.Terminal() {
				return synced, nil
			}
		}
		updated, _, err := p.repo.CancelSchedulePlanRun(ledger.ID, p.now().UTC())
		if err != nil {
			return domain.SchedulePlanRun{}, err
		}
		return updated, nil
	}
	if ledger.Status == domain.SchedulePlanRunStatusRunning {
		updated, _, err := p.repo.CancelSchedulePlanRun(ledger.ID, p.now().UTC())
		if err != nil {
			return domain.SchedulePlanRun{}, err
		}
		return updated, nil
	}
	return p.SyncRun(ledger), nil
}
