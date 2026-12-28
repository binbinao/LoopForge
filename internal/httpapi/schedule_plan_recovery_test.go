package httpapi

import (
	"context"
	"sync"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestSchedulePlanCancelPreviousRecoveryRetriesAfterCancelFailure(t *testing.T) {
	f, exec := newFakePlanRunFixture(t, nil)
	plan := createPlanRunPlan(t, f, "recover-cancel-failure", map[string]any{
		"concurrencyPolicy": "cancel_previous", "maxConcurrent": 1,
	})
	first := triggerPlanRun(t, f, plan.ID, "recover-a")
	if first.Status != domain.SchedulePlanRunStatusRunning || first.RunID == "" {
		t.Fatalf("first manual run = %+v", first)
	}

	exec.failNextCancels(1)
	rejected, created, err := f.service.TriggerManual(context.Background(), plan.ID, "recover-b", nil, f.owner.ID, "")
	if err == nil || !created {
		t.Fatalf("replacement trigger with failing cancel = ledger %+v, created %v, err %v; want error", rejected, created, err)
	}
	oldLedger, ok := f.store.SchedulePlanRun(first.ID)
	if !ok || oldLedger.Status != domain.SchedulePlanRunStatusCancelling || oldLedger.RunID != first.RunID {
		t.Fatalf("displaced ledger after failed cancel = %+v, ok %v; want cancelling with RunID preserved", oldLedger, ok)
	}
	oldRun, ok := f.store.RunState(first.RunID)
	if !ok || oldRun.Status != "running" {
		t.Fatalf("old run after failed cancel = %+v, ok %v; want running", oldRun, ok)
	}
	if got := len(exec.startedIDs()); got != 1 {
		t.Fatalf("started runs after failed cancel = %d, want 1", got)
	}

	f.clock.Advance(time.Second)
	if _, err := f.service.Tick(context.Background()); err != nil {
		t.Fatalf("recovery tick: %v", err)
	}
	oldLedger, _ = f.store.SchedulePlanRun(first.ID)
	if oldLedger.Status != domain.SchedulePlanRunStatusCancelled {
		t.Fatalf("displaced ledger after recovery = %+v, want cancelled", oldLedger)
	}
	oldRun, _ = f.store.RunState(first.RunID)
	if oldRun.Status != "cancelled" {
		t.Fatalf("old run after recovery = %+v, want cancelled", oldRun)
	}
	started := exec.startedIDs()
	if len(started) != 2 {
		t.Fatalf("started runs after recovery = %v, want original and queued replacement", started)
	}
	events := exec.eventSnapshot()
	cancelPos := eventPosition(t, events, "cancel:"+first.RunID)
	startPos := eventPosition(t, events, "start:"+started[1])
	if cancelPos > startPos {
		t.Fatalf("recovery events = %v; cancellation at %d must precede replacement start at %d", events, cancelPos, startPos)
	}
}

func TestSchedulePlanCancelPreviousRecoveryAfterAdmissionCrash(t *testing.T) {
	f, exec := newFakePlanRunFixture(t, nil)
	plan := createPlanRunPlan(t, f, "recover-admission-crash", map[string]any{
		"concurrencyPolicy": "cancel_previous", "maxConcurrent": 1,
	})
	first := triggerPlanRun(t, f, plan.ID, "crash-a")
	if first.Status != domain.SchedulePlanRunStatusRunning || first.RunID == "" {
		t.Fatalf("first manual run = %+v", first)
	}

	// Simulate another scheduler committing the cancel_previous admission and
	// crashing before it cancels the displaced run or launches the replacement.
	admission, err := f.store.AdmitManualSchedulePlanRun(
		plan.ID, "crash-b", nil, f.owner.ID, "crashed-scheduler", 30*time.Second, f.clock.Now())
	if err != nil {
		t.Fatalf("admission: %v", err)
	}
	if !admission.Created || admission.Ledger.Status != domain.SchedulePlanRunStatusPending {
		t.Fatalf("admission ledger = %+v, created %v", admission.Ledger, admission.Created)
	}
	if len(admission.Cancelled) != 1 || admission.Cancelled[0].ID != first.ID ||
		admission.Cancelled[0].Status != domain.SchedulePlanRunStatusCancelling {
		t.Fatalf("displaced admission rows = %+v, want transitional cancelling ledger %s", admission.Cancelled, first.ID)
	}

	f.clock.Advance(31 * time.Second)
	if _, err := f.service.Tick(context.Background()); err != nil {
		t.Fatalf("recovery tick after crashed admission: %v", err)
	}
	oldLedger, _ := f.store.SchedulePlanRun(first.ID)
	if oldLedger.Status != domain.SchedulePlanRunStatusCancelled {
		t.Fatalf("displaced ledger after crash recovery = %+v, want cancelled", oldLedger)
	}
	oldRun, _ := f.store.RunState(first.RunID)
	if oldRun.Status != "cancelled" {
		t.Fatalf("old run after crash recovery = %+v, want cancelled", oldRun)
	}
	replacement, ok := f.store.SchedulePlanRun(admission.Ledger.ID)
	if !ok || replacement.Status != domain.SchedulePlanRunStatusRunning || replacement.RunID == "" {
		t.Fatalf("replacement ledger after crash recovery = %+v, ok %v; want running", replacement, ok)
	}
	started := exec.startedIDs()
	if len(started) != 2 || started[1] != admission.Ledger.ID {
		t.Fatalf("started runs after crash recovery = %v, want original then replacement %s", started, admission.Ledger.ID)
	}
	events := exec.eventSnapshot()
	cancelPos := eventPosition(t, events, "cancel:"+first.RunID)
	startPos := eventPosition(t, events, "start:"+admission.Ledger.ID)
	if cancelPos > startPos {
		t.Fatalf("crash recovery events = %v; cancellation at %d must precede replacement start at %d", events, cancelPos, startPos)
	}
}

func TestSchedulePlanCancelPreviousRecoveryCancelsPendingOriginRunWithoutRecordedRunID(t *testing.T) {
	for _, tc := range []struct {
		name    string
		linkRun bool
	}{
		{name: "linked-column", linkRun: true},
		{name: "deterministic-id-only", linkRun: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, exec := newFakePlanRunFixture(t, nil)
			plan := createPlanRunPlan(t, f, "recover-pending-origin-"+tc.name, map[string]any{
				"concurrencyPolicy": "cancel_previous", "maxConcurrent": 1,
			})
			origin, err := f.store.AdmitManualSchedulePlanRun(
				plan.ID, "pending-origin", nil, f.owner.ID, "in-flight-materializer", 30*time.Second, f.clock.Now())
			if err != nil {
				t.Fatalf("origin admission: %v", err)
			}
			if origin.Ledger.Status != domain.SchedulePlanRunStatusPending || origin.Ledger.RunID != "" {
				t.Fatalf("origin ledger = %+v, want pending with no recorded RunID", origin.Ledger)
			}
			now := f.clock.Now()
			run := domain.Run{
				ID: domain.SchedulePlanRunRunID(origin.Ledger.ID), Status: "running",
				CreatedAt: now, UpdatedAt: now, SchedulePlanID: plan.ID,
			}
			if tc.linkRun {
				run.SchedulePlanRunID = origin.Ledger.ID
			}
			if err := f.store.PutRun(run); err != nil {
				t.Fatalf("put origin run: %v", err)
			}

			replacement, created, err := f.service.TriggerManual(
				context.Background(), plan.ID, "pending-replacement", nil, f.owner.ID, "")
			if err != nil || !created {
				t.Fatalf("replacement trigger = %+v, created %v, err %v", replacement, created, err)
			}
			storedOrigin, _ := f.store.SchedulePlanRun(origin.Ledger.ID)
			if storedOrigin.Status != domain.SchedulePlanRunStatusCancelled || storedOrigin.RunID != "" {
				t.Fatalf("origin ledger after displacement = %+v, want cancelled with no recorded RunID", storedOrigin)
			}
			originRun, ok := f.store.RunState(run.ID)
			if !ok || originRun.Status != "cancelled" {
				t.Fatalf("origin run after displacement = %+v, ok %v; want cancelled", originRun, ok)
			}
			if replacement.Status != domain.SchedulePlanRunStatusRunning || replacement.RunID == "" {
				t.Fatalf("replacement ledger = %+v, want running", replacement)
			}
			started := exec.startedIDs()
			if len(started) != 1 || started[0] != replacement.ID {
				t.Fatalf("started plan runs = %v, want only replacement %s", started, replacement.ID)
			}
		})
	}
}

func TestSchedulePlanCancelPreviousCancelsInflightPendingMaterializer(t *testing.T) {
	exec := &testPlanExecutor{}
	var f *planRunFixture
	started := make(chan struct{})
	release := make(chan struct{})
	var callMu sync.Mutex
	calls := 0
	f = newPlanRunFixture(t, nil,
		func(ctx context.Context, launch domain.SchedulePlanLaunch) (domain.Run, error) {
			callMu.Lock()
			calls++
			call := calls
			callMu.Unlock()
			if call == 1 {
				close(started)
				<-release
			}
			return exec.start(f, launch)
		},
		func(runID string) error {
			return exec.cancel(f, runID)
		},
	)
	plan := createPlanRunPlan(t, f, "recover-inflight", map[string]any{
		"concurrencyPolicy": "cancel_previous", "maxConcurrent": 1,
	})
	type triggerResult struct {
		ledger domain.SchedulePlanRun
		err    error
	}
	firstResult := make(chan triggerResult, 1)
	go func() {
		ledger, _, err := f.service.TriggerManual(
			context.Background(), plan.ID, "inflight-a", nil, f.owner.ID, "")
		firstResult <- triggerResult{ledger: ledger, err: err}
	}()
	<-started

	replacement, created, err := f.service.TriggerManual(
		context.Background(), plan.ID, "inflight-b", nil, f.owner.ID, "")
	if err != nil || !created {
		t.Fatalf("replacement trigger = %+v, created %v, err %v", replacement, created, err)
	}
	if replacement.Status != domain.SchedulePlanRunStatusRunning || replacement.RunID == "" {
		t.Fatalf("replacement ledger = %+v, want running", replacement)
	}
	if started := exec.startedIDs(); len(started) != 1 || started[0] != replacement.ID {
		t.Fatalf("started runs before releasing blocked materializer = %v, want only replacement %s", started, replacement.ID)
	}

	close(release)
	first := <-firstResult
	if first.err != nil {
		t.Fatalf("late materializer trigger: %v", first.err)
	}
	if first.ledger.ID == replacement.ID || first.ledger.Status != domain.SchedulePlanRunStatusCancelled {
		t.Fatalf("displaced in-flight ledger = %+v, want terminal cancelled", first.ledger)
	}
	oldRunID := domain.SchedulePlanRunRunID(first.ledger.ID)
	oldRun, ok := f.store.RunState(oldRunID)
	if !ok || oldRun.Status != "cancelled" {
		t.Fatalf("late-created origin run = %+v, ok %v; want cancelled orphan cleanup", oldRun, ok)
	}
	replacementRun, ok := f.store.RunState(replacement.RunID)
	if !ok || replacementRun.Status != "running" {
		t.Fatalf("replacement run = %+v, ok %v; must remain running", replacementRun, ok)
	}
}

func TestSchedulePlanCancelRetriesTerminalCancelledLedgerLiveRun(t *testing.T) {
	f, exec := newFakePlanRunFixture(t, nil)
	plan := createPlanRunPlan(t, f, "recover-repeat-cancel", map[string]any{
		"concurrencyPolicy": "cancel_previous", "maxConcurrent": 1,
	})
	first := triggerPlanRun(t, f, plan.ID, "repeat-a")
	// Simulate a ledger already marked terminal cancelled while its linked run
	// is still active.
	if _, _, err := f.store.CancelSchedulePlanRun(first.ID, f.clock.Now()); err != nil {
		t.Fatalf("seed terminal cancelled ledger: %v", err)
	}
	exec.failNextCancels(1)
	if ledger, err := f.service.Cancel(context.Background(), first.ID); err == nil {
		t.Fatalf("cancel with failing run cancellation = %+v, want error", ledger)
	}
	run, _ := f.store.RunState(first.RunID)
	if run.Status != "running" {
		t.Fatalf("run after failed repeated cancel = %+v, want running", run)
	}

	ledger, err := f.service.Cancel(context.Background(), first.ID)
	if err != nil {
		t.Fatalf("repeated cancel retry: %v", err)
	}
	if ledger.Status != domain.SchedulePlanRunStatusCancelled {
		t.Fatalf("repeated cancel ledger = %+v, want cancelled", ledger)
	}
	run, _ = f.store.RunState(first.RunID)
	if run.Status != "cancelled" {
		t.Fatalf("run after repeated cancel retry = %+v, want cancelled", run)
	}
}

func TestSchedulePlanRecoveryTickCancelsActiveRunBehindTerminalCancelledLedger(t *testing.T) {
	f, _ := newFakePlanRunFixture(t, nil)
	plan := createPlanRunPlan(t, f, "recover-terminal-orphan", map[string]any{
		"concurrencyPolicy": "cancel_previous", "maxConcurrent": 1,
	})
	first := triggerPlanRun(t, f, plan.ID, "terminal-a")
	if _, _, err := f.store.CancelSchedulePlanRun(first.ID, f.clock.Now()); err != nil {
		t.Fatalf("seed terminal cancelled ledger: %v", err)
	}

	if _, err := f.service.Tick(context.Background()); err != nil {
		t.Fatalf("recovery tick: %v", err)
	}
	run, ok := f.store.RunState(first.RunID)
	if !ok || run.Status != "cancelled" {
		t.Fatalf("run behind terminal cancelled ledger = %+v, ok %v; want cancelled", run, ok)
	}
}
