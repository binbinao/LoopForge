package httpapi

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/schedule"
)

type testPlanExecutor struct {
	mu             sync.Mutex
	events         []string
	started        []string
	cancelFailures int
}

func newFakePlanRunFixture(t *testing.T, configure func(*schedule.PlanServiceOptions)) (*planRunFixture, *testPlanExecutor) {
	t.Helper()
	exec := &testPlanExecutor{}
	var f *planRunFixture
	f = newPlanRunFixture(t, configure,
		func(ctx context.Context, launch domain.SchedulePlanLaunch) (domain.Run, error) {
			return exec.start(f, launch)
		},
		func(runID string) error {
			return exec.cancel(f, runID)
		},
	)
	return f, exec
}

func (e *testPlanExecutor) start(f *planRunFixture, launch domain.SchedulePlanLaunch) (domain.Run, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	runID := domain.SchedulePlanRunRunID(launch.PlanRunID)
	if existing, ok := f.store.RunState(runID); ok {
		e.events = append(e.events, "retry:"+launch.PlanRunID)
		return existing, nil
	}
	now := f.clock.Now()
	run := domain.Run{
		ID: runID, Status: "running", CreatedAt: now, UpdatedAt: now,
		SchedulePlanID: launch.Plan.ID, SchedulePlanRunID: launch.PlanRunID,
		TriggerOrigin: launch.TriggerOrigin, Nodes: map[string]*domain.NodeRun{},
	}
	if launch.ScheduledFor != nil {
		scheduledFor := launch.ScheduledFor.UTC()
		run.ScheduledFor = &scheduledFor
	}
	if err := f.store.PutRun(run); err != nil {
		return domain.Run{}, err
	}
	e.started = append(e.started, launch.PlanRunID)
	e.events = append(e.events, "start:"+launch.PlanRunID)
	return run, nil
}

func (e *testPlanExecutor) cancel(f *planRunFixture, runID string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.cancelFailures > 0 {
		e.cancelFailures--
		e.events = append(e.events, "cancel-error:"+runID)
		return errors.New("cancel temporarily unavailable")
	}
	run, ok := f.store.RunState(runID)
	if !ok {
		e.events = append(e.events, "cancel-missing:"+runID)
		return nil
	}
	run.Status = "cancelled"
	run.UpdatedAt = f.clock.Now()
	if err := f.store.PutRun(run); err != nil {
		return err
	}
	e.events = append(e.events, "cancel:"+runID)
	return nil
}

func (e *testPlanExecutor) failNextCancels(count int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.cancelFailures = count
}

func (e *testPlanExecutor) finish(t *testing.T, f *planRunFixture, planRunID, status string) {
	t.Helper()
	e.mu.Lock()
	defer e.mu.Unlock()
	runID := domain.SchedulePlanRunRunID(planRunID)
	run, ok := f.store.RunState(runID)
	if !ok {
		t.Fatalf("fake run %s not found", runID)
	}
	run.Status = status
	run.UpdatedAt = f.clock.Now()
	if status == "failed" {
		run.Events = append(run.Events, domain.RunEvent{Type: "run.failed", Message: "fake failure"})
	}
	if err := f.store.PutRun(run); err != nil {
		t.Fatal(err)
	}
	e.events = append(e.events, "finish:"+planRunID+":"+status)
}

func (e *testPlanExecutor) startedIDs() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]string, len(e.started))
	copy(out, e.started)
	return out
}

func (e *testPlanExecutor) eventSnapshot() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]string, len(e.events))
	copy(out, e.events)
	return out
}

func triggerPlanRun(t *testing.T, f *planRunFixture, planID, key string) domain.SchedulePlanRun {
	t.Helper()
	return decodePlanResponse[domain.SchedulePlanRun](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/"+planID+"/run", map[string]any{"idempotencyKey": key}),
		http.StatusCreated)
}

func findPlanRun(t *testing.T, page schedulePlanRunListPage, id string) domain.SchedulePlanRun {
	t.Helper()
	for _, item := range page.Items {
		if item.ID == id {
			return item
		}
	}
	t.Fatalf("plan run %q not found in %+v", id, page)
	return domain.SchedulePlanRun{}
}

func eventPosition(t *testing.T, events []string, want string) int {
	t.Helper()
	for i, event := range events {
		if event == want {
			return i
		}
	}
	t.Fatalf("event %q not found in %v", want, events)
	return -1
}

func TestSchedulePlanSkipPolicyRecordsReasonAndReleasesSlot(t *testing.T) {
	f, exec := newFakePlanRunFixture(t, nil)
	plan := createPlanRunPlan(t, f, "skip-plan", map[string]any{"concurrencyPolicy": "skip", "maxConcurrent": 1})

	first := triggerPlanRun(t, f, plan.ID, "skip-a")
	if first.Status != domain.SchedulePlanRunStatusRunning || first.RunID == "" {
		t.Fatalf("first manual run = %+v", first)
	}
	f.clock.Advance(time.Second)
	second := triggerPlanRun(t, f, plan.ID, "skip-b")
	if second.Status != domain.SchedulePlanRunStatusSkipped || second.SkipReason != domain.SchedulePlanRunSkipMaxConcurrent ||
		second.RunID != "" || second.QueueReason != "" || second.FinishedAt == nil {
		t.Fatalf("skipped manual run = %+v", second)
	}
	if f.launcher.Calls() != 1 {
		t.Fatalf("launcher calls after skip = %d, want 1", f.launcher.Calls())
	}

	dupRec := planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/run", map[string]any{"idempotencyKey": "skip-b"})
	dup := decodePlanResponse[domain.SchedulePlanRun](t, dupRec, http.StatusOK)
	if dup.ID != second.ID || dup.Status != domain.SchedulePlanRunStatusSkipped || dup.SkipReason != domain.SchedulePlanRunSkipMaxConcurrent {
		t.Fatalf("duplicate skipped trigger = %+v", dup)
	}
	if f.launcher.Calls() != 1 {
		t.Fatalf("duplicate skipped trigger launched: %d", f.launcher.Calls())
	}

	page := listPlanRuns(t, f, f.viewer, plan.ID, http.StatusOK)
	if page.Total != 2 {
		t.Fatalf("ledger total = %d, want 2", page.Total)
	}
	if stored := findPlanRun(t, page, second.ID); stored.Status != domain.SchedulePlanRunStatusSkipped || stored.SkipReason != domain.SchedulePlanRunSkipMaxConcurrent {
		t.Fatalf("skipped ledger list record = %+v", stored)
	}

	exec.finish(t, f, first.ID, "succeeded")
	f.clock.Advance(time.Second)
	third := triggerPlanRun(t, f, plan.ID, "skip-c")
	if third.Status != domain.SchedulePlanRunStatusRunning || third.RunID == "" {
		t.Fatalf("manual run after slot release = %+v", third)
	}
	if f.launcher.Calls() != 2 {
		t.Fatalf("launcher calls after slot release = %d, want 2", f.launcher.Calls())
	}
	firstDetail := decodePlanResponse[domain.SchedulePlanRun](
		t, planRequestAuthed(t, f.server, f.viewer, http.MethodGet, "/api/schedule-plan-runs/"+first.ID, nil), http.StatusOK)
	if firstDetail.Status != domain.SchedulePlanRunStatusSucceeded || firstDetail.RunID != first.RunID {
		t.Fatalf("completed first ledger = %+v", firstDetail)
	}
}

func TestSchedulePlanTimerRespectsSkipPolicy(t *testing.T) {
	f, exec := newFakePlanRunFixture(t, nil)
	plan := createPlanRunPlan(t, f, "timer-skip", map[string]any{"concurrencyPolicy": "skip", "maxConcurrent": 1})
	manual := triggerPlanRun(t, f, plan.ID, "timer-skip-manual")
	plan = enablePlanRunPlan(t, f, plan.ID, plan.Revision)
	if plan.NextRunAt == nil {
		t.Fatal("enabled plan missing nextRunAt")
	}
	scheduledFor := plan.NextRunAt.UTC()
	f.clock.Set(scheduledFor.Add(time.Second))

	result, err := f.service.Tick(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Triggered != 0 || result.Skipped != 1 || result.Queued != 0 || result.Failed != 0 {
		t.Fatalf("skip timer tick = %+v", result)
	}
	if f.launcher.Calls() != 1 {
		t.Fatalf("launcher calls = %d, want 1", f.launcher.Calls())
	}
	page := listPlanRuns(t, f, f.owner, plan.ID, http.StatusOK)
	if page.Total != 2 {
		t.Fatalf("ledger total = %d, want 2", page.Total)
	}
	var timerLedger domain.SchedulePlanRun
	for _, item := range page.Items {
		if item.TriggerOrigin == domain.SchedulePlanTriggerOriginTimer {
			timerLedger = item
		}
	}
	if timerLedger.ID == "" || timerLedger.Status != domain.SchedulePlanRunStatusSkipped ||
		timerLedger.SkipReason != domain.SchedulePlanRunSkipMaxConcurrent || timerLedger.RunID != "" ||
		timerLedger.ScheduledFor == nil || !timerLedger.ScheduledFor.Equal(scheduledFor) {
		t.Fatalf("timer skipped ledger = %+v", timerLedger)
	}

	exec.finish(t, f, manual.ID, "succeeded")
	next, err := f.service.Tick(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if next.Triggered != 0 || next.Skipped != 0 || f.launcher.Calls() != 1 {
		t.Fatalf("tick after manual completion = %+v calls=%d", next, f.launcher.Calls())
	}
	detail := decodePlanResponse[domain.SchedulePlanRun](
		t, planRequestAuthed(t, f.server, f.viewer, http.MethodGet, "/api/schedule-plan-runs/"+manual.ID, nil), http.StatusOK)
	if detail.Status != domain.SchedulePlanRunStatusSucceeded {
		t.Fatalf("manual ledger after sync = %+v", detail)
	}
}

func TestSchedulePlanQueueDrainsFIFOAcrossRestart(t *testing.T) {
	f, exec := newFakePlanRunFixture(t, nil)
	plan := createPlanRunPlan(t, f, "queue-plan", map[string]any{"concurrencyPolicy": "queue", "maxConcurrent": 1})

	running := triggerPlanRun(t, f, plan.ID, "queue-a")
	if running.Status != domain.SchedulePlanRunStatusRunning || f.launcher.Calls() != 1 {
		t.Fatalf("first queue run = %+v calls=%d", running, f.launcher.Calls())
	}
	f.clock.Advance(time.Second)
	queuedB := triggerPlanRun(t, f, plan.ID, "queue-b")
	if queuedB.Status != domain.SchedulePlanRunStatusQueued || queuedB.QueueReason != domain.SchedulePlanRunQueueMaxConcurrent ||
		queuedB.QueuedAt == nil || queuedB.QueueSeq <= 0 || queuedB.RunID != "" || queuedB.SkipReason != "" {
		t.Fatalf("queued B = %+v", queuedB)
	}
	f.clock.Advance(time.Second)
	queuedC := triggerPlanRun(t, f, plan.ID, "queue-c")
	f.clock.Advance(time.Second)
	queuedD := triggerPlanRun(t, f, plan.ID, "queue-d")
	if queuedB.QueueSeq >= queuedC.QueueSeq || queuedC.QueueSeq >= queuedD.QueueSeq {
		t.Fatalf("queue sequence not ordered: B=%d C=%d D=%d", queuedB.QueueSeq, queuedC.QueueSeq, queuedD.QueueSeq)
	}
	if f.launcher.Calls() != 1 {
		t.Fatalf("queued triggers launched early: %d", f.launcher.Calls())
	}

	dupRec := planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/run", map[string]any{"idempotencyKey": "queue-b"})
	dup := decodePlanResponse[domain.SchedulePlanRun](t, dupRec, http.StatusOK)
	if dup.ID != queuedB.ID || dup.Status != domain.SchedulePlanRunStatusQueued || dup.QueueSeq != queuedB.QueueSeq {
		t.Fatalf("duplicate queued trigger = %+v vs %+v", dup, queuedB)
	}
	if f.launcher.Calls() != 1 {
		t.Fatalf("duplicate queued trigger launched: %d", f.launcher.Calls())
	}

	cancelledC := decodePlanResponse[domain.SchedulePlanRun](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plan-runs/"+queuedC.ID+"/cancel", nil), http.StatusOK)
	if cancelledC.Status != domain.SchedulePlanRunStatusCancelled || cancelledC.FinishedAt == nil || cancelledC.RunID != "" {
		t.Fatalf("cancelled queued trigger = %+v", cancelledC)
	}

	exec.finish(t, f, running.ID, "succeeded")
	f.clock.Advance(time.Second)
	result, err := f.service.Tick(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Triggered != 1 || result.Queued != 0 || result.Skipped != 0 || result.Failed != 0 || result.Recovered != 0 {
		t.Fatalf("first drain tick = %+v", result)
	}
	if f.launcher.Calls() != 2 {
		t.Fatalf("launcher calls after first drain = %d, want 2", f.launcher.Calls())
	}
	storeB, ok := f.store.SchedulePlanRun(queuedB.ID)
	if !ok || storeB.Status != domain.SchedulePlanRunStatusRunning || storeB.RunID == "" {
		t.Fatalf("queued B after drain = %+v ok=%v", storeB, ok)
	}
	storeD, ok := f.store.SchedulePlanRun(queuedD.ID)
	if !ok || storeD.Status != domain.SchedulePlanRunStatusQueued {
		t.Fatalf("queued D while B runs = %+v ok=%v", storeD, ok)
	}

	f.clock.Advance(time.Second)
	queuedE := triggerPlanRun(t, f, plan.ID, "queue-e")
	if queuedE.Status != domain.SchedulePlanRunStatusQueued || queuedE.QueueSeq <= queuedD.QueueSeq {
		t.Fatalf("queued E = %+v", queuedE)
	}
	restarted := schedule.NewPlanService(f.store, f.launcher, schedule.PlanServiceOptions{
		InstanceID: "spr-scheduler-restarted", LeaseTTL: 30 * time.Second, CatchUpGrace: 5 * time.Minute, Now: f.clock.Now,
	})
	stillBlocked, err := restarted.Tick(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if stillBlocked.Triggered != 0 || f.launcher.Calls() != 2 {
		t.Fatalf("restart tick while slot occupied = %+v calls=%d", stillBlocked, f.launcher.Calls())
	}

	exec.finish(t, f, queuedB.ID, "succeeded")
	f.clock.Advance(time.Second)
	drainedD, err := restarted.Tick(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if drainedD.Triggered != 1 || f.launcher.Calls() != 3 {
		t.Fatalf("restart drain D = %+v calls=%d", drainedD, f.launcher.Calls())
	}
	storeD, _ = f.store.SchedulePlanRun(queuedD.ID)
	storeE, _ := f.store.SchedulePlanRun(queuedE.ID)
	if storeD.Status != domain.SchedulePlanRunStatusRunning || storeD.RunID == "" || storeE.Status != domain.SchedulePlanRunStatusQueued {
		t.Fatalf("FIFO drain after restart D=%+v E=%+v", storeD, storeE)
	}

	exec.finish(t, f, queuedD.ID, "succeeded")
	f.clock.Advance(time.Second)
	drainedE, err := restarted.Tick(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if drainedE.Triggered != 1 || f.launcher.Calls() != 4 {
		t.Fatalf("drain E = %+v calls=%d", drainedE, f.launcher.Calls())
	}

	wantOrder := []string{running.ID, queuedB.ID, queuedD.ID, queuedE.ID}
	gotOrder := exec.startedIDs()
	if len(gotOrder) != len(wantOrder) {
		t.Fatalf("started order = %v, want %v", gotOrder, wantOrder)
	}
	for i := range wantOrder {
		if gotOrder[i] != wantOrder[i] {
			t.Fatalf("started order = %v, want %v", gotOrder, wantOrder)
		}
	}

	page := listPlanRuns(t, f, f.viewer, plan.ID, http.StatusOK)
	if page.Total != 5 {
		t.Fatalf("ledger total = %d, want 5", page.Total)
	}
	for _, id := range []string{cancelledC.ID, queuedD.ID, queuedE.ID} {
		findPlanRun(t, page, id)
	}
	if storedC := findPlanRun(t, page, cancelledC.ID); storedC.Status != domain.SchedulePlanRunStatusCancelled || storedC.RunID != "" {
		t.Fatalf("cancelled C changed: %+v", storedC)
	}
	if stored := findPlanRun(t, page, queuedB.ID); stored.Status != domain.SchedulePlanRunStatusSucceeded || stored.RunID == "" {
		t.Fatalf("B final ledger = %+v", stored)
	}
}

func TestSchedulePlanConcurrentSchedulersDrainQueuedTriggerOnce(t *testing.T) {
	f, exec := newFakePlanRunFixture(t, nil)
	plan := createPlanRunPlan(t, f, "queue-concurrent", map[string]any{"concurrencyPolicy": "queue", "maxConcurrent": 1})
	running := triggerPlanRun(t, f, plan.ID, "concurrent-a")
	f.clock.Advance(time.Second)
	queuedB := triggerPlanRun(t, f, plan.ID, "concurrent-b")
	f.clock.Advance(time.Second)
	queuedC := triggerPlanRun(t, f, plan.ID, "concurrent-c")
	if running.Status != domain.SchedulePlanRunStatusRunning || queuedB.Status != domain.SchedulePlanRunStatusQueued || queuedC.Status != domain.SchedulePlanRunStatusQueued {
		t.Fatalf("setup ledgers = %+v %+v %+v", running, queuedB, queuedC)
	}

	exec.finish(t, f, running.ID, "succeeded")
	f.clock.Advance(time.Second)
	const schedulers = 6
	services := make([]*schedule.PlanService, schedulers)
	for i := range schedulers {
		services[i] = schedule.NewPlanService(f.store, f.launcher, schedule.PlanServiceOptions{
			InstanceID: "spr-concurrent-" + string(rune('a'+i)), LeaseTTL: 30 * time.Second,
			CatchUpGrace: 5 * time.Minute, Now: f.clock.Now,
		})
	}
	tickConcurrently := func() {
		t.Helper()
		start := make(chan struct{})
		var wg sync.WaitGroup
		errs := make(chan error, schedulers)
		for _, service := range services {
			wg.Add(1)
			go func(s *schedule.PlanService) {
				defer wg.Done()
				<-start
				if _, err := s.Tick(context.Background()); err != nil {
					errs <- err
				}
			}(service)
		}
		close(start)
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatalf("concurrent tick: %v", err)
		}
	}

	tickConcurrently()
	if f.launcher.Calls() != 2 {
		t.Fatalf("launcher calls after concurrent drain = %d, want 2", f.launcher.Calls())
	}
	storeB, ok := f.store.SchedulePlanRun(queuedB.ID)
	if !ok || storeB.Status != domain.SchedulePlanRunStatusRunning || storeB.RunID == "" {
		t.Fatalf("B after concurrent drain = %+v ok=%v", storeB, ok)
	}
	storeC, ok := f.store.SchedulePlanRun(queuedC.ID)
	if !ok || storeC.Status != domain.SchedulePlanRunStatusQueued || storeC.RunID != "" {
		t.Fatalf("C after concurrent drain = %+v ok=%v", storeC, ok)
	}

	tickConcurrently()
	if f.launcher.Calls() != 2 {
		t.Fatalf("occupied slot launched queued trigger: calls=%d", f.launcher.Calls())
	}

	exec.finish(t, f, queuedB.ID, "succeeded")
	f.clock.Advance(time.Second)
	tickConcurrently()
	if f.launcher.Calls() != 3 {
		t.Fatalf("launcher calls after second concurrent drain = %d, want 3", f.launcher.Calls())
	}
	gotOrder := exec.startedIDs()
	if len(gotOrder) != 3 || gotOrder[0] != running.ID || gotOrder[1] != queuedB.ID || gotOrder[2] != queuedC.ID {
		t.Fatalf("started order = %v", gotOrder)
	}
}

func TestSchedulePlanCancelPreviousCancelsOldestActiveBeforeLaunch(t *testing.T) {
	f, exec := newFakePlanRunFixture(t, nil)
	plan := createPlanRunPlan(t, f, "cancel-plan", map[string]any{"concurrencyPolicy": "cancel_previous", "maxConcurrent": 2})

	first := triggerPlanRun(t, f, plan.ID, "cancel-a")
	f.clock.Advance(time.Second)
	second := triggerPlanRun(t, f, plan.ID, "cancel-b")
	f.clock.Advance(time.Second)
	third := triggerPlanRun(t, f, plan.ID, "cancel-c")
	if third.Status != domain.SchedulePlanRunStatusRunning || third.RunID == "" {
		t.Fatalf("cancel_previous new run = %+v", third)
	}
	firstRunID := domain.SchedulePlanRunRunID(first.ID)
	thirdStart := eventPosition(t, exec.eventSnapshot(), "start:"+third.ID)
	firstCancel := eventPosition(t, exec.eventSnapshot(), "cancel:"+firstRunID)
	if firstCancel > thirdStart {
		t.Fatalf("displaced run was not cancelled before launch: %v", exec.eventSnapshot())
	}
	if stored, _ := f.store.SchedulePlanRun(first.ID); stored.Status != domain.SchedulePlanRunStatusCancelled || stored.RunID != first.RunID {
		t.Fatalf("displaced first ledger = %+v", stored)
	}
	if run, ok := f.store.RunState(firstRunID); !ok || run.Status != "cancelled" {
		t.Fatalf("displaced first run = %+v ok=%v", run, ok)
	}
	if stored, _ := f.store.SchedulePlanRun(second.ID); stored.Status != domain.SchedulePlanRunStatusRunning || stored.RunID != second.RunID {
		t.Fatalf("second active ledger = %+v", stored)
	}

	f.clock.Advance(time.Second)
	fourth := triggerPlanRun(t, f, plan.ID, "cancel-d")
	if fourth.Status != domain.SchedulePlanRunStatusRunning || fourth.RunID == "" {
		t.Fatalf("cancel_previous fourth run = %+v", fourth)
	}
	secondRunID := domain.SchedulePlanRunRunID(second.ID)
	fourthStart := eventPosition(t, exec.eventSnapshot(), "start:"+fourth.ID)
	secondCancel := eventPosition(t, exec.eventSnapshot(), "cancel:"+secondRunID)
	if secondCancel > fourthStart {
		t.Fatalf("second displaced run was not cancelled before launch: %v", exec.eventSnapshot())
	}
	if stored, _ := f.store.SchedulePlanRun(second.ID); stored.Status != domain.SchedulePlanRunStatusCancelled {
		t.Fatalf("second displaced ledger = %+v", stored)
	}
	if stored, _ := f.store.SchedulePlanRun(third.ID); stored.Status != domain.SchedulePlanRunStatusRunning {
		t.Fatalf("third ledger = %+v", stored)
	}
	cancels := f.launcher.Cancels()
	if len(cancels) != 2 || cancels[0] != firstRunID || cancels[1] != secondRunID {
		t.Fatalf("cancel calls = %v, want [%s %s]", cancels, firstRunID, secondRunID)
	}

	page := listPlanRuns(t, f, f.viewer, plan.ID, http.StatusOK)
	if page.Total != 4 {
		t.Fatalf("cancel_previous ledger total = %d, want 4", page.Total)
	}

	planOne := createPlanRunPlan(t, f, "cancel-plan-one", map[string]any{"concurrencyPolicy": "cancel_previous", "maxConcurrent": 1})
	f.clock.Advance(time.Second)
	oneA := triggerPlanRun(t, f, planOne.ID, "one-a")
	f.clock.Advance(time.Second)
	oneB := triggerPlanRun(t, f, planOne.ID, "one-b")
	oneARunID := domain.SchedulePlanRunRunID(oneA.ID)
	if eventPosition(t, exec.eventSnapshot(), "cancel:"+oneARunID) > eventPosition(t, exec.eventSnapshot(), "start:"+oneB.ID) {
		t.Fatalf("maxConcurrent=1 displaced run launched first: %v", exec.eventSnapshot())
	}
	if stored, _ := f.store.SchedulePlanRun(oneA.ID); stored.Status != domain.SchedulePlanRunStatusCancelled {
		t.Fatalf("maxConcurrent=1 displaced ledger = %+v", stored)
	}
	pageOne := listPlanRuns(t, f, f.viewer, planOne.ID, http.StatusOK)
	if pageOne.Total != 2 || findPlanRun(t, pageOne, oneB.ID).Status != domain.SchedulePlanRunStatusRunning {
		t.Fatalf("maxConcurrent=1 ledger = %+v", pageOne)
	}
}
