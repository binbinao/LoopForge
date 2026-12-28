package httpapi

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
	"agentflow/internal/schedule"
	"agentflow/internal/tracker"
)

type testPlanClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *testPlanClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now.UTC()
}

func (c *testPlanClock) Set(v time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = v.UTC()
}

func (c *testPlanClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d).UTC()
}

type testPlanLauncher struct {
	mu           sync.Mutex
	start        func(context.Context, domain.SchedulePlanLaunch) (domain.Run, error)
	cancel       func(string) error
	setClock     func(func() time.Time)
	resume       func() []string
	failDeadline func(string) (bool, error)
	calls        int32
	cancels      []string
	launches     []domain.SchedulePlanLaunch
}

func (l *testPlanLauncher) SetClock(fn func() time.Time) {
	l.mu.Lock()
	setter := l.setClock
	l.mu.Unlock()
	if setter != nil {
		setter(fn)
	}
}

func (l *testPlanLauncher) ResumeInterruptedRuns() []string {
	l.mu.Lock()
	resume := l.resume
	l.mu.Unlock()
	if resume == nil {
		return nil
	}
	return resume()
}

func (l *testPlanLauncher) FailSchedulePlanRunDeadline(runID string) (bool, error) {
	l.mu.Lock()
	failDeadline := l.failDeadline
	l.mu.Unlock()
	if failDeadline == nil {
		return false, nil
	}
	return failDeadline(runID)
}

func (l *testPlanLauncher) StartSchedulePlanRun(ctx context.Context, launch domain.SchedulePlanLaunch) (domain.Run, error) {
	atomic.AddInt32(&l.calls, 1)
	l.mu.Lock()
	l.launches = append(l.launches, launch)
	fn := l.start
	l.mu.Unlock()
	if fn == nil {
		return domain.Run{}, errors.New("no test launcher configured")
	}
	return fn(ctx, launch)
}

func (l *testPlanLauncher) CancelSchedulePlanRun(runID string) error {
	l.mu.Lock()
	l.cancels = append(l.cancels, runID)
	fn := l.cancel
	l.mu.Unlock()
	if fn != nil {
		return fn(runID)
	}
	return nil
}

func (l *testPlanLauncher) Calls() int {
	return int(atomic.LoadInt32(&l.calls))
}

func (l *testPlanLauncher) Cancels() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, len(l.cancels))
	copy(out, l.cancels)
	return out
}

func (l *testPlanLauncher) FirstLaunch(t *testing.T) domain.SchedulePlanLaunch {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.launches) == 0 {
		t.Fatal("launcher was not called")
	}
	return l.launches[0]
}

type planRunFixture struct {
	store                           *repo.Store
	server                          http.Handler
	engine                          *engine.Engine
	service                         *schedule.PlanService
	launcher                        *testPlanLauncher
	clock                           *testPlanClock
	owner, member, viewer, outsider domain.User
	workflow                        domain.WorkflowDefinition
}

func newPlanRunFixture(
	t *testing.T,
	configure func(*schedule.PlanServiceOptions),
	start func(context.Context, domain.SchedulePlanLaunch) (domain.Run, error),
	cancel func(string) error,
) *planRunFixture {
	t.Helper()
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "schedule-plan-run-test-secret")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")
	st, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	for _, login := range []string{"spr-owner", "spr-member", "spr-viewer", "spr-outsider"} {
		if err := st.PutUser(domain.User{LoginName: login, CodeBuddyAPIKey: "key-" + login}); err != nil {
			t.Fatal(err)
		}
	}
	owner, _ := st.UserByLoginName("spr-owner")
	member, _ := st.UserByLoginName("spr-member")
	viewer, _ := st.UserByLoginName("spr-viewer")
	outsider, _ := st.UserByLoginName("spr-outsider")
	if err := st.PutProject(domain.Project{ID: "spr-project", Name: "Plan Runs", OwnerID: owner.ID, Members: []domain.ProjectMember{
		{UserID: member.ID, Role: "member"},
		{UserID: viewer.ID, Role: "viewer"},
	}}); err != nil {
		t.Fatal(err)
	}
	if err := st.PutProject(domain.Project{ID: "spr-other", Name: "Other", OwnerID: outsider.ID}); err != nil {
		t.Fatal(err)
	}
	wf := domain.WorkflowDefinition{
		ID: "spr-workflow", Name: "Workflow v1", ProjectID: "spr-project", Status: "published", Version: 1,
		SandboxProfileID: repo.TestNativeSandboxID,
		Nodes:            []domain.WorkflowNode{{ID: "work", Name: "Work", Type: "script", ScriptLanguage: "shell", Script: "true", MaxAttempts: 1}},
	}
	if err := st.PutWorkflow(wf); err != nil {
		t.Fatal(err)
	}
	eng := engine.New(st, runtime.NewManager(filepath.Join(t.TempDir(), "workspaces")))
	eng.ConfigureExecution("spr-engine-instance", "spr-test-host", time.Minute, false)
	clock := &testPlanClock{now: time.Now().UTC()}
	launcher := &testPlanLauncher{start: start, cancel: cancel}
	if launcher.start == nil {
		launcher.start = func(ctx context.Context, launch domain.SchedulePlanLaunch) (domain.Run, error) {
			return eng.StartSchedulePlanRun(ctx, launch)
		}
	}
	if launcher.cancel == nil {
		launcher.cancel = func(runID string) error { return eng.CancelSchedulePlanRun(runID) }
	}
	opts := schedule.PlanServiceOptions{
		InstanceID: "spr-scheduler-a", LeaseTTL: 30 * time.Second, TickInterval: time.Hour,
		CatchUpGrace: 5 * time.Minute, Now: clock.Now,
	}
	if configure != nil {
		configure(&opts)
	}
	svc := schedule.NewPlanService(st, launcher, opts)
	server := newWithNotifications(st, eng, tracker.NewService(), "", "", notification.New(st), nil, nil, nil, svc)
	return &planRunFixture{
		store: st, server: server, engine: eng, service: svc, launcher: launcher, clock: clock,
		owner: owner, member: member, viewer: viewer, outsider: outsider, workflow: wf,
	}
}

func createPlanRunPlan(t *testing.T, f *planRunFixture, id string, extra map[string]any) domain.SchedulePlan {
	t.Helper()
	body := map[string]any{
		"id": id, "projectId": "spr-project", "name": "Plan " + id,
		"workflowId": "spr-workflow", "intervalSec": 30,
	}
	for k, v := range extra {
		body[k] = v
	}
	return decodePlanResponse[domain.SchedulePlan](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans", body), http.StatusCreated)
}

func enablePlanRunPlan(t *testing.T, f *planRunFixture, id string, revision int) domain.SchedulePlan {
	t.Helper()
	return decodePlanResponse[domain.SchedulePlan](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/"+id+"/enabled", map[string]any{"enabled": true, "revision": revision}), http.StatusOK)
}

func listPlanRuns(t *testing.T, f *planRunFixture, user domain.User, planID string, want int) schedulePlanRunListPage {
	t.Helper()
	return decodePlanResponse[schedulePlanRunListPage](
		t, planRequestAuthed(t, f.server, user, http.MethodGet, "/api/schedule-plans/"+planID+"/runs", nil), want)
}

func TestSchedulePlanTimerTriggerIsUniqueAcrossSchedulers(t *testing.T) {
	f := newPlanRunFixture(t, nil, nil, nil)
	plan := createPlanRunPlan(t, f, "timer-plan", map[string]any{
		"description": "run scheduled timer",
		"parameters": []map[string]any{
			{"name": "branch", "type": "string", "default": "main"},
			{"name": "note", "type": "string"},
		},
	})
	plan = enablePlanRunPlan(t, f, plan.ID, plan.Revision)
	if plan.NextRunAt == nil {
		t.Fatalf("enabled plan has no nextRunAt: %+v", plan)
	}
	scheduledFor := plan.NextRunAt.UTC()
	f.clock.Set(scheduledFor.Add(2 * time.Second))

	services := []*schedule.PlanService{f.service}
	for _, id := range []string{"spr-scheduler-b", "spr-scheduler-c", "spr-scheduler-d"} {
		services = append(services, schedule.NewPlanService(f.store, f.launcher, schedule.PlanServiceOptions{
			InstanceID: id, LeaseTTL: 30 * time.Second, CatchUpGrace: 5 * time.Minute, Now: f.clock.Now,
		}))
	}
	type tickOutcome struct {
		result schedule.PlanTickResult
		err    error
	}
	outcomes := make(chan tickOutcome, len(services))
	var wg sync.WaitGroup
	for _, svc := range services {
		wg.Add(1)
		go func(s *schedule.PlanService) {
			defer wg.Done()
			res, err := s.Tick(context.Background())
			outcomes <- tickOutcome{res, err}
		}(svc)
	}
	wg.Wait()
	close(outcomes)
	triggered := 0
	for out := range outcomes {
		if out.err != nil {
			t.Fatalf("tick error: %v", out.err)
		}
		triggered += out.result.Triggered
	}
	if triggered != 1 {
		t.Fatalf("triggered = %d, want 1", triggered)
	}
	if f.launcher.Calls() != 1 {
		t.Fatalf("launcher calls = %d, want 1", f.launcher.Calls())
	}

	// Repeating ticks at the same clock time, including on another instance,
	// must not produce another ledger row or run.
	if _, err := services[1].Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.service.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}

	page := listPlanRuns(t, f, f.owner, plan.ID, http.StatusOK)
	if page.Total != 1 || len(page.Items) != 1 {
		t.Fatalf("plan run ledger = %+v", page)
	}
	ledger := page.Items[0]
	if ledger.Status != domain.SchedulePlanRunStatusRunning || ledger.TriggerOrigin != domain.SchedulePlanTriggerOriginTimer {
		t.Fatalf("ledger status/origin = %+v", ledger)
	}
	if ledger.ScheduledFor == nil || !ledger.ScheduledFor.Equal(scheduledFor) {
		t.Fatalf("ledger scheduledFor = %v, want %v", ledger.ScheduledFor, scheduledFor)
	}
	if ledger.PlanRevision != plan.Revision || ledger.Parameters["branch"] != "main" {
		t.Fatalf("ledger snapshot revision/params = %+v", ledger)
	}
	if ledger.RunID == "" {
		t.Fatal("ledger has no linked run id")
	}
	launch := f.launcher.FirstLaunch(t)
	if launch.TriggerOrigin != domain.SchedulePlanTriggerOriginTimer || launch.ScheduledFor == nil || !launch.ScheduledFor.Equal(scheduledFor) {
		t.Fatalf("launch trigger metadata = %+v", launch)
	}

	run := decodePlanResponse[domain.Run](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodGet, "/api/runs/"+ledger.RunID, nil), http.StatusOK)
	if run.SchedulePlanID != plan.ID || run.SchedulePlanRunID != ledger.ID || run.TriggerOrigin != domain.SchedulePlanTriggerOriginTimer {
		t.Fatalf("run linkage = plan=%q planRun=%q origin=%q", run.SchedulePlanID, run.SchedulePlanRunID, run.TriggerOrigin)
	}
	if run.ScheduledFor == nil || !run.ScheduledFor.Equal(scheduledFor) {
		t.Fatalf("run scheduledFor = %v, want %v", run.ScheduledFor, scheduledFor)
	}
	if run.WorkflowSnapshot.Name != "Workflow v1" || run.Input != "run scheduled timer" {
		t.Fatalf("run snapshot/input = %q %q", run.WorkflowSnapshot.Name, run.Input)
	}
	if run.ExecutionContext.ProjectID != "spr-project" || run.ExecutionContext.ResponsibleUserID != f.owner.ID {
		t.Fatalf("run execution context = %+v", run.ExecutionContext)
	}

	updated, _ := f.store.SchedulePlan(plan.ID)
	if updated.NextRunAt == nil || !updated.NextRunAt.After(scheduledFor) {
		t.Fatalf("plan nextRunAt did not advance past %v: %v", scheduledFor, updated.NextRunAt)
	}
}

func TestSchedulePlanManualTriggerIsIdempotentAndUsesFrozenSnapshot(t *testing.T) {
	f := newPlanRunFixture(t, nil, nil, nil)
	plan := createPlanRunPlan(t, f, "manual-plan", map[string]any{
		"description":   "manual default input",
		"parameters":    []map[string]any{{"name": "branch", "type": "string", "default": "main"}},
		"maxConcurrent": 2,
	})
	v2, ok := f.store.Workflow("spr-workflow")
	if !ok {
		t.Fatal("workflow missing")
	}
	v2.Name = "Workflow v2"
	v2.Version = 2
	if err := f.store.PutWorkflow(v2); err != nil {
		t.Fatal(err)
	}

	rec := planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/run", map[string]any{
		"idempotencyKey": "idem-1", "input": "manual input", "parameters": map[string]string{"branch": "release"},
	})
	first := decodePlanResponse[domain.SchedulePlanRun](t, rec, http.StatusCreated)
	if first.TriggerOrigin != domain.SchedulePlanTriggerOriginManual || first.IdempotencyKey != "idem-1" || first.Status != domain.SchedulePlanRunStatusRunning {
		t.Fatalf("first manual ledger = %+v", first)
	}
	if first.PlanSnapshot.WorkflowVersion != 1 || first.PlanSnapshot.WorkflowSnapshot.Name != "Workflow v1" || first.Parameters["branch"] != "release" {
		t.Fatalf("manual ledger did not freeze snapshot/params: %+v", first)
	}
	if first.RunID == "" {
		t.Fatal("manual trigger did not link a run")
	}
	run := decodePlanResponse[domain.Run](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodGet, "/api/runs/"+first.RunID, nil), http.StatusOK)
	if run.WorkflowSnapshot.Name != "Workflow v1" || run.Input != "manual input" || run.SchedulePlanRunID != first.ID {
		t.Fatalf("manual run snapshot/link = %+v", run)
	}
	if run.SchedulePlanID != plan.ID || run.TriggerOrigin != domain.SchedulePlanTriggerOriginManual || run.ScheduledFor != nil {
		t.Fatalf("manual run origin metadata = %+v", run)
	}

	dup := decodePlanResponse[domain.SchedulePlanRun](
		t, planRequestAuthed(t, f.server, f.member, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/run", map[string]any{
			"idempotencyKey": "idem-1", "input": "ignored duplicate",
		}), http.StatusOK)
	if dup.ID != first.ID || dup.RunID != first.RunID || dup.Status != first.Status {
		t.Fatalf("duplicate idempotency key created a different ledger: %+v vs %+v", dup, first)
	}
	if f.launcher.Calls() != 1 {
		t.Fatalf("duplicate manual trigger launched %d times, want 1", f.launcher.Calls())
	}

	noKey := decodePlanResponse[domain.SchedulePlanRun](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/run", map[string]any{}),
		http.StatusCreated)
	if noKey.ID == first.ID || noKey.RunID == first.RunID || noKey.IdempotencyKey == "" {
		t.Fatalf("missing idempotency key did not create an independent manual run: %+v", noKey)
	}
	if f.launcher.Calls() != 2 {
		t.Fatalf("manual launches = %d, want 2", f.launcher.Calls())
	}
	if page := listPlanRuns(t, f, f.viewer, plan.ID, http.StatusOK); page.Total != 2 {
		t.Fatalf("ledger total = %d, want 2", page.Total)
	}
	detail := decodePlanResponse[domain.SchedulePlanRun](
		t, planRequestAuthed(t, f.server, f.viewer, http.MethodGet, "/api/schedule-plan-runs/"+first.ID, nil), http.StatusOK)
	if detail.ID != first.ID || detail.RunID != first.RunID {
		t.Fatalf("ledger detail = %+v", detail)
	}
	scoped := decodePlanResponse[domain.SchedulePlanRun](
		t, planRequestAuthed(t, f.server, f.viewer, http.MethodGet, "/api/schedule-plans/"+plan.ID+"/runs/"+first.ID, nil), http.StatusOK)
	if scoped.ID != first.ID {
		t.Fatalf("scoped ledger detail = %+v", scoped)
	}

	if rec := planRequestAuthed(t, f.server, f.viewer, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/run", map[string]any{"idempotencyKey": "viewer"}); rec.Code != http.StatusForbidden {
		t.Fatalf("viewer trigger = %d: %s", rec.Code, rec.Body.String())
	}
	if rec := planRequestAuthed(t, f.server, f.outsider, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/run", map[string]any{"idempotencyKey": "outsider"}); rec.Code != http.StatusForbidden {
		t.Fatalf("outsider trigger = %d: %s", rec.Code, rec.Body.String())
	}
	if rec := planRequestAuthed(t, f.server, f.outsider, http.MethodGet, "/api/schedule-plan-runs/"+first.ID, nil); rec.Code != http.StatusForbidden {
		t.Fatalf("outsider ledger detail = %d: %s", rec.Code, rec.Body.String())
	}
	if rec := planRequestAuthed(t, f.server, f.outsider, http.MethodGet, "/api/schedule-plans/"+plan.ID+"/runs", nil); rec.Code != http.StatusForbidden {
		t.Fatalf("outsider ledger list = %d: %s", rec.Code, rec.Body.String())
	}
	if rec := planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/run", map[string]any{
		"idempotencyKey": "bad-params", "parameters": map[string]string{"missing": "x"},
	}); rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid parameter trigger = %d: %s", rec.Code, rec.Body.String())
	}
	if rec := planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/missing-plan/run", map[string]any{}); rec.Code != http.StatusNotFound {
		t.Fatalf("missing plan trigger = %d: %s", rec.Code, rec.Body.String())
	}

	archived := decodePlanResponse[domain.SchedulePlan](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/archive", map[string]any{}), http.StatusOK)
	if archived.ArchivedAt == nil {
		t.Fatalf("plan was not archived: %+v", archived)
	}
	if rec := planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/run", map[string]any{"idempotencyKey": "after-archive"}); rec.Code != http.StatusConflict {
		t.Fatalf("archived plan trigger = %d: %s", rec.Code, rec.Body.String())
	}
	if page := listPlanRuns(t, f, f.owner, plan.ID, http.StatusOK); page.Total != 2 {
		t.Fatalf("archived plan history total = %d, want 2", page.Total)
	}
}

func TestSchedulePlanMissedGraceIsRecordedSkippedWithoutReplay(t *testing.T) {
	f := newPlanRunFixture(t, func(opts *schedule.PlanServiceOptions) {
		opts.CatchUpGrace = 10 * time.Second
	}, nil, nil)
	plan := createPlanRunPlan(t, f, "grace-plan", nil)
	plan = enablePlanRunPlan(t, f, plan.ID, plan.Revision)
	if plan.NextRunAt == nil {
		t.Fatal("enabled plan missing nextRunAt")
	}
	scheduledFor := plan.NextRunAt.UTC()
	f.clock.Set(scheduledFor.Add(5*time.Minute - time.Second))

	result, err := f.service.Tick(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Triggered != 0 || result.Skipped != 10 || result.Recovered != 0 || result.Failed != 0 {
		t.Fatalf("missed grace tick result = %+v", result)
	}
	if f.launcher.Calls() != 0 {
		t.Fatalf("missed grace still launched a run: %d", f.launcher.Calls())
	}
	page := listPlanRuns(t, f, f.owner, plan.ID, http.StatusOK)
	if page.Total != 10 || len(page.Items) != 10 {
		t.Fatalf("missed grace ledger = %+v", page)
	}
	for _, ledger := range page.Items {
		if ledger.Status != domain.SchedulePlanRunStatusSkipped || ledger.SkipReason != domain.SchedulePlanRunSkipMissedGrace {
			t.Fatalf("missed grace status/reason = %q/%q", ledger.Status, ledger.SkipReason)
		}
		if ledger.RunID != "" || ledger.FinishedAt == nil || ledger.ScheduledFor == nil || ledger.ScheduledFor.Before(scheduledFor) || ledger.ScheduledFor.After(scheduledFor.Add(4*time.Minute+30*time.Second)) {
			t.Fatalf("missed grace ledger fields = %+v", ledger)
		}
	}
	if _, err := f.service.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if page := listPlanRuns(t, f, f.owner, plan.ID, http.StatusOK); page.Total != 10 {
		t.Fatalf("missed grace replayed on next tick: %+v", page)
	}
	runs := decodePlanResponse[struct {
		Items []domain.Run `json:"items"`
	}](t, planRequestAuthed(t, f.server, f.owner, http.MethodGet, "/api/runs", nil), http.StatusOK)
	if len(runs.Items) != 0 {
		t.Fatalf("skipped plan run created normal runs: %+v", runs.Items)
	}
}

func TestSchedulePlanMissedOccurrencesRecordedIndividuallyAndIdempotentAcrossRestart(t *testing.T) {
	f, _ := newFakePlanRunFixture(t, func(opts *schedule.PlanServiceOptions) {
		opts.CatchUpGrace = 10 * time.Second
	})
	plan := createPlanRunPlan(t, f, "multi-missed-plan", nil)
	plan = enablePlanRunPlan(t, f, plan.ID, plan.Revision)
	if plan.NextRunAt == nil {
		t.Fatal("enabled plan missing nextRunAt")
	}
	scheduledFor := plan.NextRunAt.UTC()
	f.clock.Set(scheduledFor.Add(2*time.Minute + 20*time.Second))

	result, err := f.service.Tick(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Triggered != 0 || result.Skipped != 5 || result.Recovered != 0 || result.Failed != 0 {
		t.Fatalf("multi-missed tick result = %+v, want 5 skipped", result)
	}
	if f.launcher.Calls() != 0 {
		t.Fatalf("multi-missed occurrences launched %d runs", f.launcher.Calls())
	}
	page := listPlanRuns(t, f, f.owner, plan.ID, http.StatusOK)
	if page.Total != 5 || len(page.Items) != 5 {
		t.Fatalf("multi-missed ledger total = %d items = %d, want 5", page.Total, len(page.Items))
	}
	byScheduled := make(map[string]domain.SchedulePlanRun, len(page.Items))
	triggerKeys := make(map[string]bool, len(page.Items))
	for _, ledger := range page.Items {
		if ledger.Status != domain.SchedulePlanRunStatusSkipped || ledger.SkipReason != domain.SchedulePlanRunSkipMissedGrace {
			t.Fatalf("missed ledger status/reason = %q/%q", ledger.Status, ledger.SkipReason)
		}
		if ledger.RunID != "" || ledger.FinishedAt == nil || ledger.ScheduledFor == nil {
			t.Fatalf("missed ledger fields = %+v", ledger)
		}
		if triggerKeys[ledger.TriggerKey] {
			t.Fatalf("duplicate trigger key %q", ledger.TriggerKey)
		}
		triggerKeys[ledger.TriggerKey] = true
		byScheduled[ledger.ScheduledFor.UTC().Format(time.RFC3339Nano)] = ledger
	}
	for i := range 5 {
		at := scheduledFor.Add(time.Duration(i) * 30 * time.Second)
		if _, ok := byScheduled[at.Format(time.RFC3339Nano)]; !ok {
			t.Fatalf("missing missed occurrence %s in %+v", at, page.Items)
		}
	}

	restarted := schedule.NewPlanService(f.store, f.launcher, schedule.PlanServiceOptions{
		InstanceID: "spr-scheduler-restarted", LeaseTTL: 30 * time.Second,
		CatchUpGrace: 10 * time.Second, Now: f.clock.Now,
	})
	restartedResult, err := restarted.Tick(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if restartedResult.Skipped != 0 || restartedResult.Triggered != 0 {
		t.Fatalf("restarted tick = %+v, want no replay", restartedResult)
	}
	if page := listPlanRuns(t, f, f.owner, plan.ID, http.StatusOK); page.Total != 5 {
		t.Fatalf("restarted tick duplicated ledger rows: %+v", page)
	}
	if f.launcher.Calls() != 0 {
		t.Fatalf("restarted tick launched %d runs", f.launcher.Calls())
	}
}

func TestSchedulePlanCatchUpGraceBoundaryIncludesExactBoundary(t *testing.T) {
	f, exec := newFakePlanRunFixture(t, func(opts *schedule.PlanServiceOptions) {
		opts.CatchUpGrace = 60 * time.Second
	})
	plan := createPlanRunPlan(t, f, "grace-boundary-plan", map[string]any{"maxConcurrent": 20})
	plan = enablePlanRunPlan(t, f, plan.ID, plan.Revision)
	scheduledFor := plan.NextRunAt.UTC()
	// Occurrences at +0s, +30s, and +60s are all within grace when the oldest
	// occurrence is exactly at the grace boundary.
	f.clock.Set(scheduledFor.Add(60 * time.Second))

	result, err := f.service.Tick(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Triggered != 3 || result.Skipped != 0 || result.Failed != 0 {
		t.Fatalf("grace boundary tick result = %+v, want 3 triggered", result)
	}
	if started := exec.startedIDs(); len(started) != 3 {
		t.Fatalf("grace boundary started = %d, want 3", len(started))
	}
	page := listPlanRuns(t, f, f.owner, plan.ID, http.StatusOK)
	if page.Total != 3 || len(page.Items) != 3 {
		t.Fatalf("grace boundary ledger total = %d items = %d, want 3", page.Total, len(page.Items))
	}
	wantScheduled := map[string]bool{
		scheduledFor.Format(time.RFC3339Nano):                       true,
		scheduledFor.Add(30 * time.Second).Format(time.RFC3339Nano): true,
		scheduledFor.Add(60 * time.Second).Format(time.RFC3339Nano): true,
	}
	for _, ledger := range page.Items {
		if ledger.ScheduledFor == nil || !wantScheduled[ledger.ScheduledFor.UTC().Format(time.RFC3339Nano)] {
			t.Fatalf("unexpected grace boundary scheduledFor: %+v", ledger.ScheduledFor)
		}
		if ledger.Status == domain.SchedulePlanRunStatusSkipped {
			t.Fatalf("within-grace occurrence was skipped: %+v", ledger)
		}
	}
	if _, err := f.service.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if page := listPlanRuns(t, f, f.owner, plan.ID, http.StatusOK); page.Total != 3 {
		t.Fatalf("next tick duplicated grace boundary rows: %+v", page)
	}
}

func TestSchedulePlanCatchUpGraceBoundarySkipsOnlyBeyondGrace(t *testing.T) {
	f, exec := newFakePlanRunFixture(t, func(opts *schedule.PlanServiceOptions) {
		opts.CatchUpGrace = 60 * time.Second
	})
	plan := createPlanRunPlan(t, f, "grace-past-plan", map[string]any{"maxConcurrent": 20})
	plan = enablePlanRunPlan(t, f, plan.ID, plan.Revision)
	scheduledFor := plan.NextRunAt.UTC()
	f.clock.Set(scheduledFor.Add(61 * time.Second))

	result, err := f.service.Tick(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Skipped != 1 || result.Triggered != 2 || result.Failed != 0 {
		t.Fatalf("past grace tick result = %+v, want 1 skipped and 2 catch-up", result)
	}
	if started := exec.startedIDs(); len(started) != 2 {
		t.Fatalf("past grace started = %d, want 2", len(started))
	}
	page := listPlanRuns(t, f, f.owner, plan.ID, http.StatusOK)
	if page.Total != 3 {
		t.Fatalf("past grace ledger total = %d, want 3", page.Total)
	}
	var missed, caughtUp int
	for _, ledger := range page.Items {
		if ledger.ScheduledFor == nil {
			t.Fatalf("past grace ledger missing scheduledFor: %+v", ledger)
		}
		switch ledger.Status {
		case domain.SchedulePlanRunStatusSkipped:
			if ledger.SkipReason != domain.SchedulePlanRunSkipMissedGrace || !ledger.ScheduledFor.Equal(scheduledFor) {
				t.Fatalf("unexpected skipped ledger = %+v", ledger)
			}
			missed++
		default:
			caughtUp++
		}
	}
	if missed != 1 || caughtUp != 2 {
		t.Fatalf("past grace ledger breakdown missed=%d caughtUp=%d, want 1/2", missed, caughtUp)
	}
}

func TestSchedulePlanLongDowntimeEnumerationIsBoundedAndResumes(t *testing.T) {
	f, _ := newFakePlanRunFixture(t, func(opts *schedule.PlanServiceOptions) {
		opts.CatchUpGrace = time.Second
	})
	plan := createPlanRunPlan(t, f, "bounded-downtime-plan", map[string]any{"maxConcurrent": 20})
	plan = enablePlanRunPlan(t, f, plan.ID, plan.Revision)
	scheduledFor := plan.NextRunAt.UTC()
	f.clock.Set(scheduledFor.Add(150*30*time.Second + 5*time.Second))

	first, err := f.service.Tick(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if first.Skipped <= 0 || first.Skipped >= 151 || first.Triggered != 0 {
		t.Fatalf("bounded first tick = %+v, want a bounded nonzero skip batch", first)
	}
	firstPage := decodePlanResponse[schedulePlanRunListPage](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodGet, "/api/schedule-plans/"+plan.ID+"/runs?limit=200", nil), http.StatusOK)
	if firstPage.Total != first.Skipped {
		t.Fatalf("bounded first tick ledger total = %d, want %d", firstPage.Total, first.Skipped)
	}

	second, err := f.service.Tick(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if second.Skipped != 151-first.Skipped || second.Triggered != 0 {
		t.Fatalf("bounded second tick = %+v, want remaining %d skipped", second, 151-first.Skipped)
	}
	page := decodePlanResponse[schedulePlanRunListPage](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodGet, "/api/schedule-plans/"+plan.ID+"/runs?limit=200", nil), http.StatusOK)
	if page.Total != 151 || len(page.Items) != 151 {
		t.Fatalf("bounded resumed ledger total = %d items = %d, want 151", page.Total, len(page.Items))
	}
	seen := make(map[string]bool, 151)
	for _, ledger := range page.Items {
		if ledger.ScheduledFor == nil {
			t.Fatalf("bounded ledger missing scheduledFor: %+v", ledger)
		}
		key := ledger.ScheduledFor.UTC().Format(time.RFC3339Nano)
		if seen[key] {
			t.Fatalf("bounded ledger duplicated occurrence %s", key)
		}
		seen[key] = true
	}
	if third, err := f.service.Tick(context.Background()); err != nil || third.Skipped != 0 || third.Triggered != 0 {
		t.Fatalf("bounded third tick = %+v err=%v, want no replay", third, err)
	}
	if f.launcher.Calls() != 0 {
		t.Fatalf("bounded downtime launched %d runs", f.launcher.Calls())
	}
}

func TestSchedulePlanLeaseExpiryRecoveryAndTerminalProtection(t *testing.T) {
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	var calls int32
	f := newPlanRunFixture(t, func(opts *schedule.PlanServiceOptions) {
		opts.LeaseTTL = 2 * time.Second
	}, func(ctx context.Context, launch domain.SchedulePlanLaunch) (domain.Run, error) {
		n := atomic.AddInt32(&calls, 1)
		if n == 1 {
			close(firstStarted)
			<-releaseFirst
			return domain.Run{}, errors.New("simulated crash after lease")
		}
		runID := domain.SchedulePlanRunRunID(launch.PlanRunID)
		return domain.Run{ID: runID, Status: "succeeded", UpdatedAt: time.Now().UTC()}, nil
	}, nil)

	plan := createPlanRunPlan(t, f, "recovery-plan", nil)
	plan = enablePlanRunPlan(t, f, plan.ID, plan.Revision)
	f.clock.Set(plan.NextRunAt.Add(time.Second))

	ctxA, cancelA := context.WithCancel(context.Background())
	doneA := make(chan error, 1)
	go func() {
		_, err := f.service.Tick(ctxA)
		doneA <- err
	}()
	select {
	case <-firstStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("first scheduler did not start materialization")
	}
	page := listPlanRuns(t, f, f.owner, plan.ID, http.StatusOK)
	if page.Total != 1 || page.Items[0].Status != domain.SchedulePlanRunStatusPending {
		t.Fatalf("pending ledger while first scheduler leased = %+v", page)
	}
	ledgerID := page.Items[0].ID

	// Cancelling the context simulates the first scheduler process dying: its
	// lease heartbeat stops, so the lease expires after the clock advances.
	cancelA()
	f.clock.Advance(3 * time.Second)
	recovery := schedule.NewPlanService(f.store, f.launcher, schedule.PlanServiceOptions{
		InstanceID: "spr-scheduler-recovery", LeaseTTL: 2 * time.Second, CatchUpGrace: 5 * time.Minute, Now: f.clock.Now,
	})
	result, err := recovery.Tick(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Recovered != 1 || result.Triggered != 0 || result.Failed != 0 {
		t.Fatalf("recovery tick = %+v", result)
	}
	close(releaseFirst)
	select {
	case err := <-doneA:
		if err != nil {
			t.Fatalf("first scheduler tick error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("first scheduler did not finish after release")
	}
	if atomic.LoadInt32(&calls) != 2 {
		t.Fatalf("launches = %d, want 2 (one crashed, one recovery)", calls)
	}
	page = listPlanRuns(t, f, f.owner, plan.ID, http.StatusOK)
	if page.Total != 1 || len(page.Items) != 1 {
		t.Fatalf("recovery created duplicate ledger rows: %+v", page)
	}
	ledger := page.Items[0]
	if ledger.ID != ledgerID || ledger.Status != domain.SchedulePlanRunStatusSucceeded || ledger.RunID != domain.SchedulePlanRunRunID(ledgerID) {
		t.Fatalf("recovered ledger = %+v", ledger)
	}
	if ledger.Attempts < 2 {
		t.Fatalf("recovered ledger attempts = %d, want >= 2", ledger.Attempts)
	}
	if _, err := recovery.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if page := listPlanRuns(t, f, f.owner, plan.ID, http.StatusOK); page.Items[0].Status != domain.SchedulePlanRunStatusSucceeded || page.Total != 1 {
		t.Fatalf("terminal ledger rewritten by later tick: %+v", page)
	}
}

func TestSchedulePlanMaterializationFailureRecordedAndNotReplayed(t *testing.T) {
	f := newPlanRunFixture(t, func(opts *schedule.PlanServiceOptions) {
		opts.CatchUpGrace = 5 * time.Minute
	}, func(ctx context.Context, launch domain.SchedulePlanLaunch) (domain.Run, error) {
		return domain.Run{}, errors.New("executor unavailable")
	}, nil)
	plan := createPlanRunPlan(t, f, "fail-plan", nil)
	plan = enablePlanRunPlan(t, f, plan.ID, plan.Revision)
	scheduledFor := plan.NextRunAt.UTC()
	f.clock.Set(scheduledFor.Add(2 * time.Second))

	result, err := f.service.Tick(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Triggered != 1 || result.Failed != 1 {
		t.Fatalf("failure tick result = %+v", result)
	}
	page := listPlanRuns(t, f, f.owner, plan.ID, http.StatusOK)
	if page.Total != 1 {
		t.Fatalf("failed ledger page = %+v", page)
	}
	ledger := page.Items[0]
	if ledger.Status != domain.SchedulePlanRunStatusFailed || ledger.Error != "executor unavailable" || ledger.RunID != "" || ledger.FinishedAt == nil {
		t.Fatalf("failed ledger = %+v", ledger)
	}
	if _, err := f.service.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if page := listPlanRuns(t, f, f.owner, plan.ID, http.StatusOK); page.Total != 1 || page.Items[0].Status != domain.SchedulePlanRunStatusFailed {
		t.Fatalf("failed ledger replayed or rewritten: %+v", page)
	}
}

func TestSchedulePlanCancelRunningAndPendingRuns(t *testing.T) {
	t.Run("running", func(t *testing.T) {
		f := newPlanRunFixture(t, nil, nil, nil)
		plan := createPlanRunPlan(t, f, "cancel-running", nil)
		ledger := decodePlanResponse[domain.SchedulePlanRun](
			t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/run", map[string]any{"idempotencyKey": "cancel-1"}),
			http.StatusCreated)
		if ledger.Status != domain.SchedulePlanRunStatusRunning || ledger.RunID == "" {
			t.Fatalf("manual ledger before cancel = %+v", ledger)
		}
		cancelled := decodePlanResponse[domain.SchedulePlanRun](
			t, planRequestAuthed(t, f.server, f.member, http.MethodPost, "/api/schedule-plan-runs/"+ledger.ID+"/cancel", nil), http.StatusOK)
		if cancelled.Status != domain.SchedulePlanRunStatusCancelled {
			t.Fatalf("cancelled ledger = %+v", cancelled)
		}
		run := decodePlanResponse[domain.Run](
			t, planRequestAuthed(t, f.server, f.owner, http.MethodGet, "/api/runs/"+ledger.RunID, nil), http.StatusOK)
		if run.Status != "cancelled" {
			t.Fatalf("linked run status = %q, want cancelled", run.Status)
		}
		again := decodePlanResponse[domain.SchedulePlanRun](
			t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/runs/"+ledger.ID+"/cancel", nil), http.StatusOK)
		if again.Status != domain.SchedulePlanRunStatusCancelled || again.RunID != ledger.RunID {
			t.Fatalf("repeat cancel changed terminal ledger: %+v", again)
		}
		if rec := planRequestAuthed(t, f.server, f.viewer, http.MethodPost, "/api/schedule-plan-runs/"+ledger.ID+"/cancel", nil); rec.Code != http.StatusForbidden {
			t.Fatalf("viewer cancel = %d: %s", rec.Code, rec.Body.String())
		}
	})

	t.Run("pending", func(t *testing.T) {
		started := make(chan struct{})
		release := make(chan struct{})
		f := newPlanRunFixture(t, func(opts *schedule.PlanServiceOptions) {
			opts.LeaseTTL = 30 * time.Second
		}, func(ctx context.Context, launch domain.SchedulePlanLaunch) (domain.Run, error) {
			close(started)
			<-release
			return domain.Run{ID: domain.SchedulePlanRunRunID(launch.PlanRunID), Status: "running", UpdatedAt: time.Now().UTC()}, nil
		}, nil)
		plan := createPlanRunPlan(t, f, "cancel-pending", nil)
		plan = enablePlanRunPlan(t, f, plan.ID, plan.Revision)
		f.clock.Set(plan.NextRunAt.Add(2 * time.Second))
		done := make(chan error, 1)
		go func() {
			_, err := f.service.Tick(context.Background())
			done <- err
		}()
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("pending trigger did not reach launcher")
		}
		page := listPlanRuns(t, f, f.owner, plan.ID, http.StatusOK)
		if page.Total != 1 || page.Items[0].Status != domain.SchedulePlanRunStatusPending {
			t.Fatalf("pending ledger before cancel = %+v", page)
		}
		ledgerID := page.Items[0].ID
		cancelled := decodePlanResponse[domain.SchedulePlanRun](
			t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plan-runs/"+ledgerID+"/cancel", nil), http.StatusOK)
		if cancelled.Status != domain.SchedulePlanRunStatusCancelled {
			t.Fatalf("pending cancel = %+v", cancelled)
		}
		close(release)
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("tick error after release: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("tick did not finish after pending cancel release")
		}
		final := listPlanRuns(t, f, f.owner, plan.ID, http.StatusOK)
		if final.Total != 1 || final.Items[0].Status != domain.SchedulePlanRunStatusCancelled {
			t.Fatalf("cancelled pending ledger was rewritten: %+v", final)
		}
		cancels := f.launcher.Cancels()
		wantRunID := domain.SchedulePlanRunRunID(ledgerID)
		found := false
		for _, id := range cancels {
			if id == wantRunID {
				found = true
			}
		}
		if !found {
			t.Fatalf("cancelled pending launch did not cancel created run %q: %v", wantRunID, cancels)
		}
	})
}

func TestSchedulePlanFailedRunPersistsRootCauseAndBlockedNodes(t *testing.T) {
	f := newPlanRunFixture(t, nil, nil, nil)
	f.engine.ConfigureExecution("spr-engine-instance", "spr-test-host", time.Minute, true)
	wf := domain.WorkflowDefinition{
		ID: "dag-failure-workflow", Name: "DAG failure", ProjectID: "spr-project", Status: "published", Version: 1,
		SandboxProfileID: repo.TestNativeSandboxID,
		Nodes: []domain.WorkflowNode{
			{ID: "root", Name: "Root", Type: "script", ScriptLanguage: "shell", Script: "exit 1", MaxAttempts: 1},
			{ID: "blocked", Name: "Blocked", Type: "script", ScriptLanguage: "shell", Script: "true", MaxAttempts: 1},
		},
		Edges: []domain.WorkflowEdge{{ID: "root-blocked", Source: "root", Target: "blocked", When: "success"}},
	}
	if err := f.store.PutWorkflow(wf); err != nil {
		t.Fatal(err)
	}
	plan := createPlanRunPlan(t, f, "dag-failure-plan", map[string]any{"description": "failure plan", "maxConcurrent": 2, "workflowId": wf.ID})
	rec := planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/run", map[string]any{
		"idempotencyKey": "dag-failure-trigger",
	})
	ledger := decodePlanResponse[domain.SchedulePlanRun](t, rec, http.StatusCreated)
	deadline := time.Now().Add(10 * time.Second)
	for {
		run, ok := f.store.RunState(ledger.RunID)
		if ok && domain.TerminalRunStatus(run.Status) {
			if run.Status != "failed" {
				t.Fatalf("run status = %s, want failed", run.Status)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("run did not finish: status=%s admission=%s root=%s blocked=%s", run.Status, run.AdmissionState, run.Nodes["root"].Status, run.Nodes["blocked"].Status)
		}
		time.Sleep(20 * time.Millisecond)
	}
	detail := decodePlanResponse[domain.SchedulePlanRun](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodGet, "/api/schedule-plan-runs/"+ledger.ID, nil), http.StatusOK)
	if detail.Status != domain.SchedulePlanRunStatusFailed || detail.RootCauseNodeID != "root" ||
		len(detail.BlockedNodeIDs) != 1 || detail.BlockedNodeIDs[0] != "blocked" {
		t.Fatalf("failed plan ledger = %+v", detail)
	}
	run := decodePlanResponse[domain.Run](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodGet, "/api/runs/"+ledger.RunID, nil), http.StatusOK)
	if run.RootCauseNodeID != "root" || len(run.BlockedNodeIDs) != 1 || run.BlockedNodeIDs[0] != "blocked" {
		t.Fatalf("run failure attribution = %+v", run)
	}
	if run.Nodes["root"].Status != "failed" || run.Nodes["blocked"].Status != "skipped" ||
		run.Nodes["blocked"].BlockedBy != "root" || run.Nodes["blocked"].SkipReason == "" {
		t.Fatalf("run nodes = root %+v blocked %+v", run.Nodes["root"], run.Nodes["blocked"])
	}
}
