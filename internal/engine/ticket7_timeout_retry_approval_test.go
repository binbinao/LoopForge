package engine

import (
	"context"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
)

type ticket7Clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *ticket7Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *ticket7Clock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func newTicket7Engine(t *testing.T, now time.Time) (*Engine, *repo.Store, *ticket7Clock) {
	t.Helper()
	s, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	clock := &ticket7Clock{now: now}
	e := New(s, runtime.NewManager(filepath.Join(t.TempDir(), "workspaces")))
	e.SetClock(clock.Now)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = e.Drain(ctx)
	})
	return e, s, clock
}

func waitTicket7(t *testing.T, s *repo.Store, runID string, ok func(domain.Run) bool) domain.Run {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if r, found := s.Run(runID); found && ok(r) {
			return r
		}
		time.Sleep(10 * time.Millisecond)
	}
	r, _ := s.Run(runID)
	t.Fatalf("run %s did not reach expected state: status=%s nodes=%+v", runID, r.Status, r.Nodes)
	return domain.Run{}
}

func TestTicket7RetryBackoffPersistsAndExhausts(t *testing.T) {
	t.Parallel()
	e, s, clock := newTicket7Engine(t, time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC))
	wf := domain.WorkflowDefinition{ID: "t7-backoff", Name: "backoff", SandboxProfileID: "test-native",
		Nodes: []domain.WorkflowNode{{ID: "work", Name: "work", Type: "command", Command: "exit 1", MaxAttempts: 2, RetryBackoffSeconds: 3}}}
	if err := s.PutWorkflow(wf); err != nil {
		t.Fatal(err)
	}
	r, err := e.Start(wf.ID, "")
	if err != nil {
		t.Fatal(err)
	}
	retrying := waitTicket7(t, s, r.ID, func(run domain.Run) bool {
		return run.Nodes["work"] != nil && run.Nodes["work"].Status == "retrying"
	})
	nr := retrying.Nodes["work"]
	if nr.RetryCount != 1 || nr.Attempts == nil || len(nr.Attempts) != 1 || nr.Attempts[0].Status != "failed" || nr.Attempts[0].Error == "" {
		t.Fatalf("attempt history after first failure = %+v", nr)
	}
	if !nr.RetryBackoffUntil.Equal(clock.Now().Add(3 * time.Second)) {
		t.Fatalf("backoff until = %s, want %s", nr.RetryBackoffUntil, clock.Now().Add(3*time.Second))
	}
	clock.Advance(4 * time.Second)
	e.ResumeInterruptedRuns()
	failed := waitTicket7(t, s, r.ID, func(run domain.Run) bool { return domain.TerminalRunStatus(run.Status) })
	if failed.Status != "failed" || failed.Nodes["work"].Status != "failed" || failed.Nodes["work"].Attempt != 2 {
		t.Fatalf("exhausted run = status %s node %+v", failed.Status, failed.Nodes["work"])
	}
	if len(failed.Nodes["work"].Attempts) != 2 {
		t.Fatalf("attempt history = %+v", failed.Nodes["work"].Attempts)
	}
}

func TestTicket7NodeTimeoutCancelsWorkAndRecordsTimeout(t *testing.T) {
	t.Parallel()
	e, s, clock := newTicket7Engine(t, time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC))
	wf := domain.WorkflowDefinition{ID: "t7-timeout", Name: "timeout", SandboxProfileID: "test-native",
		Nodes: []domain.WorkflowNode{{ID: "slow", Name: "slow", Type: "command", Command: "sleep 30", TimeoutSeconds: 1, MaxAttempts: 1}}}
	if err := s.PutWorkflow(wf); err != nil {
		t.Fatal(err)
	}
	startedAt := time.Now()
	r, err := e.Start(wf.ID, "")
	if err != nil {
		t.Fatal(err)
	}
	waitTicket7(t, s, r.ID, func(run domain.Run) bool { return run.Nodes["slow"] != nil && run.Nodes["slow"].Status == "running" })
	clock.Advance(2 * time.Second)
	failed := waitTicket7(t, s, r.ID, func(run domain.Run) bool { return domain.TerminalRunStatus(run.Status) })
	if failed.Status != "failed" || failed.Nodes["slow"].Status != "failed" || !strings.Contains(failed.Nodes["slow"].Error, ErrNodeTimeout.Error()) {
		t.Fatalf("timeout run = status %s node %+v", failed.Status, failed.Nodes["slow"])
	}
	if len(failed.Nodes["slow"].Attempts) != 1 || failed.Nodes["slow"].Attempts[0].Status != "timeout" || !failed.Nodes["slow"].Attempts[0].Timeout {
		t.Fatalf("timeout attempt = %+v", failed.Nodes["slow"].Attempts)
	}
	if time.Since(startedAt) > 5*time.Second {
		t.Fatal("node timeout did not cancel underlying command promptly")
	}
}

func TestTicket7ApprovalWaitReleasesLeaseAndRecordsDecision(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	e, s, _ := newTicket7Engine(t, now)
	wf := domain.WorkflowDefinition{ID: "t7-approval", Name: "approval", SandboxProfileID: "test-native",
		Nodes: []domain.WorkflowNode{{ID: "gate", Name: "gate", Type: "approval"}}}
	if err := s.PutWorkflow(wf); err != nil {
		t.Fatal(err)
	}
	r, err := e.Start(wf.ID, "")
	if err != nil {
		t.Fatal(err)
	}
	waiting := waitTicket7(t, s, r.ID, func(run domain.Run) bool { return run.Status == "waiting" })
	if waiting.OwnerInstanceID != "" || !waiting.LeaseUntil.IsZero() {
		t.Fatalf("waiting approval kept lease: %q %s", waiting.OwnerInstanceID, waiting.LeaseUntil)
	}
	if waiting.Nodes["gate"].Status != "waiting_approval" {
		t.Fatalf("gate status = %q", waiting.Nodes["gate"].Status)
	}
	decision := domain.HumanDecision{
		NodeID: "gate", Reason: "looks good", Context: "checked artifact", IdempotencyKey: "approve-1",
		Actor: domain.ActionActor{ID: 7, LoginName: "alice", Name: "Alice"},
	}
	if err := e.ApproveDecision(r.ID, decision); err != nil {
		t.Fatal(err)
	}
	done := waitTicket7(t, s, r.ID, func(run domain.Run) bool { return run.Status == "succeeded" })
	record := done.Nodes["gate"].Decision
	if record == nil || record.Action != "approve" || record.Actor.LoginName != "alice" || record.Reason != "looks good" || !record.At.Equal(now) {
		t.Fatalf("approval decision = %+v", record)
	}
	if len(done.Nodes["gate"].DecisionHistory) != 1 {
		t.Fatalf("decision history = %+v", done.Nodes["gate"].DecisionHistory)
	}
	if err := e.ApproveDecision(r.ID, decision); err != nil {
		t.Fatalf("duplicate approval should be idempotent: %v", err)
	}
	conflict := decision
	conflict.IdempotencyKey = "approve-2"
	if err := e.ApproveDecision(r.ID, conflict); err == nil {
		t.Fatal("different approval idempotency key should conflict")
	}
}

func TestTicket7PlanDeadlineFailsRunAndNodes(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	e, s, _ := newTicket7Engine(t, now)
	wf := domain.WorkflowDefinition{ID: "t7-deadline", Name: "deadline", SandboxProfileID: "test-native",
		Nodes: []domain.WorkflowNode{{ID: "work", Name: "work", Type: "command", Command: "sleep 30"}}}
	run := domain.Run{ID: "run-t7-deadline", WorkflowID: wf.ID, WorkflowSnapshot: wf, Status: "running",
		CreatedAt: now, UpdatedAt: now, PlanTimeoutMinutes: 1, PlanDeadline: now.Add(-time.Second),
		Nodes: map[string]*domain.NodeRun{"work": {NodeID: "work", Status: "running", Attempt: 1, StartedAt: now.Add(-time.Minute)}}}
	if err := s.PutRun(run); err != nil {
		t.Fatal(err)
	}
	handled, err := e.FailSchedulePlanRunDeadline(run.ID)
	if err != nil || !handled {
		t.Fatalf("fail deadline handled=%v err=%v", handled, err)
	}
	got, _ := s.Run(run.ID)
	if got.Status != "failed" || got.Nodes["work"].Status != "failed" || strings.TrimSpace(got.Nodes["work"].Error) == "" {
		t.Fatalf("deadline run = status %s node %+v", got.Status, got.Nodes["work"])
	}
	if len(got.Nodes["work"].Attempts) != 1 || got.Nodes["work"].Attempts[0].Status != "timeout" {
		t.Fatalf("deadline attempts = %+v", got.Nodes["work"].Attempts)
	}
}
