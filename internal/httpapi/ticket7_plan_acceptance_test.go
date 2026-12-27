package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func ticket7SetWorkflow(t *testing.T, f *planRunFixture, nodes []domain.WorkflowNode, edges []domain.WorkflowEdge) {
	t.Helper()
	wf := f.workflow
	wf.Revision = 1
	wf.Nodes = nodes
	wf.Edges = edges
	if err := f.store.PutWorkflow(wf); err != nil {
		t.Fatalf("put workflow: %v", err)
	}
	published, err := f.store.PublishWorkflow(wf.ID)
	if err != nil {
		t.Fatalf("publish workflow: %v", err)
	}
	f.workflow = published
}

func ticket7CreatePlan(t *testing.T, f *planRunFixture, id string, timeoutMinutes int) domain.SchedulePlan {
	t.Helper()
	body := map[string]any{
		"id": id, "projectId": "asp-project", "name": "Plan " + id,
		"workflowId": "asp-workflow", "intervalSec": 30,
	}
	if timeoutMinutes > 0 {
		body["timeoutMinutes"] = timeoutMinutes
	}
	return decodePlanResponse[domain.SchedulePlan](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans", body), http.StatusCreated)
}

func ticket7TriggerPlan(t *testing.T, f *planRunFixture, planID, key string) domain.SchedulePlanRun {
	t.Helper()
	return decodePlanResponse[domain.SchedulePlanRun](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/"+planID+"/run", map[string]any{"idempotencyKey": key}),
		http.StatusCreated)
}

func ticket7GetRun(t *testing.T, f *planRunFixture, runID string) domain.Run {
	t.Helper()
	return decodePlanResponse[domain.Run](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodGet, "/api/runs/"+runID, nil), http.StatusOK)
}

func ticket7NodeStates(run domain.Run) string {
	var b strings.Builder
	for id, nr := range run.Nodes {
		if nr == nil {
			fmt.Fprintf(&b, "%s=nil ", id)
			continue
		}
		fmt.Fprintf(&b, "%s=%s/attempt=%d/retry=%d/error=%q ", id, nr.Status, nr.Attempt, nr.RetryCount, nr.Error)
	}
	return b.String()
}

func ticket7WaitRun(t *testing.T, f *planRunFixture, runID, desc string, check func(domain.Run) bool) domain.Run {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for {
		run := ticket7GetRun(t, f, runID)
		if check(run) {
			return run
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s: status=%s nodes=%s", desc, run.Status, ticket7NodeStates(run))
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func ticket7GetLedger(t *testing.T, f *planRunFixture, ledgerID string) domain.SchedulePlanRun {
	t.Helper()
	return decodePlanResponse[domain.SchedulePlanRun](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodGet, "/api/schedule-plan-runs/"+ledgerID, nil), http.StatusOK)
}

func ticket7WaitLedger(t *testing.T, f *planRunFixture, ledgerID, desc string, check func(domain.SchedulePlanRun) bool) domain.SchedulePlanRun {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for {
		ledger := ticket7GetLedger(t, f, ledgerID)
		if check(ledger) {
			return ledger
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for ledger %s: status=%s error=%q rootCause=%q", desc, ledger.Status, ledger.Error, ledger.RootCauseNodeID)
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func ticket7IsTimeoutError(s string) bool {
	lower := strings.ToLower(s)
	return strings.Contains(s, "超时") || strings.Contains(s, "最大执行时长") ||
		strings.Contains(lower, "timeout") || strings.Contains(lower, "timed out") ||
		strings.Contains(lower, "maximum duration")
}

func ticket7AnswerSchema() json.RawMessage {
	return json.RawMessage(`{"type":"object","required":["answer"],"properties":{"answer":{"type":"string"}}}`)
}

func TestTicket7PlanHTTPRetryBackoffThenSucceeds(t *testing.T) {
	var calls int32
	f := newAssistantPlanFixture(t, []domain.WorkflowNode{{
		ID: "work", Name: "Work", Type: "assistant_task", Prompt: "Return a structured answer",
		OutputSchema: ticket7AnswerSchema(), MaxAttempts: 2, TimeoutSeconds: 5, RetryBackoffSeconds: 2,
	}}, func(ctx context.Context, prompt string, user domain.User) (string, error) {
		n := atomic.AddInt32(&calls, 1)
		if n == 1 {
			return "", errors.New("temporary upstream failure")
		}
		return `{"message":"Done","structured_output":{"answer":"second try"}}`, nil
	})
	plan := createAssistantPlan(t, f, "t7-retry-success")
	ledger := ticket7TriggerPlan(t, f, plan.ID, "retry-success-1")

	waiting := ticket7WaitRun(t, f, ledger.RunID, "retrying node", func(run domain.Run) bool {
		nr := run.Nodes["work"]
		return run.Status == "waiting" && nr != nil && nr.Status == "retrying"
	})
	node := waiting.Nodes["work"]
	if node.Attempt != 1 || node.RetryCount != 1 {
		t.Fatalf("attempt/retry = %d/%d, want 1/1", node.Attempt, node.RetryCount)
	}
	if node.TimeoutSeconds != 5 || node.RetryBackoffSeconds != 2 {
		t.Fatalf("persisted timeout/backoff = %d/%d, want 5/2", node.TimeoutSeconds, node.RetryBackoffSeconds)
	}
	wantDue := f.clock.Now().Add(2 * time.Second)
	if !node.RetryBackoffUntil.Equal(wantDue) {
		t.Fatalf("retry backoff until = %s, want %s", node.RetryBackoffUntil, wantDue)
	}
	if len(node.Attempts) != 1 || node.Attempts[0].Status != "failed" || strings.TrimSpace(node.Attempts[0].Error) == "" || node.Attempts[0].Timeout {
		t.Fatalf("attempt history = %+v", node.Attempts)
	}
	if waiting.OwnerInstanceID != "" || !waiting.LeaseUntil.IsZero() {
		t.Fatalf("parked retry still owns lease: owner=%q lease=%s", waiting.OwnerInstanceID, waiting.LeaseUntil)
	}
	if waiting.Nodes["work"].RetryBackoffUntil.IsZero() {
		t.Fatal("parked retry did not persist retry deadline")
	}
	ledgerRetrying := ticket7WaitLedger(t, f, ledger.ID, "ledger retrying", func(l domain.SchedulePlanRun) bool {
		return l.Status == domain.SchedulePlanRunStatusRetrying
	})
	if ledgerRetrying.Error != "" {
		t.Fatalf("retrying ledger error = %q, want empty", ledgerRetrying.Error)
	}

	f.clock.Advance(1 * time.Second)
	if _, err := f.service.Tick(context.Background()); err != nil {
		t.Fatalf("tick before backoff due: %v", err)
	}
	time.Sleep(80 * time.Millisecond)
	still := ticket7GetRun(t, f, ledger.RunID)
	if still.Nodes["work"].Status != "retrying" || atomic.LoadInt32(&calls) != 1 {
		t.Fatalf("retry started before backoff due: node=%s calls=%d", still.Nodes["work"].Status, atomic.LoadInt32(&calls))
	}

	f.clock.Advance(1 * time.Second)
	if _, err := f.service.Tick(context.Background()); err != nil {
		t.Fatalf("tick when backoff due: %v", err)
	}
	done := ticket7WaitRun(t, f, ledger.RunID, "retry success", func(run domain.Run) bool {
		return run.Status == "succeeded"
	})
	node = done.Nodes["work"]
	if node.Attempt != 2 || node.RetryCount != 1 || !node.RetryBackoffUntil.IsZero() {
		t.Fatalf("final attempt/retry/backoff = %d/%d/%s", node.Attempt, node.RetryCount, node.RetryBackoffUntil)
	}
	if len(node.Attempts) != 2 || node.Attempts[0].Status != "failed" || node.Attempts[1].Status != "succeeded" {
		t.Fatalf("final attempt history = %+v", node.Attempts)
	}
	if atomic.LoadInt32(&calls) != 2 {
		t.Fatalf("generator calls = %d, want 2", atomic.LoadInt32(&calls))
	}
	doneLedger := ticket7WaitLedger(t, f, ledger.ID, "ledger succeeded", func(l domain.SchedulePlanRun) bool {
		return l.Status == domain.SchedulePlanRunStatusSucceeded
	})
	if doneLedger.RootCauseNodeID != "" || len(doneLedger.BlockedNodeIDs) != 0 {
		t.Fatalf("succeeded ledger attribution = root %q blocked %v", doneLedger.RootCauseNodeID, doneLedger.BlockedNodeIDs)
	}
}

func TestTicket7PlanHTTPRetryExhaustionPreservesAttempts(t *testing.T) {
	var calls int32
	f := newAssistantPlanFixture(t, []domain.WorkflowNode{{
		ID: "work", Name: "Work", Type: "assistant_task", Prompt: "Always fail",
		OutputSchema: ticket7AnswerSchema(), MaxAttempts: 2, TimeoutSeconds: 5, RetryBackoffSeconds: 1,
	}}, func(ctx context.Context, prompt string, user domain.User) (string, error) {
		atomic.AddInt32(&calls, 1)
		return "", errors.New("permanent failure")
	})
	plan := createAssistantPlan(t, f, "t7-retry-exhaust")
	ledger := ticket7TriggerPlan(t, f, plan.ID, "retry-exhaust-1")

	ticket7WaitRun(t, f, ledger.RunID, "first retrying state", func(run domain.Run) bool {
		nr := run.Nodes["work"]
		return run.Status == "waiting" && nr != nil && nr.Status == "retrying"
	})
	f.clock.Advance(2 * time.Second)
	if _, err := f.service.Tick(context.Background()); err != nil {
		t.Fatalf("tick retry: %v", err)
	}
	failed := ticket7WaitRun(t, f, ledger.RunID, "retry exhaustion", func(run domain.Run) bool {
		return run.Status == "failed"
	})
	node := failed.Nodes["work"]
	if node.Attempt != 2 || node.RetryCount != 1 {
		t.Fatalf("attempt/retry = %d/%d, want 2/1", node.Attempt, node.RetryCount)
	}
	if strings.TrimSpace(node.Error) == "" {
		t.Fatal("failed node did not preserve an error summary")
	}
	if len(node.Attempts) != 2 {
		t.Fatalf("attempt history = %+v, want 2 entries", node.Attempts)
	}
	for i, attempt := range node.Attempts {
		if attempt.Status != "failed" || attempt.Timeout || strings.TrimSpace(attempt.Error) == "" {
			t.Fatalf("attempt[%d] = %+v", i, attempt)
		}
	}
	if !node.RetryBackoffUntil.IsZero() {
		t.Fatalf("failed node retains retry deadline %s", node.RetryBackoffUntil)
	}
	if failed.Nodes["work"].RetryCount != 1 {
		t.Fatalf("failed node retry count = %d, want 1", failed.Nodes["work"].RetryCount)
	}
	ticket7WaitLedger(t, f, ledger.ID, "ledger failed", func(l domain.SchedulePlanRun) bool {
		return l.Status == domain.SchedulePlanRunStatusFailed && l.RootCauseNodeID == "work" && strings.TrimSpace(l.Error) != ""
	})
	if atomic.LoadInt32(&calls) != 2 {
		t.Fatalf("generator calls = %d, want 2", atomic.LoadInt32(&calls))
	}
}

func TestTicket7PlanHTTPApprovalRejectAndResumeFromPersistedArtifacts(t *testing.T) {
	const (
		produceToken = "ticket7-produce-marker"
		consumeToken = "ticket7-consume-marker"
	)
	var produceCalls, consumeCalls int32
	var consumePrompt string
	var consumeMu sync.Mutex

	produceSchema := json.RawMessage(`{"type":"object","required":["answer","marker"],"properties":{"answer":{"type":"string"},"marker":{"type":"string"}}}`)
	f := newAssistantPlanFixture(t, []domain.WorkflowNode{
		{ID: "produce", Name: "Produce", Type: "assistant_task", Prompt: produceToken, OutputSchema: produceSchema, MaxAttempts: 1},
		{ID: "gate", Name: "Review", Type: "approval", RejectTo: "produce", MaxReworks: 2},
		{ID: "consume", Name: "Consume", Type: "assistant_task", Prompt: consumeToken + " {{ nodes.produce.outputs.marker }} {{ nodes.produce.artifacts.structured-output }}", OutputSchema: ticket7AnswerSchema(), MaxAttempts: 1},
	}, func(ctx context.Context, prompt string, user domain.User) (string, error) {
		switch {
		case strings.Contains(prompt, produceToken):
			n := atomic.AddInt32(&produceCalls, 1)
			answer := strings.Repeat(string(rune('A'+int(n)%26)), 70*1024) + fmt.Sprintf("-attempt-%d", n)
			return fmt.Sprintf(`{"message":"produced","structured_output":{"answer":%q,"marker":%q}}`, answer, fmt.Sprintf("attempt-%d", n)), nil
		case strings.Contains(prompt, consumeToken):
			consumeMu.Lock()
			consumePrompt = prompt
			consumeMu.Unlock()
			atomic.AddInt32(&consumeCalls, 1)
			return `{"message":"consumed","structured_output":{"answer":"received"}}`, nil
		default:
			return "", fmt.Errorf("unexpected prompt: %.120s", prompt)
		}
	})
	ticket7SetWorkflow(t, f, []domain.WorkflowNode{
		{ID: "produce", Name: "Produce", Type: "assistant_task", Prompt: produceToken, OutputSchema: produceSchema, MaxAttempts: 1},
		{ID: "gate", Name: "Review", Type: "approval", RejectTo: "produce", MaxReworks: 2},
		{ID: "consume", Name: "Consume", Type: "assistant_task", Prompt: consumeToken + " {{ nodes.produce.outputs.marker }} {{ nodes.produce.artifacts.structured-output }}", OutputSchema: ticket7AnswerSchema(), MaxAttempts: 1},
	}, []domain.WorkflowEdge{
		{ID: "e-produce-gate", Source: "produce", Target: "gate", When: "success"},
		{ID: "e-gate-consume", Source: "gate", Target: "consume", When: "success"},
	})
	plan := ticket7CreatePlan(t, f, "t7-approval-resume", 30)
	ledger := ticket7TriggerPlan(t, f, plan.ID, "approval-resume-1")

	waitApproval := func(run domain.Run) bool {
		gate := run.Nodes["gate"]
		produce := run.Nodes["produce"]
		return run.Status == "waiting" && gate != nil && gate.Status == "waiting_approval" &&
			produce != nil && produce.Status == "succeeded"
	}
	waiting := ticket7WaitRun(t, f, ledger.RunID, "first approval wait", waitApproval)
	produce := waiting.Nodes["produce"]
	if produce.Attempt != 1 || produce.StructuredArtifact == "" || len(produce.StructuredOutput) != 0 {
		t.Fatalf("produced node did not persist external structured artifact: attempt=%d artifact=%q inline=%d", produce.Attempt, produce.StructuredArtifact, len(produce.StructuredOutput))
	}
	produceArtifactID := produce.StructuredArtifact
	foundStructured := false
	for _, artifact := range waiting.Artifacts {
		if artifact.ID == produceArtifactID && artifact.NodeID == "produce" && artifact.Name == "structured-output" && artifact.Attempt == 1 {
			foundStructured = true
			break
		}
	}
	if !foundStructured {
		t.Fatalf("structured-output artifact %q not in run artifacts: %+v", produceArtifactID, waiting.Artifacts)
	}
	firstArtifact, ok := f.store.Artifact(ledger.RunID, produceArtifactID)
	if !ok || !strings.Contains(firstArtifact.Content, "-attempt-1") || !strings.Contains(firstArtifact.Content, "attempt-1") {
		t.Fatalf("persisted structured artifact content missing first attempt: found=%v len=%d", ok, len(firstArtifact.Content))
	}
	if consumeCalls != 0 {
		t.Fatalf("downstream consumed before approval")
	}
	if waiting.OwnerInstanceID != "" || !waiting.LeaseUntil.IsZero() {
		t.Fatalf("approval wait held worker lease: owner=%q lease=%s", waiting.OwnerInstanceID, waiting.LeaseUntil)
	}
	ticket7WaitLedger(t, f, ledger.ID, "ledger waiting approval", func(l domain.SchedulePlanRun) bool {
		return l.Status == domain.SchedulePlanRunStatusWaitingApproval
	})

	rejectBody := map[string]any{
		"nodeId": "gate", "targetId": "produce", "reason": "needs a revision",
		"context": "add more detail", "idempotencyKey": "reject-ticket7-1",
	}
	rec := planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/runs/"+ledger.RunID+"/reject", rejectBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("reject status %d: %s", rec.Code, rec.Body.String())
	}
	recRepeat := planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/runs/"+ledger.RunID+"/reject", rejectBody)
	if recRepeat.Code != http.StatusOK {
		t.Fatalf("repeated reject status %d: %s", recRepeat.Code, recRepeat.Body.String())
	}

	reworked := ticket7WaitRun(t, f, ledger.RunID, "approval after rework", func(run domain.Run) bool {
		gate := run.Nodes["gate"]
		produce := run.Nodes["produce"]
		return waitApproval(run) && gate.Attempt >= 2 && produce.Attempt == 2 && atomic.LoadInt32(&produceCalls) == 2
	})
	gate := reworked.Nodes["gate"]
	if len(gate.DecisionHistory) != 1 {
		t.Fatalf("decision history after reject = %+v", gate.DecisionHistory)
	}
	rejected := gate.DecisionHistory[0]
	if rejected.Action != "reject" || rejected.Reason != "needs a revision" || rejected.Context != "add more detail" ||
		rejected.TargetID != "produce" || rejected.IdempotencyKey != "reject-ticket7-1" ||
		rejected.Actor.ID != f.owner.ID || rejected.Actor.LoginName != f.owner.LoginName || rejected.At.IsZero() {
		t.Fatalf("reject decision record = %+v", rejected)
	}
	if gate.Decision != nil {
		t.Fatalf("gate kept stale current decision after restart: %+v", gate.Decision)
	}
	secondArtifactID := reworked.Nodes["produce"].StructuredArtifact
	if secondArtifactID == "" {
		t.Fatalf("second produce attempt did not persist structured artifact")
	}
	secondArtifact, ok := f.store.Artifact(ledger.RunID, secondArtifactID)
	if !ok || !strings.Contains(secondArtifact.Content, "-attempt-2") || !strings.Contains(secondArtifact.Content, "attempt-2") {
		t.Fatalf("persisted structured artifact content missing second attempt: found=%v len=%d", ok, len(secondArtifact.Content))
	}
	if consumeCalls != 0 {
		t.Fatalf("consume started before approval")
	}
	if atomic.LoadInt32(&produceCalls) != 2 {
		t.Fatalf("duplicate reject retriggered rework: produce calls = %d, want 2", atomic.LoadInt32(&produceCalls))
	}

	approveBody := map[string]any{
		"nodeId": "gate", "reason": "approved after revision", "context": "ship it",
		"idempotencyKey": "approve-ticket7-1",
	}
	rec = planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/runs/"+ledger.RunID+"/approve", approveBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("approve status %d: %s", rec.Code, rec.Body.String())
	}
	recRepeat = planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/runs/"+ledger.RunID+"/approve", approveBody)
	if recRepeat.Code != http.StatusOK {
		t.Fatalf("repeated approve status %d: %s", recRepeat.Code, recRepeat.Body.String())
	}

	done := ticket7WaitRun(t, f, ledger.RunID, "approved run success", func(run domain.Run) bool {
		return run.Status == "succeeded"
	})
	gate = done.Nodes["gate"]
	if gate.Status != "succeeded" || gate.Decision == nil {
		t.Fatalf("final gate = %+v", gate)
	}
	approved := *gate.Decision
	if approved.Action != "approve" || approved.Reason != "approved after revision" || approved.Context != "ship it" ||
		approved.IdempotencyKey != "approve-ticket7-1" || approved.Actor.ID != f.owner.ID ||
		approved.Actor.LoginName != f.owner.LoginName || approved.At.IsZero() {
		t.Fatalf("approve decision record = %+v", approved)
	}
	if len(gate.DecisionHistory) != 2 || gate.DecisionHistory[0].Action != "reject" || gate.DecisionHistory[1].Action != "approve" {
		t.Fatalf("final decision history = %+v", gate.DecisionHistory)
	}
	if atomic.LoadInt32(&produceCalls) != 2 || atomic.LoadInt32(&consumeCalls) != 1 {
		t.Fatalf("produce/consume calls = %d/%d, want 2/1", atomic.LoadInt32(&produceCalls), atomic.LoadInt32(&consumeCalls))
	}
	consumeMu.Lock()
	gotPrompt := consumePrompt
	consumeMu.Unlock()
	if !strings.Contains(gotPrompt, "attempt-2") || strings.Contains(gotPrompt, "attempt-1") ||
		!strings.Contains(gotPrompt, ".agentflow/inputs/produce/structured-output.json") {
		t.Fatalf("consume prompt did not use persisted attempt-2 output and artifact path: %q", gotPrompt)
	}
	storedAfterApprove, ok := f.store.Artifact(ledger.RunID, secondArtifactID)
	if !ok || !strings.Contains(storedAfterApprove.Content, "-attempt-2") || !strings.Contains(storedAfterApprove.Content, "attempt-2") {
		t.Fatalf("persisted structured artifact was not preserved across approval: found=%v len=%d", ok, len(storedAfterApprove.Content))
	}
	foundDecision := false
	for _, artifact := range done.Artifacts {
		if artifact.NodeID == "gate" && artifact.Name == "decision" && artifact.Path == "decision.md" && artifact.Attempt == 2 {
			foundDecision = true
		}
	}
	if !foundDecision {
		t.Fatalf("decision artifact missing: %+v", done.Artifacts)
	}
	ticket7WaitLedger(t, f, ledger.ID, "ledger succeeded after approval", func(l domain.SchedulePlanRun) bool {
		return l.Status == domain.SchedulePlanRunStatusSucceeded
	})
}

func TestTicket7PlanHTTPCancelWhileRunningPropagatesContext(t *testing.T) {
	started := make(chan struct{})
	canceled := make(chan struct{})
	var onceStart, onceCancel sync.Once
	var calls int32
	f := newAssistantPlanFixture(t, []domain.WorkflowNode{{
		ID: "work", Name: "Work", Type: "assistant_task", Prompt: "Wait for cancellation",
		OutputSchema: ticket7AnswerSchema(), MaxAttempts: 1, TimeoutSeconds: 60,
	}}, func(ctx context.Context, prompt string, user domain.User) (string, error) {
		atomic.AddInt32(&calls, 1)
		onceStart.Do(func() { close(started) })
		<-ctx.Done()
		onceCancel.Do(func() { close(canceled) })
		return "", ctx.Err()
	})
	plan := createAssistantPlan(t, f, "t7-cancel-running")
	ledger := ticket7TriggerPlan(t, f, plan.ID, "cancel-running-1")
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("fake executor did not start")
	}
	ticket7WaitRun(t, f, ledger.RunID, "running", func(run domain.Run) bool {
		return run.Status == "running" && run.Nodes["work"] != nil && run.Nodes["work"].Status == "running"
	})

	cancelRec := decodePlanResponse[domain.SchedulePlanRun](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plan-runs/"+ledger.ID+"/cancel", nil), http.StatusOK)
	if cancelRec.Status != domain.SchedulePlanRunStatusCancelled {
		t.Fatalf("cancel response status = %q", cancelRec.Status)
	}
	select {
	case <-canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("node context was not cancelled")
	}
	cancelled := ticket7WaitRun(t, f, ledger.RunID, "cancelled run", func(run domain.Run) bool {
		return run.Status == "cancelled"
	})
	if node := cancelled.Nodes["work"]; node == nil || node.Status != "cancelled" {
		t.Fatalf("cancelled node = %+v", node)
	}
	if cancelled.CancelRequested != true {
		t.Fatal("cancelled run did not persist cancelRequested")
	}
	if atomic.LoadInt32(&calls) != 1 {
		t.Fatalf("generator calls = %d, want 1", atomic.LoadInt32(&calls))
	}
	repeat := decodePlanResponse[domain.SchedulePlanRun](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plan-runs/"+ledger.ID+"/cancel", nil), http.StatusOK)
	if repeat.Status != domain.SchedulePlanRunStatusCancelled {
		t.Fatalf("repeat cancel status = %q", repeat.Status)
	}
	finalLedger := ticket7WaitLedger(t, f, ledger.ID, "ledger cancelled", func(l domain.SchedulePlanRun) bool {
		return l.Status == domain.SchedulePlanRunStatusCancelled
	})
	if finalLedger.RunID != ledger.RunID {
		t.Fatalf("ledger run id changed: %q -> %q", ledger.RunID, finalLedger.RunID)
	}
}

func TestTicket7PlanHTTPCancelWhileWaitingApprovalSettlesWithoutWorker(t *testing.T) {
	var produceCalls, consumeCalls int32
	f := newAssistantPlanFixture(t, []domain.WorkflowNode{
		{ID: "produce", Name: "Produce", Type: "assistant_task", Prompt: "ticket7-produce", OutputSchema: ticket7AnswerSchema(), MaxAttempts: 1},
		{ID: "gate", Name: "Review", Type: "approval", RejectTo: "produce", MaxReworks: 1},
		{ID: "consume", Name: "Consume", Type: "assistant_task", Prompt: "ticket7-consume {{ nodes.produce.outputs.answer }}", OutputSchema: ticket7AnswerSchema(), MaxAttempts: 1},
	}, func(ctx context.Context, prompt string, user domain.User) (string, error) {
		if strings.Contains(prompt, "ticket7-consume") {
			atomic.AddInt32(&consumeCalls, 1)
			return `{"message":"consumed","structured_output":{"answer":"ok"}}`, nil
		}
		atomic.AddInt32(&produceCalls, 1)
		return `{"message":"produced","structured_output":{"answer":"persisted output"}}`, nil
	})
	ticket7SetWorkflow(t, f, []domain.WorkflowNode{
		{ID: "produce", Name: "Produce", Type: "assistant_task", Prompt: "ticket7-produce", OutputSchema: ticket7AnswerSchema(), MaxAttempts: 1},
		{ID: "gate", Name: "Review", Type: "approval", RejectTo: "produce", MaxReworks: 1},
		{ID: "consume", Name: "Consume", Type: "assistant_task", Prompt: "ticket7-consume {{ nodes.produce.outputs.answer }}", OutputSchema: ticket7AnswerSchema(), MaxAttempts: 1},
	}, []domain.WorkflowEdge{
		{ID: "e1", Source: "produce", Target: "gate", When: "success"},
		{ID: "e2", Source: "gate", Target: "consume", When: "success"},
	})
	plan := ticket7CreatePlan(t, f, "t7-cancel-waiting", 30)
	ledger := ticket7TriggerPlan(t, f, plan.ID, "cancel-waiting-1")
	waiting := ticket7WaitRun(t, f, ledger.RunID, "waiting approval", func(run domain.Run) bool {
		return run.Status == "waiting" && run.Nodes["gate"] != nil && run.Nodes["gate"].Status == "waiting_approval"
	})
	if waiting.Nodes["produce"] == nil || waiting.Nodes["produce"].Status != "succeeded" {
		t.Fatalf("produce state at gate = %+v", waiting.Nodes["produce"])
	}
	if consumeCalls != 0 {
		t.Fatalf("consume ran before approval")
	}
	if waiting.OwnerInstanceID != "" || !waiting.LeaseUntil.IsZero() {
		t.Fatalf("waiting approval held worker lease")
	}

	cancelRec := decodePlanResponse[domain.SchedulePlanRun](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plan-runs/"+ledger.ID+"/cancel", nil), http.StatusOK)
	if cancelRec.Status != domain.SchedulePlanRunStatusCancelled {
		t.Fatalf("cancel status = %q, want cancelled", cancelRec.Status)
	}
	cancelled := ticket7WaitRun(t, f, ledger.RunID, "waiting run cancelled", func(run domain.Run) bool {
		return run.Status == "cancelled"
	})
	if gate := cancelled.Nodes["gate"]; gate == nil || gate.Status != "cancelled" || gate.FinishedAt.IsZero() {
		t.Fatalf("gate after cancel = %+v", gate)
	}
	if produce := cancelled.Nodes["produce"]; produce == nil || produce.Status != "succeeded" {
		t.Fatalf("completed upstream node changed on cancel = %+v", produce)
	}
	if consume := cancelled.Nodes["consume"]; consume != nil && consume.Status == "succeeded" {
		t.Fatalf("downstream node succeeded after cancel: %+v", consume)
	}
	if produceCalls != 1 || consumeCalls != 0 {
		t.Fatalf("produce/consume calls = %d/%d, want 1/0", produceCalls, consumeCalls)
	}
	repeat := decodePlanResponse[domain.SchedulePlanRun](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plan-runs/"+ledger.ID+"/cancel", nil), http.StatusOK)
	if repeat.Status != domain.SchedulePlanRunStatusCancelled {
		t.Fatalf("repeat cancel status = %q", repeat.Status)
	}
	ticket7WaitLedger(t, f, ledger.ID, "ledger cancelled waiting", func(l domain.SchedulePlanRun) bool {
		return l.Status == domain.SchedulePlanRunStatusCancelled
	})
}

func TestTicket7PlanHTTPLateCompletionAfterCancelIsIgnored(t *testing.T) {
	started := make(chan struct{})
	canceled := make(chan struct{})
	release := make(chan struct{})
	var onceStart, onceCancel sync.Once
	var calls int32
	f := newAssistantPlanFixture(t, []domain.WorkflowNode{{
		ID: "work", Name: "Work", Type: "assistant_task", Prompt: "Return late success",
		OutputSchema: ticket7AnswerSchema(), MaxAttempts: 1, TimeoutSeconds: 60,
	}}, func(ctx context.Context, prompt string, user domain.User) (string, error) {
		atomic.AddInt32(&calls, 1)
		onceStart.Do(func() { close(started) })
		<-ctx.Done()
		onceCancel.Do(func() { close(canceled) })
		<-release
		return `{"message":"late completion","structured_output":{"answer":"must be ignored"}}`, nil
	})
	plan := createAssistantPlan(t, f, "t7-late-cancel")
	ledger := ticket7TriggerPlan(t, f, plan.ID, "late-cancel-1")
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("fake executor did not start")
	}
	ticket7WaitRun(t, f, ledger.RunID, "running before late completion", func(run domain.Run) bool {
		return run.Status == "running" && run.Nodes["work"] != nil && run.Nodes["work"].Status == "running"
	})
	cancelRec := decodePlanResponse[domain.SchedulePlanRun](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plan-runs/"+ledger.ID+"/cancel", nil), http.StatusOK)
	if cancelRec.Status != domain.SchedulePlanRunStatusCancelled {
		t.Fatalf("cancel status = %q", cancelRec.Status)
	}
	select {
	case <-canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("fake executor did not observe cancellation")
	}
	close(release)
	cancelled := ticket7WaitRun(t, f, ledger.RunID, "cancelled despite late success", func(run domain.Run) bool {
		return run.Status == "cancelled"
	})
	node := cancelled.Nodes["work"]
	if node == nil || node.Status != "cancelled" {
		t.Fatalf("late result overwrote node state: %+v", node)
	}
	// Output must be empty; Error may be empty for a cancelled node.
	if strings.TrimSpace(node.Output) != "" || strings.TrimSpace(string(node.StructuredOutput)) != "" {
		t.Fatalf("late result persisted output: output=%q structured=%q", node.Output, string(node.StructuredOutput))
	}
	if strings.TrimSpace(node.Error) != "" && !ticket7IsTimeoutError(node.Error) {
		t.Fatalf("late completion persisted unexpected error: %q", node.Error)
	}
	time.Sleep(120 * time.Millisecond)
	again := ticket7GetRun(t, f, ledger.RunID)
	if again.Status != "cancelled" || again.Nodes["work"] == nil || again.Nodes["work"].Status != "cancelled" {
		t.Fatalf("late completion changed final state: status=%s node=%+v", again.Status, again.Nodes["work"])
	}
	if atomic.LoadInt32(&calls) != 1 {
		t.Fatalf("generator calls = %d, want 1", atomic.LoadInt32(&calls))
	}
}

func TestTicket7PlanHTTPNodeTimeoutEnforcedByInjectedClock(t *testing.T) {
	started := make(chan struct{})
	canceled := make(chan struct{})
	var onceStart, onceCancel sync.Once
	f := newAssistantPlanFixture(t, []domain.WorkflowNode{{
		ID: "work", Name: "Work", Type: "assistant_task", Prompt: "Run until node timeout",
		OutputSchema: ticket7AnswerSchema(), MaxAttempts: 1, TimeoutSeconds: 1,
	}}, func(ctx context.Context, prompt string, user domain.User) (string, error) {
		onceStart.Do(func() { close(started) })
		<-ctx.Done()
		onceCancel.Do(func() { close(canceled) })
		return "", ctx.Err()
	})
	plan := createAssistantPlan(t, f, "t7-node-timeout")
	ledger := ticket7TriggerPlan(t, f, plan.ID, "node-timeout-1")
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("fake executor did not start")
	}
	ticket7WaitRun(t, f, ledger.RunID, "running before timeout", func(run domain.Run) bool {
		return run.Status == "running" && run.Nodes["work"] != nil && run.Nodes["work"].Status == "running" &&
			run.Nodes["work"].TimeoutSeconds == 1
	})
	f.clock.Advance(2 * time.Second)
	failed := ticket7WaitRun(t, f, ledger.RunID, "node timeout failure", func(run domain.Run) bool {
		return run.Status == "failed"
	})
	node := failed.Nodes["work"]
	if node == nil || node.Status != "failed" || !ticket7IsTimeoutError(node.Error) {
		t.Fatalf("timed out node = %+v", node)
	}
	if node.TimeoutSeconds != 1 || len(node.Attempts) != 1 || node.Attempts[0].Status != "timeout" || !node.Attempts[0].Timeout {
		t.Fatalf("timer/attempts = timeout %d attempts %+v", node.TimeoutSeconds, node.Attempts)
	}
	select {
	case <-canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("node timeout did not cancel underlying context")
	}
	if len(node.Attempts) != 1 || node.Attempts[0].StartedAt.IsZero() || node.Attempts[0].FinishedAt.IsZero() {
		t.Fatalf("attempt timing not persisted: %+v", node.Attempts)
	}
	ticket7WaitLedger(t, f, ledger.ID, "ledger failed by node timeout", func(l domain.SchedulePlanRun) bool {
		return l.Status == domain.SchedulePlanRunStatusFailed && l.RootCauseNodeID == "work" && ticket7IsTimeoutError(l.Error)
	})
}

func TestTicket7PlanHTTPPlanMaximumDurationEnforcedWithPersistence(t *testing.T) {
	started := make(chan struct{})
	canceled := make(chan struct{})
	var onceStart, onceCancel sync.Once
	f := newAssistantPlanFixture(t, []domain.WorkflowNode{{
		ID: "work", Name: "Work", Type: "assistant_task", Prompt: "Run until plan deadline",
		OutputSchema: ticket7AnswerSchema(), MaxAttempts: 1, TimeoutSeconds: 120,
	}}, func(ctx context.Context, prompt string, user domain.User) (string, error) {
		onceStart.Do(func() { close(started) })
		<-ctx.Done()
		onceCancel.Do(func() { close(canceled) })
		return "", ctx.Err()
	})
	plan := ticket7CreatePlan(t, f, "t7-plan-deadline", 1)
	if plan.TimeoutMinutes != 1 {
		t.Fatalf("created plan timeout = %d, want 1", plan.TimeoutMinutes)
	}
	ledger := ticket7TriggerPlan(t, f, plan.ID, "plan-deadline-1")
	if ledger.PlanSnapshot.TimeoutMinutes != 1 {
		t.Fatalf("ledger snapshot timeout = %d, want 1", ledger.PlanSnapshot.TimeoutMinutes)
	}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("fake executor did not start")
	}
	running := ticket7WaitRun(t, f, ledger.RunID, "running under plan deadline", func(run domain.Run) bool {
		return run.Status == "running" && run.Nodes["work"] != nil && run.Nodes["work"].Status == "running"
	})
	if running.PlanTimeoutMinutes != 1 {
		t.Fatalf("persisted plan timeout = %d, want 1", running.PlanTimeoutMinutes)
	}
	wantDeadline := f.clock.Now().Add(time.Minute)
	if !running.PlanDeadline.Equal(wantDeadline) {
		t.Fatalf("plan deadline = %s, want %s", running.PlanDeadline, wantDeadline)
	}
	if running.Nodes["work"].TimeoutSeconds != 120 {
		t.Fatalf("node timeout = %d, want 120", running.Nodes["work"].TimeoutSeconds)
	}

	f.clock.Advance(61 * time.Second)
	deadlineLedger := ticket7WaitLedger(t, f, ledger.ID, "plan deadline failure", func(l domain.SchedulePlanRun) bool {
		return l.Status == domain.SchedulePlanRunStatusFailed
	})
	if !ticket7IsTimeoutError(deadlineLedger.Error) {
		t.Fatalf("deadline ledger error = %q, want timeout", deadlineLedger.Error)
	}
	if deadlineLedger.RootCauseNodeID != "work" {
		t.Fatalf("deadline ledger root cause = %q, want work", deadlineLedger.RootCauseNodeID)
	}
	failed := ticket7WaitRun(t, f, ledger.RunID, "run failed at plan deadline", func(run domain.Run) bool {
		return run.Status == "failed"
	})
	node := failed.Nodes["work"]
	if node == nil || node.Status != "failed" || !ticket7IsTimeoutError(node.Error) {
		t.Fatalf("node at plan deadline = %+v", node)
	}
	if node.TimeoutSeconds != 120 || failed.PlanTimeoutMinutes != 1 {
		t.Fatalf("persisted timeouts after deadline: node=%d plan=%d", node.TimeoutSeconds, failed.PlanTimeoutMinutes)
	}
	if len(node.Attempts) != 1 || node.Attempts[0].Status != "timeout" || !node.Attempts[0].Timeout {
		t.Fatalf("deadline attempt history = %+v", node.Attempts)
	}
	select {
	case <-canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("plan deadline did not cancel underlying context")
	}
	if failed.RootCauseNodeID != "work" {
		t.Fatalf("run root cause at deadline = %q, want work", failed.RootCauseNodeID)
	}
}
