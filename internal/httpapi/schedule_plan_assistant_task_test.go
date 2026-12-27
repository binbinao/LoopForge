package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"strings"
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

func newAssistantPlanFixture(t *testing.T, nodes []domain.WorkflowNode, generate func(context.Context, string, domain.User) (string, error)) *planRunFixture {
	t.Helper()
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "assistant-plan-test-secret")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")
	st, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	if err := st.PutUser(domain.User{LoginName: "asp-owner", CodeBuddyAPIKey: "test-key"}); err != nil {
		t.Fatal(err)
	}
	owner, _ := st.UserByLoginName("asp-owner")
	if err := st.PutProject(domain.Project{ID: "asp-project", Name: "Assistant Plan", OwnerID: owner.ID}); err != nil {
		t.Fatal(err)
	}
	wf := domain.WorkflowDefinition{
		ID: "asp-workflow", Name: "Assistant Workflow", ProjectID: "asp-project", Status: "published", Version: 1,
		SandboxProfileID: repo.TestNativeSandboxID, Nodes: nodes,
	}
	if err := st.PutWorkflow(wf); err != nil {
		t.Fatal(err)
	}
	eng := engine.New(st, runtime.NewManager(filepath.Join(t.TempDir(), "workspaces")))
	eng.ConfigureExecution("asp-instance", "asp-host", time.Minute, true)
	clock := &testPlanClock{now: time.Now().UTC()}
	launcher := &testPlanLauncher{
		start: func(ctx context.Context, launch domain.SchedulePlanLaunch) (domain.Run, error) {
			return eng.StartSchedulePlanRun(ctx, launch)
		},
		cancel:       func(runID string) error { return eng.CancelSchedulePlanRun(runID) },
		setClock:     func(fn func() time.Time) { eng.SetClock(fn) },
		resume:       eng.ResumeInterruptedRuns,
		failDeadline: eng.FailSchedulePlanRunDeadline,
	}
	svc := schedule.NewPlanService(st, launcher, schedule.PlanServiceOptions{
		InstanceID: "asp-scheduler", LeaseTTL: 30 * time.Second, TickInterval: time.Hour,
		CatchUpGrace: 5 * time.Minute, Now: clock.Now,
	})
	server := newWithNotifications(st, eng, tracker.NewService(), "", "", notification.New(st), nil, nil, generate, svc)
	return &planRunFixture{
		store: st, server: server, engine: eng, service: svc, launcher: launcher, clock: clock, owner: owner, workflow: wf,
	}
}

func createAssistantPlan(t *testing.T, f *planRunFixture, id string) domain.SchedulePlan {
	t.Helper()
	body := map[string]any{
		"id": id, "projectId": "asp-project", "name": "Plan " + id,
		"workflowId": "asp-workflow", "intervalSec": 30,
	}
	return decodePlanResponse[domain.SchedulePlan](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans", body), http.StatusCreated)
}

func waitPlanRunStatus(t *testing.T, f *planRunFixture, runID, want string) domain.Run {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		run := decodePlanResponse[domain.Run](
			t, planRequestAuthed(t, f.server, f.owner, http.MethodGet, "/api/runs/"+runID, nil), http.StatusOK)
		if run.Status == want {
			return run
		}
		if run.Status == "failed" && want != "failed" {
			t.Fatalf("run failed: nodes=%+v", run.Nodes)
		}
		if time.Now().After(deadline) {
			t.Fatalf("run status = %q, want %q: %+v", run.Status, want, run)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestSchedulePlanAssistantTaskNodeRunsThroughSharedAdapter(t *testing.T) {
	schema := json.RawMessage(`{"type":"object","required":["answer"],"properties":{"answer":{"type":"string"}}}`)
	node := domain.WorkflowNode{
		ID: "summarize", Name: "Summarize", Type: "assistant_task", Prompt: "Summarize project status",
		OutputSchema: schema, MaxAttempts: 1,
	}
	var calls int32
	f := newAssistantPlanFixture(t, []domain.WorkflowNode{node}, func(ctx context.Context, prompt string, user domain.User) (string, error) {
		atomic.AddInt32(&calls, 1)
		if !strings.Contains(prompt, "Summarize project status") {
			t.Errorf("prompt = %q, missing node prompt", prompt)
		}
		if user.LoginName != "asp-owner" {
			t.Errorf("run-as user = %q, want asp-owner", user.LoginName)
		}
		return `{"message":"Done","structured_output":{"answer":"ok"}}`, nil
	})
	plan := createAssistantPlan(t, f, "asp-plan")
	ledger := decodePlanResponse[domain.SchedulePlanRun](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/run", map[string]any{"idempotencyKey": "asp-1"}),
		http.StatusCreated)
	run := waitPlanRunStatus(t, f, ledger.RunID, "succeeded")
	nodeRun := run.Nodes["summarize"]
	if nodeRun == nil || nodeRun.Status != "succeeded" {
		t.Fatalf("assistant_task node run = %+v", nodeRun)
	}
	if nodeRun.Output != "Done" || nodeRun.SessionID == "" || nodeRun.Model == "" {
		t.Fatalf("assistant_task node output/session/model = %+v", nodeRun)
	}
	if got := strings.TrimSpace(string(nodeRun.StructuredOutput)); got != `{"answer":"ok"}` {
		t.Fatalf("structured output = %s", got)
	}
	if run.ExecutionContext.ResponsibleUserID != f.owner.ID {
		t.Fatalf("run responsible user = %d, want %d", run.ExecutionContext.ResponsibleUserID, f.owner.ID)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("generator calls = %d, want 1", got)
	}
}

func TestSchedulePlanAssistantTaskWorkspaceBindsSandboxAndRepository(t *testing.T) {
	node := domain.WorkflowNode{
		ID: "workspace", Name: "Workspace task", Type: "assistant_task", Prompt: "Inspect the repository",
		WorkspaceMode: domain.AssistantModeWorkspace, RepositoryID: "asp-repo", MaxAttempts: 1,
	}
	var (
		f                 *planRunFixture
		capturedSession   domain.AssistantSession
		capturedWorkspace domain.Run
		capturedOK        bool
	)
	f = newAssistantPlanFixture(t, []domain.WorkflowNode{node}, func(ctx context.Context, prompt string, user domain.User) (string, error) {
		for _, session := range f.store.ListAssistantSessions(user.ID) {
			if session.Source != domain.AssistantSourceScheduled || session.WorkspaceRunID == "" {
				continue
			}
			capturedSession = session
			capturedWorkspace, capturedOK = f.store.RunState(session.WorkspaceRunID)
		}
		return `{"message":"Done"}`, nil
	})
	if err := f.store.PutSandbox(domain.SandboxProfile{ID: "asp-sandbox", Name: "Task sandbox", ProjectID: "asp-project", Driver: domain.SandboxDriverNative}); err != nil {
		t.Fatal(err)
	}
	if err := f.store.PutRepository(domain.Repository{ID: "asp-repo", Name: "App", ProjectID: "asp-project", LocalPath: t.TempDir(), DefaultBranch: "main"}); err != nil {
		t.Fatal(err)
	}
	wf := domain.WorkflowDefinition{
		ID: "asp-workspace-workflow", Name: "Assistant Workspace Workflow", ProjectID: "asp-project", Status: "published", Version: 1,
		SandboxProfileID: "asp-sandbox", Nodes: []domain.WorkflowNode{node},
	}
	if err := f.store.PutWorkflow(wf); err != nil {
		t.Fatal(err)
	}
	plan := decodePlanResponse[domain.SchedulePlan](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans", map[string]any{
			"id": "asp-workspace", "projectId": "asp-project", "name": "Workspace plan",
			"workflowId": "asp-workspace-workflow", "intervalSec": 30,
		}), http.StatusCreated)
	ledger := decodePlanResponse[domain.SchedulePlanRun](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/run", map[string]any{"idempotencyKey": "asp-ws"}),
		http.StatusCreated)
	run := waitPlanRunStatus(t, f, ledger.RunID, "succeeded")
	if run.Nodes["workspace"] == nil || run.Nodes["workspace"].Status != "succeeded" {
		t.Fatalf("workspace node run = %+v", run.Nodes["workspace"])
	}
	if !capturedOK || capturedSession.Mode() != domain.AssistantModeWorkspace || capturedSession.WorkspaceRunID == "" {
		t.Fatalf("workspace session = %+v, run found = %v", capturedSession, capturedOK)
	}
	if !capturedWorkspace.IsWorkspace() || capturedWorkspace.WorkflowSnapshot.SandboxProfileID != "asp-sandbox" {
		t.Fatalf("workspace run sandbox = %+v", capturedWorkspace.WorkflowSnapshot)
	}
	if contexts := capturedWorkspace.RepositoryContexts(); len(contexts) != 1 || contexts[0].RepositoryID != "asp-repo" {
		t.Fatalf("workspace repositories = %+v", contexts)
	}
}

func TestAssistantTaskNodeRejectsRepositoryOutsideWorkspace(t *testing.T) {
	h, user := workbenchFixture(t)
	if err := h.repo.PutRepository(domain.Repository{ID: "platform-repo", Name: "App", ProjectID: "workbench", LocalPath: t.TempDir()}); err != nil {
		t.Fatal(err)
	}
	_, err := h.ExecuteAssistantTask(context.Background(), domain.AssistantTaskExecutionRequest{
		ProjectID: "workbench", RunID: "run-platform", NodeID: "node-platform", UserID: user.ID,
		Prompt: "Inspect the repository", WorkspaceMode: domain.AssistantModePlatform, RepositoryID: "platform-repo",
		SandboxProfileID: repo.TestNativeSandboxID,
	})
	if err == nil || !strings.Contains(err.Error(), "workspaceMode") {
		t.Fatalf("repository in platform mode error = %v", err)
	}
	if runs := h.repo.Runs(); len(runs) != 0 {
		t.Fatalf("rejected task created runs: %+v", runs)
	}
}

func TestSchedulePlanAssistantTaskRejectsInvalidConfigBeforeFreeze(t *testing.T) {
	validSchema := json.RawMessage(`{"type":"object"}`)
	t.Run("missing prompt", func(t *testing.T) {
		node := domain.WorkflowNode{ID: "summarize", Name: "Summarize", Type: "assistant_task", OutputSchema: validSchema}
		f := newAssistantPlanFixture(t, []domain.WorkflowNode{node}, nil)
		body := map[string]any{
			"id": "asp-bad", "projectId": "asp-project", "name": "Bad",
			"workflowId": "asp-workflow", "intervalSec": 30,
		}
		rec := planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans", body)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400: %s", rec.Code, rec.Body.String())
		}
	})
	t.Run("missing shared version", func(t *testing.T) {
		node := domain.WorkflowNode{
			ID: "summarize", Name: "Summarize", Type: "assistant_task",
			SharedTaskID: "missing-shared", SharedTaskVersion: 1, OutputSchema: validSchema,
		}
		f := newAssistantPlanFixture(t, []domain.WorkflowNode{node}, nil)
		body := map[string]any{
			"id": "asp-missing", "projectId": "asp-project", "name": "Missing",
			"workflowId": "asp-workflow", "intervalSec": 30,
		}
		rec := planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans", body)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400: %s", rec.Code, rec.Body.String())
		}
	})
	t.Run("schema mismatch fails node", func(t *testing.T) {
		node := domain.WorkflowNode{
			ID: "summarize", Name: "Summarize", Type: "assistant_task", Prompt: "Summarize",
			OutputSchema: json.RawMessage(`{"type":"object","required":["answer"],"properties":{"answer":{"type":"string"}}}`),
			MaxAttempts:  1,
		}
		f := newAssistantPlanFixture(t, []domain.WorkflowNode{node}, func(context.Context, string, domain.User) (string, error) {
			return `{"message":"Bad","structured_output":{"answer":123}}`, nil
		})
		plan := createAssistantPlan(t, f, "asp-schema")
		ledger := decodePlanResponse[domain.SchedulePlanRun](
			t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/run", map[string]any{"idempotencyKey": "asp-bad"}),
			http.StatusCreated)
		run := waitPlanRunStatus(t, f, ledger.RunID, "failed")
		nodeRun := run.Nodes["summarize"]
		if nodeRun == nil || nodeRun.Error == "" {
			t.Fatalf("schema failure node = %+v", nodeRun)
		}
	})
}
