package httpapi

import (
	"net/http"
	"reflect"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestSchedulePlanFailedRunRetryUsesFrozenSnapshot(t *testing.T) {
	f, exec := newFakePlanRunFixture(t, nil)
	plan := createPlanRunPlan(t, f, "retry-plan", map[string]any{
		"parameters": []map[string]any{{"name": "branch", "type": "string", "default": "main"}},
	})
	triggered := decodePlanResponse[domain.SchedulePlanRun](
		t,
		planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/run", map[string]any{
			"idempotencyKey": "first", "parameters": map[string]string{"branch": "release"},
		}),
		http.StatusCreated,
	)
	if triggered.Status != domain.SchedulePlanRunStatusRunning {
		t.Fatalf("triggered status = %s", triggered.Status)
	}
	exec.finish(t, f, triggered.ID, "failed")
	failed := decodePlanResponse[domain.SchedulePlanRun](
		t,
		planRequestAuthed(t, f.server, f.owner, http.MethodGet, "/api/schedule-plans/"+plan.ID+"/runs/"+triggered.ID, nil),
		http.StatusOK,
	)
	if failed.Status != domain.SchedulePlanRunStatusFailed {
		t.Fatalf("failed ledger = %+v", failed)
	}
	finishedAt := failed.FinishedAt
	if finishedAt == nil {
		t.Fatal("failed ledger missing finishedAt")
	}

	updated := decodePlanResponse[domain.SchedulePlan](
		t,
		planRequestAuthed(t, f.server, f.owner, http.MethodPut, "/api/schedule-plans/"+plan.ID, map[string]any{
			"revision": plan.Revision, "name": "Edited after failure",
		}),
		http.StatusOK,
	)
	if updated.Name == plan.Name || updated.Revision <= plan.Revision {
		t.Fatalf("plan not updated: %+v", updated)
	}

	f.clock.Advance(time.Minute)
	if rec := planRequestAuthed(t, f.server, f.viewer, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/runs/"+triggered.ID+"/retry", map[string]any{"idempotencyKey": "retry-a"}); rec.Code != http.StatusForbidden {
		t.Fatalf("viewer retry = %d: %s", rec.Code, rec.Body.String())
	}

	retried := decodePlanResponse[domain.SchedulePlanRun](
		t,
		planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/runs/"+triggered.ID+"/retry", map[string]any{"idempotencyKey": "retry-a"}),
		http.StatusCreated,
	)
	if retried.ID == triggered.ID || retried.RunID == triggered.RunID {
		t.Fatalf("retry reused source ids: source=%s new=%s", triggered.ID, retried.ID)
	}
	if retried.Status != domain.SchedulePlanRunStatusRunning || retried.TriggerOrigin != domain.SchedulePlanTriggerOriginManual {
		t.Fatalf("retried ledger = %+v", retried)
	}
	if !reflect.DeepEqual(retried.PlanSnapshot, failed.PlanSnapshot) {
		t.Fatalf("retry did not use the source frozen snapshot:\nsource=%+v\nretry=%+v", failed.PlanSnapshot, retried.PlanSnapshot)
	}
	if retried.PlanRevision != failed.PlanRevision {
		t.Fatalf("retry revision = %d, want frozen %d", retried.PlanRevision, failed.PlanRevision)
	}
	if retried.PlanSnapshot.Name != plan.Name || retried.PlanSnapshot.Name == updated.Name {
		t.Fatalf("retry snapshot name = %q, want frozen %q", retried.PlanSnapshot.Name, plan.Name)
	}
	if !reflect.DeepEqual(retried.Parameters, failed.Parameters) {
		t.Fatalf("retry parameters = %v, want %v", retried.Parameters, failed.Parameters)
	}
	if retried.RequestedByUserID != f.owner.ID {
		t.Fatalf("retry requestedBy = %d, want %d", retried.RequestedByUserID, f.owner.ID)
	}
	if f.launcher.Calls() != 2 {
		t.Fatalf("launcher calls = %d, want 2", f.launcher.Calls())
	}
	launch := f.launcher.FirstLaunch(t)
	if launch.PlanRunID != triggered.ID {
		t.Fatalf("first launch was not the source ledger: %+v", launch)
	}
	f.launcher.mu.Lock()
	if len(f.launcher.launches) != 2 || f.launcher.launches[1].PlanRunID != retried.ID || f.launcher.launches[1].Plan.Name != plan.Name {
		f.launcher.mu.Unlock()
		t.Fatalf("retry launch = %+v", f.launcher.launches)
	}
	f.launcher.mu.Unlock()

	duplicate := decodePlanResponse[domain.SchedulePlanRun](
		t,
		planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/runs/"+triggered.ID+"/retry", map[string]any{"idempotencyKey": "retry-a"}),
		http.StatusOK,
	)
	if duplicate.ID != retried.ID || f.launcher.Calls() != 2 {
		t.Fatalf("duplicate retry = %+v, launches=%d", duplicate, f.launcher.Calls())
	}

	sourceAgain := decodePlanResponse[domain.SchedulePlanRun](
		t,
		planRequestAuthed(t, f.server, f.owner, http.MethodGet, "/api/schedule-plan-runs/"+triggered.ID, nil),
		http.StatusOK,
	)
	if sourceAgain.Status != domain.SchedulePlanRunStatusFailed || sourceAgain.RunID != triggered.RunID ||
		sourceAgain.FinishedAt == nil || !sourceAgain.FinishedAt.Equal(*finishedAt) {
		t.Fatalf("terminal source changed after retry: %+v", sourceAgain)
	}

	if rec := planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plan-runs/"+retried.ID+"/retry", map[string]any{"idempotencyKey": "retry-running"}); rec.Code != http.StatusConflict {
		t.Fatalf("retrying non-failed ledger = %d: %s", rec.Code, rec.Body.String())
	}
}

func TestSchedulePlanRetryRejectsUnknownAndWrongScope(t *testing.T) {
	f, _ := newFakePlanRunFixture(t, nil)
	plan := createPlanRunPlan(t, f, "retry-scope", nil)
	if rec := planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/runs/missing/retry", map[string]any{}); rec.Code != http.StatusNotFound {
		t.Fatalf("missing ledger retry = %d: %s", rec.Code, rec.Body.String())
	}
	if rec := planRequestAuthed(t, f.server, f.owner, http.MethodGet, "/api/schedule-plan-runs/missing/retry", nil); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET retry = %d: %s", rec.Code, rec.Body.String())
	}
}
