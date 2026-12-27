package httpapi

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/auth"
	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
	"agentflow/internal/tracker"
)

type schedulePlanFixture struct {
	store                           *repo.Store
	server                          http.Handler
	owner, member, viewer, outsider domain.User
	workflow                        domain.WorkflowDefinition
}

func newSchedulePlanFixture(t *testing.T) schedulePlanFixture {
	t.Helper()
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "schedule-plan-test-secret")
	st, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	for _, login := range []string{"sp-owner", "sp-member", "sp-viewer", "sp-outsider"} {
		if err := st.PutUser(domain.User{LoginName: login, CodeBuddyAPIKey: "key-" + login}); err != nil {
			t.Fatal(err)
		}
	}
	owner, _ := st.UserByLoginName("sp-owner")
	member, _ := st.UserByLoginName("sp-member")
	viewer, _ := st.UserByLoginName("sp-viewer")
	outsider, _ := st.UserByLoginName("sp-outsider")
	if err := st.PutProject(domain.Project{ID: "sp-project", Name: "Schedule Plans", OwnerID: owner.ID, Members: []domain.ProjectMember{
		{UserID: member.ID, Role: "member"},
		{UserID: viewer.ID, Role: "viewer"},
	}}); err != nil {
		t.Fatal(err)
	}
	if err := st.PutProject(domain.Project{ID: "sp-other", Name: "Other", OwnerID: outsider.ID}); err != nil {
		t.Fatal(err)
	}
	wf := domain.WorkflowDefinition{
		ID: "sp-workflow", Name: "Workflow v1", ProjectID: "sp-project", Status: "published", Version: 1,
		SandboxProfileID: "test-native",
		Nodes:            []domain.WorkflowNode{{ID: "work", Name: "Work", Type: "agent"}},
	}
	if err := st.PutWorkflow(wf); err != nil {
		t.Fatal(err)
	}
	server := New(st, engine.New(st, runtime.NewManager(filepath.Join(t.TempDir(), "workspaces"))), tracker.NewService(), "", "")
	return schedulePlanFixture{store: st, server: server, owner: owner, member: member, viewer: viewer, outsider: outsider, workflow: wf}
}

func planRequestAuthed(t *testing.T, h http.Handler, user domain.User, method, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(method, path, bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	token, err := auth.NewClientFromEnv().SignUser(&auth.User{ID: user.ID, LoginName: user.LoginName, AuthTime: time.Now().UTC()})
	if err != nil {
		t.Fatal(err)
	}
	req.AddCookie(&http.Cookie{Name: authCookieName, Value: token})
	req.Header.Set("Origin", "http://"+req.Host)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func decodePlanResponse[T any](t *testing.T, rec *httptest.ResponseRecorder, wantStatus int) T {
	t.Helper()
	if rec.Code != wantStatus {
		t.Fatalf("status %d, want %d: %s", rec.Code, wantStatus, rec.Body.String())
	}
	var out T
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode response: %v: %s", err, rec.Body.String())
	}
	return out
}

func TestSchedulePlanLifecyclePinsPublishedWorkflowAndValidatesConcurrency(t *testing.T) {
	f := newSchedulePlanFixture(t)
	secretPlaintext := "plain-secret-that-must-not-echo"
	createBody := map[string]any{
		"id": "nightly", "projectId": "sp-project", "name": "Nightly", "workflowId": "sp-workflow",
		"cron": "0 2 * * *", "enabled": false, "concurrencyPolicy": "queue", "maxConcurrent": 2,
		"runAsUserId": f.member.ID,
		"parameters": []map[string]any{
			{"name": "token", "type": "string", "secret": true, "secretRef": "token"},
			{"name": "branch", "type": "string", "default": "main"},
		},
	}
	created := decodePlanResponse[domain.SchedulePlan](t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans", createBody), http.StatusCreated)
	if created.ID != "nightly" || created.Revision != 1 || created.OwnerUserID != f.owner.ID || created.RunAsUserID != f.member.ID {
		t.Fatalf("unexpected created plan identity/concurrency: %+v", created)
	}
	if created.WorkflowSnapshot.ID != "sp-workflow" || created.WorkflowSnapshot.Name != "Workflow v1" || created.WorkflowRevision != 1 || created.WorkflowVersion != 1 {
		t.Fatalf("workflow snapshot was not pinned: %+v", created)
	}
	if created.Timezone != domain.SchedulePlanTimezone || created.ConcurrencyPolicy != domain.ConcurrencyPolicyQueue || created.MaxConcurrent != 2 || created.TimeoutMinutes != domain.DefaultSchedulePlanTimeoutMinutes {
		t.Fatalf("defaults/normalization wrong: %+v", created)
	}
	if created.Enabled || created.NextRunAt != nil {
		t.Fatalf("disabled plan must not have nextRunAt: %+v", created)
	}
	if len(created.Parameters) != 2 || created.Parameters[0].SecretRef != "${secret:token}" || created.Parameters[0].Default != "" {
		t.Fatalf("secret parameter reference wrong: %+v", created.Parameters)
	}

	// Plaintext secret defaults are rejected and never echoed.
	badSecret := map[string]any{
		"id": "bad-secret", "projectId": "sp-project", "name": "Bad", "workflowId": "sp-workflow", "intervalSec": 60,
		"parameters": []map[string]any{{"name": "token", "type": "string", "secret": true, "secretRef": "token", "default": secretPlaintext}},
	}
	secretRec := planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans", badSecret)
	if secretRec.Code != http.StatusBadRequest || strings.Contains(secretRec.Body.String(), secretPlaintext) {
		t.Fatalf("secret plaintext should be rejected without echo: %d %s", secretRec.Code, secretRec.Body.String())
	}

	// Viewer can read; outsider cannot read or write.
	list := decodePlanResponse[schedulePlanListPage](t, planRequestAuthed(t, f.server, f.viewer, http.MethodGet, "/api/schedule-plans?projectId=sp-project", nil), http.StatusOK)
	if list.Total != 1 || len(list.Items) != 1 || list.Items[0].ID != "nightly" {
		t.Fatalf("viewer list wrong: %+v", list)
	}
	if rec := planRequestAuthed(t, f.server, f.outsider, http.MethodGet, "/api/schedule-plans?projectId=sp-project", nil); rec.Code != http.StatusForbidden {
		t.Fatalf("outsider project list = %d: %s", rec.Code, rec.Body.String())
	}
	if rec := planRequestAuthed(t, f.server, f.outsider, http.MethodGet, "/api/schedule-plans/nightly", nil); rec.Code != http.StatusForbidden {
		t.Fatalf("outsider detail = %d: %s", rec.Code, rec.Body.String())
	}
	if rec := planRequestAuthed(t, f.server, f.viewer, http.MethodPut, "/api/schedule-plans/nightly", map[string]any{"revision": 1, "name": "viewer edit"}); rec.Code != http.StatusForbidden {
		t.Fatalf("viewer update = %d: %s", rec.Code, rec.Body.String())
	}
	if rec := planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans", map[string]any{
		"projectId": "sp-project", "name": "bad wf", "workflowId": "missing", "intervalSec": 60,
	}); rec.Code != http.StatusNotFound {
		t.Fatalf("missing workflow create = %d: %s", rec.Code, rec.Body.String())
	}

	// Partial update preserves unpinned workflow and config; stale revision conflicts.
	updated := decodePlanResponse[domain.SchedulePlan](t, planRequestAuthed(t, f.server, f.member, http.MethodPut, "/api/schedule-plans/nightly", map[string]any{"revision": 1, "name": "Nightly edited"}), http.StatusOK)
	if updated.Revision != 2 || updated.Name != "Nightly edited" || updated.Cron != "0 2 * * *" || updated.WorkflowSnapshot.Name != "Workflow v1" || updated.RunAsUserID != f.member.ID {
		t.Fatalf("partial update lost fields: %+v", updated)
	}
	staleRec := planRequestAuthed(t, f.server, f.member, http.MethodPut, "/api/schedule-plans/nightly", map[string]any{"revision": 1, "name": "stale"})
	if staleRec.Code != http.StatusConflict || !strings.Contains(staleRec.Body.String(), `"currentRevision":2`) || !strings.Contains(staleRec.Body.String(), `"revision_conflict"`) {
		t.Fatalf("stale update response = %d %s", staleRec.Code, staleRec.Body.String())
	}

	// Draft edits to the workflow do not leak into plans; explicit refresh still
	// pins the last published revision until the new revision is published.
	draft, _ := f.store.Workflow("sp-workflow")
	draft.Name = "Workflow draft"
	draft.Status = "draft"
	if err := f.store.PutWorkflow(draft); err != nil {
		t.Fatal(err)
	}
	detail := decodePlanResponse[domain.SchedulePlan](t, planRequestAuthed(t, f.server, f.viewer, http.MethodGet, "/api/schedule-plans/nightly", nil), http.StatusOK)
	if detail.WorkflowSnapshot.Name != "Workflow v1" {
		t.Fatalf("draft edit changed pinned snapshot: %+v", detail.WorkflowSnapshot)
	}
	stillOld := decodePlanResponse[domain.SchedulePlan](t, planRequestAuthed(t, f.server, f.owner, http.MethodPut, "/api/schedule-plans/nightly", map[string]any{
		"revision": 2, "refreshWorkflowSnapshot": true,
	}), http.StatusOK)
	if stillOld.WorkflowSnapshot.Name != "Workflow v1" || stillOld.Revision != 3 {
		t.Fatalf("unpublished draft was pinned: %+v", stillOld)
	}
	published, err := f.store.PublishWorkflow("sp-workflow")
	if err != nil {
		t.Fatal(err)
	}
	refreshed := decodePlanResponse[domain.SchedulePlan](t, planRequestAuthed(t, f.server, f.owner, http.MethodPut, "/api/schedule-plans/nightly", map[string]any{
		"revision": 3, "refreshWorkflowSnapshot": true,
	}), http.StatusOK)
	if refreshed.WorkflowSnapshot.Name != "Workflow draft" || refreshed.WorkflowRevision != published.Revision || refreshed.WorkflowVersion != published.Version || refreshed.Revision != 4 {
		t.Fatalf("refresh did not pin new published workflow: %+v (wf rev=%d ver=%d)", refreshed, published.Revision, published.Version)
	}

	// Enable computes nextRunAt, dieable stops future triggers without deleting config.
	enabled := decodePlanResponse[domain.SchedulePlan](t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/nightly/enabled", map[string]any{"enabled": true, "revision": 4}), http.StatusOK)
	if !enabled.Enabled || enabled.NextRunAt == nil || enabled.NextRunAt.UTC().Hour() != 18 {
		t.Fatalf("enable did not compute Asia/Shanghai cron nextRunAt: %+v", enabled)
	}
	disabled := decodePlanResponse[domain.SchedulePlan](t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/nightly/enabled", map[string]any{"enabled": false, "revision": enabled.Revision}), http.StatusOK)
	if disabled.Enabled || disabled.NextRunAt != nil || disabled.Cron != "0 2 * * *" || disabled.Revision != enabled.Revision+1 {
		t.Fatalf("disable wrong: %+v", disabled)
	}
	reEnabled := decodePlanResponse[domain.SchedulePlan](t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/nightly/enabled", map[string]any{"enabled": true, "revision": disabled.Revision}), http.StatusOK)
	deleteEnabled := planRequestAuthed(t, f.server, f.owner, http.MethodDelete, "/api/schedule-plans/nightly", map[string]any{"revision": reEnabled.Revision})
	if deleteEnabled.Code != http.StatusConflict || !strings.Contains(deleteEnabled.Body.String(), "plan_enabled") {
		t.Fatalf("delete enabled = %d %s", deleteEnabled.Code, deleteEnabled.Body.String())
	}
	reDisabled := decodePlanResponse[domain.SchedulePlan](t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/nightly/enabled", map[string]any{"enabled": false, "revision": reEnabled.Revision}), http.StatusOK)

	// Archive hides from default list but keeps detail and archived filtering.
	if rec := planRequestAuthed(t, f.server, f.viewer, http.MethodPost, "/api/schedule-plans/nightly/archive", map[string]any{"revision": reDisabled.Revision}); rec.Code != http.StatusForbidden {
		t.Fatalf("viewer archive = %d", rec.Code)
	}
	archived := decodePlanResponse[domain.SchedulePlan](t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/nightly/archive", map[string]any{"revision": reDisabled.Revision}), http.StatusOK)
	if archived.ArchivedAt == nil || archived.Enabled || archived.NextRunAt != nil || archived.ArchivedBy != f.owner.ID {
		t.Fatalf("archive wrong: %+v", archived)
	}
	defaultList := decodePlanResponse[schedulePlanListPage](t, planRequestAuthed(t, f.server, f.owner, http.MethodGet, "/api/schedule-plans", nil), http.StatusOK)
	if defaultList.Total != 0 || len(defaultList.Items) != 0 {
		t.Fatalf("archived plan should be hidden by default: %+v", defaultList)
	}
	archivedList := decodePlanResponse[schedulePlanListPage](t, planRequestAuthed(t, f.server, f.owner, http.MethodGet, "/api/schedule-plans?archived=true", nil), http.StatusOK)
	if archivedList.Total != 1 || len(archivedList.Items) != 1 || archivedList.Items[0].ID != "nightly" {
		t.Fatalf("archived filter wrong: %+v", archivedList)
	}
	kept := decodePlanResponse[domain.SchedulePlan](t, planRequestAuthed(t, f.server, f.viewer, http.MethodGet, "/api/schedule-plans/nightly", nil), http.StatusOK)
	if kept.ID != "nightly" || kept.ArchivedAt == nil {
		t.Fatalf("archived plan detail not retained: %+v", kept)
	}
	if rec := planRequestAuthed(t, f.server, f.owner, http.MethodPut, "/api/schedule-plans/nightly", map[string]any{"revision": archived.Revision, "name": "no"}); rec.Code != http.StatusConflict {
		t.Fatalf("archived update = %d %s", rec.Code, rec.Body.String())
	}
	staleDelete := planRequestAuthed(t, f.server, f.owner, http.MethodDelete, "/api/schedule-plans/nightly", map[string]any{"revision": archived.Revision - 1})
	if staleDelete.Code != http.StatusConflict || !strings.Contains(staleDelete.Body.String(), `"currentRevision":`) {
		t.Fatalf("stale delete = %d %s", staleDelete.Code, staleDelete.Body.String())
	}
	if rec := planRequestAuthed(t, f.server, f.owner, http.MethodDelete, "/api/schedule-plans/nightly", map[string]any{"revision": archived.Revision}); rec.Code != http.StatusOK {
		t.Fatalf("delete archived disabled = %d %s", rec.Code, rec.Body.String())
	}
	if rec := planRequestAuthed(t, f.server, f.owner, http.MethodGet, "/api/schedule-plans/nightly", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("deleted detail = %d", rec.Code)
	}
}

func TestSchedulePlanPreviewValidationAndCrossProjectWorkflow(t *testing.T) {
	f := newSchedulePlanFixture(t)

	// Preview endpoint uses platform timezone semantics and validates inputs.
	preview := decodePlanResponse[domain.SchedulePlanPreview](t, planRequestAuthed(t, f.server, f.owner, http.MethodGet, "/api/schedule-plans/preview?cron=0+2+*+*+*&count=2", nil), http.StatusOK)
	if preview.Timezone != domain.SchedulePlanTimezone || preview.TriggerType != "cron" || len(preview.Next) != 2 || preview.Next[0].UTC().Hour() != 18 {
		t.Fatalf("cron preview wrong: %+v", preview)
	}
	interval := decodePlanResponse[domain.SchedulePlanPreview](t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/preview", map[string]any{"intervalSec": 60, "count": 2}), http.StatusOK)
	if interval.TriggerType != "interval" || len(interval.Next) != 2 || interval.Next[1].Sub(interval.Next[0]) != time.Minute {
		t.Fatalf("interval preview wrong: %+v", interval)
	}
	for _, path := range []string{
		"/api/schedule-plans/preview?cron=bad",
		"/api/schedule-plans/preview?cron=0+2+*+*+*&intervalSec=60",
		"/api/schedule-plans/preview?intervalSec=10",
		"/api/schedule-plans/preview?cron=0+2+*+*+*&count=0",
	} {
		if rec := planRequestAuthed(t, f.server, f.owner, http.MethodGet, path, nil); rec.Code != http.StatusBadRequest {
			t.Fatalf("preview %s = %d %s", path, rec.Code, rec.Body.String())
		}
	}

	// Cross-project private workflow cannot be bound; invalid plan limits are 400.
	if rec := planRequestAuthed(t, f.server, f.outsider, http.MethodPost, "/api/schedule-plans", map[string]any{
		"projectId": "sp-other", "name": "steal", "workflowId": "sp-workflow", "intervalSec": 60,
	}); rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "workflow_not_accessible") {
		t.Fatalf("cross-project workflow = %d %s", rec.Code, rec.Body.String())
	}
	for _, body := range []map[string]any{
		{"projectId": "sp-project", "name": "both", "workflowId": "sp-workflow", "cron": "0 2 * * *", "intervalSec": 60},
		{"projectId": "sp-project", "name": "short", "workflowId": "sp-workflow", "intervalSec": 10},
		{"projectId": "sp-project", "name": "tz", "workflowId": "sp-workflow", "intervalSec": 60, "timezone": "UTC"},
		{"projectId": "sp-project", "name": "params", "workflowId": "sp-workflow", "intervalSec": 60, "parameters": make([]map[string]any, domain.MaxSchedulePlanParameters+1)},
	} {
		rec := planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans", body)
		if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "invalid_plan") {
			t.Fatalf("invalid plan create = %d %s", rec.Code, rec.Body.String())
		}
	}
	if rec := planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans", map[string]any{
		"projectId": "sp-project", "name": "negative run-as", "workflowId": "sp-workflow", "intervalSec": 60, "runAsUserId": -1,
	}); rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "invalid_run_as") {
		t.Fatalf("negative runAs = %d %s", rec.Code, rec.Body.String())
	}
	if rec := planRequestAuthed(t, f.server, f.viewer, http.MethodPost, "/api/schedule-plans", map[string]any{
		"projectId": "sp-project", "name": "viewer plan", "workflowId": "sp-workflow", "intervalSec": 60,
	}); rec.Code != http.StatusForbidden {
		t.Fatalf("viewer create = %d %s", rec.Code, rec.Body.String())
	}
}
