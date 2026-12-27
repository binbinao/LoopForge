package repo

import (
	"errors"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func schedulePlanFixture(t *testing.T, projectID string) domain.SchedulePlan {
	t.Helper()
	plan := domain.SchedulePlan{
		ProjectID: projectID, Name: "Nightly", WorkflowID: "wf-1",
		WorkflowSnapshot: domain.WorkflowDefinition{ID: "wf-1", Status: "published", Nodes: []domain.WorkflowNode{{ID: "start", Name: "Start", Type: "agent"}}},
		IntervalSec:      3600, Enabled: true, OwnerUserID: 7, RunAsUserID: 7,
		Parameters: []domain.SchedulePlanParameter{{Name: "token", Type: "string", Secret: true, SecretRef: "${secret:API_TOKEN}"}},
	}
	if err := domain.NormalizeAndValidateSchedulePlan(&plan); err != nil {
		t.Fatal(err)
	}
	return plan
}

func TestSchedulePlansRepoLifecycleAndConcurrency(t *testing.T) {
	st, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)

	plan := schedulePlanFixture(t, "project-a")
	created, err := st.PutSchedulePlan(plan, 0)
	if err != nil {
		t.Fatal(err)
	}
	if created.ID == "" || created.Revision != 1 || created.CreatedAt.IsZero() || created.NextRunAt == nil || !created.NextRunAt.After(time.Now()) {
		t.Fatalf("created = %+v", created)
	}
	if got, ok := st.SchedulePlan(created.ID); !ok || got.WorkflowSnapshot.ID != "wf-1" || got.Parameters[0].SecretRef != "${secret:API_TOKEN}" {
		t.Fatalf("stored = %+v ok=%v", got, ok)
	}
	if all := st.SchedulePlans(); len(all) != 1 || all[0].ID != created.ID {
		t.Fatalf("list = %+v", all)
	}

	update := created
	update.Name = "Renamed"
	update.WorkflowSnapshot = domain.WorkflowDefinition{ID: "wf-1", Status: "published", Nodes: []domain.WorkflowNode{{ID: "a"}, {ID: "b"}}}
	if err := domain.NormalizeAndValidateSchedulePlan(&update); err != nil {
		t.Fatal(err)
	}
	updated, err := st.PutSchedulePlan(update, 1)
	if err != nil {
		t.Fatal(err)
	}
	if updated.Revision != 2 || updated.Name != "Renamed" || len(updated.WorkflowSnapshot.Nodes) != 2 || !updated.CreatedAt.Equal(created.CreatedAt) {
		t.Fatalf("updated = %+v", updated)
	}
	if _, err := st.PutSchedulePlan(updated, 1); !errors.Is(err, ErrSchedulePlanRevisionConflict) {
		t.Fatalf("stale update err = %v", err)
	}
	update.ProjectID = "project-b"
	if _, err := st.PutSchedulePlan(update, 2); !errors.Is(err, ErrSchedulePlanProjectChanged) {
		t.Fatalf("cross-project update err = %v", err)
	}

	disabled, err := st.SetSchedulePlanEnabled(created.ID, false, 2)
	if err != nil {
		t.Fatal(err)
	}
	if disabled.Enabled || disabled.NextRunAt != nil || disabled.Revision != 3 || disabled.IntervalSec != 3600 {
		t.Fatalf("disabled = %+v", disabled)
	}
	enabled, err := st.SetSchedulePlanEnabled(created.ID, true, 3)
	if err != nil || !enabled.Enabled || enabled.Revision != 4 || enabled.NextRunAt == nil {
		t.Fatalf("enabled = %+v err=%v", enabled, err)
	}
	if err := st.DeleteSchedulePlan(created.ID, 4); !errors.Is(err, ErrSchedulePlanEnabled) {
		t.Fatalf("delete enabled err = %v", err)
	}
	archived, err := st.ArchiveSchedulePlan(created.ID, 4, 9)
	if err != nil {
		t.Fatal(err)
	}
	if archived.ArchivedAt == nil || archived.Enabled || archived.NextRunAt != nil || archived.Revision != 5 || archived.ArchivedBy != 9 {
		t.Fatalf("archived = %+v", archived)
	}
	if _, err := st.PutSchedulePlan(archived, 5); !errors.Is(err, ErrSchedulePlanArchived) {
		t.Fatalf("update archived err = %v", err)
	}
	if _, err := st.SetSchedulePlanEnabled(created.ID, true, 5); !errors.Is(err, ErrSchedulePlanArchived) {
		t.Fatalf("enable archived err = %v", err)
	}
	if err := st.DeleteSchedulePlan(created.ID, 5); err != nil {
		t.Fatal(err)
	}
	if _, ok := st.SchedulePlan(created.ID); ok {
		t.Fatal("plan still exists after delete")
	}
	if err := st.DeleteSchedulePlan(created.ID, 0); !errors.Is(err, ErrSchedulePlanNotFound) {
		t.Fatalf("delete missing err = %v", err)
	}
}

func TestSchedulePlanRunSyncPersistsFailureAttribution(t *testing.T) {
	st, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	plan := schedulePlanFixture(t, "project-a")
	plan.ID = "sp-dag"
	if _, err := st.PutSchedulePlan(plan, 0); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	ledger, created, err := st.CreateManualSchedulePlanRun(plan.ID, "dag-failure", nil, 7, "worker", time.Minute, now)
	if err != nil || !created {
		t.Fatalf("create manual ledger: created=%v err=%v", created, err)
	}
	if ledger.RootCauseNodeID != "" || len(ledger.BlockedNodeIDs) != 0 {
		t.Fatalf("new ledger unexpectedly carries failure attribution: %+v", ledger)
	}
	running, err := st.SyncSchedulePlanRunFromRun(ledger.ID, "", "", "root", []string{"blocked"}, time.Time{}, now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if running.Status != ledger.Status || running.RootCauseNodeID != "root" || len(running.BlockedNodeIDs) != 1 || running.BlockedNodeIDs[0] != "blocked" {
		t.Fatalf("running ledger attribution = %+v", running)
	}
	unchanged, err := st.SyncSchedulePlanRunFromRun(ledger.ID, "", "", "root", []string{"blocked"}, time.Time{}, now.Add(2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if unchanged.Revision != running.Revision {
		t.Fatalf("idempotent sync changed revision from %d to %d", running.Revision, unchanged.Revision)
	}
	failed, err := st.SyncSchedulePlanRunFromRun(ledger.ID, "failed", "pipeline failed", "root", []string{"blocked"}, now.Add(2*time.Second), now.Add(3*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if failed.Status != "failed" || failed.Error != "pipeline failed" || failed.RootCauseNodeID != "root" ||
		len(failed.BlockedNodeIDs) != 1 || failed.BlockedNodeIDs[0] != "blocked" || failed.FinishedAt == nil {
		t.Fatalf("failed ledger attribution = %+v", failed)
	}
	stored, ok := st.SchedulePlanRun(ledger.ID)
	if !ok || stored.Status != "failed" || stored.RootCauseNodeID != "root" || len(stored.BlockedNodeIDs) != 1 {
		t.Fatalf("reloaded ledger = %+v ok=%v", stored, ok)
	}
}

func TestSchedulePlansRepoCreateRejectsDuplicateAndMissingUpdate(t *testing.T) {
	st, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	plan := schedulePlanFixture(t, "project-a")
	plan.ID = "sp-fixed"
	if _, err := st.PutSchedulePlan(plan, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := st.PutSchedulePlan(plan, 0); !errors.Is(err, ErrSchedulePlanExists) {
		t.Fatalf("duplicate err = %v", err)
	}
	plan.ID = "sp-missing"
	if _, err := st.PutSchedulePlan(plan, 1); !errors.Is(err, ErrSchedulePlanNotFound) {
		t.Fatalf("missing update err = %v", err)
	}
}
