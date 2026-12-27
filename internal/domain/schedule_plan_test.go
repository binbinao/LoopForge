package domain

import (
	"strings"
	"testing"
	"time"
)

func TestSchedulePlanValidationNormalizesAndNeverEchoesSecretDefaults(t *testing.T) {
	p := SchedulePlan{
		ProjectID:  "project-a",
		Name:       "Nightly",
		WorkflowID: "wf-1",
		WorkflowSnapshot: WorkflowDefinition{
			ID: "wf-1", Status: "published",
			Nodes: []WorkflowNode{{ID: "start", Name: "Start", Type: "agent"}},
		},
		IntervalSec: 3600,
		Parameters: []SchedulePlanParameter{
			{Name: "env", Type: "string", Default: "staging"},
			{Name: "token", Type: "string", Secret: true, SecretRef: "${secret:API_TOKEN}"},
		},
	}
	if err := NormalizeAndValidateSchedulePlan(&p); err != nil {
		t.Fatal(err)
	}
	if p.Timezone != SchedulePlanTimezone || p.ConcurrencyPolicy != ConcurrencyPolicySkip || p.MaxConcurrent != 1 || p.TimeoutMinutes != 30 {
		t.Fatalf("defaults not applied: %+v", p)
	}
	if p.Parameters[0].Label != "env" || !p.Parameters[1].Secret || p.Parameters[1].SecretRef != "${secret:API_TOKEN}" {
		t.Fatalf("parameters not normalized: %+v", p.Parameters)
	}

	plaintext := "very-secret-plaintext-value"
	bad := p
	bad.Parameters = []SchedulePlanParameter{{Name: "token", Type: "string", Secret: true, Default: plaintext}}
	err := NormalizeAndValidateSchedulePlan(&bad)
	if err == nil {
		t.Fatal("secret parameter with plaintext default must be rejected")
	}
	if strings.Contains(err.Error(), plaintext) {
		t.Fatalf("validation error leaked the secret: %v", err)
	}

	reserved := p
	reserved.Parameters = []SchedulePlanParameter{{Name: "token", Type: "string", Secret: true, SecretRef: "${secret:AGENTFLOW_PROJECT_CREDENTIAL_KEY}"}}
	err = NormalizeAndValidateSchedulePlan(&reserved)
	if err == nil || strings.Contains(err.Error(), "AGENTFLOW_PROJECT_CREDENTIAL_KEY") {
		t.Fatalf("reserved secret reference must be rejected without echoing the name: %v", err)
	}
}

func TestSchedulePlanValidationRejectsInvalidTriggerAndWorkflowLimits(t *testing.T) {
	base := SchedulePlan{
		ProjectID: "project-a", Name: "Nightly", WorkflowID: "wf-1",
		WorkflowSnapshot: WorkflowDefinition{ID: "wf-1", Status: "published", Nodes: []WorkflowNode{{ID: "a"}}},
	}
	cases := []SchedulePlan{
		func() SchedulePlan { v := base; v.Cron, v.IntervalSec = "61 * * * *", 0; return v }(),
		func() SchedulePlan { v := base; v.Cron, v.IntervalSec = "0 0 * * *", 60; return v }(),
		func() SchedulePlan { v := base; return v }(),
		func() SchedulePlan { v := base; v.IntervalSec = 29; return v }(),
		func() SchedulePlan {
			v := base
			v.Cron = "0 0 * * *"
			v.WorkflowSnapshot.Nodes = make([]WorkflowNode, MaxSchedulePlanWorkflowNodes+1)
			return v
		}(),
	}
	// Keep generated node IDs unique for the limit case.
	last := &cases[len(cases)-1]
	for i := range last.WorkflowSnapshot.Nodes {
		last.WorkflowSnapshot.Nodes[i].ID = "n" + time.Duration(i).String()
	}
	for i := range cases {
		if err := NormalizeAndValidateSchedulePlan(&cases[i]); err == nil {
			t.Fatalf("case %d should be rejected", i)
		}
	}
}

func TestSchedulePlanNextRunAndPreview(t *testing.T) {
	now := time.Date(2026, 12, 27, 8, 0, 0, 0, time.UTC)
	p := SchedulePlan{
		ProjectID: "project-a", Name: "Nightly", WorkflowID: "wf-1",
		WorkflowSnapshot: WorkflowDefinition{ID: "wf-1", Status: "published", Nodes: []WorkflowNode{{ID: "a"}}},
		IntervalSec:      3600, Enabled: true, CreatedAt: now.Add(-30 * time.Minute), EnabledAt: now.Add(-30 * time.Minute),
	}
	if err := NormalizeAndValidateSchedulePlan(&p); err != nil {
		t.Fatal(err)
	}
	next, ok := NextSchedulePlanRunAt(p, now)
	if !ok || !next.After(now) || next.Sub(now) > time.Hour {
		t.Fatalf("interval next = %s ok=%v", next, ok)
	}
	p.Enabled = false
	if _, ok := NextSchedulePlanRunAt(p, now); ok {
		t.Fatal("disabled plan must not have a next run")
	}
	preview, err := PreviewSchedulePlanTrigger("0 9 * * *", 0, now, 3)
	if err != nil {
		t.Fatal(err)
	}
	if preview.Timezone != SchedulePlanTimezone || preview.TriggerType != "cron" || len(preview.Next) != 3 {
		t.Fatalf("preview = %+v", preview)
	}
	for i := 1; i < len(preview.Next); i++ {
		if !preview.Next[i].After(preview.Next[i-1]) {
			t.Fatalf("preview not increasing: %v", preview.Next)
		}
	}
}
