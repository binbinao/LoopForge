package httpapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
)

func TestSchedulePlanBindsParametersResolvesSecretAndExternalizesStructuredOutput(t *testing.T) {
	const secretValue = "top-secret-plan-value"
	const processEnvValue = "process-plan-token-must-not-be-read"
	t.Setenv("ASP_PLAN_TOKEN", processEnvValue)
	t.Setenv("AGENTFLOW_PROJECT_CREDENTIAL_KEY", base64.StdEncoding.EncodeToString(make([]byte, 32)))
	schema := json.RawMessage(`{"type":"object","required":["answer"],"properties":{"answer":{"type":"string"}}}`)
	node := domain.WorkflowNode{
		ID: "summarize", Name: "Summarize", Type: "assistant_task", MaxAttempts: 1,
		Prompt:       "env={{ params.env }} token={{ params.token }} input={{ input }}",
		OutputSchema: schema,
	}
	largeAnswer := strings.Repeat("answer data ", domain.MaxSchedulePlanInlinePayloadBytes/8) + " " + secretValue
	var capturedPrompt string
	f := newAssistantPlanFixture(t, []domain.WorkflowNode{node}, func(ctx context.Context, prompt string, user domain.User) (string, error) {
		capturedPrompt = prompt
		payload, err := json.Marshal(map[string]any{
			"message":           "Done",
			"structured_output": map[string]string{"answer": largeAnswer},
		})
		return string(payload), err
	})
	const credentialID = "asp-plan-credential"
	credentialValue := secretValue
	if _, err := f.store.SaveProjectCredential(t.Context(), "asp-project", credentialID, true, domain.ProjectCredentialInput{
		Name: "Plan token", Kind: domain.ProjectCredentialToken,
		Fields: []domain.ProjectCredentialVariableInput{{Name: "ASP_PLAN_TOKEN", Value: &credentialValue}},
	}); err != nil {
		t.Fatal(err)
	}
	boundWorkflow, ok := f.store.Workflow(f.workflow.ID)
	if !ok {
		t.Fatal("workflow missing")
	}
	boundWorkflow.ProjectCredentialIDs = []string{credentialID}
	if err := f.store.PutWorkflow(boundWorkflow); err != nil {
		t.Fatal(err)
	}
	published, err := f.store.PublishWorkflow(boundWorkflow.ID)
	if err != nil {
		t.Fatal(err)
	}
	f.workflow = published
	create := map[string]any{
		"id": "asp-bind-plan", "projectId": "asp-project", "name": "Bound plan",
		"workflowId": "asp-workflow", "intervalSec": 30,
		"parameters": []map[string]any{
			{"name": "env", "type": "string", "required": true, "default": "staging"},
			{"name": "token", "type": "string", "required": true, "secret": true, "secretRef": "${secret:ASP_PLAN_TOKEN}"},
		},
	}
	plan := decodePlanResponse[domain.SchedulePlan](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans", create), http.StatusCreated)
	if plan.Parameters[1].SecretRef != "${secret:ASP_PLAN_TOKEN}" || plan.Parameters[1].Default != "" {
		t.Fatalf("plan secret parameter = %+v", plan.Parameters[1])
	}
	ledger := decodePlanResponse[domain.SchedulePlanRun](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/run", map[string]any{
			"idempotencyKey": "asp-bind-1", "parameters": map[string]string{"env": "prod"},
		}), http.StatusCreated)
	if ledger.Parameters["env"] != "prod" || ledger.Parameters["token"] != "${secret:ASP_PLAN_TOKEN}" {
		t.Fatalf("ledger parameters = %+v", ledger.Parameters)
	}
	run := waitPlanRunStatus(t, f, ledger.RunID, "succeeded")
	if !strings.Contains(capturedPrompt, "env=prod") || !strings.Contains(capturedPrompt, "token=${secret:ASP_PLAN_TOKEN}") || strings.Contains(capturedPrompt, secretValue) || strings.Contains(capturedPrompt, processEnvValue) {
		t.Fatalf("rendered prompt does not keep secret reference: %q", capturedPrompt)
	}
	nr := run.Nodes["summarize"]
	if nr == nil || nr.Status != "succeeded" || nr.StructuredArtifact == "" || len(nr.StructuredOutput) != 0 {
		t.Fatalf("node run = %+v", nr)
	}
	rawRun, err := json.Marshal(run)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(nr.Output, secretValue) || strings.Contains(string(rawRun), secretValue) || strings.Contains(string(rawRun), processEnvValue) {
		t.Fatal("plaintext secret was persisted in run or node snapshot")
	}
	var foundArtifact bool
	for _, artifact := range run.Artifacts {
		if artifact.Name != "structured-output" {
			continue
		}
		foundArtifact = true
		stored, ok := f.store.Artifact(run.ID, artifact.ID)
		if !ok || len(stored.Content) <= domain.MaxSchedulePlanInlinePayloadBytes || strings.Contains(stored.Content, secretValue) || !strings.Contains(stored.Content, "[redacted]") {
			t.Fatalf("stored structured artifact found=%v len=%d", ok, len(stored.Content))
		}
	}
	if !foundArtifact {
		t.Fatalf("structured output artifact missing: %+v", run.Artifacts)
	}
}

func TestSchedulePlanRejectsInvalidOutputAndTemplate(t *testing.T) {
	schema := json.RawMessage(`{"type":"object","required":["answer"],"properties":{"answer":{"type":"string"}}}`)
	node := domain.WorkflowNode{
		ID: "summarize", Name: "Summarize", Type: "assistant_task", MaxAttempts: 1,
		Prompt: "Summarize", OutputSchema: schema,
	}
	f := newAssistantPlanFixture(t, []domain.WorkflowNode{node}, func(ctx context.Context, prompt string, user domain.User) (string, error) {
		return `{"message":"Done","structured_output":{"wrong":true}}`, nil
	})
	badWF := domain.WorkflowDefinition{
		ID: "asp-bad-template-wf", Name: "Bad template workflow", ProjectID: "asp-project", Status: "published", Version: 1,
		SandboxProfileID: repo.TestNativeSandboxID,
		Nodes: []domain.WorkflowNode{{
			ID: "summarize", Name: "Bad template", Type: "assistant_task", MaxAttempts: 1, OutputSchema: schema,
			Prompt: "{{ params.env + 1 }}",
		}},
	}
	if err := f.store.PutWorkflow(badWF); err != nil {
		t.Fatal(err)
	}
	rec := planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans", map[string]any{
		"id": "asp-bad-template", "projectId": "asp-project", "name": "Bad template",
		"workflowId": "asp-bad-template-wf", "intervalSec": 30,
		"parameters": []map[string]any{{"name": "env", "type": "string"}},
	})
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "params.env + 1") {
		t.Fatalf("invalid template response = %d %s", rec.Code, rec.Body.String())
	}
	plan := createAssistantPlan(t, f, "asp-bad-output")
	ledger := decodePlanResponse[domain.SchedulePlanRun](
		t, planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/run", map[string]any{"idempotencyKey": "asp-bad-output-1"}),
		http.StatusCreated)
	run := waitPlanRunStatus(t, f, ledger.RunID, "failed")
	nr := run.Nodes["summarize"]
	if nr == nil || nr.Status != "failed" || !strings.Contains(nr.Error, "answer") {
		t.Fatalf("invalid output node run = %+v", nr)
	}
}
