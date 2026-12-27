package engine

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"

	"agentflow/internal/domain"
)

func TestBindSchedulePlanNodeResolvesProjectCredentialAndRedactsAuditSnapshot(t *testing.T) {
	const secretValue = "runtime-plan-secret-value"
	const processEnvValue = "process-env-must-not-be-read"
	t.Setenv("PLAN_TEST_TOKEN", processEnvValue)
	t.Setenv("AGENTFLOW_PROJECT_CREDENTIAL_KEY", base64.StdEncoding.EncodeToString(make([]byte, 32)))
	e, st := cvEEngine(t)
	if err := st.PutUser(domain.User{LoginName: "plan-secret-owner"}); err != nil {
		t.Fatal(err)
	}
	owner, _ := st.UserByLoginName("plan-secret-owner")
	if err := st.PutUser(domain.User{LoginName: "plan-secret-outsider"}); err != nil {
		t.Fatal(err)
	}
	outsider, _ := st.UserByLoginName("plan-secret-outsider")
	project := domain.Project{ID: "plan-secret-project", Name: "Plan secrets", OwnerID: owner.ID}
	if err := st.PutProject(project); err != nil {
		t.Fatal(err)
	}
	const credentialID = "plan-secret-credential"
	credentialValue := secretValue
	if _, err := st.SaveProjectCredential(t.Context(), project.ID, credentialID, true, domain.ProjectCredentialInput{
		Name: "Plan secret", Kind: domain.ProjectCredentialToken,
		Fields: []domain.ProjectCredentialVariableInput{{Name: "PLAN_TEST_TOKEN", Value: &credentialValue}},
	}); err != nil {
		t.Fatal(err)
	}
	wf := domain.WorkflowDefinition{
		ID: "wf-plan", ProjectID: project.ID, ProjectCredentialIDs: []string{credentialID},
		SchedulePlanInputs: &domain.SchedulePlanRunInputs{
			Parameters: map[string]string{"env": "prod", "token": "${secret:PLAN_TEST_TOKEN}"},
			Definitions: []domain.SchedulePlanParameter{
				{Name: "env", Type: "string", Required: true},
				{Name: "token", Type: "string", Required: true, Secret: true, SecretRef: "${secret:PLAN_TEST_TOKEN}"},
			},
		},
		Nodes: []domain.WorkflowNode{
			{ID: "upstream", Type: "assistant_task", OutputSchema: json.RawMessage(`{"type":"object","required":["answer"],"properties":{"answer":{"type":"string"}}}`)},
			{ID: "worker", Type: "script"},
		},
	}
	run := domain.Run{
		ID: "plan-run", WorkflowSnapshot: wf,
		ExecutionContext: domain.TelemetryContext{ProjectID: project.ID, ResponsibleUserID: owner.ID},
		Nodes: map[string]*domain.NodeRun{
			"upstream": {NodeID: "upstream", Attempt: 1, Status: "succeeded", Output: "raw upstream",
				StructuredOutput: json.RawMessage(`{"answer":"42"}`)},
		},
		Artifacts: []domain.Artifact{{
			ID: "artifact-report", RunID: "plan-run", NodeID: "upstream", Attempt: 1,
			Name: "report", Path: "report.md", MediaType: "text/markdown", Size: 12, SHA256: "abc",
		}},
	}
	node := domain.WorkflowNode{
		ID: "worker", Type: "script",
		Script:     "echo {{ params.env }} {{ params.token }} {{ nodes.upstream.outputs.answer }} {{ nodes.upstream.artifacts.report }} {{ input }}",
		TaskPrompt: "token={{ params.token }} env={{ params.env }}",
		Parameters: map[string]string{"secret": "{{ params.token }}"},
	}
	bound, secrets, audit, err := e.bindSchedulePlanNode(context.Background(), wf, run, node)
	if err != nil {
		t.Fatalf("bind: %v", err)
	}
	if secrets["token"] != secretValue || strings.Contains(bound.Script, processEnvValue) {
		t.Fatalf("execution secrets = %+v, script = %q", secrets, bound.Script)
	}
	if !strings.Contains(bound.Script, "prod") || !strings.Contains(bound.Script, secretValue) ||
		!strings.Contains(bound.Script, "42") || !strings.Contains(bound.Script, ".agentflow/inputs/upstream/report.md") ||
		!strings.Contains(bound.Script, "{{ input }}") {
		t.Fatalf("rendered script = %q", bound.Script)
	}
	if strings.Contains(bound.TaskPrompt, secretValue) || !strings.Contains(bound.TaskPrompt, "${secret:PLAN_TEST_TOKEN}") {
		t.Fatalf("prompt must receive the secret reference, got %q", bound.TaskPrompt)
	}
	if bound.Parameters["secret"] != secretValue {
		t.Fatalf("rendered parameters = %+v", bound.Parameters)
	}
	if strings.Contains(audit, secretValue) || !strings.Contains(audit, "[redacted]") || !strings.Contains(audit, "${secret:PLAN_TEST_TOKEN}") {
		t.Fatalf("audit snapshot = %q", audit)
	}

	missing := wf
	missing.SchedulePlanInputs = &domain.SchedulePlanRunInputs{
		Parameters:  map[string]string{"token": "${secret:UNSET_PLAN_TEST_TOKEN}"},
		Definitions: []domain.SchedulePlanParameter{{Name: "token", Type: "string", Required: true, Secret: true, SecretRef: "${secret:UNSET_PLAN_TEST_TOKEN}"}},
	}
	if _, _, _, err := e.bindSchedulePlanNode(context.Background(), missing, run, node); err == nil {
		t.Fatal("missing runtime secret must fail node binding")
	}

	unbound := wf
	unbound.ProjectCredentialIDs = nil
	unboundRun := run
	unboundRun.WorkflowSnapshot = unbound
	if _, _, _, err := e.bindSchedulePlanNode(context.Background(), unbound, unboundRun, node); err == nil || strings.Contains(err.Error(), processEnvValue) {
		t.Fatalf("process environment must not resolve plan secrets: %v", err)
	}

	unauthorizedRun := run
	unauthorizedRun.ExecutionContext.ResponsibleUserID = outsider.ID
	if _, _, _, err := e.bindSchedulePlanNode(context.Background(), wf, unauthorizedRun, node); err == nil || !strings.Contains(err.Error(), "无权使用项目凭据") || strings.Contains(err.Error(), secretValue) {
		t.Fatalf("unauthorized responsible user must not resolve project credentials: %v", err)
	}
}

func TestStorePlanNodeInputSnapshotExternalizesLargeInput(t *testing.T) {
	e, st := cvEEngine(t)
	run := domain.Run{ID: "plan-input-run", Generation: 1, Nodes: map[string]*domain.NodeRun{
		"node": {NodeID: "node", Attempt: 1, Status: "running"},
	}}
	if err := st.PutRun(run); err != nil {
		t.Fatal(err)
	}
	large := strings.Repeat("redacted-input-line\n", domain.MaxSchedulePlanInlinePayloadBytes/10)
	if err := e.storePlanNodeInputSnapshot(run.ID, "node", 1, 1, large); err != nil {
		t.Fatalf("store snapshot: %v", err)
	}
	updated, ok := st.RunState(run.ID)
	if !ok {
		t.Fatal("run disappeared")
	}
	nr := updated.Nodes["node"]
	if nr.InputSnapshotArtifact == "" || len(nr.InputSnapshot) > 300 || strings.Contains(nr.InputSnapshot, "redacted-input-line") {
		t.Fatalf("large input was inlined: %+v", nr)
	}
	if len(updated.Artifacts) != 1 || updated.Artifacts[0].Name != "input-snapshot" || updated.Artifacts[0].Size != int64(len(large)) {
		t.Fatalf("input snapshot artifact = %+v", updated.Artifacts)
	}
	stored, found := st.Artifact(run.ID, updated.Artifacts[0].ID)
	if !found || stored.Content != large {
		t.Fatalf("stored snapshot artifact found=%v content length=%d", found, len(stored.Content))
	}

	small := "small snapshot"
	if err := e.storePlanNodeInputSnapshot(run.ID, "node", 1, 1, small); err != nil {
		t.Fatal(err)
	}
	updated, _ = st.RunState(run.ID)
	if updated.Nodes["node"].InputSnapshot != small || updated.Nodes["node"].InputSnapshotArtifact != "" {
		t.Fatalf("small snapshot = %+v", updated.Nodes["node"])
	}
}

func TestValidateNodeOutputSchemaAndExternalizeLargeOutput(t *testing.T) {
	node := domain.WorkflowNode{
		ID:           "producer",
		OutputSchema: json.RawMessage(`{"type":"object","required":["answer"],"properties":{"answer":{"type":"string"}}}`),
	}
	if _, err := validateNodeOutputSchema(node, "no structured output here"); err == nil {
		t.Fatal("missing structured output must fail")
	}
	if _, err := validateNodeOutputSchema(node, `{"wrong":true}`); err == nil {
		t.Fatal("schema violation must fail")
	}
	structured, err := validateNodeOutputSchema(node, `{"answer":"ok"}`)
	if err != nil || strings.TrimSpace(string(structured)) != `{"answer":"ok"}` {
		t.Fatalf("valid structured output = %s, %v", structured, err)
	}
	if structured, err := validateNodeOutputSchema(domain.WorkflowNode{ID: "legacy"}, "plain text"); err != nil || structured != nil {
		t.Fatalf("schema-less node = %s, %v", structured, err)
	}

	e, st := cvEEngine(t)
	run := domain.Run{ID: "plan-output-run", Nodes: map[string]*domain.NodeRun{
		"producer": {NodeID: "producer", Attempt: 1, Status: "running"},
	}}
	if err := st.PutRun(run); err != nil {
		t.Fatal(err)
	}
	secrets := map[string]string{"token": "runtime-secret-value"}
	large := strings.Repeat("large output ", domain.MaxSchedulePlanInlinePayloadBytes/8) + "runtime-secret-value"
	structuredLarge := json.RawMessage(`{"answer":"` + strings.Repeat("x", domain.MaxSchedulePlanInlinePayloadBytes+16) + `","token":"runtime-secret-value"}`)
	display, structuredOut, artifacts, outputID, structuredID, err := e.externalizePlanNodeOutputs(run.ID, "producer", 1, large, structuredLarge, secrets)
	if err != nil {
		t.Fatalf("externalize: %v", err)
	}
	if strings.Contains(display, "runtime-secret-value") || strings.Contains(display, "large output") || outputID == "" || structuredOut != nil || structuredID == "" {
		t.Fatalf("display=%q outputID=%q structuredID=%q structuredOut=%s", display, outputID, structuredID, structuredOut)
	}
	if len(artifacts) != 2 || artifacts[0].BlobID == "" || artifacts[1].BlobID == "" || artifacts[0].Content != "" {
		t.Fatalf("externalized artifacts = %+v", artifacts)
	}
	if err := e.updateRunErr(run.ID, func(r *domain.Run) { r.Artifacts = append(r.Artifacts, artifacts...) }); err != nil {
		t.Fatal(err)
	}
	storedOutput, found := st.Artifact(run.ID, artifacts[0].ID)
	if !found || strings.Contains(storedOutput.Content, "runtime-secret-value") || !strings.Contains(storedOutput.Content, "large output") {
		t.Fatalf("stored output found=%v", found)
	}
	storedStructured, found := st.Artifact(run.ID, artifacts[1].ID)
	if !found || strings.Contains(storedStructured.Content, "runtime-secret-value") || !json.Valid([]byte(storedStructured.Content)) {
		t.Fatalf("stored structured output found=%v valid=%v", found, json.Valid([]byte(storedStructured.Content)))
	}

	smallDisplay, smallStructured, smallArtifacts, smallOutputID, smallStructuredID, err := e.externalizePlanNodeOutputs(run.ID, "producer", 1, `{"answer":"ok runtime-secret-value"}`, json.RawMessage(`{"answer":"ok","token":"runtime-secret-value"}`), secrets)
	if err != nil {
		t.Fatalf("small externalize: %v", err)
	}
	if smallOutputID != "" || smallStructuredID != "" || len(smallArtifacts) != 0 || strings.Contains(smallDisplay, "runtime-secret-value") || strings.Contains(string(smallStructured), "runtime-secret-value") || !json.Valid(smallStructured) {
		t.Fatalf("small display=%q structured=%s artifacts=%+v", smallDisplay, smallStructured, smallArtifacts)
	}
}

func TestBindSchedulePlanNodeReadsExternalizedStructuredOutput(t *testing.T) {
	e, st := cvEEngine(t)
	answer := "externalized-answer-" + strings.Repeat("z", domain.MaxSchedulePlanInlinePayloadBytes+8)
	wf := domain.WorkflowDefinition{
		ID: "wf-plan", SchedulePlanInputs: &domain.SchedulePlanRunInputs{},
		Nodes: []domain.WorkflowNode{
			{ID: "upstream", Type: "assistant_task", OutputSchema: json.RawMessage(`{"type":"object","required":["answer"],"properties":{"answer":{"type":"string"}}}`)},
			{ID: "worker", Type: "script"},
		},
	}
	run := domain.Run{ID: "plan-large-output-run", Nodes: map[string]*domain.NodeRun{
		"upstream": {NodeID: "upstream", Attempt: 1, Status: "succeeded"},
	}}
	if err := st.PutRun(run); err != nil {
		t.Fatal(err)
	}
	structured, _ := json.Marshal(map[string]string{"answer": answer})
	_, _, artifacts, _, structuredID, err := e.externalizePlanNodeOutputs(run.ID, "upstream", 1, "{}", structured, nil)
	if err != nil || structuredID == "" || len(artifacts) == 0 {
		t.Fatalf("externalize: artifacts=%+v structuredID=%q err=%v", artifacts, structuredID, err)
	}
	if err := e.updateRunErr(run.ID, func(r *domain.Run) {
		r.Artifacts = append(r.Artifacts, artifacts...)
		if nr := r.Nodes["upstream"]; nr != nil {
			nr.StructuredArtifact = structuredID
		}
	}); err != nil {
		t.Fatal(err)
	}
	run, _ = st.RunState(run.ID)
	node := domain.WorkflowNode{ID: "worker", Type: "script", Script: "{{ nodes.upstream.outputs.answer }}"}
	bound, _, _, err := e.bindSchedulePlanNode(context.Background(), wf, run, node)
	if err != nil {
		t.Fatalf("bind: %v", err)
	}
	if bound.Script != answer {
		t.Fatalf("rendered externalized answer length = %d, want %d", len(bound.Script), len(answer))
	}
}
