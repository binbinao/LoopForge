package domain

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestSchedulePlanTemplateValidationAcceptsRestrictedReferences(t *testing.T) {
	schema := json.RawMessage(`{"type":"object","required":["answer"],"properties":{"answer":{"type":"string"},"items":{"type":"array","items":{"type":"string"}}}}`)
	plan := SchedulePlan{
		ProjectID: "project-a", Name: "Nightly", WorkflowID: "wf-1", IntervalSec: 3600,
		Parameters: []SchedulePlanParameter{
			{Name: "env", Type: "string", Default: "staging"},
			{Name: "token", Type: "string", Secret: true, SecretRef: "${secret:API_TOKEN}"},
		},
		WorkflowSnapshot: WorkflowDefinition{
			ID: "wf-1", Status: "published",
			Nodes: []WorkflowNode{
				{ID: "prepare", Name: "Prepare", Type: "script", Script: "echo {{ params.env }}",
					OutputSchema: schema, ArtifactOutputs: []ArtifactContract{{Name: "report", Path: "report.md"}}},
				{ID: "finish", Name: "Finish", Type: "script",
					Script:     "echo {{ params.token }} on {{ nodes.prepare.outputs.answer }} {{ nodes.prepare.outputs.items.0 }} {{ nodes.prepare.artifacts.report }} {{ nodes.prepare.outputs }} {{ input }}",
					Parameters: map[string]string{"target": "{{ params.env }}"},
				},
			},
			Edges: []WorkflowEdge{{Source: "prepare", Target: "finish"}},
		},
	}
	if err := NormalizeAndValidateSchedulePlan(&plan); err != nil {
		t.Fatalf("valid plan template rejected: %v", err)
	}

	reject := func(name, prompt string, mutate func(*SchedulePlan)) {
		t.Helper()
		bad := plan
		bad.Parameters = append([]SchedulePlanParameter(nil), plan.Parameters...)
		bad.WorkflowSnapshot = plan.WorkflowSnapshot
		bad.WorkflowSnapshot.Nodes = append([]WorkflowNode(nil), plan.WorkflowSnapshot.Nodes...)
		bad.WorkflowSnapshot.Edges = append([]WorkflowEdge(nil), plan.WorkflowSnapshot.Edges...)
		if prompt != "" {
			bad.WorkflowSnapshot.Nodes[1].Script = prompt
		}
		if mutate != nil {
			mutate(&bad)
		}
		if err := NormalizeAndValidateSchedulePlan(&bad); err == nil {
			t.Fatalf("%s: expected template validation error", name)
		}
	}
	reject("arbitrary expression", "{{ params.env + 1 }}", nil)
	reject("function expression", "{{ upper(params.env) }}", nil)
	reject("unknown param", "{{ params.missing }}", nil)
	reject("unknown field", "{{ nodes.prepare.outputs.missing }}", nil)
	reject("non-upstream node", "{{ nodes.finish.outputs.answer }}", nil)
	reject("missing node", "{{ nodes.other.outputs }}", nil)
	reject("unknown artifact", "{{ nodes.prepare.artifacts.missing }}", nil)
	reject("unclosed expression", "{{ params.env", nil)
	reject("stray closing braces", "{{ params.env }} }}", nil)
	reject("field on schema-less upstream", "{{ nodes.prepare.outputs.answer }}", func(p *SchedulePlan) {
		p.WorkflowSnapshot.Nodes[0].OutputSchema = nil
	})
}

func TestSchedulePlanTemplateRenderResolvesAndRejects(t *testing.T) {
	data := SchedulePlanTemplateData{
		Params: map[string]string{"env": "prod", "empty": ""},
		Nodes: map[string]SchedulePlanTemplateNode{
			"prepare": {
				Output:     "plain summary",
				Structured: json.RawMessage(`{"answer":"42","items":["x","y"]}`),
				Artifacts: []SchedulePlanTemplateArtifact{
					{Name: "report", Path: "report.md", MediaType: "text/markdown", Size: 12, SHA256: "abc"},
				},
				ArtifactPaths: map[string]string{"report": ".agentflow/inputs/prepare/report.md"},
			},
			"old": {Output: "legacy output"},
		},
	}
	got, err := RenderSchedulePlanTemplate("env={{ params.env }} empty={{params.empty}} ans={{ nodes.prepare.outputs.answer }} item={{ nodes.prepare.outputs.items.1 }} whole={{nodes.prepare.outputs}} file={{ nodes.prepare.artifacts.report }} old={{ nodes.old.outputs }} keep={{ input }} {{node.prepare.output}}", data)
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	for _, want := range []string{
		"env=prod", "empty=", "ans=42", "item=y", `whole={"answer":"42","items":["x","y"]}`,
		"file=.agentflow/inputs/prepare/report.md", "old=legacy output", "keep={{ input }}", "{{node.prepare.output}}",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("rendered = %q, missing %q", got, want)
		}
	}
	for _, bad := range []string{
		"{{ params.missing }}",
		"{{ nodes.missing.outputs }}",
		"{{ nodes.old.outputs.answer }}",
		"{{ nodes.prepare.outputs.answer.deeper }}",
		"{{ nodes.prepare.outputs.items.9 }}",
		"{{ nodes.prepare.artifacts.missing }}",
		"{{ params.env + 1 }}",
		"{{ }}",
		"{{ params.env",
		"{{ params.env }} }}",
	} {
		if _, err := RenderSchedulePlanTemplate(bad, data); err == nil {
			t.Fatalf("template %q should fail", bad)
		}
	}
}

func TestSchedulePlanParameterResolutionDefaultsOverridesSecrets(t *testing.T) {
	plan := SchedulePlan{
		Parameters: []SchedulePlanParameter{
			{Name: "env", Type: "string", Required: true, Default: "staging"},
			{Name: "retries", Type: "integer", Default: "2"},
			{Name: "dryRun", Type: "boolean", Default: "false"},
			{Name: "token", Type: "string", Required: true, Secret: true, SecretRef: "${secret:API_TOKEN}"},
		},
	}
	resolved, err := ResolveSchedulePlanRunParameters(plan, nil)
	if err != nil {
		t.Fatalf("defaults: %v", err)
	}
	if resolved["env"] != "staging" || resolved["retries"] != "2" || resolved["dryRun"] != "false" || resolved["token"] != "${secret:API_TOKEN}" {
		t.Fatalf("default resolution = %+v", resolved)
	}
	overridden, err := ResolveSchedulePlanRunParameters(plan, map[string]string{
		"env": "prod", "retries": "5", "dryRun": "true", "token": " ${secret:DEPLOY_TOKEN} ",
	})
	if err != nil {
		t.Fatalf("overrides: %v", err)
	}
	if overridden["env"] != "prod" || overridden["retries"] != "5" || overridden["dryRun"] != "true" || overridden["token"] != "${secret:DEPLOY_TOKEN}" {
		t.Fatalf("override resolution = %+v", overridden)
	}
	if _, err := ResolveSchedulePlanRunParameters(plan, map[string]string{"unknown": "x"}); err == nil {
		t.Fatal("unknown parameter must be rejected")
	}
	if _, err := ResolveSchedulePlanRunParameters(plan, map[string]string{"retries": "many"}); err == nil {
		t.Fatal("type mismatch must be rejected")
	}
	if _, err := ResolveSchedulePlanRunParameters(plan, map[string]string{"token": "plaintext-secret-value"}); err == nil {
		t.Fatal("plaintext secret override must be rejected")
	}
	missingRequired := SchedulePlan{Parameters: []SchedulePlanParameter{{Name: "repo", Type: "string", Required: true}}}
	if _, err := ResolveSchedulePlanRunParameters(missingRequired, nil); err == nil {
		t.Fatal("missing required parameter must be rejected")
	}
}

func TestSchedulePlanExecutionSecretResolutionAndSnapshotRedaction(t *testing.T) {
	const plaintext = "runtime-super-secret-value"
	plan := SchedulePlan{
		Parameters: []SchedulePlanParameter{
			{Name: "env", Type: "string", Default: "staging"},
			{Name: "token", Type: "string", Required: true, Secret: true, SecretRef: "${secret:API_TOKEN}"},
		},
	}
	resolved, err := ResolveSchedulePlanRunParameters(plan, nil)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	inputs := SchedulePlanRunInputsSnapshot(plan, resolved)
	raw, _ := json.Marshal(inputs)
	if strings.Contains(string(raw), plaintext) {
		t.Fatalf("snapshot leaked secret: %s", raw)
	}
	if inputs.Parameters["token"] != "${secret:API_TOKEN}" {
		t.Fatalf("snapshot token = %q", inputs.Parameters["token"])
	}
	lookups := 0
	values, secrets, err := ResolveSchedulePlanExecutionParameters(inputs, func(name string) (string, bool) {
		lookups++
		if name == "API_TOKEN" {
			return plaintext, true
		}
		return "", false
	})
	if err != nil {
		t.Fatalf("execution resolve: %v", err)
	}
	if lookups != 1 || values["token"] != plaintext || secrets["token"] != plaintext || values["env"] != "staging" {
		t.Fatalf("values=%+v secrets=%+v lookups=%d", values, secrets, lookups)
	}
	// Resolving for execution must not mutate the frozen redacted snapshot.
	rawAfter, _ := json.Marshal(inputs)
	if strings.Contains(string(rawAfter), plaintext) || !strings.Contains(string(rawAfter), "${secret:API_TOKEN}") {
		t.Fatalf("snapshot mutated after resolution: %s", rawAfter)
	}
	if _, _, err := ResolveSchedulePlanExecutionParameters(inputs, func(string) (string, bool) { return "", false }); err == nil {
		t.Fatal("missing runtime secret must fail")
	}
	if noInputs, _, err := ResolveSchedulePlanExecutionParameters(nil, func(string) (string, bool) { return "", false }); err != nil || len(noInputs) != 0 {
		t.Fatalf("nil inputs = %+v, %v", noInputs, err)
	}
}
