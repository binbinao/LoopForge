package domain

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestSchedulePlanTemplateEdgeBranches(t *testing.T) {
	data := SchedulePlanTemplateData{
		Params: map[string]string{"env": "prod", "empty": ""},
		Nodes: map[string]SchedulePlanTemplateNode{
			"prepare": {
				Output:     "plain",
				Structured: json.RawMessage(`{"answer":"42","nil":null,"flag":true,"num":3,"obj":{"x":1},"arr":[1,2]}`),
				Artifacts: []SchedulePlanTemplateArtifact{
					{Name: "report", Path: "report.md", MediaType: "text/markdown", Size: 12, SHA256: "abc"},
					{Name: "no-path", Path: "", MediaType: "text/plain", Size: 1, SHA256: "def"},
				},
				ArtifactPaths: map[string]string{"report": "custom-report.md"},
			},
			"old":   {Output: "legacy", Artifacts: []SchedulePlanTemplateArtifact{{Name: "a", Path: "a.txt"}}},
			"empty": {Output: "x"},
		},
	}
	renderCases := []struct {
		template string
		wantErr  string
	}{
		{"plain text", ""},
		{"env={{ params.env }}", ""},
		{"{{ params.env }} }}", "未匹配的 }}"},
		{"{{ params.env }} }} {{ params.env }}", "未匹配的 }}"},
		{"{{ nodes.prepare.outputs.missing }}", "不存在"},
		{"{{ nodes.missing.artifacts.report }}", "没有可用工件"},
		{"{{ params.env", "缺少结束符"},
		{"{{ {{ params.env }} }}", "不支持的模板表达式"},
		{"{{ params.env\nx }}", "不支持的模板表达式"},
		{"{{ params.env  x }}", "不支持的模板表达式"},
		{"{{ }}", "不支持的模板表达式"},
		{"{{ params }}", "不支持的模板表达式"},
		{"{{ params.bad-name }}", "不支持的参数引用"},
		{"{{ nodes.prepare }}", "不支持的节点引用"},
		{"{{ nodes.bad!.outputs }}", "不支持的节点引用"},
		{"{{ nodes.prepare.outputs.a.b.c.d.e.f.g.h.i }}", "路径过长"},
		{"{{ nodes.prepare.outputs.bad! }}", "不支持的节点输出字段"},
		{"{{ nodes.prepare.artifacts.bad! }}", "不支持的工件引用"},
		{"{{ nodes.prepare.other }}", "不支持的模板表达式"},
		{"{{ unknown.x }}", "不支持的模板表达式"},
		{"{{ nodes.prepare.outputs.nil }}", ""},
		{"{{ nodes.prepare.outputs.flag }}", ""},
		{"{{ nodes.prepare.outputs.num }}", ""},
		{"{{ nodes.prepare.outputs.obj }}", ""},
		{"{{ nodes.prepare.outputs.arr.1 }}", ""},
		{"{{ nodes.prepare.outputs.nil.deep }}", "类型不匹配"},
		{"{{ nodes.prepare.outputs.arr.9 }}", "类型不匹配"},
		{"{{ nodes.prepare.artifacts.no-path }}", ""},
		{"{{ nodes.prepare.artifacts.missing }}", "没有工件"},
		{"{{ nodes.empty.artifacts }}", "没有可用工件"},
		{"{{ nodes.missing.outputs }}", "没有可用输出"},
		{"{{ nodes.prepare.outputs }}", ""},
		{"{{ node.prepare.output }}", ""},
		{"{{ artifact.prepare.report }}", ""},
		{"{{ node.prepare.output }} ?", ""},
		{"{{ input }} {{repository}} {{pipelineUrl}} {{existingMR}}", ""},
	}
	for _, tc := range renderCases {
		got, err := RenderSchedulePlanTemplate(tc.template, data)
		if tc.wantErr == "" {
			if err != nil {
				t.Fatalf("render %q: %v", tc.template, err)
			}
			if tc.template == "plain text" && got != "plain text" {
				t.Fatalf("plain render = %q", got)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
			t.Fatalf("render %q error=%v want %q", tc.template, err, tc.wantErr)
		}
	}
	badStructured := SchedulePlanTemplateData{Params: map[string]string{}, Nodes: map[string]SchedulePlanTemplateNode{
		"n": {Structured: json.RawMessage(`not-json`)},
	}}
	if _, err := RenderSchedulePlanTemplate("{{ nodes.n.outputs }}", badStructured); err == nil {
		t.Fatal("invalid compact JSON output accepted")
	}
	if _, err := RenderSchedulePlanTemplate("{{ nodes.n.outputs.a }}", badStructured); err == nil {
		t.Fatal("invalid structured output field accepted")
	}
	blank := SchedulePlanTemplateData{Params: map[string]string{}, Nodes: map[string]SchedulePlanTemplateNode{"n": {Output: "  "}}}
	if _, err := RenderSchedulePlanTemplate("{{ nodes.n.outputs }}", blank); err == nil {
		t.Fatal("blank output accepted")
	}
	if _, err := RenderSchedulePlanTemplate("{{ params.missing }}", data); err == nil {
		t.Fatal("missing param accepted")
	}
	if got, err := RenderSchedulePlanTemplate("{{ nodes.prepare.artifacts }}", data); err != nil || !strings.Contains(got, "custom-report.md") || !strings.Contains(got, "no-path") {
		t.Fatalf("artifact list = %q, %v", got, err)
	}
	if got, err := RenderSchedulePlanTemplate("{{ nodes.prepare.artifacts }}", SchedulePlanTemplateData{Nodes: map[string]SchedulePlanTemplateNode{"prepare": {Artifacts: []SchedulePlanTemplateArtifact{{Name: "raw", Path: "raw.txt"}}}}}); err != nil || !strings.Contains(got, "raw.txt") {
		t.Fatalf("artifact fallback path = %q, %v", got, err)
	}

	// Parser and schema branch checks.
	if isPlanArrayIndex("") || isPlanArrayIndex("a") || !isPlanArrayIndex("12") {
		t.Fatal("isPlanArrayIndex branches wrong")
	}
	for _, token := range []string{"input", "repository", "pipelineUrl", "existingMR", "rejectTo", "subject", "feedback", "humanContext", "upstream", "artifacts", "node.prepare.output", "artifact.prepare.report"} {
		if !isLegacyPlanTemplateToken(token) {
			t.Fatalf("legacy token unrecognized: %s", token)
		}
	}
	if isLegacyPlanTemplateToken("node.prepare.input") || isLegacyPlanTemplateToken("artifact.prepare") {
		t.Fatal("non-legacy token matched")
	}
	params := map[string]SchedulePlanParameter{"env": {Name: "env", Type: "string"}}
	nodes := map[string]WorkflowNode{
		"upstream": {ID: "upstream", OutputSchema: json.RawMessage(`{"type":"object","properties":{"answer":{"type":"string"},"items":{"type":"array","items":{"type":"integer"}},"extra":{"type":"object","additionalProperties":{"type":"string"}},"free":{"type":"object","additionalProperties":true}}}`),
			ArtifactOutputs: []ArtifactContract{{Name: "declared"}}},
		"target": {ID: "target", Prompt: "{{ nodes.upstream.outputs.answer }}"},
	}
	if err := ValidatePlanTemplate("{{ nodes.upstream.outputs.answer }}", "prompt", "target", params, nodes, map[string]bool{"upstream": true}, []WorkflowNode{nodes["upstream"], nodes["target"]}); err != nil {
		t.Fatalf("valid field reference rejected: %v", err)
	}
	for _, tmpl := range []string{
		"{{ nodes.upstream.outputs.items.0 }}",
		"{{ nodes.upstream.outputs.extra.anything }}",
		"{{ nodes.upstream.outputs.free.anything }}",
		"{{ nodes.upstream.artifacts.declared }}",
		"{{ nodes.upstream.artifacts.result }}",
	} {
		if err := ValidatePlanTemplate(tmpl, "prompt", "target", params, nodes, map[string]bool{"upstream": true}, []WorkflowNode{nodes["upstream"]}); err != nil {
			t.Fatalf("valid reference %q rejected: %v", tmpl, err)
		}
	}
	if err := ValidatePlanTemplate("{{ nodes.unknown.outputs }}", "prompt", "target", params, nodes, map[string]bool{"unknown": true}, []WorkflowNode{nodes["upstream"]}); err == nil {
		t.Fatal("unknown node in allNodes accepted")
	}
	if err := ValidatePlanTemplate("{{", "prompt", "target", params, nodes, nil, nil); err == nil {
		t.Fatal("invalid template syntax accepted by validator")
	}
	if err := ValidatePlanTemplate("{{ nodes.upstream.outputs.bad! }}", "prompt", "target", params, nodes, map[string]bool{"upstream": true}, []WorkflowNode{nodes["upstream"]}); err == nil {
		t.Fatal("invalid field syntax accepted")
	}
	if err := ValidatePlanTemplate("{{ nodes.upstream.outputs.answer }}", "prompt", "target", params, nodes, map[string]bool{"upstream": true}, []WorkflowNode{nodes["upstream"]}); err != nil {
		t.Fatalf("valid reference with missing target in allNodes rejected: %v", err)
	}

	if got, err := parsePlanTemplate("{{ input }} {{ params.env }}"); err != nil || len(got) != 1 || got[0].Kind != planRefParam {
		t.Fatalf("parsePlanTemplate = %+v, %v", got, err)
	}
	if _, err := parsePlanTemplate("{{"); err == nil {
		t.Fatal("unclosed parse accepted")
	}
	if _, err := parsePlanTemplate("}}"); err == nil {
		t.Fatal("stray closing parse accepted")
	}
	if _, err := parsePlanTemplate("{{ params.env }} }}"); err == nil {
		t.Fatal("stray closing after expression accepted")
	}
	if _, err := parsePlanTemplate("{{ {{ params.env }} }}"); err == nil {
		t.Fatal("nested parse accepted")
	}
	if _, err := parsePlanTemplate("{{ params.env"); err == nil {
		t.Fatal("unclosed token parse accepted")
	}
	if _, err := parsePlanTemplate("}} {{ params.env }}"); err == nil {
		t.Fatal("stray closing before expression accepted")
	}
	if _, err := parsePlanTemplate("plain text"); err != nil {
		t.Fatalf("plain template parse rejected: %v", err)
	}
	if _, err := compactPlanJSON(json.RawMessage(`{`)); err == nil {
		t.Fatal("invalid JSON compacted")
	}
	if err := validatePlanOutputField(json.RawMessage(`not-json`), []string{"a"}); err == nil {
		t.Fatal("invalid schema accepted by field validator")
	}
	if err := validatePlanOutputField(json.RawMessage(`{"type":"object","properties":{"a":{"type":"string"}}}`), []string{"a", "b"}); err == nil {
		t.Fatal("field under scalar accepted")
	}
	if err := validatePlanOutputField(json.RawMessage(`{"type":"object","properties":{"a":{"type":"string"}}}`), []string{"missing"}); err == nil {
		t.Fatal("missing field accepted")
	}
	if err := validatePlanOutputField(json.RawMessage(`{"type":"object","properties":{"a":{"type":"object","additionalProperties":{"type":"string"}}}}`), []string{"a", "b"}); err != nil {
		t.Fatalf("additionalProperties schema rejected: %v", err)
	}
	if err := validatePlanOutputField(json.RawMessage(`{"type":"object","properties":{"a":{"type":"array"}}}`), []string{"a", "0"}); err == nil {
		t.Fatal("array index without items accepted")
	}
	if err := validatePlanOutputField(json.RawMessage(`{"type":"object","properties":{"a":{"type":"array","items":{"type":"string"}}}}`), []string{"a", "0"}); err != nil {
		t.Fatalf("array index items rejected: %v", err)
	}
	if err := validatePlanOutputField(json.RawMessage(`{"type":"object","additionalProperties":true}`), []string{"anything"}); err != nil {
		t.Fatalf("additionalProperties true rejected: %v", err)
	}
	if err := validatePlanOutputField(json.RawMessage(`{"type":"object","properties":{"a":{"$ref":"#/$defs/x"}},"$defs":{"x":{"type":"string"}}}`), []string{"a"}); err != nil {
		t.Fatalf("dereferenced schema rejected: %v", err)
	}
	root := map[string]any{"$defs": map[string]any{"a/b": map[string]any{"type": "string"}}}
	if got := derefPlanSchema(root, map[string]any{"$ref": "#/$defs/a~1b"}); got == nil {
		t.Fatal("escaped pointer deref failed")
	}
	if got := derefPlanSchema(map[string]any{"a": 1}, 1); got != 1 {
		t.Fatalf("scalar deref = %#v", got)
	}
	if got := derefPlanSchema(root, map[string]any{"$ref": "#/missing"}); got != nil {
		t.Fatalf("missing deref = %#v", got)
	}
	cycle := map[string]any{"$ref": "#/$defs/self", "$defs": map[string]any{"self": map[string]any{"$ref": "#/$defs/self"}}}
	if got := derefPlanSchema(cycle, cycle); got != nil {
		t.Fatalf("cycle deref = %#v", got)
	}
	if got := clipTemplateText(strings.Repeat("a", 130)); len([]rune(got)) != 121 || !strings.HasSuffix(got, "…") {
		t.Fatalf("long template clip wrong: %q", got)
	}
	if clipTemplateText("short") != "short" {
		t.Fatal("short template changed")
	}

	ancestors := planAncestors([]WorkflowEdge{{Source: "missing", Target: "target"}, {Source: "a", Target: "missing"}, {Source: "a", Target: "b"}, {Source: "b", Target: "a"}}, map[string]WorkflowNode{"a": {ID: "a"}, "b": {ID: "b"}, "target": {ID: "target"}})
	if !ancestors["b"]["a"] || !ancestors["a"]["b"] || len(ancestors["target"]) != 0 {
		t.Fatalf("planAncestors = %+v", ancestors)
	}
	if !planNodeDeclaresArtifact(WorkflowNode{ArtifactOutputs: []ArtifactContract{{Name: "custom"}}}, "custom") || !planNodeDeclaresArtifact(WorkflowNode{}, "result") || planNodeDeclaresArtifact(WorkflowNode{}, "missing") {
		t.Fatal("artifact declaration check wrong")
	}
	badSchemaPlan := SchedulePlan{WorkflowSnapshot: WorkflowDefinition{Nodes: []WorkflowNode{{ID: "n", OutputSchema: json.RawMessage(`{"type":"bogus"}`)}}}}
	if err := ValidateSchedulePlanBindings(badSchemaPlan); err == nil {
		t.Fatal("invalid node output schema accepted by bindings validation")
	}
	unsorted := WorkflowNode{Parameters: map[string]string{"b": "2", "a": "1", "c": "3"}}
	if fields := planTemplateNodeFields(unsorted); len(fields) != 8 || fields[5].Name != "parameters.a" || fields[7].Name != "parameters.c" {
		t.Fatalf("sorted plan template fields = %+v", fields)
	}
}

func TestSchedulePlanValidationAndTriggerEdges(t *testing.T) {
	base := func() SchedulePlan {
		return SchedulePlan{
			ProjectID: "p", Name: "plan", WorkflowID: "wf", IntervalSec: 60,
			WorkflowSnapshot: WorkflowDefinition{
				ID: "wf", Status: "published", Nodes: []WorkflowNode{{ID: "work", Type: "agent"}},
			},
		}
	}
	cases := []struct {
		name    string
		mutate  func(*SchedulePlan)
		wantErr bool
	}{
		{"empty project", func(p *SchedulePlan) { p.ProjectID = " " }, true},
		{"long name", func(p *SchedulePlan) { p.Name = strings.Repeat("n", 256) }, true},
		{"long description", func(p *SchedulePlan) { p.Description = strings.Repeat("d", 2001) }, true},
		{"empty workflow id", func(p *SchedulePlan) { p.WorkflowID = " " }, true},
		{"missing snapshot id", func(p *SchedulePlan) { p.WorkflowSnapshot.ID = "" }, true},
		{"snapshot mismatch", func(p *SchedulePlan) { p.WorkflowSnapshot.ID = "other" }, true},
		{"unpublished snapshot", func(p *SchedulePlan) { p.WorkflowSnapshot.Status = "draft" }, true},
		{"no nodes", func(p *SchedulePlan) { p.WorkflowSnapshot.Nodes = nil }, true},
		{"too many nodes", func(p *SchedulePlan) {
			p.WorkflowSnapshot.Nodes = make([]WorkflowNode, MaxSchedulePlanWorkflowNodes+1)
			for i := range p.WorkflowSnapshot.Nodes {
				p.WorkflowSnapshot.Nodes[i] = WorkflowNode{ID: "n", Type: "agent"}
			}
		}, true},
		{"invalid dag", func(p *SchedulePlan) { p.WorkflowSnapshot.Edges = []WorkflowEdge{{Source: "missing", Target: "work"}} }, true},
		{"too many edges", func(p *SchedulePlan) {
			p.WorkflowSnapshot.Edges = make([]WorkflowEdge, MaxSchedulePlanWorkflowEdges+1)
		}, true},
		{"both triggers", func(p *SchedulePlan) { p.Cron = "0 2 * * *"; p.IntervalSec = 60 }, true},
		{"no trigger", func(p *SchedulePlan) { p.Cron = ""; p.IntervalSec = 0 }, true},
		{"interval too short", func(p *SchedulePlan) { p.IntervalSec = 29 }, true},
		{"interval too long", func(p *SchedulePlan) { p.IntervalSec = MaxSchedulePlanIntervalSec + 1 }, true},
		{"invalid cron", func(p *SchedulePlan) { p.Cron = "bad"; p.IntervalSec = 0 }, true},
		{"cron without future occurrence", func(p *SchedulePlan) { p.Cron = "0 0 31 2 *"; p.IntervalSec = 0 }, true},
		{"secret reserved name rejected", func(p *SchedulePlan) {
			p.Parameters = []SchedulePlanParameter{{Name: "secret", Secret: true, SecretRef: "API_TOKEN"}, {Name: "secret2", Secret: true, SecretRef: "AGENTFLOW_ROOT"}}
		}, true},
		{"invalid timezone", func(p *SchedulePlan) { p.Timezone = "UTC" }, true},
		{"too many parameters", func(p *SchedulePlan) {
			for range MaxSchedulePlanParameters + 1 {
				p.Parameters = append(p.Parameters, SchedulePlanParameter{Name: "p", Type: "string"})
			}
		}, true},
		{"invalid parameter name", func(p *SchedulePlan) { p.Parameters = []SchedulePlanParameter{{Name: "bad-name", Type: "string"}} }, true},
		{"duplicate parameter", func(p *SchedulePlan) {
			p.Parameters = []SchedulePlanParameter{{Name: "a", Type: "string"}, {Name: "a", Type: "string"}}
		}, true},
		{"long parameter label", func(p *SchedulePlan) {
			p.Parameters = []SchedulePlanParameter{{Name: "a", Label: strings.Repeat("l", 121), Type: "string"}}
		}, true},
		{"secret plaintext default", func(p *SchedulePlan) {
			p.Parameters = []SchedulePlanParameter{{Name: "secret", Secret: true, SecretRef: "API_TOKEN", Default: "plain"}}
		}, true},
		{"secret invalid ref", func(p *SchedulePlan) {
			p.Parameters = []SchedulePlanParameter{{Name: "secret", Secret: true, SecretRef: "bad ref"}}
		}, true},
		{"secret non-string", func(p *SchedulePlan) {
			p.Parameters = []SchedulePlanParameter{{Name: "secret", Secret: true, SecretRef: "API_TOKEN", Type: "integer"}}
		}, true},
		{"non-secret invalid default", func(p *SchedulePlan) {
			p.Parameters = []SchedulePlanParameter{{Name: "count", Type: "integer", Default: "many"}}
		}, true},
		{"invalid concurrency", func(p *SchedulePlan) { p.ConcurrencyPolicy = "always" }, true},
		{"max concurrent low", func(p *SchedulePlan) { p.MaxConcurrent = -1 }, true},
		{"max concurrent high", func(p *SchedulePlan) { p.MaxConcurrent = MaxSchedulePlanConcurrent + 1 }, true},
		{"timeout low", func(p *SchedulePlan) { p.TimeoutMinutes = -1 }, true},
		{"timeout high", func(p *SchedulePlan) { p.TimeoutMinutes = 241 }, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan := base()
			tc.mutate(&plan)
			err := NormalizeAndValidateSchedulePlan(&plan)
			if (err != nil) != tc.wantErr {
				t.Fatalf("error=%v wantErr=%v", err, tc.wantErr)
			}
		})
	}
	normalized := base()
	normalized.Parameters = []SchedulePlanParameter{{Name: "secret", Secret: true, Default: "${secret:API_TOKEN}"}, {Name: "count", Type: "integer", Default: "2"}, {Name: "flag", Type: "boolean", Default: "true"}}
	normalized.ConcurrencyPolicy = ""
	normalized.ArchivedAt = &time.Time{}
	if err := NormalizeAndValidateSchedulePlan(&normalized); err != nil {
		t.Fatalf("valid normalized plan rejected: %v", err)
	}
	if normalized.Timezone != SchedulePlanTimezone || normalized.Parameters[0].SecretRef != "${secret:API_TOKEN}" || normalized.Parameters[0].Default != "" || normalized.ConcurrencyPolicy != ConcurrencyPolicySkip || normalized.MaxConcurrent != DefaultSchedulePlanMaxConcurrent || normalized.TimeoutMinutes != DefaultSchedulePlanTimeoutMinutes || normalized.Enabled || normalized.NextRunAt != nil {
		t.Fatalf("normalized defaults wrong: %+v", normalized)
	}
	if _, ok := NormalizeSchedulePlanSecretRef("bad ref"); ok {
		t.Fatal("invalid secret ref accepted")
	}
	if got, ok := NormalizeSchedulePlanSecretRef("API_TOKEN"); !ok || got != "${secret:API_TOKEN}" {
		t.Fatalf("bare secret ref = %q, %v", got, ok)
	}
	if _, err := PreviewSchedulePlanTrigger("0 0 31 2 *", 0, time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), 2); err == nil {
		t.Fatal("cron without occurrences previewed")
	}

	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	noNext := SchedulePlan{Enabled: false, IntervalSec: 60}
	if _, ok := NextSchedulePlanRunAt(noNext, now); ok {
		t.Fatal("disabled plan has next run")
	}
	archived := SchedulePlan{Enabled: true, ArchivedAt: &now, IntervalSec: 60}
	if _, ok := NextSchedulePlanRunAt(archived, now); ok {
		t.Fatal("archived plan has next run")
	}
	if _, ok := NextSchedulePlanRunAt(SchedulePlan{Enabled: true, Cron: "bad"}, now); ok {
		t.Fatal("invalid cron has next run")
	}
	if _, ok := NextSchedulePlanRunAt(SchedulePlan{Enabled: true}, now); ok {
		t.Fatal("plan without trigger has next run")
	}
	future := now.Add(2 * time.Hour)
	if got, ok := NextSchedulePlanRunAt(SchedulePlan{Enabled: true, IntervalSec: 60, EnabledAt: future}, now); !ok || !got.Equal(future) {
		t.Fatalf("future anchor next = %v, %v", got, ok)
	}
	if got, ok := NextSchedulePlanRunAt(SchedulePlan{Enabled: true, IntervalSec: 60, EnabledAt: now.Add(-90 * time.Second)}, now); !ok || !got.Equal(now.Add(30*time.Second)) {
		t.Fatalf("elapsed anchor next = %v, %v", got, ok)
	}
	if got, ok := NextSchedulePlanRunAt(SchedulePlan{Enabled: true, IntervalSec: 60}, now); !ok || !got.Equal(now.Add(time.Minute)) {
		t.Fatalf("zero anchor next = %v, %v", got, ok)
	}
	if got, ok := NextSchedulePlanRunAt(SchedulePlan{Enabled: true, Cron: "0 2 * * *"}, now); !ok || got.UTC().Hour() != 18 {
		t.Fatalf("cron next = %v, %v", got, ok)
	}

	for _, tc := range []struct {
		cron string
		sec  int
		n    int
		ok   bool
	}{
		{"bad", 0, 1, false},
		{"0 2 * * *", 60, 1, false},
		{"", 0, 1, false},
		{"", 29, 1, false},
		{"", MaxSchedulePlanIntervalSec + 1, 1, false},
		{"", 60, 0, true},
		{"", 60, 50, true},
		{"0 2 * * *", 0, 2, true},
	} {
		got, err := PreviewSchedulePlanTrigger(tc.cron, tc.sec, now, tc.n)
		if (err == nil) != tc.ok {
			t.Fatalf("preview %+v error=%v ok=%v", tc, err, tc.ok)
		}
		if tc.ok && len(got.Next) == 0 {
			t.Fatalf("preview %+v returned no next times", tc)
		}
	}
}

func TestSchedulePlanRunParameterEdges(t *testing.T) {
	plan := SchedulePlan{Parameters: []SchedulePlanParameter{
		{Name: "a", Type: "string"},
		{Name: "s", Type: "string", Secret: true, Required: true},
		{Name: "", Type: "string"},
	}}
	if _, err := ResolveSchedulePlanRunParameters(SchedulePlan{Parameters: []SchedulePlanParameter{{Name: "a", Type: "string"}}}, map[string]string{" a ": "value"}); err != nil {
		t.Fatalf("trimmed override rejected: %v", err)
	}
	if _, err := ResolveSchedulePlanRunParameters(SchedulePlan{Parameters: []SchedulePlanParameter{{Name: "a", Type: "string"}}}, map[string]string{"a": "  "}); err != nil {
		t.Fatalf("blank optional override rejected: %v", err)
	}
	if _, err := ResolveSchedulePlanRunParameters(plan, nil); err == nil {
		t.Fatal("missing required secret reference accepted")
	}
	plan.Parameters[1].SecretRef = "bad ref"
	if _, err := ResolveSchedulePlanRunParameters(plan, map[string]string{"s": "plain text"}); err == nil {
		t.Fatal("plaintext secret override accepted")
	}
	if _, err := ResolveSchedulePlanRunParameters(SchedulePlan{Parameters: []SchedulePlanParameter{{Name: "a", Type: "integer", Default: "bad"}}}, nil); err == nil {
		t.Fatal("invalid default accepted")
	}
	inputs := &SchedulePlanRunInputs{Definitions: []SchedulePlanParameter{{Name: "opt", Secret: true}, {Name: "bad", Secret: true, SecretRef: "bad ref"}, {Name: "req", Secret: true, Required: true}}}
	if _, _, err := ResolveSchedulePlanExecutionParameters(inputs, func(string) (string, bool) { return "v", true }); err == nil {
		t.Fatal("invalid optional secret ref did not fail")
	}
	if _, _, err := ResolveSchedulePlanExecutionParameters(&SchedulePlanRunInputs{Definitions: []SchedulePlanParameter{{Name: "req", Secret: true, Required: true}}}, func(string) (string, bool) { return "", false }); err == nil {
		t.Fatal("missing required secret did not fail")
	}
	values, secrets, err := ResolveSchedulePlanExecutionParameters(&SchedulePlanRunInputs{Definitions: []SchedulePlanParameter{{Name: "opt", Secret: true}}}, func(string) (string, bool) { return "v", true })
	if err != nil || values["opt"] != "" || len(secrets) != 0 {
		t.Fatalf("optional empty secret = %v %v %v", values, secrets, err)
	}
	if values, secrets, err := ResolveSchedulePlanExecutionParameters(&SchedulePlanRunInputs{Definitions: []SchedulePlanParameter{{Name: "opt", Secret: true}}}, func(string) (string, bool) { return "", false }); err != nil || values["opt"] != "" || len(secrets) != 0 {
		t.Fatalf("optional unresolved secret = %v %v %v", values, secrets, err)
	}
	if _, ok := SchedulePlanSecretName("bad ref"); ok {
		t.Fatal("invalid secret name accepted")
	}
}
